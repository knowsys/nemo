//! The SPARQL rewrite, which turns rules over plain `sparql` imports into rules over
//! bound imports, so that the endpoint is asked only for what the rules need.
//!
//! A *plain* import is a `sparql` import without a `where` clause.
//! It fetches the whole query result, however little of it the rules read.
//! A *bound* import has atoms in its `where` clause, whose rows restrict what it fetches.
//! This transformation rewrites each rule that reads plain imports:
//!
//! - The rule's atoms over one endpoint that share variables are merged into one query.
//!   Their patterns are instantiated at the atoms, with constants substituted and private
//!   variables renamed apart.
//!   Negated atoms whose variables the rest of the query binds become `FILTER NOT EXISTS`.
//! - The query projects what the rest of the rule reads.
//! - Every group of local atoms that share variables with the merged atoms becomes a
//!   *binding predicate*, defined by a fresh rule over those atoms,
//!   and the binding predicates bind the new import.
//!   The group also computes what its variables determine,
//!   such as an assignment `?label = STRLANG(?org, "en")`,
//!   or an argument `STRLANG(?org, "en")` of a merged atom, which the query sees as a fresh
//!   variable.
//! - The rule reads the new import in place of the merged atoms.
//!
//! A query that calls a `SERVICE` keeps its variable names and is never merged,
//! since a service may read or bind variables by name,
//! as Wikidata's label service binds `?xLabel` for `?x`.
//! A rule that only copies a bound import into its head is folded into the import itself.
//! A plain import that a rule read before the rewrite and no rule reads after it is removed.
//! Everything that the transformation writes is program syntax,
//! and the revision it produces prints and parses back to itself.
//!
//! Queries whose result cannot be restricted, such as those with a `LIMIT`, are left alone.
//! So are atoms whose rewrite would not reduce what they fetch:
//! a single atom of distinct variables that shares nothing with the local atoms.
//!
//! # What the rewrite assumes of an endpoint
//!
//! A rewritten program derives what the written program derives under a few assumptions
//! about the endpoint.
//! Nemo assumes what common stores do, documents it here,
//! and checks it where checking is cheap and precise.
//!
//! - **Values are stored in their canonical terms.** Nemo compares values,
//!   and an endpoint compares terms.
//!   Nemo reads `"3.0"^^xsd:decimal`, `"03"^^xsd:int` and `3` as one integer,
//!   and writes it in the canonical form of its datatype, `"3"^^xsd:integer`
//!   ([ground_terms](nemo_io::sparql::SparqlQuery::ground_terms)).
//!   Stores keep datatypes apart, as Jena does, and many canonicalise the lexical form within
//!   one datatype, so the datatype matters.
//!   An integer is also sent as `"3.0"^^xsd:decimal`,
//!   since some stores, such as Wikidata's, store every quantity as a decimal.
//!   Every comparison that the rewrite hands to the endpoint is the endpoint's:
//!   a constant in a pattern, a binding in a `VALUES` block, a pushed condition,
//!   a negated atom, and a join between merged atoms.
//!   A value that the endpoint stores in another datatype or form is not found there.
//!   So the rewritten program may miss rows that the written program reads,
//!   and through a negated atom keep rows that the written program excludes.
//!   A store that compares more loosely than Nemo, as QLever finds the double `3.0E0` for the
//!   integer 3, may add rows through a constant or a join between merged atoms.
//!   A bound import never keeps a solution that its bindings do not justify,
//!   since it keeps only the solutions that match them as Nemo compares values
//!   ([SparqlReader::with_values](nemo_io::sparql::SparqlReader::with_values)).
//!   All of this needs a store that keeps one value in several forms.
//!   Where a store has each value in one form, and for IRIs,
//!   Nemo and the endpoint compare in the same way.
//! - **A blank node keeps its label.** The rewrite splits an import into several queries,
//!   and one blank node must be one null in all of them.
//!   A label names the same null in every response of an endpoint
//!   ([with_endpoint_blank_nodes](nemo_io::sparql::SparqlReader::with_endpoint_blank_nodes)),
//!   which is the case for a store that labels nodes by their internal ids,
//!   though SPARQL promises a label only within one result.
//!   On a store that labels each result anew, two blank nodes of different responses may
//!   share a label and become one null, and one blank node may come under two labels and
//!   become two nulls.
//!   No query can name a blank node, so a binding row that contains one fetches nothing,
//!   and reasoning reports this.
//! - **An unbound value is a null of its own.** No other fetch can meet it,
//!   so a query that [may leave](nemo_io::sparql::SparqlQuery::may_leave_unbound) a projected
//!   variable unbound is not rewritten.
//!   In a query that calls a service, a variable that no pattern binds does not count,
//!   since the service may bind it.
//!   There the variable gets only the values that the rule's bindings give it,
//!   as a label service labels only the items that it is asked about,
//!   while the query as written labels every item that its pattern finds.
//! - **A result is one fixed set.** A query whose result depends on how it is asked is
//!   [opaque](nemo_io::sparql::QueryShape::Opaque), and is never restricted or merged.
//!   A grouping or a subquery is never bound either,
//!   since the endpoint would compute it in full for every batch of bindings.
//! - **A response is complete.** A response that the endpoint cut short fails its import,
//!   whether its body shows it or its status and headers do
//!   ([SparqlReader::read](nemo_io::sparql::SparqlReader::read)).
//!
//! The transformation surveys the program into a [RewriteContext],
//! rewrites each [rule] over the [components] of its body,
//! and emits the [statements] that replace it.

mod components;
mod context;
mod ground;
mod recovery;
mod rule;
mod statements;
mod variables;

use std::collections::HashSet;

use crate::{
    engine::transform::uses::ProgramUses,
    model::{Directive, Identifier, ImportDirective, Rule, Statement},
    pipeline::{Commit, ProofDag, RecoveryContext, StatementId, Transformation},
};

use self::{context::RewriteContext, recovery::SparqlRewriteRecord, rule::RuleRewrite};

/// The SPARQL rewrite (see the module documentation).
#[derive(Debug, Default)]
pub(crate) struct SparqlRewrite;

impl SparqlRewrite {
    /// The transformation's name.
    pub(crate) const NAME: &'static str = "sparql";

    /// Removes each candidate import that a rule read before the rewrite and no rule reads
    /// after it, since the rewritten rules query its endpoint directly.
    ///
    /// `read_before` contains the predicates that the rules read before the rewrite.
    /// An import that no rule read stays, and is fetched as without the transformation.
    /// The record notes the predicates of the removed imports.
    fn remove_unread(
        &self,
        commit: &mut Commit<'_>,
        context: &RewriteContext,
        read_before: &HashSet<String>,
        record: &mut SparqlRewriteRecord,
    ) {
        let ids = commit.ids();
        let read = read_by_rules(ids.iter().map(|&id| commit.statement(id)), context);
        for (name, candidate) in &context.candidates {
            if read_before.contains(name) && !read.contains(name) {
                commit.remove(candidate.id);
                record.removed(name.clone());
            }
        }
    }
}

/// Returns the predicates that the bodies of the rules among some statements read.
fn read_by_rules<'s>(
    statements: impl Iterator<Item = &'s Statement>,
    context: &RewriteContext,
) -> HashSet<String> {
    let mut read = HashSet::new();
    for statement in statements {
        let Statement::Rule(rule) = statement else {
            continue;
        };

        for literal in &rule.body {
            let Some(atom) = literal.atom() else {
                continue;
            };
            if let Ok(name) = context.scope.resolve(&atom.predicate, atom.span) {
                read.insert(name);
            }
        }
    }

    read
}

impl Transformation for SparqlRewrite {
    type TransformationRecord = SparqlRewriteRecord;

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn apply(&self, commit: &mut Commit<'_>) -> SparqlRewriteRecord {
        let mut record = SparqlRewriteRecord::default();
        let ids = commit.ids();
        let statements: Vec<Statement> =
            ids.iter().map(|&id| commit.statement(id).clone()).collect();
        if !used(&statements) {
            return record;
        }

        let context = RewriteContext::new(&statements, &ids, ProgramUses::of(commit));
        if context.candidates.is_empty() {
            return record;
        }

        let read_before = read_by_rules(statements.iter(), &context);

        for (&id, statement) in ids.iter().zip(&statements) {
            let Statement::Rule(rule) = statement else {
                continue;
            };
            if let Some(rewrite) = context.rewrite(rule, commit) {
                let head = &rule.head[0];
                let predicate = context.scope.resolve(&head.predicate, head.span).ok();
                write(commit, id, rule, rewrite, predicate, &mut record);
            }
        }

        self.remove_unread(commit, &context, &read_before, &mut record);
        record
    }

    fn recover_proof(
        &self,
        record: &SparqlRewriteRecord,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        record.recover(proof, context)
    }

    /// The rewritten rules derive what the written ones derive,
    /// and a folded rule's import delivers what the rule derived.
    /// A plain import that the transformation removed is not stored at all,
    /// so it keeps every predicate whole but those of the removed imports.
    fn keeps_whole(&self, record: &SparqlRewriteRecord, predicate: &str) -> bool {
        !record.has_removed(predicate)
    }
}

/// Writes a rule's rewrite into the commit, and notes it in the record.
///
/// The binding rules, the copied declarations and the bound imports take the place of the
/// rule, before it, and the rewritten rule replaces it.
/// If the rule was folded into its one import, that import replaces the rule instead.
/// `predicate` is the resolved name of the rule's head predicate.
fn write(
    commit: &mut Commit<'_>,
    id: StatementId,
    rule: &Rule,
    rewrite: RuleRewrite,
    predicate: Option<String>,
    record: &mut SparqlRewriteRecord,
) {
    let folded = rewrite.rule.is_none();
    for replacement in rewrite.replacements {
        for binding in replacement.bindings {
            commit.add(Statement::Rule(binding), id);
        }
        if let Some(declaration) = replacement.declaration {
            commit.add(Statement::Directive(Directive::Declare(declaration)), id);
        }

        let import = Statement::Directive(Directive::Import(replacement.import));
        if folded {
            commit.replace(id, import);
            if let Some(predicate) = &predicate {
                record.folded(id, predicate.clone());
            }
        } else {
            commit.add(import, id);
        }
    }

    if let Some(rewritten) = rewrite.rule {
        let statement = commit.replace(id, Statement::Rule(rewritten.clone()));
        record.rewritten(id, rule, statement, &rewritten, &rewrite.kept_at);
    }
}

/// Returns whether a program has a plain `sparql` import and a rule,
/// which decides whether the transformation looks any further.
fn used(statements: &[Statement]) -> bool {
    let mut imports = false;
    let mut rules = false;
    for statement in statements {
        match statement {
            Statement::Directive(Directive::Import(import)) => {
                imports |= is_plain(import);
            }
            Statement::Rule(_) => rules = true,
            _ => {}
        }
    }

    imports && rules
}

/// Returns whether an import directive names the `sparql` format.
fn is_sparql(import: &ImportDirective) -> bool {
    matches!(&import.format, Identifier::Bare(name) if name == "sparql")
}

/// Returns whether an import directive is a plain `sparql` import: one without a `where` clause.
///
/// The transformation gives a rewritten import other columns,
/// so it leaves alone an import whose conditions read its columns.
fn is_plain(import: &ImportDirective) -> bool {
    is_sparql(import) && import.bindings.is_empty() && import.conditions.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::HashMap;

    use crate::{
        pipeline::{Pipeline, Transformations},
        testing::parse,
    };

    /// Runs the transformation over a program, and returns the revision's text,
    /// with the predicates that the transformation made [numbered](numbered_names).
    ///
    /// The transformation runs twice, over two copies of the program,
    /// and must write the same program both times.
    fn rewrite(source: &str) -> String {
        let text = rewrite_once(source);
        assert_eq!(
            rewrite_once(source),
            text,
            "the transformation writes the same program for the same program"
        );

        numbered_names(&text)
    }

    /// Returns a text in which each name that the transformation made, such as `t_query_1a2b3c4d`,
    /// is replaced by its stem and role followed by a number, such as `t_query1`.
    ///
    /// The names of one stem and role are numbered from 1 in the order in which the text first
    /// mentions them, so that the tests describe the shape of a rewrite and not its hashes.
    fn numbered_names(text: &str) -> String {
        let mut numbers: HashMap<String, String> = HashMap::new();
        let mut counts: HashMap<String, usize> = HashMap::new();
        let mut result = String::with_capacity(text.len());
        let mut rest = text;
        while let Some(found) = ["_query_", "_bindings_"]
            .iter()
            .filter_map(|role| Some((rest.find(role)?, *role)))
            .min()
        {
            let (start, role) = found;
            let stem_start = rest[..start]
                .rfind(|c: char| !(c.is_alphanumeric() || c == '_'))
                .map_or(0, |position| position + 1);
            let digits = &rest[start + role.len()..];
            let hash_length = digits
                .find(|c: char| !c.is_ascii_hexdigit())
                .unwrap_or(digits.len());
            if hash_length != 8 {
                result.push_str(&rest[..start + role.len()]);
                rest = &rest[start + role.len()..];
                continue;
            }

            let mut end = start + role.len() + 8;
            let suffix = &rest[end..];
            if let Some(number) = suffix.strip_prefix('_') {
                end += 1 + number
                    .find(|c: char| !c.is_ascii_digit())
                    .unwrap_or(number.len());
            }
            let name = &rest[stem_start..end];
            let prefix = format!("{}{}", &rest[stem_start..start], role.trim_end_matches('_'));
            let numbered = numbers.entry(name.to_owned()).or_insert_with(|| {
                let count = counts.entry(prefix.clone()).or_default();
                *count += 1;
                format!("{prefix}{count}")
            });

            result.push_str(&rest[..stem_start]);
            result.push_str(numbered);
            rest = &rest[end..];
        }

        result.push_str(rest);
        result
    }

    /// Runs the transformation once over a program, and returns the revision's text.
    fn rewrite_once(source: &str) -> String {
        let program = parse(source);
        assert!(used(&program.statements));
        let mut pipeline = Pipeline::new(program);
        let mut transformations = Transformations::new();
        transformations.push(SparqlRewrite);
        let revision = pipeline.apply(&transformations);
        let program = pipeline.program(revision);
        let text = program.to_string();

        // The revision parses back to itself.
        assert_eq!(parse(&text), program, "{text}");
        text
    }

    /// A plain import of every triple of an endpoint.
    const TRIPLES: &str = r#"@prefix wdt: <http://www.wikidata.org/prop/direct/> .
@prefix wd: <http://www.wikidata.org/entity/> .
@import t from sparql { endpoint: <https://query.wikidata.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
"#;

    /// A constant in a remote atom becomes part of the query,
    /// and a rule that only copies the import is folded into the import.
    #[test]
    fn a_constant_atom_specialises_the_query_and_folds_into_its_head() {
        let text = rewrite(&format!(
            "{TRIPLES}event(?e) :- t(?e, wdt:P31, wd:Q1) .\n@output event .\n"
        ));
        assert!(
            text.contains("@import event(?e) from sparql { endpoint: <https://query.wikidata.org/sparql>, query: \"SELECT ?e WHERE { ?e <http://www.wikidata.org/prop/direct/P31> <http://www.wikidata.org/entity/Q1> . }\" } ."),
            "{text}"
        );
        assert!(
            !text.contains("@import t "),
            "the plain import is gone: {text}"
        );
        assert!(!text.contains(":- "), "the copying rule folded: {text}");
    }

    /// The predicates that a rule's rewrite makes have the same names
    /// whatever other rules the program has, even rules that the transformation rewrites alike.
    #[test]
    fn a_rule_names_its_predicates_the_same_in_every_program() {
        let later = "later(?e, ?n) :- sportsEvent(?e), t(?e, wdt:P3, ?n) .\n";
        let alone = rewrite_once(&format!(
            "{TRIPLES}sportsEvent(a) .\n{later}@output later .\n"
        ));
        let among = rewrite_once(&format!(
            "{TRIPLES}sportsEvent(a) .\n\
             next(?e, ?n) :- sportsEvent(?e), t(?e, wdt:P1, ?n) .\n\
             {later}@output next, later .\n"
        ));

        assert!(
            alone.contains("later(?e, ?n) :- sportsEvent(?e), t_query_"),
            "{alone}"
        );
        for line in alone.lines().filter(|line| !line.starts_with("@output")) {
            assert!(among.contains(line), "{line}\nis missing from\n{among}");
        }
    }

    /// Remote atoms that share a variable merge into one query, which the local atom binds.
    #[test]
    fn chained_atoms_merge_and_bind_on_the_local_atom() {
        let text = rewrite(&format!(
            "{TRIPLES}sportsEvent(a) .\nnext(?e, ?n) :- sportsEvent(?e), t(?e, wdt:P1, ?stmt), t(?stmt, wdt:P2, ?n) .\n@output next .\n"
        ));
        assert!(
            text.contains("t_bindings1(?e) :- sportsEvent(?e) ."),
            "{text}"
        );
        assert!(
            text.contains("@import t_query1(?e, ?n) from sparql { endpoint: <https://query.wikidata.org/sparql>, query: \"SELECT ?e ?n WHERE { ?e <http://www.wikidata.org/prop/direct/P1> ?stmt . ?stmt <http://www.wikidata.org/prop/direct/P2> ?n . }\" } where t_bindings1(?e) ."),
            "{text}"
        );
        assert!(
            text.contains("next(?e, ?n) :- sportsEvent(?e), t_query1(?e, ?n) ."),
            "{text}"
        );
    }

    /// The binding rule computes an expression argument of a remote atom.
    #[test]
    fn a_computed_argument_binds_the_import() {
        let text = rewrite(&format!(
            "{TRIPLES}org(\"Shell\") .\nbusiness(?id) :- org(?org), t(?id, wdt:P1, STRLANG(?org, \"en\")) .\n@output business .\n"
        ));
        assert!(
            text.contains(
                "t_bindings1(?computed1) :- org(?org), ?computed1 = STRLANG(?org, \"en\") ."
            ),
            "{text}"
        );
        assert!(text.contains("where t_bindings1(?computed1) ."), "{text}");

        // The rule compares the fetched column with the argument as written.
        assert!(
            text.contains("business(?id) :- org(?org), t_query1(?id, STRLANG(?org, \"en\")) ."),
            "{text}"
        );
    }

    /// An assignment of a variable that a remote atom reads becomes part of the binding rule.
    #[test]
    fn an_assignment_binds_the_import() {
        let text = rewrite(&format!(
            "{TRIPLES}org(\"Shell\") .\nbusiness(?id) :- org(?org), ?label = STRLANG(?org, \"en\"), t(?id, wdt:P1, ?label) .\n@output business .\n"
        ));
        assert!(
            text.contains("t_bindings1(?label) :- org(?org), ?label = STRLANG(?org, \"en\") ."),
            "{text}"
        );
        assert!(text.contains("where t_bindings1(?label) ."), "{text}");
    }

    /// A query that calls a service keeps its variable names when it is bound or specialised.
    #[test]
    fn a_query_calling_a_service_keeps_its_variable_names() {
        // Wikidata's label service binds `?qidLabel` because the query names `?qid`.
        let labels = "@import wdLabel from sparql { endpoint: <https://query.wikidata.org/sparql>, query: \"SELECT ?qid ?qidLabel WHERE { SERVICE <http://wikiba.se/ontology#label> { <http://www.bigdata.com/rdf#serviceParam> <http://wikiba.se/ontology#language> 'en' } }\" } .\n";
        let text = rewrite(&format!(
            "{labels}item(<urn:a>) .\nnamed(?item, ?name) :- item(?item), wdLabel(?item, ?name) .\none(?name) :- wdLabel(<urn:b>, ?name) .\n@output named .\n@output one .\n"
        ));
        assert!(
            text.contains("@import wdLabel_query1(?item, ?name) from sparql"),
            "{text}"
        );
        assert!(text.contains("SELECT ?qid ?qidLabel WHERE"), "{text}");
        assert!(
            text.contains("named(?item, ?name) :- item(?item), wdLabel_query1(?item, ?name) ."),
            "{text}"
        );

        // A constant binds the variable the service reads, though no pattern mentions it.
        assert!(text.contains("VALUES ( ?qid )"), "{text}");
        assert!(text.contains("SELECT ?qidLabel WHERE"), "{text}");
    }

    /// A negated remote atom whose variables the rest of the query binds becomes a
    /// `FILTER NOT EXISTS`.
    #[test]
    fn a_negated_remote_atom_becomes_a_filter_not_exists() {
        let text = rewrite(&format!(
            "{TRIPLES}inverse(?p, ?i) :- t(?p, wdt:P1, ?i) .\nviolation(?s, ?o) :- inverse(?p, ?i), t(?s, ?p, ?o), ~t(?o, ?i, ?s) .\n@output violation .\n"
        ));
        assert!(text.contains("FILTER(NOT EXISTS { ?o ?i ?s . })"), "{text}");
        assert!(
            text.contains("where t_bindings1(?p, ?i)"),
            "the negation's variables come from the binding: {text}"
        );
    }

    /// A negated atom that reads the variables of two groups of remote atoms
    /// joins the groups into one query.
    #[test]
    fn a_negation_bridging_two_components_joins_them_into_one_query() {
        // The negated atom refers to ?i, which only an atom sharing no
        // variable with the other four binds.
        let text = rewrite(&format!(
            "{TRIPLES}inverse(?p, ?i) :- t(?p, wdt:P1, ?i) .\n\
             violation(?stmt, ?prop, ?inverse) :- inverse(?prop, ?inverse), \
             t(?prop, wdt:claim, ?p), t(?prop, wdt:statementProperty, ?ps), \
             t(?inverse, wdt:directClaim, ?i), t(?subject, ?p, ?stmt), \
             t(?stmt, ?ps, ?object), ~t(?object, ?i, ?subject) .\n@output violation .\n"
        ));
        assert!(
            text.contains("FILTER(NOT EXISTS { ?object ?i ?subject . })"),
            "{text}"
        );

        // One import for the whole body, bound by the local atom.
        assert!(
            text.contains("@import t_query1(?prop, ?stmt, ?inverse) from sparql"),
            "{text}"
        );
        assert!(
            text.contains("where t_bindings1(?prop, ?inverse) ."),
            "{text}"
        );
        assert!(
            text.contains("violation(?stmt, ?prop, ?inverse) :- inverse(?prop, ?inverse), t_query1(?prop, ?stmt, ?inverse) ."),
            "{text}"
        );
    }

    /// A recursive rule binds its import by the predicate that it derives.
    #[test]
    fn a_recursive_binding_reaches_the_import() {
        let text = rewrite(&format!(
            "{TRIPLES}anc(wd:Q7) .\nanc(?p) :- anc(?c), t(?c, wdt:P22, ?p) .\n@output anc .\n"
        ));
        assert!(text.contains("t_bindings1(?c) :- anc(?c) ."), "{text}");
        assert!(text.contains("where t_bindings1(?c) ."), "{text}");
        assert!(
            text.contains("anc(?p) :- anc(?c), t_query1(?c, ?p) ."),
            "{text}"
        );
    }

    /// An atom of distinct variables, and an atom over an opaque query, stay as written.
    #[test]
    fn plain_atoms_and_opaque_queries_stay_as_written() {
        let text = rewrite(&format!("{TRIPLES}copy(?s, ?p, ?o) :- t(?s, ?p, ?o) .\n"));
        assert!(
            text.contains("copy(?s, ?p, ?o) :- t(?s, ?p, ?o) ."),
            "{text}"
        );
        assert!(text.contains("@import t from sparql"), "{text}");

        let source = "@import t from sparql { endpoint: <https://e/sparql>, query: \"SELECT ?s ?p ?o WHERE { ?s ?p ?o } LIMIT 5\" } .\nq(?s) :- t(?s, <urn:p>, <urn:o>) .\n";
        let text = rewrite(source);
        assert!(
            text.contains("q(?s) :- t(?s, <urn:p>, <urn:o>) ."),
            "{text}"
        );
    }

    /// An import stays as written if a fact, a rule or an `@input` also gives its predicate
    /// facts, since the rewritten rules would read only what the endpoint returns.
    #[test]
    fn an_import_whose_predicate_has_other_facts_stays_as_written() {
        for other in [
            "t(wd:Q2, wdt:P31, wd:Q1) .",
            "t(?s, wdt:P31, ?o) :- link(?s, ?o) .",
            "@input t .",
        ] {
            let text = rewrite(&format!(
                "{TRIPLES}{other}\nevent(?e) :- t(?e, wdt:P31, wd:Q1) .\n@output event .\n"
            ));
            assert!(text.contains("@import t from sparql"), "{other}: {text}");
            assert!(!text.contains("_query"), "{other}: {text}");
        }
    }

    /// The imports of a program without `@output` are rewritten too.
    #[test]
    fn a_program_declaring_no_outputs_rewrites_its_imports() {
        // Its outputs are the derived predicates, so the triples are a
        // candidate as in a program declaring `@output anc`.
        let text = rewrite(&format!(
            "{TRIPLES}anc(wd:Q7) .\nanc(?p) :- anc(?c), t(?c, wdt:P22, ?p) .\n"
        ));
        assert!(!text.contains("@import t from sparql"), "{text}");
        assert!(text.contains("where t_bindings1(?c) ."), "{text}");
    }

    /// An atom with anonymous columns reads the import as written,
    /// so that its rule and a rule that copies the import share one fetch.
    #[test]
    fn an_atom_leaving_columns_anonymous_reads_the_import_as_written() {
        let text = rewrite(&format!(
            "{TRIPLES}subject(?s) :- t(?s, _, _) .\ncopy(?s, ?p, ?o) :- t(?s, ?p, ?o) .\n@output subject, copy .\n"
        ));
        assert!(text.contains("@import t from sparql"), "{text}");
        assert!(text.contains("subject(?s) :- t(?s, _, _) ."), "{text}");
        assert!(!text.contains("_query"), "one fetch for both: {text}");
    }

    /// A query that may leave a projected variable unbound is not rewritten.
    #[test]
    fn a_query_that_may_leave_a_variable_unbound_stays_one_import() {
        // Rewritten, each reader would see its own null for the same unbound ?c,
        // and a fetch bound on ?c would lose the solutions without one.
        let source = "@import solutions from sparql { endpoint: <https://e/sparql>, query: \"SELECT ?h ?c WHERE { ?h <urn:p> ?x OPTIONAL { ?h <urn:q> ?c } }\" } .\n\
             shown(<urn:c>) .\n\
             seen(?c) :- solutions(_, ?c) .\n\
             joined(?h) :- shown(?c), solutions(?h, ?c) .\n\
             fixed(?c) :- solutions(<urn:h>, ?c) .\n\
             @output seen, joined, fixed .\n";
        let text = rewrite(source);
        assert!(text.contains("@import solutions from sparql"), "{text}");
        assert!(
            text.contains("joined(?h) :- shown(?c), solutions(?h, ?c) ."),
            "{text}"
        );
        assert!(
            text.contains("fixed(?c) :- solutions(<urn:h>, ?c) ."),
            "{text}"
        );
        assert!(!text.contains("_bindings"), "{text}");
    }

    /// A query whose filter requires its optional variable to be bound is rewritten.
    #[test]
    fn a_query_requiring_its_optional_variable_is_rewritten() {
        let source = "@import solutions from sparql { endpoint: <https://e/sparql>, query: \"SELECT ?h ?c WHERE { ?h <urn:p> ?x OPTIONAL { ?h <urn:q> ?c } FILTER(BOUND(?c)) }\" } .\n\
             shown(<urn:c>) .\n\
             joined(?h) :- shown(?c), solutions(?h, ?c) .\n\
             @output joined .\n";
        let text = rewrite(source);
        assert!(text.contains("where solutions_bindings1(?c) ."), "{text}");
    }

    /// An aggregating query is never bound.
    #[test]
    fn an_aggregating_query_is_never_bound() {
        // Bound, the endpoint would count every class again for each batch of bindings.
        let source = "@import sizes from sparql { endpoint: <https://e/sparql>, query: \"SELECT ?c (COUNT(?s) AS ?n) WHERE { ?s a ?c } GROUP BY ?c\" } .\n\
             class(<urn:c>) .\n\
             size(?c, ?n) :- class(?c), sizes(?c, ?n) .\n\
             @output size .\n";
        let text = rewrite(source);
        assert!(text.contains("@import sizes from sparql"), "{text}");
        assert!(
            text.contains("size(?c, ?n) :- class(?c), sizes(?c, ?n) ."),
            "{text}"
        );
        assert!(!text.contains("_bindings"), "{text}");
    }

    /// Two groups of local atoms that share no variable bind the import separately.
    #[test]
    fn two_local_groups_bind_separately() {
        let text = rewrite(&format!(
            "{TRIPLES}p(a) . q(b) .\nh(?x, ?y) :- p(?x), q(?y), t(?x, wdt:P1, ?y) .\n@output h .\n"
        ));
        assert!(text.contains("t_bindings1(?x) :- p(?x) ."), "{text}");
        assert!(text.contains("t_bindings2(?y) :- q(?y) ."), "{text}");
        assert!(
            text.contains("where t_bindings1(?x), t_bindings2(?y) ."),
            "{text}"
        );
    }
}
