//! Projection pushdown: the stage that makes an import leave out the columns that nothing reads.
//!
//! An atom reads a column of its predicate unless it has an anonymous variable there,
//! or a universal variable that occurs nowhere else in its rule:
//! not outside the atom, and only once within it.
//! A rule with `#count()` reads every column, since it counts the matches of its body.
//! The atoms that read a predicate are those of rule bodies, positive and negated,
//! and the binding atoms of the `where` clauses of imports,
//! which read their predicates as the body of a rule whose head is the import's columns.
//! An import also reads the columns that its own `where` clause names:
//! its binding atoms bind them as the keys that its fetch sends, and its conditions test them.
//! A named argument is placed at its column by the predicate's declaration.
//!
//! The stage applies to an imported predicate that nothing else gives facts,
//! that is not protected, and that the written program does not derive:
//! such a predicate is stored whole even if an earlier stage replaced its rules by an import.
//! It leaves a predicate alone if the columns of one of its imports cannot be read off the
//! directive: if its `format` option is not a list of format names,
//! or if it names another number of columns than its format gives.
//! It also leaves alone a predicate whose atoms read none of its columns, and only ask whether
//! a row exists, since leaving out every column would need each import format to deliver rows
//! without columns.
//! After [retain_import_columns](crate::engine::Engine::retain_import_columns),
//! it applies to no predicate.
//!
//! Each import of a predicate that the stage narrows is replaced by an import of a fresh
//! predicate, which [only checks](ImportDirective::checked_only) the columns that nothing reads:
//! it reads them as the written import does, so that a row that is malformed in one of them is
//! dropped, but stores only the other columns.
//! Each atom of the predicate reads the fresh predicate, at the columns that it stores,
//! and the fresh predicate has the predicate's declaration for these columns.
//! Rows that differ only in the columns left out become one stored row,
//! which no atom can tell apart.
//!
//! A proof over the narrowed program becomes one over the program that the stage read:
//! each statement that the stage rewrote becomes the statement that it replaced, with the same
//! assignment, and each premise of a fresh predicate becomes a fact of the predicate that it
//! stands for, with the atom's term at each column left out, holding as the premise held.
//! The stage does not keep a narrowed predicate whole.

use std::collections::{HashMap, HashSet};

use crate::{
    analysis::{
        kept_source_columns,
        terms::{counts_matches, variables_used_outside},
    },
    engine::transform::{
        stem,
        uses::{Givers, ProgramUses},
    },
    model::{
        Atom, ColumnDeclaration, DeclareDirective, Directive, Identifier, ImportDirective, Literal,
        Rule, Statement, Term, TermKind, Variable, VariableKind, Walk,
    },
    pipeline::{
        Commit, Justification, ProofCell, ProofDag, ProofNode, ProofNodeId, RecoveredNodes,
        RecoveryContext, StatementId, Transformation, applied_rule,
    },
};

/// The projection pushdown stage (see the module documentation).
#[derive(Debug, Default)]
pub(crate) struct ProjectionPushdown;

impl ProjectionPushdown {
    /// The stage's name.
    pub(crate) const NAME: &'static str = "columns";
}

/// What one application of the stage notes:
/// the predicates whose imports leave out columns, and the statements that it rewrote.
#[derive(Debug, Default)]
pub(crate) struct LeftOutColumns {
    /// The narrowed predicates, by resolved name.
    narrowed: HashMap<String, Narrowing>,
    /// The statements that the stage wrote, each mapped to the statement that it replaced.
    replaced: HashMap<StatementId, StatementId>,
}

/// How the stage narrowed one predicate.
#[derive(Debug)]
struct Narrowing {
    /// The fresh predicate that the predicate's imports store their columns in.
    fresh: Identifier,
    /// Per argument of the predicate, whether its imports leave it out.
    left_out: Vec<bool>,
}

impl LeftOutColumns {
    /// Returns the fresh predicate that the imports of a predicate, given by its resolved name,
    /// load into, or `None` if the stage did not narrow it.
    #[cfg(test)]
    pub(crate) fn fresh(&self, predicate: &str) -> Option<&Identifier> {
        Some(&self.narrowed.get(predicate)?.fresh)
    }

    /// Returns the arguments that the imports of a predicate, given by its resolved name,
    /// leave out, as positions counted from 0, or none if the stage did not narrow it.
    pub(crate) fn left_out(&self, predicate: &str) -> Vec<usize> {
        self.narrowed
            .get(predicate)
            .map_or_else(Vec::new, |narrowing| {
                narrowing
                    .left_out
                    .iter()
                    .enumerate()
                    .filter(|(_, left_out)| **left_out)
                    .map(|(position, _)| position)
                    .collect()
            })
    }
}

impl Transformation for ProjectionPushdown {
    type TransformationRecord = LeftOutColumns;

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn apply(&self, commit: &mut Commit<'_>) -> LeftOutColumns {
        let mut record = LeftOutColumns::default();
        if commit.retains_import_columns() {
            return record;
        }

        let uses = ProgramUses::of(commit);
        let declarations = declarations(commit);
        let mut imported: Vec<(&String, &Givers)> = uses.imported().collect();
        imported.sort_by_key(|(name, _)| *name);
        for (name, givers) in imported {
            if givers.besides_imports()
                || uses.needs_every_fact(name)
                || commit.is_intensional(name)
            {
                continue;
            }
            let Some(read) = read_arguments(commit, &uses, name, givers, &declarations) else {
                continue;
            };
            if !read.contains(&true) || !read.contains(&false) {
                continue;
            }

            let Statement::Directive(Directive::Import(import)) =
                commit.statement(givers.imports()[0])
            else {
                unreachable!("an import gives the predicate facts")
            };
            let stem = format!("{}_columns", stem(&import.predicate));
            let left_out: Vec<bool> = read.iter().map(|&read| !read).collect();
            let meaning = format!("{name} leaving out {left_out:?}");
            let fresh = commit.fresh(&stem, &meaning);
            record
                .narrowed
                .insert(name.clone(), Narrowing { fresh, left_out });
        }

        if record.narrowed.is_empty() {
            return record;
        }

        let rewrite = Rewrite {
            narrowed: &record.narrowed,
            declarations: &declarations,
        };
        for id in commit.ids() {
            let statement = commit.statement(id).clone();
            let replacement = match &statement {
                Statement::Rule(rule) => rewrite.rule(commit, rule).map(Statement::Rule),
                Statement::Directive(Directive::Import(import)) => rewrite
                    .import(commit, import)
                    .map(|import| Statement::Directive(Directive::Import(import))),
                Statement::Directive(Directive::Declare(declare)) => {
                    if let Some(declare) = rewrite.declaration(commit, declare) {
                        commit.add(Statement::Directive(Directive::Declare(declare)), id);
                    }
                    None
                }
                _ => None,
            };
            if let Some(replacement) = replacement {
                let replacing = commit.replace(id, replacement);
                record.replaced.insert(replacing, id);
            }
        }

        record
    }

    /// Each statement that the stage rewrote becomes the statement that it replaced,
    /// with each premise of a fresh predicate widened to the predicate that it stands for
    /// (see the module documentation).
    fn recover_proof(
        &self,
        record: &LeftOutColumns,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        let mut widened = Widened::default();
        context.recover_node_by_node(proof, |id, recovered| {
            let node = recovered.original().node(id);
            let Justification::Derived(instance) = &node.justification else {
                return None;
            };
            let &written = record.replaced.get(&instance.statement)?;

            // The stage replaced atoms and kept the literals in order,
            // so the premises are those of the written rule's positive literals, in order.
            let rule = applied_rule(context.statement(written));
            let positives = rule.body.iter().filter_map(|literal| match literal {
                Literal::Positive(atom) => Some(atom),
                _ => None,
            });
            let mut instance = instance.clone();
            instance.statement = written;
            for (premise, atom) in instance.premises.iter_mut().zip(positives) {
                let image = recovered.image(*premise);
                let narrowed = context
                    .resolve(&atom.predicate)
                    .and_then(|name| Some((record.narrowed.get(&name)?, name)));
                *premise = match narrowed {
                    Some((narrowing, name)) => {
                        widened.premise(image, atom, name, narrowing, recovered, context)
                    }
                    None => image,
                };
            }

            let mut node = node.clone();
            node.justification = Justification::Derived(instance);
            Some(node)
        })
    }

    /// The stage keeps every predicate whole except those whose imports leave out columns.
    fn keeps_whole(&self, record: &LeftOutColumns, predicate: &str) -> bool {
        !record.narrowed.contains_key(predicate)
    }
}

/// The premises of fresh predicates that a recovery widened, so that each is widened once
/// for each atom's terms.
#[derive(Default)]
struct Widened {
    /// The widened node, by the premise's node in the recovered proof and the atom's terms at
    /// the columns left out.
    nodes: HashMap<(ProofNodeId, Vec<Term>), ProofNodeId>,
}

impl Widened {
    /// Returns the node of the fact that a premise of a fresh predicate stands for at `atom`,
    /// a positive atom of the written predicate `predicate`.
    ///
    /// `image` is the premise's node in the recovered proof.
    /// The fact has the premise's cells at the columns that the fresh predicate stores,
    /// the atom's terms at the others, and holds as the premise holds.
    fn premise(
        &mut self,
        image: ProofNodeId,
        atom: &Atom,
        predicate: String,
        narrowing: &Narrowing,
        recovered: &mut RecoveredNodes<'_>,
        context: &RecoveryContext<'_>,
    ) -> ProofNodeId {
        let terms = context.positional(atom);
        let left_out: Vec<Term> = terms
            .into_iter()
            .zip(&narrowing.left_out)
            .filter(|(_, left_out)| **left_out)
            .map(|(term, _)| term)
            .collect();
        let key = (image, left_out);
        if let Some(&node) = self.nodes.get(&key) {
            return node;
        }

        let premise = recovered.recovered(image);
        let mut stored = premise.cells.iter().cloned();
        let mut written = key.1.iter().cloned();
        let cells = narrowing
            .left_out
            .iter()
            .map(|&left_out| {
                if left_out {
                    ProofCell::written(written.next().expect("a term per column left out"))
                } else {
                    stored
                        .next()
                        .expect("a premise of a fresh predicate has a cell per stored column")
                }
            })
            .collect();
        let node = ProofNode {
            predicate,
            cells,
            justification: premise.justification.clone(),
        };
        let node = recovered.add(node);
        self.nodes.insert(key, node);
        node
    }
}

/// The declarations of a commit's input, by the resolved name of their predicate.
fn declarations(commit: &Commit<'_>) -> HashMap<String, DeclareDirective> {
    commit
        .ids()
        .into_iter()
        .filter_map(|id| match commit.statement(id) {
            Statement::Directive(Directive::Declare(declare)) => {
                let name = commit.resolve(&declare.predicate).ok()?;
                Some((name, declare.clone()))
            }
            _ => None,
        })
        .collect()
}

/// Returns the terms of an atom in the order of its predicate's columns,
/// or `None` if it names an argument that the declaration does not declare.
///
/// A named argument is placed at its declared column,
/// and a column that the atom leaves out becomes an anonymous variable.
fn placed(atom: &Atom, declaration: Option<&DeclareDirective>) -> Option<Vec<Term>> {
    let Some(labels) = &atom.labels else {
        return Some(atom.terms.clone());
    };
    let columns = &declaration?.columns;

    let mut placed = vec![Term::variable(Variable::anonymous()); columns.len()];
    for (label, term) in labels.iter().zip(&atom.terms) {
        let position = columns
            .iter()
            .position(|column| column.name.as_deref() == Some(label.as_str()))?;
        placed[position] = term.clone();
    }

    Some(placed)
}

/// Returns, per argument of an imported predicate, whether an atom or one of its imports
/// reads it, or `None` if the stage leaves the predicate alone.
///
/// It is left alone if nothing reads it, if its atoms or its declaration disagree on its
/// number of arguments, if an atom names an argument that its declaration does not declare,
/// or if the columns of one of its imports cannot be read off the directive.
fn read_arguments(
    commit: &Commit<'_>,
    uses: &ProgramUses,
    predicate: &str,
    givers: &Givers,
    declarations: &HashMap<String, DeclareDirective>,
) -> Option<Vec<bool>> {
    let declaration = declarations.get(predicate);
    let mut read: Option<Vec<bool>> = None;
    for reader in uses.readers(predicate) {
        let rule = applied_rule(commit.statement(reader.statement));
        let atom = rule.body[reader.position].atom()?;
        let reads = AtomReads::of(&rule, reader.position, atom);
        let terms = placed(atom, declaration)?;
        add_read(
            &mut read,
            terms.iter().map(|term| !reads.unread(term)).collect(),
        )?;
    }

    let arity = read.as_ref()?.len();
    for &id in givers.imports() {
        let Statement::Directive(Directive::Import(import)) = commit.statement(id) else {
            return None;
        };
        add_read(&mut read, read_by_import(import, arity)?)?;
    }
    if declaration.is_some_and(|declaration| declaration.columns.len() != arity) {
        return None;
    }

    read
}

/// Adds to `read`, per argument, whether one more atom or import reads it,
/// or returns `None` if they disagree on the number of arguments.
fn add_read(read: &mut Option<Vec<bool>>, flags: Vec<bool>) -> Option<()> {
    match read {
        None => *read = Some(flags),
        Some(read) if read.len() == flags.len() => {
            for (read, flag) in read.iter_mut().zip(flags) {
                *read |= flag;
            }
        }
        Some(_) => return None,
    }

    Some(())
}

/// Returns, per argument of an import's predicate, whether the import's `where` clause names
/// its column, or `None` if the import's columns cannot be read off the directive.
///
/// `arity` is the predicate's number of arguments,
/// which the import keeps of its source's columns.
fn read_by_import(import: &ImportDirective, arity: usize) -> Option<Vec<bool>> {
    let kept = kept_source_columns(import, arity)?;
    if kept.iter().filter(|&&kept| kept).count() != arity {
        return None;
    }

    let named: HashSet<&str> = import
        .bindings
        .iter()
        .flat_map(Walk::variables)
        .chain(import.conditions.iter().flat_map(Walk::variables))
        .filter(|variable| variable.kind == VariableKind::Universal)
        .map(|variable| variable.name.as_str())
        .collect();
    if named.is_empty() {
        return Some(vec![false; arity]);
    }
    if import.variables.len() != kept.len() {
        return None;
    }

    Some(
        import
            .variables
            .iter()
            .zip(&kept)
            .filter(|(_, kept)| **kept)
            .map(|(variable, _)| named.contains(variable.as_str()))
            .collect(),
    )
}

/// What a rule reads of one of its body atoms.
struct AtomReads<'a> {
    /// The universal variables that the rule uses outside the atom.
    outside: HashSet<String>,
    /// How often each universal variable occurs within the atom, inside its terms too.
    within: HashMap<&'a str, usize>,
    /// Whether the rule has `#count()`, which reads every column.
    counted: bool,
}

impl<'a> AtomReads<'a> {
    /// Returns what `rule` reads of `atom`, its body atom at `position`.
    fn of(rule: &Rule, position: usize, atom: &'a Atom) -> Self {
        let mut within = HashMap::new();
        for variable in atom.variables() {
            if variable.kind == VariableKind::Universal {
                *within.entry(variable.name.as_str()).or_default() += 1;
            }
        }

        Self {
            outside: variables_used_outside(rule, &[position]),
            within,
            counted: counts_matches(rule),
        }
    }

    /// Returns whether the term at a column of the atom reads nothing.
    ///
    /// In a rule without `#count()`, this is the case for an anonymous variable,
    /// and for a universal variable that occurs nowhere else in the rule:
    /// not outside the atom, and only once within it.
    fn unread(&self, term: &Term) -> bool {
        !self.counted
            && match &term.kind {
                TermKind::Variable(variable) => match variable.kind {
                    VariableKind::Anonymous => true,
                    VariableKind::Universal => {
                        !self.outside.contains(&variable.name)
                            && self.within.get(variable.name.as_str()) == Some(&1)
                    }
                    _ => false,
                },
                _ => false,
            }
    }
}

/// How the stage rewrites the statements of its input.
struct Rewrite<'a> {
    /// The narrowed predicates, by resolved name.
    narrowed: &'a HashMap<String, Narrowing>,
    /// The declarations, by the resolved name of their predicate.
    declarations: &'a HashMap<String, DeclareDirective>,
}

impl Rewrite<'_> {
    /// Returns the narrowing of an atom's predicate, if the stage narrowed it,
    /// with the predicate's resolved name.
    fn narrowing<'n>(
        &'n self,
        commit: &Commit<'_>,
        predicate: &Identifier,
    ) -> Option<(&'n Narrowing, String)> {
        let name = commit.resolve(predicate).ok()?;
        Some((self.narrowed.get(&name)?, name))
    }

    /// Returns an atom that reads the fresh predicate of its narrowed predicate,
    /// or `None` if the stage did not narrow its predicate.
    fn atom(&self, commit: &Commit<'_>, atom: &Atom) -> Option<Atom> {
        let (narrowing, name) = self.narrowing(commit, &atom.predicate)?;
        let terms = placed(atom, self.declarations.get(&name))
            .expect("the atoms of a narrowed predicate are placed");

        Some(Atom {
            predicate: narrowing.fresh.clone(),
            terms: terms
                .into_iter()
                .zip(&narrowing.left_out)
                .filter(|(_, left_out)| !**left_out)
                .map(|(term, _)| term)
                .collect(),
            labels: None,
            span: atom.span,
        })
    }

    /// Returns a list of atoms with the atoms of narrowed predicates rewritten,
    /// or `None` if it has none.
    fn atoms(&self, commit: &Commit<'_>, atoms: &[Atom]) -> Option<Vec<Atom>> {
        let rewritten: Vec<Option<Atom>> =
            atoms.iter().map(|atom| self.atom(commit, atom)).collect();
        if rewritten.iter().all(Option::is_none) {
            return None;
        }

        Some(
            rewritten
                .into_iter()
                .zip(atoms)
                .map(|(rewritten, atom)| rewritten.unwrap_or_else(|| atom.clone()))
                .collect(),
        )
    }

    /// Returns a rule whose body atoms of narrowed predicates read their fresh predicates,
    /// or `None` if it has none.
    fn rule(&self, commit: &Commit<'_>, rule: &Rule) -> Option<Rule> {
        let mut changed = false;
        let body = rule
            .body
            .iter()
            .map(|literal| {
                let rewritten = match literal {
                    Literal::Positive(atom) => self.atom(commit, atom).map(Literal::Positive),
                    Literal::Negative(atom) => self.atom(commit, atom).map(Literal::Negative),
                    Literal::Operation(_) => None,
                };
                changed |= rewritten.is_some();
                rewritten.unwrap_or_else(|| literal.clone())
            })
            .collect();

        changed.then(|| Rule {
            body,
            ..rule.clone()
        })
    }

    /// Returns an import that stores only the columns that are read of its predicate,
    /// into the fresh predicate, and whose binding atoms read the fresh predicates of narrowed
    /// predicates, or `None` if the stage narrowed neither its predicate nor its bindings.
    fn import(&self, commit: &Commit<'_>, import: &ImportDirective) -> Option<ImportDirective> {
        let narrowing = self.narrowing(commit, &import.predicate);
        let bindings = self.atoms(commit, &import.bindings);
        if narrowing.is_none() && bindings.is_none() {
            return None;
        }

        let mut rewritten = import.clone();
        if let Some((narrowing, _)) = narrowing {
            rewritten.predicate = narrowing.fresh.clone();
            rewritten.checked_only = narrowing.left_out.clone();
        }
        if let Some(bindings) = bindings {
            rewritten.bindings = bindings;
        }

        Some(rewritten)
    }

    /// Returns the declaration of the fresh predicate of a narrowed predicate's declaration,
    /// with the types of the columns that its imports store,
    /// or `None` if the stage did not narrow the declared predicate.
    fn declaration(
        &self,
        commit: &Commit<'_>,
        declare: &DeclareDirective,
    ) -> Option<DeclareDirective> {
        let (narrowing, _) = self.narrowing(commit, &declare.predicate)?;
        let columns = declare
            .columns
            .iter()
            .zip(&narrowing.left_out)
            .filter(|(_, left_out)| !**left_out)
            .map(|(column, _)| ColumnDeclaration {
                name: None,
                datatype: column.datatype.clone(),
            })
            .collect();

        Some(DeclareDirective {
            predicate: narrowing.fresh.clone(),
            columns,
            span: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        model::Program,
        pipeline::{Pipeline, RevisionId, Stages},
    };

    /// Runs the stage over a program, after `prepare` has set up the pipeline's loaded revision
    /// and the stages that run before it,
    /// and returns the statements that they wrote, one per line, in program order.
    ///
    /// The eight digits of each fresh name are written as `#`.
    fn written_with(
        source: &str,
        prepare: impl FnOnce(&mut Pipeline, RevisionId, &mut Stages),
    ) -> String {
        let (program, problems) = Program::parse(source);
        assert!(problems.is_empty(), "{source}: {problems:?}");
        let mut pipeline = Pipeline::new();
        let mut stages = Stages::new();
        let base = pipeline.load(program.clone());
        prepare(&mut pipeline, base, &mut stages);
        stages.push(ProjectionPushdown);
        let revision = pipeline.apply(&stages, base);

        let read: Vec<String> = program.statements.iter().map(ToString::to_string).collect();
        pipeline
            .program(revision)
            .statements
            .iter()
            .map(ToString::to_string)
            .filter(|statement| !read.contains(statement))
            .map(|statement| without_digits(&statement))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Runs the stage over a program, and returns the statements that it wrote
    /// (see [written_with]).
    fn written(source: &str) -> String {
        written_with(source, |_, _, _| {})
    }

    /// A stage that adds the fact `p(1, 2) .` in front of the program.
    struct AddFact;

    impl Transformation for AddFact {
        type TransformationRecord = ();

        fn name(&self) -> &'static str {
            "add_fact"
        }

        fn apply(&self, commit: &mut Commit<'_>) {
            let (program, _) = Program::parse("p(1, 2) .");
            let first = commit.ids()[0];
            commit.add(program.statements[0].clone(), first);
        }

        fn recover_proof(&self, _: &(), _: &ProofDag, _: &RecoveryContext<'_>) -> ProofDag {
            unreachable!("the stage's tests trace nothing")
        }
    }

    /// Returns a text with the eight digits after each `_columns_` written as `#`.
    fn without_digits(text: &str) -> String {
        const MARK: &str = "_columns_";
        let mut result = String::new();
        let mut rest = text;
        while let Some(start) = rest.find(MARK) {
            let end = start + MARK.len();
            result.push_str(&rest[..end]);
            rest = &rest[end..];
            if rest.len() >= 8 && rest[..8].chars().all(|digit| digit.is_ascii_hexdigit()) {
                result.push('#');
                rest = &rest[8..];
            }
        }
        result.push_str(rest);
        result
    }

    /// A column that has `_` or a variable that occurs nowhere else in the rule is left out:
    /// the import only checks it, and the atom reads the fresh predicate without it.
    /// A variable that occurs twice in the atom, or elsewhere in the rule, reads its column.
    #[test]
    fn what_no_atom_reads_is_left_out() {
        let written = written(
            "@import p from csv { resource = \"p.csv\", format = (int, string, int, int, int) } .\n\
             q(?x) :- p(?x, _, ?once, ?z, ?z), ?x > 0 .\n\
             @output q .",
        );
        assert_eq!(
            written,
            "@import p_columns_# from csv { resource = \"p.csv\", \
             format = (int, string, int, int, int), skip_checked = (2, 3) } .\n\
             q(?x) :- p_columns_#(?x, ?z, ?z), ?x > 0 ."
        );
    }

    /// A column is read if any atom reads it: a positive atom, a negated one,
    /// or one whose variable a condition of its rule tests.
    /// Every atom reads the fresh predicate.
    #[test]
    fn a_column_that_any_atom_reads_is_kept() {
        let written = written(
            "@import p from csv { resource = \"p.csv\", format = (int, int, int, int) } .\n\
             a(1) .\n\
             q(?x) :- p(?x, _, _, _) .\n\
             r(?x) :- a(?x), ~p(?x, ?y, _, ?w) .\n\
             s(?x) :- p(?x, _, ?y, _), ?y > 2 .\n\
             @output q, r, s .",
        );
        assert_eq!(
            written,
            "@import p_columns_# from csv { resource = \"p.csv\", \
             format = (int, int, int, int), skip_checked = (2, 4) } .\n\
             q(?x) :- p_columns_#(?x, _) .\n\
             r(?x) :- a(?x), ~p_columns_#(?x, _) .\n\
             s(?x) :- p_columns_#(?x, ?y), ?y > 2 ."
        );
    }

    /// The `where` clause of an import reads the columns that it names,
    /// and its binding atoms read their predicates as a rule body does.
    #[test]
    fn a_where_clause_reads_columns() {
        let written = written(
            "@import seed from csv { resource = \"seed.csv\", format = (int, int) } .\n\
             @import t(?s, ?o) from sparql { endpoint = <https://e/sparql>, \
             query = \"SELECT ?s ?o WHERE { ?s ?p ?o }\" } where seed(?s, _) .\n\
             @import c(?a, ?b, ?k) from csv { resource = \"c.csv\" } where ?k > 1 .\n\
             q(?o) :- t(_, ?o) .\n\
             r(?a) :- c(?a, _, _) .\n\
             @output q, r .",
        );
        assert_eq!(
            written,
            "@import seed_columns_# from csv { resource = \"seed.csv\", format = (int, int), \
             skip_checked = (2) } .\n\
             @import t(?s, ?o) from sparql { endpoint = <https://e/sparql>, \
             query = \"SELECT ?s ?o WHERE { ?s ?p ?o }\" } where seed_columns_#(?s) .\n\
             @import c_columns_#(?a, ?b, ?k) from csv { resource = \"c.csv\", \
             skip_checked = (2) } where ?k > 1 .\n\
             r(?a) :- c_columns_#(?a, _) ."
        );
    }

    /// A named argument is placed at its declared column,
    /// and the fresh predicate is declared with the types of the columns that it stores.
    #[test]
    fn named_arguments_are_placed_by_the_declaration() {
        let written = written(
            "@declare p(name: string, age: int, city: string) .\n\
             @import p from csv { resource = \"p.csv\", format = (string, int, string) } .\n\
             q(?n) :- p(name: ?n, city: _) .\n\
             @output q .",
        );
        assert_eq!(
            written,
            "@declare p_columns_#(string) .\n\
             @import p_columns_# from csv { resource = \"p.csv\", \
             format = (string, int, string), skip_checked = (2, 3) } .\n\
             q(?n) :- p_columns_#(?n) ."
        );
    }

    /// The stage leaves a predicate whole if every fact of it is needed,
    /// if a fact gives it facts too, in the written program or from an earlier stage,
    /// if a rule counts the matches of its body,
    /// if its atoms read none of its columns or all of them,
    /// and after `retain_import_columns`.
    #[test]
    fn what_needs_every_column_is_left_whole() {
        let import = "@import p from csv { resource = \"p.csv\", format = (int, int) } .\n";
        for rest in [
            "q(?x) :- p(?x, _) .\n@output q, p .",
            "p(1, 2) .\nq(?x) :- p(?x, _) .\n@output q .",
            "n(#count()) :- p(?x, _), ?x > 0 .\n@output n .",
            "q(1) :- p(_, _) .\n@output q .",
            "q(?x, ?y) :- p(?x, ?y) .\n@output q .",
        ] {
            assert_eq!(written(&format!("{import}{rest}")), "", "{rest}");
        }

        let source = format!("{import}q(?x) :- p(?x, _) .\n@output q .");
        assert_eq!(
            written_with(&source, |pipeline, base, _| pipeline
                .retain_import_columns(base)),
            ""
        );
        assert_eq!(
            written_with(&source, |_, _, stages| stages.push(AddFact)),
            "p(1, 2) ."
        );
        assert_ne!(
            written(&source),
            "",
            "the stage narrows the import otherwise"
        );
    }
}
