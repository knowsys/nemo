//! What the SPARQL rewrite knows of the program: its name scope,
//! the candidate imports, and the declarations, writers and dependencies of its predicates.
//!
//! A *candidate* is a plain import over which the stage may rewrite rules.

use std::collections::{HashMap, HashSet};

use nemo_io::sparql::{DEFAULT_QUERY, QueryShape, SparqlQuery};

use crate::{
    analysis::NameScope,
    engine::transform::sparql_rewrite::is_sparql,
    model::{
        DeclareDirective, Directive, Identifier, ImportDirective, Literal, OnError, OptionValue,
        Rule, Statement, Term, TermKind,
    },
    pipeline::StatementId,
};

/// A plain import over which the stage may rewrite rules.
pub(super) struct CandidateImport {
    /// The directive's statement.
    pub(super) id: StatementId,
    /// The directive.
    pub(super) directive: ImportDirective,
    /// The import's validated query.
    pub(super) query: SparqlQuery,
    /// The local part of the predicate's name, from which fresh names are made.
    pub(super) stem: String,
}

impl CandidateImport {
    /// Returns the import's `endpoint` option.
    pub(super) fn endpoint(&self) -> Option<&Term> {
        self.directive
            .option("endpoint")
            .and_then(OptionValue::term)
    }

    /// Returns what a failed fetch of the import does.
    pub(super) fn on_error(&self) -> OnError {
        self.directive
            .option("on_error")
            .and_then(OnError::from_value)
            .unwrap_or_default()
    }

    /// Returns whether the query is never merged with another.
    ///
    /// This is the case if it names its own dataset, which applies to a whole query,
    /// or if it [keeps its variable names](SparqlQuery::keeps_names),
    /// which a second instance in the same query could not.
    pub(super) fn stands_alone(&self) -> bool {
        self.query.dataset().is_some() || self.query.keeps_names()
    }
}

/// What the stage knows of the program while rewriting it.
pub(super) struct RewriteContext {
    /// The name scope.
    pub(super) scope: NameScope,
    /// The candidate imports by resolved predicate name.
    pub(super) candidates: HashMap<String, CandidateImport>,
    /// How many rule heads write each predicate.
    pub(super) writers: HashMap<String, usize>,
    /// The declarations by resolved predicate name.
    ///
    /// A fresh import copies its declaration from those of the candidate imports that it
    /// replaces.
    pub(super) declarations: HashMap<String, DeclareDirective>,
    /// Per head predicate, the predicates that its rules read.
    ///
    /// This is the dependency graph in which a binding must not close a negative cycle.
    dependencies: HashMap<String, HashSet<String>>,
    /// The predicates that facts, imports or an `@input` give rows.
    ///
    /// A rule into such a predicate is not folded into its import,
    /// since the rows of the folded import could not be told from the other rows.
    pub(super) given: HashSet<String>,
}

impl RewriteContext {
    /// Surveys the program: its scope, candidates, and predicates.
    ///
    /// `protected` says whether a predicate is protected, which makes its imports no
    /// candidates.
    pub(super) fn new(
        statements: &[Statement],
        ids: &[StatementId],
        protected: &dyn Fn(&str) -> bool,
    ) -> Self {
        let mut builder = RewriteContextBuilder::new(NameScope::of(statements));
        for (&id, statement) in ids.iter().zip(statements) {
            builder.statement(id, statement);
        }

        builder.finish(protected)
    }

    /// Returns whether the atoms at the given body positions depend on one of the rule's head
    /// predicates, by reading it or something derived from it.
    pub(super) fn recurs_through(&self, positions: &[usize], rule: &Rule) -> bool {
        let heads: HashSet<String> = rule
            .head
            .iter()
            .filter_map(|atom| self.scope.resolve(&atom.predicate, atom.span).ok())
            .collect();
        let mut pending: Vec<String> = positions
            .iter()
            .filter_map(|&position| match &rule.body[position] {
                Literal::Positive(atom) | Literal::Negative(atom) => {
                    self.scope.resolve(&atom.predicate, atom.span).ok()
                }
                Literal::Operation(_) => None,
            })
            .collect();
        let mut visited: HashSet<String> = HashSet::new();
        while let Some(name) = pending.pop() {
            if heads.contains(&name) {
                return true;
            }
            if visited.insert(name.clone())
                && let Some(read) = self.dependencies.get(&name)
            {
                pending.extend(read.iter().cloned());
            }
        }

        false
    }
}

/// A rewrite context under construction: what each statement contributes,
/// before the candidates are chosen.
struct RewriteContextBuilder<'a> {
    /// The name scope.
    scope: NameScope,
    /// How many rule heads write each predicate.
    writers: HashMap<String, usize>,
    /// The predicates that cannot be candidates.
    ///
    /// These are the predicates of facts, rule heads and `@input`,
    /// and those that exports, outputs, or the fetch of a bound import read.
    sealed: HashSet<String>,
    /// The import directives of each predicate.
    imports: HashMap<String, Vec<(StatementId, &'a ImportDirective)>>,
    /// The declarations by resolved predicate name.
    declarations: HashMap<String, DeclareDirective>,
    /// Per head predicate, the predicates that its rules read.
    dependencies: HashMap<String, HashSet<String>>,
    /// The predicates of facts and `@input`.
    given: HashSet<String>,
}

impl<'a> RewriteContextBuilder<'a> {
    /// Creates an empty builder in a scope.
    fn new(scope: NameScope) -> Self {
        Self {
            scope,
            writers: HashMap::new(),
            sealed: HashSet::new(),
            imports: HashMap::new(),
            declarations: HashMap::new(),
            dependencies: HashMap::new(),
            given: HashSet::new(),
        }
    }

    /// Records a predicate that facts or an `@input` give rows,
    /// which cannot be a candidate either.
    fn give(&mut self, predicate: &Identifier) {
        if let Some(name) = self.resolve(predicate) {
            self.given.insert(name.clone());
            self.sealed.insert(name);
        }
    }

    /// Returns the resolved name of a predicate, or `None` if it does not resolve.
    fn resolve(&self, predicate: &Identifier) -> Option<String> {
        self.scope.resolve(predicate, None).ok()
    }

    /// Records a predicate that cannot be a candidate.
    fn seal(&mut self, predicate: &Identifier) {
        if let Some(name) = self.resolve(predicate) {
            self.sealed.insert(name);
        }
    }

    /// Records one statement.
    fn statement(&mut self, id: StatementId, statement: &'a Statement) {
        match statement {
            Statement::Fact(fact) => self.give(&fact.predicate),
            Statement::Rule(rule) => self.rule(rule),
            Statement::Directive(Directive::Import(import)) => self.import(id, import),
            Statement::Directive(Directive::Declare(declare)) => {
                if let Some(name) = self.resolve(&declare.predicate) {
                    self.declarations.insert(name, declare.clone());
                }
            }
            Statement::Directive(Directive::Export(export)) => self.seal(&export.predicate),
            Statement::Directive(Directive::Output(output)) => {
                for predicate in &output.predicates {
                    self.seal(predicate);
                }
            }
            Statement::Directive(Directive::Input(input)) => self.give(&input.predicate),
            Statement::Directive(_) => {}
        }
    }

    /// Records a rule: its heads as writers, and what they depend on.
    fn rule(&mut self, rule: &Rule) {
        let mut heads = Vec::with_capacity(rule.head.len());
        for atom in &rule.head {
            if let Some(name) = self.resolve(&atom.predicate) {
                *self.writers.entry(name.clone()).or_default() += 1;
                self.sealed.insert(name.clone());
                heads.push(name);
            }
        }

        for literal in &rule.body {
            let Some(atom) = literal.atom() else {
                continue;
            };
            if let Some(name) = self.resolve(&atom.predicate) {
                for head in &heads {
                    self.dependencies
                        .entry(head.clone())
                        .or_default()
                        .insert(name.clone());
                }
            }
        }
    }

    /// Records an import: its directive under its predicate,
    /// and the predicates of the atoms of its `where` clause, which its fetch reads.
    ///
    /// These predicates must be stored as written, so they cannot be candidates.
    fn import(&mut self, id: StatementId, import: &'a ImportDirective) {
        if let Some(name) = self.resolve(&import.predicate) {
            self.imports.entry(name).or_default().push((id, import));
        }

        for atom in &import.bindings {
            self.seal(&atom.predicate);
        }
    }

    /// Chooses the candidates, and returns the finished context.
    ///
    /// A candidate is a plain `sparql` import that is the only statement defining its predicate,
    /// whose predicate only rule bodies read and is not `protected`,
    /// and whose query is a string that parses, can be restricted,
    /// and binds every projected variable in every solution.
    ///
    /// An unbound value becomes a fresh null in each fetch that delivers it.
    /// So a query that may leave a variable unbound stays one import, fetched once.
    /// Rewritten into several fetches, its rules would see different nulls for the same
    /// solution, and a bound fetch would lose the solutions whose bound variables are unbound.
    /// A blank node, unlike an unbound value, has a label, which names one null in every
    /// response of the endpoint, so the fetches of a rewritten import agree on it.
    fn finish(self, protected: &dyn Fn(&str) -> bool) -> RewriteContext {
        let mut given = self.given;
        given.extend(self.imports.keys().cloned());
        let mut candidates = HashMap::new();
        for (name, directives) in self.imports {
            let [(id, directive)] = directives.as_slice() else {
                continue;
            };
            if !is_sparql(directive)
                || !directive.bindings.is_empty()
                || self.sealed.contains(&name)
                || protected(&name)
            {
                continue;
            }
            let Some(query) = query_of(directive, &self.scope) else {
                continue;
            };
            if matches!(query.shape(), QueryShape::Opaque(_)) || query.may_leave_unbound() {
                continue;
            }

            candidates.insert(
                name,
                CandidateImport {
                    id: *id,
                    directive: (*directive).clone(),
                    query,
                    stem: stem(&directive.predicate),
                },
            );
        }

        RewriteContext {
            scope: self.scope,
            candidates,
            writers: self.writers,
            declarations: self.declarations,
            dependencies: self.dependencies,
            given,
        }
    }
}

/// Returns the validated query of a plain import,
/// if its `query` option is a string or absent, and the query parses in the scope.
fn query_of(directive: &ImportDirective, scope: &NameScope) -> Option<SparqlQuery> {
    let text = match directive.option("query") {
        None => DEFAULT_QUERY.to_owned(),
        Some(OptionValue::Term(Term {
            kind: TermKind::String(text),
            ..
        })) => text.clone(),
        Some(_) => return None,
    };
    let base = match directive.option("base") {
        None => scope.base().map(str::to_owned),
        Some(OptionValue::Term(Term {
            kind: TermKind::Constant(name),
            ..
        })) => scope.resolve(name, None).ok(),
        Some(OptionValue::Term(Term {
            kind: TermKind::String(iri),
            ..
        })) => Some(iri.clone()),
        Some(_) => return None,
    };

    SparqlQuery::parse(
        &text,
        base.as_deref(),
        scope
            .prefixes()
            .iter()
            .map(|(name, iri)| (name.as_str(), iri.as_str())),
    )
    .ok()
}

/// Returns the local part of a predicate name as the stem of a bare name.
///
/// Characters that a bare name cannot contain are dropped,
/// and a stem that would be empty or start with a digit gets the prefix `import`.
fn stem(predicate: &Identifier) -> String {
    let local = match predicate {
        Identifier::Bare(name)
        | Identifier::Prefixed { name, .. }
        | Identifier::Qualified { name, .. } => name.clone(),
        Identifier::Iri(iri) => iri.rsplit(['/', '#', ':']).next().unwrap_or(iri).to_owned(),
    };
    let stem: String = local
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '_')
        .collect();
    if stem.is_empty() || stem.starts_with(|character: char| character.is_ascii_digit()) {
        format!("import{stem}")
    } else {
        stem
    }
}
