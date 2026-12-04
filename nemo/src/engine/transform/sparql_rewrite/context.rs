//! What the SPARQL rewrite knows of the program: its name scope, the candidate imports,
//! how its statements use its predicates, and the declarations and dependencies of these.
//!
//! A *candidate* is a plain import over which the stage may rewrite rules.

use std::collections::{HashMap, HashSet};

use nemo_io::sparql::{DEFAULT_QUERY, QueryShape, SparqlQuery};

use crate::{
    analysis::NameScope,
    engine::transform::{
        sparql_rewrite::is_sparql,
        uses::{ProgramUses, ReadKind},
    },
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
    /// How the statements use the predicates.
    pub(super) uses: ProgramUses,
    /// The declarations by resolved predicate name.
    ///
    /// A fresh import copies its declaration from those of the candidate imports that it
    /// replaces.
    pub(super) declarations: HashMap<String, DeclareDirective>,
    /// Per head predicate, the predicates that its rules read.
    ///
    /// This is the dependency graph in which a binding must not close a negative cycle.
    dependencies: HashMap<String, HashSet<String>>,
}

impl RewriteContext {
    /// Surveys the program: its scope, candidates, and predicates.
    ///
    /// `uses` is how its statements use its predicates.
    pub(super) fn new(statements: &[Statement], ids: &[StatementId], uses: ProgramUses) -> Self {
        let mut builder = RewriteContextBuilder::new(NameScope::of(statements));
        for (&id, statement) in ids.iter().zip(statements) {
            builder.statement(id, statement);
        }

        builder.finish(uses)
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
    /// The import directives, by statement.
    imports: HashMap<StatementId, &'a ImportDirective>,
    /// The declarations by resolved predicate name.
    declarations: HashMap<String, DeclareDirective>,
    /// Per head predicate, the predicates that its rules read.
    dependencies: HashMap<String, HashSet<String>>,
}

impl<'a> RewriteContextBuilder<'a> {
    /// Creates an empty builder in a scope.
    fn new(scope: NameScope) -> Self {
        Self {
            scope,
            imports: HashMap::new(),
            declarations: HashMap::new(),
            dependencies: HashMap::new(),
        }
    }

    /// Returns the resolved name of a predicate, or `None` if it does not resolve.
    fn resolve(&self, predicate: &Identifier) -> Option<String> {
        self.scope.resolve(predicate, None).ok()
    }

    /// Records one statement.
    fn statement(&mut self, id: StatementId, statement: &'a Statement) {
        match statement {
            Statement::Rule(rule) => self.rule(rule),
            Statement::Directive(Directive::Import(import)) => {
                self.imports.insert(id, import);
            }
            Statement::Directive(Directive::Declare(declare)) => {
                if let Some(name) = self.resolve(&declare.predicate) {
                    self.declarations.insert(name, declare.clone());
                }
            }
            _ => {}
        }
    }

    /// Records what the heads of a rule depend on.
    fn rule(&mut self, rule: &Rule) {
        let heads: Vec<String> = rule
            .head
            .iter()
            .filter_map(|atom| self.resolve(&atom.predicate))
            .collect();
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

    /// Chooses the candidates, and returns the finished context.
    ///
    /// A candidate is a plain `sparql` import that is the only statement giving its predicate
    /// facts, whose predicate is not protected and only rule bodies read,
    /// and whose query is a string that parses, can be restricted,
    /// and binds every projected variable in every solution.
    /// The fetch of a bound import reads the rows of the predicates of its `where` clause,
    /// so these must be stored as written.
    ///
    /// An unbound value becomes a fresh null in each fetch that delivers it.
    /// So a query that may leave a variable unbound stays one import, fetched once.
    /// Rewritten into several fetches, its rules would see different nulls for the same
    /// solution, and a bound fetch would lose the solutions whose bound variables are unbound.
    /// A blank node, unlike an unbound value, has a label, which names one null in every
    /// response of the endpoint, so the fetches of a rewritten import agree on it.
    fn finish(self, uses: ProgramUses) -> RewriteContext {
        let mut candidates = HashMap::new();
        for (name, givers) in uses.imported() {
            let Some(id) = givers.sole_import() else {
                continue;
            };
            let directive = self.imports[&id];
            if !is_sparql(directive)
                || !directive.bindings.is_empty()
                || uses.needs_every_fact(name)
                || uses
                    .readers(name)
                    .iter()
                    .any(|reader| reader.kind == ReadKind::Binding)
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
                name.clone(),
                CandidateImport {
                    id,
                    directive: directive.clone(),
                    query,
                    stem: stem(&directive.predicate),
                },
            );
        }

        RewriteContext {
            scope: self.scope,
            candidates,
            uses,
            declarations: self.declarations,
            dependencies: self.dependencies,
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
