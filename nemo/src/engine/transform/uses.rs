//! How the statements of a program use its predicates:
//! what gives each predicate facts, which atoms read it, and which statements the outputs need.
//!
//! The transformations that leave out statements or facts decide from it, each over its own input:
//! - the [unused-statements transformation](super::unused) removes the statements that no output
//!   needs;
//! - the [SPARQL rewrite](super::sparql_rewrite) makes the rules over an import ask its endpoint,
//!   if only rule bodies read the import's predicate;
//! - the [filter pushdown](super::filter_pushdown) narrows an import,
//!   if every atom that reads its predicate is positive and constrains it.
//!
//! Every fact of a predicate is needed if it is [protected](Commit::is_protected).
//! Otherwise its readers say which facts are needed.
//! Each transformation adds the limits of what it can do,
//! such as the SPARQL rewrite's, which cannot serve an import's `where` clause.

use std::collections::{HashMap, HashSet};

use crate::{
    model::{Atom, Directive, Literal, Statement},
    pipeline::{Commit, StatementId},
};

/// How an atom reads its predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadKind {
    /// A positive atom of a rule body.
    Positive,
    /// A negated atom of a rule body.
    Negated,
    /// An atom of an import's `where` clause, whose rows bind what the import fetches.
    Binding,
}

/// An atom that reads a predicate.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reader {
    /// The statement: a rule, or an import with a `where` clause.
    pub(crate) statement: StatementId,
    /// The position of the atom in the rule's body or in the import's `where` clause.
    pub(crate) position: usize,
    /// How the atom reads the predicate.
    pub(crate) kind: ReadKind,
}

/// The statements that give a predicate facts.
#[derive(Debug, Default)]
pub(crate) struct Givers {
    /// The number of facts.
    facts: usize,
    /// The number of rule head atoms.
    heads: usize,
    /// The imports, in program order.
    imports: Vec<StatementId>,
    /// The number of `@input` directives.
    inputs: usize,
}

/// The givers of a predicate that no statement gives facts.
static NO_GIVERS: Givers = Givers {
    facts: 0,
    heads: 0,
    imports: Vec::new(),
    inputs: 0,
};

impl Givers {
    /// Returns the imports, in program order.
    pub(crate) fn imports(&self) -> &[StatementId] {
        &self.imports
    }

    /// Returns whether a fact, a rule head or an `@input` gives the predicate facts.
    pub(crate) fn besides_imports(&self) -> bool {
        self.facts > 0 || self.heads > 0 || self.inputs > 0
    }

    /// Returns the import that gives the predicate facts, if nothing else does.
    pub(crate) fn sole_import(&self) -> Option<StatementId> {
        match self.imports.as_slice() {
            [import] if !self.besides_imports() => Some(*import),
            _ => None,
        }
    }

    /// Returns whether one rule head atom gives the predicate facts, and nothing else does.
    pub(crate) fn is_sole_head(&self) -> bool {
        self.heads == 1 && self.facts == 0 && self.inputs == 0 && self.imports.is_empty()
    }
}

/// What one statement that gives predicates facts gives and reads.
struct Giving {
    /// The statement: a rule, a fact or an import.
    id: StatementId,
    /// The predicates that it gives facts, by resolved name.
    gives: Vec<String>,
    /// The predicates that it reads, by resolved name.
    reads: Vec<String>,
}

/// How the statements of a program use its predicates (see the module documentation).
#[derive(Debug, Default)]
pub(crate) struct ProgramUses {
    /// The givers of each predicate, by resolved name.
    givers: HashMap<String, Givers>,
    /// The readers of each predicate, by resolved name, in program order.
    readers: HashMap<String, Vec<Reader>>,
    /// The protected predicates among those that the statements name, by resolved name.
    protected: HashSet<String>,
    /// The rules, facts and imports that no output needs,
    /// in program order, with the predicates that they give facts.
    unneeded: Vec<(StatementId, Vec<String>)>,
}

impl ProgramUses {
    /// Surveys the input of a commit.
    ///
    /// A name that does not resolve is left out, which the validation of the program rules
    /// out.
    pub(crate) fn of(commit: &Commit<'_>) -> Self {
        let resolve = |atom: &Atom| commit.resolve(&atom.predicate).ok();
        let mut uses = Self::default();
        let mut giving = Vec::new();
        for id in commit.ids() {
            match commit.statement(id) {
                Statement::Rule(rule) => {
                    let gives: Vec<String> = rule.head.iter().filter_map(resolve).collect();
                    for name in &gives {
                        uses.givers.entry(name.clone()).or_default().heads += 1;
                    }
                    let mut reads = Vec::new();
                    for (position, literal) in rule.body.iter().enumerate() {
                        let (atom, kind) = match literal {
                            Literal::Positive(atom) => (atom, ReadKind::Positive),
                            Literal::Negative(atom) => (atom, ReadKind::Negated),
                            Literal::Operation(_) => continue,
                        };
                        if let Some(name) = resolve(atom) {
                            uses.read(&name, id, position, kind);
                            reads.push(name);
                        }
                    }
                    giving.push(Giving { id, gives, reads });
                }
                Statement::Fact(fact) => {
                    let gives: Vec<String> =
                        commit.resolve(&fact.predicate).ok().into_iter().collect();
                    for name in &gives {
                        uses.givers.entry(name.clone()).or_default().facts += 1;
                    }
                    giving.push(Giving {
                        id,
                        gives,
                        reads: Vec::new(),
                    });
                }
                Statement::Directive(Directive::Import(import)) => {
                    let gives: Vec<String> =
                        commit.resolve(&import.predicate).ok().into_iter().collect();
                    for name in &gives {
                        uses.givers
                            .entry(name.clone())
                            .or_default()
                            .imports
                            .push(id);
                    }
                    let mut reads = Vec::new();
                    for (position, atom) in import.bindings.iter().enumerate() {
                        if let Some(name) = resolve(atom) {
                            uses.read(&name, id, position, ReadKind::Binding);
                            reads.push(name);
                        }
                    }
                    giving.push(Giving { id, gives, reads });
                }
                Statement::Directive(Directive::Input(input)) => {
                    if let Ok(name) = commit.resolve(&input.predicate) {
                        uses.givers.entry(name).or_default().inputs += 1;
                    }
                }
                Statement::Directive(_) | Statement::Module(_) => {}
            }
        }

        uses.protected = uses
            .givers
            .keys()
            .chain(uses.readers.keys())
            .filter(|name| commit.is_protected(name))
            .cloned()
            .collect();
        let needed = uses.needed(&giving);
        uses.unneeded = giving
            .into_iter()
            .filter(|giving| !needed.contains(&giving.id))
            .map(|giving| (giving.id, giving.gives))
            .collect();
        uses
    }

    /// Notes an atom that reads a predicate.
    fn read(&mut self, name: &str, statement: StatementId, position: usize, kind: ReadKind) {
        self.readers
            .entry(name.to_owned())
            .or_default()
            .push(Reader {
                statement,
                position,
                kind,
            });
    }

    /// Returns the statements among `giving` that an output needs.
    ///
    /// A predicate is needed if it is protected, or if a needed statement reads it.
    /// A statement is needed if it gives a needed predicate facts,
    /// and every predicate that a needed rule gives facts is then needed too.
    /// This includes what the restricted chase reads:
    /// before it instantiates a rule's head atoms with existential variables for a match,
    /// it tests whether they already hold,
    /// so what the rule derives depends on the facts of their predicates.
    fn needed(&self, giving: &[Giving]) -> HashSet<StatementId> {
        let mut giver_positions: HashMap<&str, Vec<usize>> = HashMap::new();
        for (position, statement) in giving.iter().enumerate() {
            for name in &statement.gives {
                giver_positions
                    .entry(name.as_str())
                    .or_default()
                    .push(position);
            }
        }

        let mut predicates: HashSet<&str> = self.protected.iter().map(String::as_str).collect();
        let mut pending: Vec<&str> = predicates.iter().copied().collect();
        let mut statements: HashSet<StatementId> = HashSet::new();

        while let Some(predicate) = pending.pop() {
            for &position in giver_positions.get(predicate).into_iter().flatten() {
                let statement = &giving[position];
                if !statements.insert(statement.id) {
                    continue;
                }

                for name in statement.gives.iter().chain(&statement.reads) {
                    if predicates.insert(name.as_str()) {
                        pending.push(name.as_str());
                    }
                }
            }
        }

        statements
    }

    /// Returns whether every fact of a predicate is needed: whether it is protected.
    pub(crate) fn needs_every_fact(&self, predicate: &str) -> bool {
        self.protected.contains(predicate)
    }

    /// Returns the statements that give a predicate facts.
    pub(crate) fn givers(&self, predicate: &str) -> &Givers {
        self.givers.get(predicate).unwrap_or(&NO_GIVERS)
    }

    /// Returns the predicates that imports give facts, with their givers, in no fixed order.
    pub(crate) fn imported(&self) -> impl Iterator<Item = (&String, &Givers)> {
        self.givers
            .iter()
            .filter(|(_, givers)| !givers.imports.is_empty())
    }

    /// Returns the atoms that read a predicate, in program order.
    pub(crate) fn readers(&self, predicate: &str) -> &[Reader] {
        self.readers.get(predicate).map_or(&[], Vec::as_slice)
    }

    /// Returns the rules, facts and imports that no output needs, in program order,
    /// with the predicates that they give facts.
    pub(crate) fn unneeded(&self) -> &[(StatementId, Vec<String>)] {
        &self.unneeded
    }
}
