//! Commits: rewriting one revision into the next.
//!
//! A commit changes its *input*, the base revision it starts from,
//! under the name of one transformation.
//! Keeping a statement is the default,
//! and the transformation adds, replaces and removes statements of any kind.
//! A new statement takes the place of a statement of the input or of one that the commit added:
//! it stands where that statement stands,
//! and takes that statement's span if it has none of its own,
//! so that a diagnostic about it points into the written program.

use std::{cell::OnceCell, collections::HashSet};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    model::{Identifier, Statement},
    pipeline::{Pipeline, RevisionId, StatementId, revision::ProgramRevision},
};

/// Returns a 32-bit hash of a text that does not depend on the run or on the build:
/// the 64-bit FNV-1a hash, with its halves combined.
fn stable_hash(text: &str) -> u32 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in text.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }

    let folded = (hash >> 32) ^ (hash & 0xffff_ffff);
    u32::try_from(folded).expect("the folded hash has 32 bits")
}

/// A commit in progress, which rewrites the latest revision of a pipeline,
/// its base revision, under the name of one transformation.
///
/// Keeping a statement is the default.
/// The working list starts as the list of the base revision,
/// and a statement leaves it only through a method that replaces or [removes](Self::remove) it.
///
/// # Example
///
/// A transformation that splits long rule bodies, added to an engine.
/// The first two literals of a rule become a rule of their own, which defines a new predicate,
/// and the rule reads that predicate in their place.
/// The transformation's record maps each rule that it wrote to the rule that it replaced,
/// and it recovers a proof by putting the premises of the new predicate's fact in that fact's
/// place.
///
/// ```
/// use std::collections::HashMap;
///
/// use nemo::{
///     engine::Engine,
///     model::{Atom, Fact, Literal, Program, Rule, Statement, Term, Variable, Walk},
///     pipeline::{
///         Commit, Justification, ProofDag, ProofNode, RecoveryContext, StatementId,
///         Transformation,
///     },
/// };
/// use nemo::diagnostics::Diagnostic;
///
/// /// Splits long rule bodies: the first two literals, if positive, become a rule of their own.
/// struct SplitBodies;
///
/// impl Transformation for SplitBodies {
///     type TransformationRecord = HashMap<StatementId, StatementId>;
///
///     fn name(&self) -> &'static str {
///         "split-bodies"
///     }
///
///     fn apply(&self, commit: &mut Commit<'_>) -> Self::TransformationRecord {
///         let mut replaced = HashMap::new();
///         for id in commit.ids() {
///             let Statement::Rule(rule) = commit.statement(id).clone() else {
///                 continue;
///             };
///             let [first @ Literal::Positive(_), second @ Literal::Positive(_), rest @ ..] =
///                 rule.body.as_slice()
///             else {
///                 continue;
///             };
///             if rest.is_empty() {
///                 continue;
///             }
///
///             // The new predicate has a column for each variable of the two literals.
///             let mut variables: Vec<Variable> = Vec::new();
///             for variable in first.variables().into_iter().chain(second.variables()) {
///                 if !variables.contains(variable) {
///                     variables.push(variable.clone());
///                 }
///             }
///             let name = commit.fresh("part", &format!("{first}, {second}"));
///             let part = Atom::new(name, variables.into_iter().map(Term::variable));
///             let definition = Rule::new(vec![part.clone()], vec![first.clone(), second.clone()]);
///             let mut body = vec![Literal::Positive(part)];
///             body.extend(rest.iter().cloned());
///
///             let replacing = commit.replace(id, Statement::Rule(Rule { body, ..rule.clone() }));
///             commit.add(Statement::Rule(definition), replacing);
///             replaced.insert(replacing, id);
///         }
///         replaced
///     }
///
///     fn recover_proof(
///         &self,
///         replaced: &Self::TransformationRecord,
///         proof: &ProofDag,
///         context: &RecoveryContext<'_>,
///     ) -> ProofDag {
///         context.recover_node_by_node(proof, |id, recovered| {
///             let original = recovered.original();
///             let node = original.node(id);
///             let Justification::Derived(instance) = &node.justification else {
///                 return None;
///             };
///             let &written = replaced.get(&instance.statement)?;
///             let (&part, rest) = instance.premises.split_first()?;
///             let Justification::Derived(definition) = &original.node(part).justification else {
///                 return None;
///             };
///
///             let mut assignment = definition.assignment_by_variable();
///             assignment.extend(instance.assignment_by_variable());
///             let premises = definition.premises.iter().chain(rest);
///             let premises = premises.map(|&premise| recovered.image(premise)).collect();
///             let instance = context.statement_instance(written, &assignment, premises, Some(instance));
///             Some(ProofNode {
///                 predicate: node.predicate.clone(),
///                 cells: node.cells.clone(),
///                 justification: Justification::Derived(instance),
///             })
///         })
///     }
/// }
///
/// let mut engine = Engine::new();
/// let mut transformations = engine.program_transformations().clone();
/// transformations.push(SplitBodies);
/// engine
///     .set_program_transformations(transformations)
///     .expect("the transformations are set");
/// let (program, _) = Program::parse(
///     "e(1, 2) . e(2, 3) . f(3) . p(?x) :- e(?x, ?y), e(?y, ?z), f(?z) .",
/// );
/// engine.set_program(program).expect("the program is set");
/// engine.reason()?;
/// assert_eq!(engine.rows("p")?.len(), 1);
///
/// // The proof of `p(1)` uses the written rule, with its three premises.
/// let response = engine.trace(&[Fact::parse("p(1) .").expect("the fact parses")])?;
/// let proof = response.proof(0).expect("the fact holds");
/// let premises: Vec<&str> = proof.premises().map(|premise| premise.fact()).collect();
/// assert_eq!(premises, ["e(1, 2)", "e(2, 3)", "f(3)"]);
/// # Ok::<(), Diagnostic>(())
/// ```
#[derive(Debug)]
pub struct Commit<'a> {
    /// The pipeline that the commit writes into.
    pipeline: &'a mut Pipeline,
    /// The revision being rewritten.
    base: RevisionId,
    /// The name of the transformation that makes the commit.
    transformation: &'static str,
    /// The working list of live statements.
    statements: Vec<StatementId>,
    /// The name scope of the base revision, built on first use.
    scope: OnceCell<NameScope>,
    /// The resolved names of the protected predicates of the written program
    /// (see [is_protected](Self::is_protected)), found on first use.
    protected: OnceCell<HashSet<String>>,
    /// The resolved names of the intensional predicates of the written program
    /// (see [is_intensional](Self::is_intensional)), found on first use.
    intensional: OnceCell<HashSet<String>>,
    /// The resolved names that [fresh](Self::fresh) must not return:
    /// those of the predicates in use and the names that it returned before.
    ///
    /// They are collected on first use.
    taken: Option<HashSet<String>>,
}

impl<'a> Commit<'a> {
    /// Starts a commit over the latest revision of a pipeline.
    pub(crate) fn new(pipeline: &'a mut Pipeline, transformation: &'static str) -> Self {
        let base = pipeline.latest();
        let statements = pipeline.revision_statements(base).to_vec();

        Self {
            pipeline,
            base,
            transformation,
            statements,
            scope: OnceCell::new(),
            protected: OnceCell::new(),
            intensional: OnceCell::new(),
            taken: None,
        }
    }

    /// Returns whether a predicate, given by its resolved name, is protected:
    /// the transformation must keep every fact that its input derives for the predicate.
    ///
    /// The protected predicates are those that the written program declares `@output` or
    /// exports. If it declares none, they are its intensional predicates
    /// (see [is_intensional](Self::is_intensional)).
    /// The predicates that the written program declares `@input` are protected too,
    /// and so are those that an engine is told to [keep](crate::engine::Engine::keep_predicates).
    /// The written program is the one that the first transformation read,
    /// so a predicate stays protected if an earlier transformation replaced its rules.
    pub fn is_protected(&self, predicate: &str) -> bool {
        let protected = self.protected.get_or_init(|| {
            let statements: Vec<&Statement> = self
                .pipeline
                .statements(self.pipeline.written())
                .map(|(_, statement)| statement)
                .collect();
            self.scope()
                .protected_predicates(&statements, self.pipeline.kept())
        });

        protected.contains(predicate)
    }

    /// Returns whether the transformation must keep every column of every import,
    /// as the engine is told to by
    /// [keep_import_columns](crate::engine::Engine::keep_import_columns).
    pub fn retains_import_columns(&self) -> bool {
        self.pipeline.retains_import_columns()
    }

    /// Returns whether a predicate, given by its resolved name, is intensional in the written
    /// program: whether a rule or a fact of the program gives it facts.
    ///
    /// The written program is the one that the first transformation read,
    /// so this holds of a predicate even if an earlier transformation replaced its rules,
    /// as by an import.
    pub fn is_intensional(&self, predicate: &str) -> bool {
        let intensional = self.intensional.get_or_init(|| {
            let statements = self
                .pipeline
                .statements(self.pipeline.written())
                .map(|(_, statement)| statement);
            self.scope().intensional_predicates(statements)
        });

        intensional.contains(predicate)
    }

    /// Returns the live statements, in program order.
    pub fn ids(&self) -> Vec<StatementId> {
        self.statements.clone()
    }

    /// Returns the statement version with the given id.
    pub fn statement(&self, id: StatementId) -> &Statement {
        self.pipeline.statement(id)
    }

    /// Returns the absolute name that a predicate or a constant stands for
    /// in the scope of the base revision.
    ///
    /// # Errors
    ///
    /// Returns a diagnostic if the name uses a prefix that the base revision does not declare,
    /// or if it is a module-qualified name.
    pub fn resolve(&self, identifier: &Identifier) -> Result<String, Diagnostic> {
        self.scope().resolve(identifier, None)
    }

    /// Returns a bare name for a predicate that the transformation introduces,
    /// which no statement uses yet.
    ///
    /// The name is `stem`, an underscore, and eight hexadecimal digits that `meaning` determines.
    /// `meaning` says what the predicate stands for, such as the text of its definition
    /// without the head predicate.
    /// So the predicate gets the same name in every program that the transformation rewrites,
    /// whatever else the transformation introduces,
    /// and a program that is set again with more statements keeps what the predicate derived.
    /// If the name is in use, as when two predicates stand for the same,
    /// it gets `_2`, `_3` and so on, the first number that makes it unused.
    /// A name that this method returns counts as used from then on.
    pub fn fresh(&mut self, stem: &str, meaning: &str) -> Identifier {
        if self.taken.is_none() {
            self.taken = Some(self.names_of(&self.statements));
        }

        let base = format!("{stem}_{:08x}", stable_hash(meaning));
        for index in 1.. {
            let identifier = if index == 1 {
                Identifier::bare(base.clone())
            } else {
                Identifier::bare(format!("{base}_{index}"))
            };
            let name = self
                .scope()
                .resolve(&identifier, None)
                .expect("bare names resolve in any scope");
            if self
                .taken
                .as_mut()
                .expect("the names in use were collected")
                .insert(name)
            {
                return identifier;
            }
        }

        unreachable!("the naturals run out before the names do")
    }

    /// Adds a statement in the place of `place`, a statement of the input or one that this
    /// commit added, and returns the new statement's id.
    ///
    /// The new statement stands before `place` if `place` is live, and at the end otherwise,
    /// and takes the span of `place` if it has none of its own.
    pub fn add(&mut self, statement: Statement, place: StatementId) -> StatementId {
        let position = self
            .statements
            .iter()
            .position(|&id| id == place)
            .unwrap_or(self.statements.len());
        self.create(statement, place, position)
    }

    /// Replaces a live statement by another, in place, and returns the new statement's id.
    ///
    /// The new statement takes the span of the replaced one if it has none of its own.
    ///
    /// # Panics
    ///
    /// Panics if the replaced statement is not live.
    pub fn replace(&mut self, old: StatementId, new: Statement) -> StatementId {
        let position = self.position(old);
        self.statements.remove(position);
        self.create(new, old, position)
    }

    /// Removes a live statement.
    ///
    /// The pipeline still has the version, for the earlier revisions.
    ///
    /// # Panics
    ///
    /// Panics if the statement is not live.
    pub fn remove(&mut self, old: StatementId) {
        let position = self.position(old);
        self.statements.remove(position);
    }

    /// Finishes the commit, creating the revision.
    pub(crate) fn finish(self) -> RevisionId {
        self.pipeline.push_revision(ProgramRevision {
            transformation: Some(self.transformation),
            application: None,
            statements: self.statements,
        })
    }

    /// Adds a new statement at `position` of the working list,
    /// with the span of `place` if it has none of its own.
    fn create(
        &mut self,
        mut statement: Statement,
        place: StatementId,
        position: usize,
    ) -> StatementId {
        if statement.span().is_none() {
            statement.set_span(self.pipeline.statement(place).span());
        }

        let id = self.pipeline.intern(statement);
        self.statements.insert(position, id);
        id
    }

    /// Returns the position of a statement in the working list.
    ///
    /// # Panics
    ///
    /// Panics if the statement is not live.
    fn position(&self, id: StatementId) -> usize {
        self.statements
            .iter()
            .position(|&candidate| candidate == id)
            .unwrap_or_else(|| {
                panic!(
                    "the `{}` transformation changed `{}`, which is not live",
                    self.transformation,
                    self.pipeline.statement(id)
                )
            })
    }

    /// Returns the name scope of the base revision.
    fn scope(&self) -> &NameScope {
        self.scope.get_or_init(|| {
            NameScope::of(
                self.pipeline
                    .statements(self.base)
                    .map(|(_, statement)| statement),
            )
        })
    }

    /// Returns the resolved names of the predicates that the statements `ids` name.
    ///
    /// A name that does not resolve is left out.
    fn names_of(&self, ids: &[StatementId]) -> HashSet<String> {
        let scope = self.scope();
        let mut names = HashSet::new();
        for &id in ids {
            self.pipeline.statement(id).visit_predicates(|predicate| {
                if let Ok(name) = scope.resolve(predicate, None) {
                    names.insert(name);
                }
            });
        }

        names
    }
}
