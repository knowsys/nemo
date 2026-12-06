//! The program pipeline: statement versions, revisions, and the stages that rewrite them.
//!
//! A [Pipeline] holds one program: its *statement versions*, and its *revisions*.
//! A revision of the program is a list of statement versions, which are *live* in it.
//! The first revision is the program as it was written.
//! A *pipeline stage* ([Transformation]) rewrites the latest revision into the next one
//! through a [Commit].
//! Keeping a statement is the default,
//! so a statement leaves a revision only if a commit removes or replaces it.
//!
//! A revision that a stage wrote keeps the stage's *application*:
//! the stage, the [record](Transformation::TransformationRecord) that it returned,
//! and the statements that it wrote.
//! A proof over the revision is mapped back onto the revision that the stage read by the
//! stage itself, from its record ([recover_proof](Transformation::recover_proof)).
//! A diagnostic about a statement that a stage wrote points into the written program through
//! the spans of the statement's parts, which the stage copies from the parts that they stand
//! for.
//!
//! An [Engine](crate::engine::Engine) runs its [stages](crate::engine::Engine::stages_mut)
//! over every program that it loads, extends or replaces.

mod commit;
mod proof;
mod recovery;
mod revision;
mod stage;

pub use self::{
    commit::Commit,
    proof::{
        AbsentFact, Justification, ProofBinding, ProofCell, ProofDag, ProofNode, ProofNodeId,
        RuleInstance,
    },
    recovery::{RecoveredNodes, RecoveryContext},
    revision::{RevisionId, RevisionText},
    stage::{Stages, Transformation},
};

pub(crate) use self::{
    proof::CellContent,
    recovery::{ProgramNames, StageApplication, applied_rule, instantiate, ordered},
};

use std::{collections::HashSet, sync::Arc};

use crate::{
    model::{Program, Span, Statement},
    pipeline::{revision::ProgramRevision, stage::ErasedTransformation},
};

/// The id of one statement version of a pipeline.
///
/// Replaced and removed versions stay in the pipeline, so that the earlier revisions keep them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StatementId(u32);

impl StatementId {
    /// Returns the id as a number.
    fn index(self) -> usize {
        self.0 as usize
    }
}

/// The pipeline of one program: its statement versions and its revisions.
///
/// The revisions form a chain: the first is the program as written,
/// and a stage made each later one from the one before it.
/// Every statement version has an id, which is its number among those that the pipeline got.
/// The written statements got theirs first, in program order,
/// so the id of a written statement is its position in the written program.
#[derive(Debug)]
pub struct Pipeline {
    /// The statement versions, including the replaced and removed ones.
    statements: Vec<Statement>,
    /// The revisions, from the written one to the latest.
    revisions: Vec<ProgramRevision>,
    /// The predicates that the stages keep whole beside the declared outputs of the written
    /// program, by resolved name (see [Commit::is_protected]).
    kept: HashSet<String>,
    /// Whether the stages keep every column of every import
    /// (see [Commit::retains_import_columns]).
    every_column: bool,
}

/// Returns the id of the revision at a position of a pipeline's chain.
fn revision_at(position: usize) -> RevisionId {
    RevisionId::new(u32::try_from(position).expect("revision counts stay below u32"))
}

impl Pipeline {
    /// Creates the pipeline of a program, which is its [written](Self::written) revision.
    pub fn new(program: Program) -> Self {
        let mut pipeline = Self {
            statements: Vec::new(),
            revisions: Vec::new(),
            kept: HashSet::new(),
            every_column: false,
        };
        let statements = program
            .statements
            .into_iter()
            .map(|statement| pipeline.intern(statement))
            .collect();
        pipeline.push_revision(ProgramRevision {
            stage: None,
            application: None,
            statements,
        });

        pipeline
    }

    /// Returns the written revision: the program that the pipeline was created with.
    pub fn written(&self) -> RevisionId {
        revision_at(0)
    }

    /// Returns the latest revision: the one that the last stage made,
    /// or the written one if no stage ran.
    pub fn latest(&self) -> RevisionId {
        revision_at(self.revisions.len() - 1)
    }

    /// Returns the statement version with the given id, even a replaced or removed one.
    pub fn statement(&self, id: StatementId) -> &Statement {
        &self.statements[id.index()]
    }

    /// Returns the span of every statement version that has one.
    pub(crate) fn spans(&self) -> impl Iterator<Item = Span> + '_ {
        self.statements.iter().filter_map(Statement::span)
    }

    /// Returns the live statements of a revision, in program order.
    pub fn statements(
        &self,
        revision: RevisionId,
    ) -> impl Iterator<Item = (StatementId, &Statement)> {
        self.revisions[revision.index()]
            .statements
            .iter()
            .map(|&id| (id, self.statement(id)))
    }

    /// Returns a copy of the program of a revision.
    pub fn program(&self, revision: RevisionId) -> Program {
        Program::new(
            self.statements(revision)
                .map(|(_, statement)| statement.clone())
                .collect(),
        )
    }

    /// Returns the position of a statement in the written program, counted from 0,
    /// or `None` for a statement version that a stage made.
    pub(crate) fn written_index(&self, id: StatementId) -> Option<usize> {
        (id.index() < self.revisions[0].statements.len()).then_some(id.index())
    }

    /// Returns the statement at a position of the written program, counted from 0,
    /// or `None` for a position beyond the program.
    pub(crate) fn written_statement(&self, index: usize) -> Option<StatementId> {
        self.revisions[0].statements.get(index).copied()
    }

    /// Starts a commit that rewrites the latest revision under the stage name `stage`.
    #[cfg(test)]
    pub(crate) fn commit(&mut self, stage: &'static str) -> Commit<'_> {
        Commit::new(self, stage)
    }

    /// Applies the stages of a list, in list order, each to the latest revision,
    /// and returns the revision that the last one made.
    ///
    /// # Panics
    ///
    /// Panics if a stage runs before a stage that it requires.
    pub fn apply(&mut self, stages: &Stages) -> RevisionId {
        for stage in stages.entries() {
            self.run(stage);
        }

        self.latest()
    }

    /// Runs one stage over the latest revision, after checking that the stages it requires
    /// have run, and keeps the stage with its record for the revision that it writes.
    fn run(&mut self, stage: &Arc<dyn ErasedTransformation>) {
        for required in stage.requires() {
            assert!(
                self.ran(required),
                "the `{}` stage requires the `{required}` stage before it",
                stage.name()
            );
        }

        let base = self.latest();
        let mut commit = Commit::new(self, stage.name());
        let record = stage.apply(&mut commit);
        let revision = commit.finish();

        let read: HashSet<StatementId> = self.revision_statements(base).iter().copied().collect();
        let written = self.revision_statements(revision);
        let created: HashSet<StatementId> = written
            .iter()
            .copied()
            .filter(|statement| !read.contains(statement))
            .collect();
        // Without a statement of its own, the revision has other statements only if it lost some.
        let changed = !created.is_empty() || written.len() != read.len();
        self.revisions[revision.index()].application = Some(StageApplication::new(
            Arc::clone(stage),
            record,
            created,
            changed,
        ));
    }

    /// Returns the revisions whose program differs from that of the revision before:
    /// the written revision, and each revision that a stage made by changing the program
    /// that it read.
    pub(crate) fn distinct_revisions(&self) -> impl Iterator<Item = RevisionId> + '_ {
        self.revisions
            .iter()
            .enumerate()
            .filter(|(_, revision)| {
                revision
                    .application
                    .as_ref()
                    .is_none_or(StageApplication::changed_program)
            })
            .map(|(position, _)| revision_at(position))
    }

    /// Returns the applications of the stages that changed the program,
    /// from the last to the first.
    pub(crate) fn applications(&self) -> Vec<&StageApplication> {
        self.revisions
            .iter()
            .rev()
            .filter_map(|revision| revision.application.as_ref())
            .filter(|application| application.changed_program())
            .collect()
    }

    /// Makes the stages keep the given predicates whole,
    /// as they keep the declared outputs of the written program.
    ///
    /// `predicates` are resolved names.
    pub(crate) fn keep(&mut self, predicates: HashSet<String>) {
        self.kept = predicates;
    }

    /// Returns the predicates that the stages keep whole beside the declared outputs of the
    /// written program (see [keep](Self::keep)).
    pub(crate) fn kept(&self) -> &HashSet<String> {
        &self.kept
    }

    /// Makes the stages keep every column of every import.
    pub(crate) fn retain_import_columns(&mut self) {
        self.every_column = true;
    }

    /// Returns whether the stages keep every column of every import
    /// (see [retain_import_columns](Self::retain_import_columns)).
    pub(crate) fn retains_import_columns(&self) -> bool {
        self.every_column
    }

    /// Returns the stage that produced a revision, or `None` for the written revision.
    pub fn stage(&self, revision: RevisionId) -> Option<&'static str> {
        self.revisions[revision.index()].stage
    }

    /// Returns whether the named stage made one of the revisions.
    pub(crate) fn ran(&self, stage: &str) -> bool {
        self.revisions
            .iter()
            .any(|revision| revision.stage == Some(stage))
    }

    /// Returns the number of statement versions that the pipeline has.
    #[cfg(test)]
    pub(crate) fn statement_count(&self) -> usize {
        self.statements.len()
    }

    /// Adds a statement version, and returns its id.
    pub(crate) fn intern(&mut self, statement: Statement) -> StatementId {
        let id = u32::try_from(self.statements.len()).expect("statement counts stay below u32");
        self.statements.push(statement);

        StatementId(id)
    }

    /// Returns the ids of the live statements of a revision, in program order.
    pub(crate) fn revision_statements(&self, revision: RevisionId) -> &[StatementId] {
        &self.revisions[revision.index()].statements
    }

    /// Appends a revision, and returns its id.
    pub(crate) fn push_revision(&mut self, revision: ProgramRevision) -> RevisionId {
        self.revisions.push(revision);

        self.latest()
    }
}

#[cfg(test)]
mod tests;
