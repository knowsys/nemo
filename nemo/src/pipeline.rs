//! The program pipeline: statement versions, revisions, and the stages that rewrite them.
//!
//! A [Pipeline] keeps the *statement versions* of its programs in an arena.
//! A *revision* of the program is a list of statement versions, which are *live* in it.
//! A *pipeline stage* ([Transformation]) rewrites one revision into the next through a [Commit].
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
//! The pipeline also registers the source texts that spans point into.
//! A module instance is registered as a source of its own,
//! so that a span says which instance a statement belongs to.
//!
//! The pipeline of an [Engine](crate::engine::Engine) does not keep everything.
//! The engine removes the statements of a program that it abandons or replaces,
//! and the sources that it registered itself once nothing points into them
//! (see [Engine::sources](crate::engine::Engine::sources)).

mod arena;
mod commit;
mod proof;
mod recovery;
mod reports;
mod revision;
mod sources;
mod stage;

pub use self::{
    commit::Commit,
    proof::{
        AbsentFact, Justification, ProofBinding, ProofCell, ProofDag, ProofNode, ProofNodeId,
        RuleInstance,
    },
    recovery::{RecoveredNodes, RecoveryContext},
    revision::{RevisionId, RevisionText},
    sources::RegisteredSource,
    stage::{Stages, Transformation},
};

pub(crate) use self::{
    arena::ArenaMark,
    proof::CellContent,
    recovery::{ProgramNames, StageApplication, applied_rule, instantiate, ordered},
    reports::ReportMark,
};

use std::{collections::HashSet, sync::Arc};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    model::{Program, Statement},
    pipeline::{
        arena::Arena, revision::ProgramRevision, sources::Sources, stage::ErasedTransformation,
    },
};

/// The id of one statement version in a pipeline's arena.
///
/// Replaced and removed versions stay in the arena, so that the earlier revisions keep them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StatementId(u32);

impl StatementId {
    /// Returns the id as a number.
    fn index(self) -> usize {
        self.0 as usize
    }
}

/// The program pipeline.
///
/// It has three parts: the registered source texts,
/// the arena of statement versions and revisions, and the reports.
#[derive(Debug, Default)]
pub struct Pipeline {
    /// The registered source texts.
    sources: Sources,
    /// The statement versions and the revisions.
    arena: Arena,
    /// The reports collected so far: warnings and non-fatal errors.
    reports: Vec<Diagnostic>,
}

impl Pipeline {
    /// Creates an empty pipeline.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a program as a new revision without a parent.
    ///
    /// The file ids of its spans are reserved,
    /// so that [add_source](Self::add_source) gives none of them to a source.
    pub fn load(&mut self, program: Program) -> RevisionId {
        self.reserve_files(&program);
        let statements = program
            .statements
            .into_iter()
            .map(|statement| self.intern(statement))
            .collect();

        self.push_revision(ProgramRevision {
            parent: None,
            stage: None,
            application: None,
            statements,
            kept: HashSet::new(),
            every_column: false,
        })
    }

    /// Returns the statement version with the given id, even a replaced or removed one.
    pub fn statement(&self, id: StatementId) -> &Statement {
        self.arena.statement(id)
    }

    /// Returns the live statements of a revision, in program order.
    pub fn statements(
        &self,
        revision: RevisionId,
    ) -> impl Iterator<Item = (StatementId, &Statement)> {
        self.arena
            .revision(revision)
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

    /// Returns a new revision with the live statements of `base`, followed by those of
    /// `extension`.
    ///
    /// The new revision's parent is `base`,
    /// so the stages that `base` has been through count as run for it.
    pub fn merge(&mut self, base: RevisionId, extension: RevisionId) -> RevisionId {
        let mut statements = self.arena.revision(base).statements.clone();
        statements.extend_from_slice(&self.arena.revision(extension).statements);

        self.push_revision(ProgramRevision {
            parent: Some(base),
            stage: None,
            application: None,
            statements,
            kept: HashSet::new(),
            every_column: false,
        })
    }

    /// Starts a commit that rewrites the revision `base` under the stage name `stage`.
    #[cfg(test)]
    pub(crate) fn commit(&mut self, base: RevisionId, stage: &'static str) -> Commit<'_> {
        Commit::new(self, base, stage)
    }

    /// Applies the stages of a list that a revision has not been through yet,
    /// and returns the resulting revision.
    ///
    /// The stages run in list order.
    ///
    /// # Panics
    ///
    /// Panics if a stage runs before a stage that it requires.
    pub fn apply(&mut self, stages: &Stages, base: RevisionId) -> RevisionId {
        let mut current = base;
        for stage in stages.entries() {
            if self.ran(current, stage.name()) {
                continue;
            }

            current = self.run(stage, current);
        }

        current
    }

    /// Runs one stage over a revision, after checking that the stages it requires have run,
    /// and keeps the stage with its record for the revision that it writes.
    fn run(&mut self, stage: &Arc<dyn ErasedTransformation>, base: RevisionId) -> RevisionId {
        for required in stage.requires() {
            assert!(
                self.ran(base, required),
                "the `{}` stage requires the `{required}` stage before it",
                stage.name()
            );
        }

        let mut commit = Commit::new(self, base, stage.name());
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
        self.arena.revision_mut(revision).application = Some(StageApplication::new(
            Arc::clone(stage),
            record,
            created,
            changed,
        ));

        revision
    }

    /// Returns the applications of stages that changed the program on the way to a revision,
    /// from the last to the first.
    pub(crate) fn applications(&self, revision: RevisionId) -> Vec<&StageApplication> {
        let mut applications = Vec::new();
        let mut current = Some(revision);
        while let Some(revision) = current {
            let entry = self.arena.revision(revision);
            if let Some(application) = &entry.application
                && application.changed_program()
            {
                applications.push(application);
            }

            current = entry.parent;
        }

        applications
    }

    /// Returns the chain of revisions that leads to a revision,
    /// from its loaded root to the revision itself.
    pub(crate) fn lineage(&self, revision: RevisionId) -> Vec<RevisionId> {
        let mut chain = Vec::new();
        let mut current = Some(revision);
        while let Some(revision) = current {
            chain.push(revision);
            current = self.arena.revision(revision).parent;
        }

        chain.reverse();
        chain
    }

    /// Returns the written revision that a revision was made from:
    /// the revision itself or its nearest ancestor that no stage produced.
    pub(crate) fn written_revision(&self, revision: RevisionId) -> RevisionId {
        let mut current = revision;
        loop {
            let entry = self.arena.revision(current);
            match entry.parent {
                Some(parent) if entry.stage.is_some() => current = parent,
                _ => return current,
            }
        }
    }

    /// Makes the stages over a loaded or merged revision keep the given predicates whole,
    /// as they keep its declared outputs.
    ///
    /// `predicates` are resolved names.
    pub(crate) fn keep(&mut self, revision: RevisionId, predicates: HashSet<String>) {
        let entry = self.arena.revision_mut(revision);
        debug_assert!(entry.stage.is_none(), "only a written revision has outputs");
        entry.kept = predicates;
    }

    /// Returns the predicates that the stages over a loaded or merged revision keep whole
    /// beside its declared outputs (see [keep](Self::keep)).
    pub(crate) fn kept(&self, written: RevisionId) -> &HashSet<String> {
        &self.arena.revision(written).kept
    }

    /// Makes the stages over a loaded or merged revision keep every column of every import.
    pub(crate) fn retain_import_columns(&mut self, revision: RevisionId) {
        let entry = self.arena.revision_mut(revision);
        debug_assert!(entry.stage.is_none(), "only a written revision has needs");
        entry.every_column = true;
    }

    /// Returns whether the stages over a loaded or merged revision keep every column of every
    /// import (see [retain_import_columns](Self::retain_import_columns)).
    pub(crate) fn retains_import_columns(&self, written: RevisionId) -> bool {
        self.arena.revision(written).every_column
    }

    /// Returns the stage that produced a revision, or `None` for a loaded or merged revision.
    pub fn stage(&self, revision: RevisionId) -> Option<&'static str> {
        self.arena.revision(revision).stage
    }

    /// Returns whether a revision or one of its ancestors was produced by the named stage.
    pub(crate) fn ran(&self, revision: RevisionId, stage: &str) -> bool {
        let mut current = Some(revision);
        while let Some(revision) = current {
            let entry = self.arena.revision(revision);
            if entry.stage == Some(stage) {
                return true;
            }

            current = entry.parent;
        }

        false
    }

    /// Returns the number of statement versions that the arena has.
    #[cfg(test)]
    pub(crate) fn statement_count(&self) -> usize {
        self.arena.statement_count()
    }

    /// Returns the position of the arena now:
    /// what is added from now on comes after it, and everything else before it.
    pub(crate) fn mark(&self) -> ArenaMark {
        self.arena.mark()
    }

    /// Removes every statement version and revision added since `mark` was taken,
    /// so that an abandoned program leaves nothing behind.
    ///
    /// The statement and revision ids given out since then are invalid afterwards.
    pub(crate) fn rewind(&mut self, mark: ArenaMark) {
        self.arena.rewind(mark);
    }

    /// Removes every statement version and revision added before `mark` was taken,
    /// so that a replaced program leaves nothing behind.
    ///
    /// The ids given out before then are invalid afterwards, and the later ones stay valid.
    /// What was added since must not refer to what is removed,
    /// which holds for a program loaded since and what the stages made of it.
    pub(crate) fn forget_before(&mut self, mark: ArenaMark) {
        self.arena.forget_before(mark);
    }

    /// Adds a statement version to the arena, and returns its id.
    pub(crate) fn intern(&mut self, statement: Statement) -> StatementId {
        self.arena.intern(statement)
    }

    /// Returns the ids of the live statements of a revision, in program order.
    pub(crate) fn revision_statements(&self, revision: RevisionId) -> &[StatementId] {
        &self.arena.revision(revision).statements
    }

    /// Appends a revision, and returns its id.
    pub(crate) fn push_revision(&mut self, revision: ProgramRevision) -> RevisionId {
        self.arena.push_revision(revision)
    }
}

#[cfg(test)]
mod tests;
