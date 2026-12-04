//! The arena of a pipeline: its statement versions and its revisions.

use crate::{
    model::Statement,
    pipeline::{RevisionId, StatementId, revision::ProgramRevision},
};

/// The statement versions and revisions of a pipeline.
///
/// Every entry has an id, which is its number among all the entries of its kind that the arena
/// ever got. An id is given once.
/// A revision refers only to statement versions that were added before it.
///
/// The arena loses entries at its ends only:
/// [rewind](Self::rewind) removes the newest, and [forget_before](Self::forget_before) the
/// oldest. The ids of the entries that stay are as they were.
#[derive(Debug, Default)]
pub(super) struct Arena {
    /// The ids of the oldest entries that the arena still has.
    first: ArenaMark,
    /// The statement versions, including the replaced and removed ones.
    statements: Vec<Statement>,
    /// The revisions, in the order they were created.
    revisions: Vec<ProgramRevision>,
}

/// A position in a pipeline's arena: the ids that its next entries get.
///
/// The entries with smaller ids were added before the mark was taken,
/// and the others after it.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArenaMark {
    /// The id of the next statement version.
    statements: usize,
    /// The id of the next revision.
    revisions: usize,
}

impl Arena {
    /// Returns the statement version with the given id.
    pub(super) fn statement(&self, id: StatementId) -> &Statement {
        &self.statements[id.index() - self.first.statements]
    }

    /// Returns the revision with the given id.
    pub(super) fn revision(&self, id: RevisionId) -> &ProgramRevision {
        &self.revisions[id.index() - self.first.revisions]
    }

    /// Returns the revision with the given id mutably.
    pub(super) fn revision_mut(&mut self, id: RevisionId) -> &mut ProgramRevision {
        &mut self.revisions[id.index() - self.first.revisions]
    }

    /// Adds a statement version, and returns its id.
    pub(super) fn intern(&mut self, statement: Statement) -> StatementId {
        let id = self.first.statements + self.statements.len();
        self.statements.push(statement);

        StatementId(u32::try_from(id).expect("statement counts stay below u32"))
    }

    /// Adds a revision, and returns its id.
    pub(super) fn push_revision(&mut self, revision: ProgramRevision) -> RevisionId {
        let id = self.first.revisions + self.revisions.len();
        self.revisions.push(revision);

        RevisionId::new(u32::try_from(id).expect("revision counts stay below u32"))
    }

    /// Returns every statement version that the arena has.
    pub(super) fn statements(&self) -> impl Iterator<Item = &Statement> {
        self.statements.iter()
    }

    /// Returns the number of statement versions that the arena has.
    #[cfg(test)]
    pub(super) fn statement_count(&self) -> usize {
        self.statements.len()
    }

    /// Returns the arena's position now.
    pub(super) fn mark(&self) -> ArenaMark {
        ArenaMark {
            statements: self.first.statements + self.statements.len(),
            revisions: self.first.revisions + self.revisions.len(),
        }
    }

    /// Removes every statement version and revision added since `mark` was taken.
    ///
    /// Their ids are given again to the entries added next.
    pub(super) fn rewind(&mut self, mark: ArenaMark) {
        self.statements
            .truncate(mark.statements - self.first.statements);
        self.revisions
            .truncate(mark.revisions - self.first.revisions);
    }

    /// Removes every statement version and revision added before `mark` was taken.
    ///
    /// The entries that stay keep their ids, and must not refer to a removed one.
    pub(super) fn forget_before(&mut self, mark: ArenaMark) {
        self.statements
            .drain(..mark.statements - self.first.statements);
        self.revisions
            .drain(..mark.revisions - self.first.revisions);
        self.first = mark;
    }
}
