//! Revisions: versions of the program, each a list of live statements.

use std::collections::HashSet;

use serde::Serialize;

use crate::pipeline::{StatementId, recovery::StageApplication};

/// The id of one revision of a pipeline's program.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RevisionId(u32);

impl RevisionId {
    /// Creates an id from its index.
    pub(crate) fn new(index: u32) -> Self {
        Self(index)
    }

    /// Returns the id as a number.
    pub(crate) fn index(self) -> usize {
        self.0 as usize
    }
}

/// The program of one revision as text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RevisionText {
    /// The name of the stage that made the revision, or `"loaded"` for a program as loaded.
    pub stage: &'static str,
    /// The program's text, which parses back to the same program,
    /// except for the option `skip_checked` of an import that reads columns without storing
    /// them, which no program can give.
    /// It lists those columns as argument positions, counted from 1.
    pub text: String,
}

/// One revision: the program as a list of live statement versions.
#[derive(Debug)]
pub(crate) struct ProgramRevision {
    /// The revision that this one was derived from, or `None` for a loaded revision.
    ///
    /// A merged revision is derived from its base.
    pub(crate) parent: Option<RevisionId>,
    /// The stage that produced it, or `None` for a loaded or merged revision.
    pub(crate) stage: Option<&'static str>,
    /// The application of a stage that wrote it, with the stage's record,
    /// or `None` for a revision that no stage of a stage list wrote.
    pub(crate) application: Option<StageApplication>,
    /// The live statements, in program order.
    pub(crate) statements: Vec<StatementId>,
    /// For a loaded or merged revision, the predicates that the stages over it keep whole
    /// beside its declared outputs, by resolved name
    /// (see [Commit::is_protected](crate::pipeline::Commit::is_protected)).
    ///
    /// It is empty for a revision that a stage wrote.
    pub(crate) kept: HashSet<String>,
    /// For a loaded or merged revision, whether the stages over it keep every column of every
    /// import (see [Commit::retains_import_columns](crate::pipeline::Commit::retains_import_columns)).
    ///
    /// It is false for a revision that a stage wrote.
    pub(crate) every_column: bool,
}
