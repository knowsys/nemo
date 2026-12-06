//! Revisions: versions of the program, each a list of live statements.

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
    /// The name of the stage that made the revision, or `"written"` for the written program.
    pub stage: &'static str,
    /// The program's text, which parses back to the same program,
    /// except for an internal import option, `skip_checked`, that no program can write.
    /// It lists the columns that the import reads without storing them, as positions counted
    /// from 1.
    pub text: String,
}

/// One revision: the program as a list of live statement versions.
#[derive(Debug)]
pub(crate) struct ProgramRevision {
    /// The stage that produced it, or `None` for the written revision.
    pub(crate) stage: Option<&'static str>,
    /// The application of a stage that wrote it, with the stage's record,
    /// or `None` for a revision that no stage of a stage list wrote.
    pub(crate) application: Option<StageApplication>,
    /// The live statements, in program order.
    pub(crate) statements: Vec<StatementId>,
}
