//! The report of a run as one JSON document.
//!
//! A [ReportDocument] combines the telemetry that a [Recorder] aggregated with the
//! [RunFacts] of a finished run.

mod run_facts;

pub(crate) use self::run_facts::{ErrorCount, PredicateSize, RunFacts};

use nemo::telemetry::Recorder;
use serde::Serialize;

/// The JSON document that `--report json` writes.
///
/// Times are in nanoseconds and sizes in bytes throughout.
#[derive(Debug, Serialize)]
pub(crate) struct ReportDocument<'a> {
    /// The document's title.
    pub(crate) title: &'a str,
    /// The facts of the finished run.
    pub(crate) run: &'a RunFacts,
    /// The recorded telemetry.
    pub(crate) telemetry: &'a Recorder,
}

impl ReportDocument<'_> {
    /// Returns the document as JSON.
    pub(crate) fn json(&self) -> String {
        serde_json::to_string(self).expect("a document serializes")
    }
}
