//! The JSON report document of a run.
//!
//! The document combines the run's facts, such as its stage times and counts,
//! with the recorded telemetry.

use std::time::Duration;

use nemo::{engine::Engine, telemetry::Recorder};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    report::{ErrorCount, PredicateSize, ReportDocument, RunFacts},
    run::{Run, Times},
    stdout,
};

impl Run<'_> {
    /// Returns the run's title, which lists the program paths as they were given.
    fn title(&self) -> String {
        let names: Vec<String> = self
            .arguments
            .programs
            .iter()
            .map(|path| path.display().to_string())
            .collect();
        names.join(", ")
    }

    /// Returns the facts of the finished run for the report document.
    ///
    /// These are the stage times, the counts of facts and rule applications, the memory,
    /// the reasoning timings, the dropped rows, the size of each predicate,
    /// and the program's text after each transformation.
    fn facts(&self, engine: &Engine, times: Times) -> RunFacts {
        let nanos = |duration: Duration| u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
        let errors = engine
            .evaluation_error_counts()
            .iter()
            .map(|(kind, count)| ErrorCount {
                kind: kind.to_string(),
                count,
            })
            .collect();
        // A predicate whose rows cannot be counted is left out,
        // for example one that is not kept in full.
        let predicates = engine
            .predicates()
            .into_iter()
            .filter_map(|info| {
                let rows = engine.row_count(&info.name).ok()?;
                Some(PredicateSize {
                    name: info.name,
                    columns: info.arity,
                    rows: rows as u64,
                })
            })
            .collect();
        RunFacts {
            parse: nanos(times.parse),
            program: nanos(times.program),
            read: nanos(times.read),
            reason: nanos(times.reason),
            export: nanos(times.export),
            total: nanos(times.total),
            trace: self.arguments.traces().then(|| nanos(times.trace)),
            input: engine.input_fact_count() as u64,
            derived: engine.derived_fact_count() as u64,
            applications: engine.rule_application_count(),
            memory: engine.memory_bytes() as u64,
            timings: engine.statistics(),
            errors,
            predicates,
            programs: engine.program_revisions(),
        }
    }

    /// Writes the report document of the finished run to standard output as JSON.
    ///
    /// `times` are the run's stage times,
    /// and `recorder` is the recorder of the run's telemetry.
    pub(super) fn document(
        &self,
        engine: &Engine,
        times: Times,
        recorder: &Recorder,
    ) -> Result<(), Diagnostic> {
        let title = self.title();
        let facts = self.facts(engine, times);
        let document = ReportDocument {
            title: &title,
            run: &facts,
            telemetry: recorder,
        };
        stdout::write(&format!("{}\n", document.json()))
    }
}
