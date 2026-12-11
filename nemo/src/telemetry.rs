//! Execution telemetry: the events that the engine emits, and the sinks that consume them.
//!
//! As it reads imports and reasons, the engine emits [EngineEvent]s into the [EventSink]
//! installed with [Engine::set_telemetry](crate::engine::Engine::set_telemetry).
//! Nothing is emitted while no sink is installed.
//! Two sinks are ready-made:
//! - The [Recorder] aggregates the events into statistics and curves over the run,
//!   which it writes as JSON snapshots.
//! - The [LogSink] emits each event as a `tracing` event under the [TARGET] target,
//!   where a `tracing` subscriber receives it along with the engine's log lines.
//!
//! The [PhaseTable] and the [WorkTable] list the engine's accounting under the names that the
//! recorder's snapshots use, for other reports of a run to use the same.
//!
//! The events and tables use the engine's own words:
//! - A *run* is one call of [reason](crate::engine::Engine::reason) to its end.
//!   It evaluates the rules in *strata*, groups of rules that are evaluated one after
//!   another.
//!   An *iteration* applies each rule of a stratum without an existential head once,
//!   and then, if these derived nothing, each rule with an existential head once;
//!   the stratum is done after an iteration that derives nothing.
//! - A *step* numbers the rule applications of an engine in order; step 0 is the input facts.
//! - A rule application runs a *plan*, the joins and computations of one rule.
//!   *Plan execution* is the time inside the plan, by phase; the *glue* is the time between
//!   the phases.
//!   After the plan, the derived facts are *stored*, and between iterations the facts that
//!   separate steps stored are *consolidated* into one block.
//! - A predicate's facts are stored sorted; a *column order* is one such sorting,
//!   and a predicate can be stored in several, one for each order that a join reads.
//! - A rule body is joined in a *variable order*.
//!   A *semi-naive variant* of an application reads, for one body atom, its *delta atom*,
//!   only the facts stored since the rule's last application.
//!
//! A sink can be installed on the engine directly, without a `tracing` subscriber:
//!
//! ```
//! use std::sync::Arc;
//! use nemo::{engine::Engine, model::Program, telemetry::Recorder};
//!
//! let (program, diagnostics) = Program::parse(
//!     "edge(1, 2) . edge(2, 3) .
//!      reach(?x, ?y) :- edge(?x, ?y) .
//!      reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
//! );
//! assert!(diagnostics.is_empty());
//!
//! let recorder = Arc::new(Recorder::new());
//! let mut engine = Engine::new();
//! engine.set_telemetry(recorder.clone());
//! engine.set_program(program).expect("the program is set");
//! recorder.set_rules(engine.compiled_rules());
//! engine.reason()?;
//!
//! let snapshot = recorder.snapshot_json();
//! assert!(snapshot.contains("\"fixpoint\":true"));
//! assert!(snapshot.contains("reach(?x, ?y)"));
//! # Ok::<(), nemo::diagnostics::Diagnostic>(())
//! ```

mod event;
mod event_sink;
mod recorder;
mod sink_slot;
mod stream;
mod tables;
mod timings;

pub use self::{
    event::EngineEvent,
    event_sink::EventSink,
    recorder::{Recorder, RuleSummary},
    stream::{LogSink, TARGET},
    tables::{NamedCount, NamedCounts, PhaseTable, WorkTable},
    timings::EngineStatistics,
};
pub use nemo_physical::stopwatch::Stopwatch;

pub(crate) use self::sink_slot::SinkSlot;
