//! The engine's cumulative accounting of its reasoning.

use nemo_physical::plan::{PhaseTimings, WorkCounts};

/// The cumulative accounting of an engine's reasoning: where the time went, and the work done.
///
/// Times are in nanoseconds.
#[derive(Debug, Default, Clone, Copy)]
pub struct EngineStatistics {
    /// The time spent reading the imports, summed over the runs.
    pub read: u64,
    /// The time spent inside plan executions, by phase.
    pub execution: PhaseTimings,
    /// The time of whole rule applications.
    ///
    /// The difference from `execution.total` is plan construction
    /// and other per-application work outside plan execution.
    pub apply: u64,
    /// The time spent storing derived rows into their tables.
    pub store: u64,
    /// The time spent merging the facts that separate steps stored, between iterations.
    pub consolidate: u64,
    /// The number of rows that those merges rewrote.
    ///
    /// This is the write amplification behind the [consolidate](Self::consolidate) time.
    pub consolidated_rows: u64,
    /// The number of column orders in which the predicates' facts are stored,
    /// summed over the predicates.
    pub stored_orders: u64,
    /// The work counters, summed over all plan executions.
    pub counts: WorkCounts,
}
