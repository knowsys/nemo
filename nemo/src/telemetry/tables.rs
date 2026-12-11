//! The tables of the engine's accounting: the time that plan execution spent,
//! and the work that it counted.
//!
//! The tables list the rows in the order and under the names that all reports use.

use nemo_physical::plan::{PhaseTimings, WorkCounts};
use serde::{Serialize, Serializer, ser::SerializeMap};

use crate::telemetry::EngineStatistics;

/// One named number of a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamedCount {
    /// The number's name, under which reports show it.
    pub name: &'static str,
    /// The number.
    pub value: u64,
}

impl NamedCount {
    /// Creates a named number.
    pub(crate) const fn new(name: &'static str, value: u64) -> Self {
        Self { name, value }
    }
}

/// Named numbers serialized as one JSON object, in their order.
#[derive(Debug, Clone, Copy)]
pub struct NamedCounts<'a>(pub &'a [NamedCount]);

impl Serialize for NamedCounts<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for count in self.0 {
            map.serialize_entry(count.name, &count.value)?;
        }

        map.end()
    }
}

/// The phase table, which lists the time that plan execution spent, phase by phase.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PhaseTable(Vec<NamedCount>);

impl PhaseTable {
    /// Returns the table of the phases of plan execution, followed by its total.
    pub(crate) fn of_execution(timings: &PhaseTimings) -> Self {
        let mut rows = Self::named(timings);
        rows.push(NamedCount::new("total", timings.total));
        Self(rows)
    }

    /// Returns the table of the phases of a whole run.
    ///
    /// It lists the phases of plan execution, the time spent outside them (`glue`),
    /// the rest of the rule applications (`plan`), and the storing and consolidating around
    /// them.
    pub fn of_run(timings: &EngineStatistics) -> Self {
        let execution = &timings.execution;
        let mut rows = Self::named(execution);
        rows.extend([
            NamedCount::new("glue", Self::glue(execution)),
            NamedCount::new("plan", timings.apply.saturating_sub(execution.total)),
            NamedCount::new("store", timings.store),
            NamedCount::new("consolidate", timings.consolidate),
        ]);
        Self(rows)
    }

    /// Returns the phases that the executor names, in order.
    ///
    /// `setup` is measured within `join`.
    fn named(timings: &PhaseTimings) -> Vec<NamedCount> {
        vec![
            NamedCount::new("order", timings.order),
            NamedCount::new("join", timings.join),
            NamedCount::new("setup", timings.setup),
            NamedCount::new("merge", timings.merge),
            NamedCount::new("build", timings.build),
            NamedCount::new("encode", timings.encode),
        ]
    }

    /// Returns the time that plan execution spent outside the named phases,
    /// such as in block lookup, projections and result assembly.
    ///
    /// `setup` is left out of the sum, since it is measured within `join`.
    fn glue(timings: &PhaseTimings) -> u64 {
        timings.total.saturating_sub(
            timings.order + timings.join + timings.merge + timings.build + timings.encode,
        )
    }

    /// Returns the rows, in order.
    pub fn rows(&self) -> &[NamedCount] {
        &self.0
    }
}

/// The work table, which lists what plan execution counted, with the peak buffer size last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkTable(Vec<NamedCount>);

impl WorkTable {
    /// Returns the table of the counters of plan execution.
    pub(crate) fn of_execution(counts: &WorkCounts) -> Self {
        let mut rows = Self::counted(counts);
        rows.push(NamedCount::new("buffer", counts.buffer_bytes));
        Self(rows)
    }

    /// Returns the table of the counters of a whole run:
    /// those of plan execution, then the engine's own.
    pub fn of_run(timings: &EngineStatistics) -> Self {
        let mut rows = Self::counted(&timings.counts);
        rows.extend([
            NamedCount::new("consolidated", timings.consolidated_rows),
            NamedCount::new("storedOrders", timings.stored_orders),
            NamedCount::new("buffer", timings.counts.buffer_bytes),
        ]);
        Self(rows)
    }

    /// Returns the counters that the executor keeps, in order.
    fn counted(counts: &WorkCounts) -> Vec<NamedCount> {
        vec![
            NamedCount::new("joins", counts.joins),
            NamedCount::new("blocks", counts.blocks),
            NamedCount::new("rows", counts.rows),
            NamedCount::new("arrangements", counts.arrangements),
            NamedCount::new("arrangedRows", counts.arranged_rows),
        ]
    }

    /// Returns the rows, in order.
    pub fn rows(&self) -> &[NamedCount] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns the rows of a table as pairs of name and number.
    fn pairs(rows: &[NamedCount]) -> Vec<(&'static str, u64)> {
        rows.iter().map(|count| (count.name, count.value)).collect()
    }

    /// Returns an accounting with every number distinct, so that a row swapped with another
    /// shows.
    fn timings() -> EngineStatistics {
        EngineStatistics {
            read: 9,
            execution: PhaseTimings {
                order: 11,
                join: 12,
                setup: 13,
                merge: 14,
                build: 15,
                encode: 16,
                total: 100,
            },
            apply: 150,
            store: 17,
            consolidate: 18,
            consolidated_rows: 19,
            stored_orders: 22,
            counts: WorkCounts {
                joins: 31,
                blocks: 34,
                rows: 35,
                arrangements: 20,
                arranged_rows: 21,
                buffer_bytes: 36,
            },
        }
    }

    /// A run's phase table adds the glue, the plan, and the storing and consolidating
    /// to the phases of plan execution.
    #[test]
    fn the_run_phases_add_the_glue_and_the_engine_transformations() {
        let table = PhaseTable::of_run(&timings());

        // The glue leaves `setup` out of the sum, since it is measured within `join`.
        assert_eq!(
            pairs(table.rows()),
            [
                ("order", 11),
                ("join", 12),
                ("setup", 13),
                ("merge", 14),
                ("build", 15),
                ("encode", 16),
                ("glue", 32),
                ("plan", 50),
                ("store", 17),
                ("consolidate", 18),
            ]
        );
    }

    /// The phase table of plan execution ends with its total.
    #[test]
    fn the_execution_phases_end_with_their_total() {
        let table = PhaseTable::of_execution(&timings().execution);
        assert_eq!(table.rows().len(), 7);
        assert_eq!(pairs(table.rows())[6], ("total", 100));
    }

    /// Both work tables end with the peak buffer size,
    /// and the run's table adds the engine's counters before it.
    #[test]
    fn the_work_tables_keep_the_buffer_last() {
        let execution = WorkTable::of_execution(&timings().counts);
        assert_eq!(
            pairs(execution.rows()),
            [
                ("joins", 31),
                ("blocks", 34),
                ("rows", 35),
                ("arrangements", 20),
                ("arrangedRows", 21),
                ("buffer", 36),
            ]
        );
        let run = WorkTable::of_run(&timings());
        assert_eq!(run.rows()[..5], execution.rows()[..5]);
        assert_eq!(
            pairs(&run.rows()[5..]),
            [("consolidated", 19), ("storedOrders", 22), ("buffer", 36)]
        );
    }
}
