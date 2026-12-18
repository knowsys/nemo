//! The facts about a finished run that the engine's events do not give.

use serde::{Serialize, Serializer};

use nemo::{
    pipeline::RevisionText,
    telemetry::{EngineStatistics, NamedCounts, PhaseTable, WorkTable},
};

/// The facts about a run of a program that exist only once it is over.
///
/// A run here is the parsing, setting, reading, reasoning and exporting of one program.
/// The facts are the wall times of these parts, the final sizes,
/// and the row counts of the predicates.
/// They are the part of the [document](crate::report::ReportDocument)
/// beside the recorder's snapshot.
/// Times are in nanoseconds and sizes in bytes.
#[derive(Debug, Clone, Default)]
pub(crate) struct RunFacts {
    /// The wall time of reading and parsing the programs.
    pub(crate) parse: u64,
    /// The wall time of setting the program.
    pub(crate) program: u64,
    /// The wall time of reading the imports.
    pub(crate) read: u64,
    /// The wall time of reasoning to the fixpoint, apart from reading the imports.
    pub(crate) reason: u64,
    /// The wall time of writing the exports.
    pub(crate) export: u64,
    /// The wall time of the run, from its start until its results are written.
    pub(crate) total: u64,
    /// The wall time of tracing, if the run traced.
    ///
    /// A trace follows the results, so the total does not include it.
    pub(crate) trace: Option<u64>,
    /// The number of input facts.
    pub(crate) input: u64,
    /// The number of new facts derived beyond the input facts.
    pub(crate) derived: u64,
    /// The number of rule applications,
    /// as the engine [counts them](nemo::engine::Engine::rule_application_count).
    pub(crate) applications: u64,
    /// The bytes used by the stored tables and the dictionary.
    pub(crate) memory: u64,
    /// The engine's cumulative accounting of its reasoning.
    pub(crate) timings: EngineStatistics,
    /// The evaluation errors by kind, for the kinds that occurred.
    pub(crate) errors: Vec<ErrorCount>,
    /// The stored predicates.
    pub(crate) predicates: Vec<PredicateSize>,
    /// The program as written, and after every transformation that changed it, in order.
    pub(crate) programs: Vec<RevisionText>,
}

/// The evaluation errors of one kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ErrorCount {
    /// The kind's name.
    pub(crate) kind: String,
    /// The number of rows that errors of this kind dropped.
    pub(crate) count: u64,
}

/// The size of one stored predicate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct PredicateSize {
    /// The predicate's name.
    pub(crate) name: String,
    /// Its number of columns.
    pub(crate) columns: usize,
    /// Its number of rows.
    pub(crate) rows: u64,
}

/// The wall times of the parts of a run, as the document nests them.
#[derive(Serialize)]
struct StageTimes {
    /// The wall time of reading and parsing the programs.
    parse: u64,
    /// The wall time of setting the program.
    program: u64,
    /// The wall time of reading the imports.
    read: u64,
    /// The wall time of reasoning to the fixpoint, apart from reading the imports.
    reason: u64,
    /// The wall time of writing the exports.
    export: u64,
    /// The wall time of the run, from its start until its results are written.
    total: u64,
    /// The wall time of tracing, if the run traced.
    #[serde(skip_serializing_if = "Option::is_none")]
    trace: Option<u64>,
}

/// The facts as the document lays them out.
#[derive(Serialize)]
struct FactsView<'a> {
    /// The wall times of the parts of the run.
    stages: StageTimes,
    /// The number of input facts.
    input: u64,
    /// The number of new facts derived beyond the input facts.
    derived: u64,
    /// The number of rule applications.
    applications: u64,
    /// The bytes used by the stored tables and the dictionary.
    memory: u64,
    /// The phase table of the run.
    phases: NamedCounts<'a>,
    /// The work table of the run.
    counts: NamedCounts<'a>,
    /// The evaluation errors by kind.
    errors: &'a [ErrorCount],
    /// The stored predicates.
    predicates: &'a [PredicateSize],
    /// The program as written, and after every transformation that changed it.
    programs: &'a [RevisionText],
}

impl Serialize for RunFacts {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let phases = PhaseTable::of_run(&self.timings);
        let counts = WorkTable::of_run(&self.timings);

        FactsView {
            stages: StageTimes {
                parse: self.parse,
                program: self.program,
                read: self.read,
                reason: self.reason,
                export: self.export,
                total: self.total,
                trace: self.trace,
            },
            input: self.input,
            derived: self.derived,
            applications: self.applications,
            memory: self.memory,
            phases: NamedCounts(phases.rows()),
            counts: NamedCounts(counts.rows()),
            errors: &self.errors,
            predicates: &self.predicates,
            programs: &self.programs,
        }
        .serialize(serializer)
    }
}

#[cfg(test)]
mod tests {
    use nemo_physical::plan::{PhaseTimings, WorkCounts};

    use super::*;

    /// Returns an error count.
    fn error(kind: &str, count: u64) -> ErrorCount {
        ErrorCount {
            kind: kind.to_owned(),
            count,
        }
    }

    /// Returns a predicate size.
    fn size(name: &str, columns: usize, rows: u64) -> PredicateSize {
        PredicateSize {
            name: name.to_owned(),
            columns,
            rows,
        }
    }

    /// Returns a program text.
    fn text(transformation: &'static str, text: &str) -> RevisionText {
        RevisionText {
            transformation,
            text: text.to_owned(),
        }
    }

    /// The facts serialize with their sections: the wall times, the counts, the errors,
    /// the predicates and the programs.
    #[test]
    fn facts_serialize_their_sections() {
        let mut facts = RunFacts {
            parse: 1,
            total: 5,
            derived: 7,
            ..RunFacts::default()
        };
        facts.errors.push(error("division by zero", 2));
        facts.predicates.push(size("p", 2, 9));
        facts.programs.push(text("written", "p(1) .\n"));
        let out = serde_json::to_string(&facts).expect("the facts serialize");
        assert!(
            out.contains("\"programs\":[{\"transformation\":\"written\",\"text\":\"p(1) .\\n\"}]"),
            "{out}"
        );
        assert!(out.starts_with("{\"stages\":{\"parse\":1,"), "{out}");
        assert!(out.contains("\"derived\":7"), "{out}");
        assert!(
            out.contains("{\"kind\":\"division by zero\",\"count\":2}"),
            "{out}"
        );
        assert!(
            out.contains("{\"name\":\"p\",\"columns\":2,\"rows\":9}"),
            "{out}"
        );
    }

    /// The time of a trace is a stage after the total, which does not include it,
    /// and a run without a trace has no such stage.
    #[test]
    fn the_time_of_a_trace_is_a_stage_of_its_own() {
        let mut facts = RunFacts {
            export: 4,
            total: 10,
            ..RunFacts::default()
        };
        let stages = |facts: &RunFacts| {
            let out = serde_json::to_string(facts).expect("the facts serialize");
            let end = out.find('}').expect("the stages end");
            out[..=end].to_owned()
        };
        assert_eq!(
            stages(&facts),
            "{\"stages\":{\"parse\":0,\"program\":0,\"read\":0,\"reason\":0,\"export\":4,\
             \"total\":10}"
        );

        facts.trace = Some(3);
        assert_eq!(
            stages(&facts),
            "{\"stages\":{\"parse\":0,\"program\":0,\"read\":0,\"reason\":0,\"export\":4,\
             \"total\":10,\"trace\":3}"
        );
    }

    /// The facts serialize with every key in order, byte for byte.
    ///
    /// Readers of the JSON report rely on its shape.
    #[test]
    fn facts_keep_their_shape() {
        let facts = RunFacts {
            parse: 1,
            program: 2,
            read: 9,
            reason: 3,
            export: 4,
            total: 10,
            trace: None,
            input: 5,
            derived: 6,
            applications: 7,
            memory: 8,
            timings: EngineStatistics {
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
            },
            errors: vec![error("division by zero", 2)],
            predicates: vec![size("p", 2, 9), size("q", 1, 0)],
            programs: vec![
                text("written", "p(1) .\n"),
                text("sparql", "p(1) .\nq(1) .\n"),
            ],
        };
        let out = serde_json::to_string(&facts).expect("the facts serialize");
        assert_eq!(
            out,
            "{\"stages\":{\"parse\":1,\"program\":2,\"read\":9,\"reason\":3,\"export\":4,\
             \"total\":10},\"input\":5,\"derived\":6,\"applications\":7,\"memory\":8,\
             \"phases\":{\"order\":11,\"join\":12,\"setup\":13,\"merge\":14,\"build\":15,\
             \"encode\":16,\"glue\":32,\"plan\":50,\"store\":17,\"consolidate\":18},\
             \"counts\":{\"joins\":31,\"blocks\":34,\
             \"rows\":35,\"arrangements\":20,\"arrangedRows\":21,\"consolidated\":19,\
             \"storedOrders\":22,\"buffer\":36},\
             \"errors\":[{\"kind\":\"division by zero\",\"count\":2}],\
             \"predicates\":[{\"name\":\"p\",\"columns\":2,\"rows\":9},\
             {\"name\":\"q\",\"columns\":1,\"rows\":0}],\
             \"programs\":[{\"transformation\":\"written\",\"text\":\"p(1) .\\n\"},\
             {\"transformation\":\"sparql\",\"text\":\"p(1) .\\nq(1) .\\n\"}]}"
        );
    }
}
