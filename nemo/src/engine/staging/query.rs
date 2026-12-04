//! Running a query program on the engine's stores, in place of the loaded program,
//! and undoing it.
//!
//! A node query is answered by a program of its own, which reads the stored tables of the
//! loaded program and derives into tables of its own.
//! The program is staged and translated as a loaded program is,
//! with the stored predicates that it reads as predicates whose rows no statement shows,
//! which only rule bodies read.
//! Its input rows are stored, and the engine reasons with the query program and a run state of
//! its own in place of the loaded ones, leaving the stored tables of the loaded program as they
//! are.
//! The predicates that the caller reads are read, and everything is undone:
//! the loaded program and its run state come back,
//! the tables that the query program registered are dropped,
//! and the pipeline forgets the query program's statements and reports.
//! The arrangements that the run built of the stored tables stay,
//! as do the values that it added to the dictionary.
//!
//! A query program never suspends: the requests that its imports and bound imports need are
//! sent through the engine's client, and it fails without one.

use std::{
    collections::{HashMap, HashSet},
    mem,
    ops::ControlFlow,
    sync::Arc,
};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
    trie::RowBuffer,
    value::{DataValue, Type},
};

use crate::{
    engine::{
        Engine,
        evaluate::{extensional::ExtensionalOrigin, run_state::RunState},
        loaded::LoadedProgram,
        remote::{LoadKind, LoadMarks, SuspendedLoad},
        staging::{
            Staged, refuse_unstable,
            translate::{StagedProgram, Translated, TranslatedProgram},
        },
        stores::{Registered, decode_stored},
        written::WrittenProgram,
    },
    model::{Program, Statement},
    telemetry::SinkSlot,
    trace::query::Pagination,
};

/// A program that answers a node query.
#[derive(Debug, Default)]
pub(in crate::engine) struct QueryProgram {
    /// The program's statements.
    pub(in crate::engine) statements: Vec<Statement>,
    /// The resolved names of the stored predicates that the program reads.
    ///
    /// Only rule bodies read them, so no stage can rewrite what gives them their rows.
    pub(in crate::engine) stored: Vec<String>,
    /// The rows that the program's input predicates get.
    pub(in crate::engine) inputs: Vec<InputRows>,
}

/// The rows of one input predicate of a query program.
#[derive(Debug)]
pub(in crate::engine) struct InputRows {
    /// The predicate's name, as the program writes it.
    pub(in crate::engine) predicate: String,
    /// The predicate's number of columns.
    pub(in crate::engine) arity: usize,
    /// The rows, encoded by the engine's dictionary.
    pub(in crate::engine) rows: Vec<Vec<StorageValue>>,
}

/// What to read of a predicate of a query program once it ran.
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) enum Reading {
    /// The number of its facts and a slice of them.
    Page(Pagination),
    /// The number of its facts and all of them.
    All,
}

/// A predicate of a query program to read once the program ran, and what to read of it.
#[derive(Debug, Clone)]
pub(in crate::engine) struct ReadRequest {
    /// The predicate's name, as the program writes it.
    pub(in crate::engine) predicate: String,
    /// What to read of it.
    pub(in crate::engine) reading: Reading,
}

/// What was read of a predicate of a query program.
#[derive(Debug)]
pub(in crate::engine) struct PredicateReading {
    /// The number of its facts.
    pub(in crate::engine) total: usize,
    /// The facts that were asked for, in the order of their encoded values.
    pub(in crate::engine) rows: Vec<Vec<StorageValue>>,
}

/// The state of the user's session that a query program sets aside while it is staged,
/// translated and run, so that nothing of it changes that state.
struct HeldSession {
    /// The loaded program.
    loaded: Option<LoadedProgram>,
    /// The run state of the loaded program, with the instant of the next loading method.
    run: RunState,
    /// The sink of the telemetry events.
    telemetry: SinkSlot,
}

impl Engine {
    /// Runs a query program on the engine's stores, and returns what `reads` asks for of its
    /// predicates, each given by its name as the program writes it.
    ///
    /// The loaded program, the run state and the telemetry sink are set aside before the
    /// query program is staged, and come back afterwards.
    /// Afterwards the engine is as before, but for the arrangements and dictionary values
    /// that the run added (see the module documentation).
    /// No method may be suspended, since the query program would take its place.
    ///
    /// # Errors
    ///
    /// Returns the first problem of staging, translating or reasoning,
    /// [NO_CLIENT](crate::codes::NO_CLIENT) if the program needs data from the network and the
    /// engine has no client,
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) if the engine's cancel token stops a
    /// wait for it.
    pub(in crate::engine) fn run_query_program(
        &mut self,
        program: QueryProgram,
        reads: &[ReadRequest],
    ) -> Result<Vec<PredicateReading>, Diagnostic> {
        assert!(
            self.suspension.is_none(),
            "a node query refuses while a method is suspended"
        );
        let marks = LoadMarks {
            reports: self.pipeline.mark_reports(),
            program_reports: self.pipeline.mark_reports(),
            statements: self.pipeline.mark(),
        };
        let checkpoint = self.checkpoint();
        let read_only: HashSet<TableId> = self
            .stores
            .predicates
            .values()
            .map(|registered| registered.table)
            .chain(self.translation.scratch.values().copied())
            .collect();

        // The query program's input rows are stored at `start`, and it runs after them,
        // in the context of the last run of the loaded program.
        let start = self.run.step.max(1);
        let run = RunState {
            step: start + 1,
            next_context: Some(self.run.contexts.latest()),
            read_only,
            ..RunState::default()
        };
        let held = HeldSession {
            loaded: self.loaded.take(),
            run: mem::replace(&mut self.run, run),
            telemetry: mem::take(&mut self.settings.telemetry),
        };

        let outcome =
            self.evaluate_query_program(program, reads, start, held.loaded.as_ref(), marks);

        self.loaded = held.loaded;
        self.run = held.run;
        self.settings.telemetry = held.telemetry;
        self.roll_back(checkpoint);
        self.pipeline.take_reports(marks.reports);
        self.pipeline.rewind(marks.statements);
        outcome
    }

    /// Stages, translates and runs a query program, and reads its predicates,
    /// leaving what it registered for the caller to undo.
    ///
    /// `loaded` is the loaded program, which the engine has set aside.
    fn evaluate_query_program(
        &mut self,
        program: QueryProgram,
        reads: &[ReadRequest],
        start: u64,
        loaded: Option<&LoadedProgram>,
        marks: LoadMarks,
    ) -> Result<Vec<PredicateReading>, Diagnostic> {
        let QueryProgram {
            statements,
            stored,
            inputs,
        } = program;
        if let Some(loaded) = loaded {
            self.seed_stored(loaded, &stored);
        }
        for input in inputs {
            self.register_input(input, Revision(start));
        }

        // The parameters of the query program's copies of written statements have the values
        // that the loaded program's load gave them.
        let written = self.pipeline.load(Program::new(statements));
        let parameters = self.translation.globals.clone();
        let label_types = self.translation.label_types.clone();
        let stages = self.stages_with(&parameters, label_types, written);
        let revision = self.pipeline.apply(&stages, written);

        // The query program's statements have the spans of the written statements that they
        // copy or stand for, so its problems are presented as problems of these.
        let presented = loaded
            .map(|loaded| WrittenProgram::new(&self.pipeline, loaded.written.revision(), revision));
        let staged = Staged { written, revision };
        self.run_staged_query(staged, parameters, start, reads, marks)
            .map_err(|problem| match &presented {
                Some(presented) => presented.present(problem),
                None => problem,
            })
    }

    /// Translates and runs a staged query program, whose input rows are stored at the
    /// revision `start` and whose parameters have the given values, and reads its predicates.
    fn run_staged_query(
        &mut self,
        staged: Staged,
        parameters: HashMap<String, DataValue>,
        start: u64,
        reads: &[ReadRequest],
        marks: LoadMarks,
    ) -> Result<Vec<PredicateReading>, Diagnostic> {
        let revision = staged.revision;
        let staged_program = StagedProgram {
            query: true,
            ..self.staged_program(&staged)
        };
        let translated =
            self.translate_query_program(staged, parameters, &staged_program, marks)?;

        // The program's own facts are stored at the revision of its input rows, before its run.
        self.store_input(translated.facts, Revision(start), ExtensionalOrigin::Load);

        self.run.last_applied = vec![0; translated.compiled.rules.len()];
        self.loaded = Some(LoadedProgram {
            written: staged_program.written,
            revision,
            compiled: Arc::new(translated.compiled),
        });

        let progress = self.start_reason();
        let reasoned = self.complete(progress);
        // A wait that the cancel token stopped leaves the run suspended.
        self.abandon();
        reasoned.map(|()| {
            reads
                .iter()
                .map(|read| self.read_query_predicate(&read.predicate, read.reading))
                .collect()
        })
    }

    /// Starts the type analysis of the stored predicates that a query program reads from
    /// what their tables hold: the column types that the loaded program inferred for them.
    fn seed_stored(&mut self, loaded: &LoadedProgram, stored: &[String]) {
        for predicate in stored {
            let Some(registered) = self.stores.predicates.get(predicate) else {
                continue;
            };
            let Some(inferred) = loaded.compiled.column_types.get(&registered.table) else {
                continue;
            };

            let seeds = self
                .translation
                .seeds
                .entry(registered.table)
                .or_insert_with(|| vec![Type::EMPTY; inferred.len()]);
            for (seed, inferred) in seeds.iter_mut().zip(inferred) {
                *seed = seed.union(inferred);
            }
        }
    }

    /// Registers an input predicate of a query program, stores its rows at `revision`,
    /// and starts its type analysis from the types of their values.
    ///
    /// No statement gives the predicate rows, so the translation finds it registered,
    /// as it finds a stored predicate.
    fn register_input(&mut self, input: InputRows, revision: Revision) {
        let InputRows {
            predicate,
            arity,
            rows,
        } = input;
        // An input predicate is stored whole, with a table column for each argument.
        let table = self.stores.manager.register(predicate.clone(), arity);
        self.stores.predicates.insert(
            predicate,
            Registered {
                table,
                width: arity,
            },
        );

        let mut seeds = vec![Type::EMPTY; arity];
        let mut buffer = RowBuffer::new(arity);
        for row in &rows {
            for (seed, &value) in seeds.iter_mut().zip(row) {
                let value = decode_stored(&self.stores.dictionary, value);
                *seed = seed.union(&Type::of_value(value));
            }
            buffer.push_row(row);
        }
        self.translation.seeds.insert(table, seeds);
        self.store_input([(table, buffer)], revision, ExtensionalOrigin::Load);
    }

    /// Translates a staged query program, sending the requests of its imports through the
    /// engine's client.
    fn translate_query_program(
        &mut self,
        staged: Staged,
        parameters: HashMap<String, DataValue>,
        program: &StagedProgram,
        marks: LoadMarks,
    ) -> Result<TranslatedProgram, Diagnostic> {
        let mut load = SuspendedLoad::new(LoadKind::Load, staged, parameters, marks);
        loop {
            let checkpoint = self.checkpoint();
            let preloaded = vec![false; program.statements.len()];
            match self.translate(&mut load, program, preloaded, checkpoint)? {
                Translated::Done(translated) => return Ok(*translated),
                Translated::Unstable(unstable) => return Err(refuse_unstable(&unstable)),
                Translated::Missing(missing) => {
                    load.add_requests(missing, &mut self.request_ids);
                    let pending = load.slots.pending().collect();
                    let responses = self
                        .fetch_with_client(pending)
                        .map_err(|unanswered| unanswered.diagnostic())?;
                    for (id, response) in responses {
                        load.slots.respond(id.0, response);
                    }
                    load.take_responses();
                }
            }
        }
    }

    /// Reads a predicate of the query program that ran, as `reading` asks.
    fn read_query_predicate(&mut self, predicate: &str, reading: Reading) -> PredicateReading {
        let registered = *self
            .stores
            .predicates
            .get(predicate)
            .expect("the query program registers the predicates it is read for");
        let range = Revision(0)..Revision(self.run.step);
        let identity = ColumnOrder::identity(registered.width);
        let total = self
            .stores
            .manager
            .row_count(registered.table, range.clone());
        let (start, count) = match reading {
            Reading::Page(Pagination { start, count }) => (start, count),
            Reading::All => (0, usize::MAX),
        };

        let mut rows: Vec<Vec<StorageValue>> = Vec::new();
        if count == 0 {
            return PredicateReading { total, rows };
        }
        self.stores
            .manager
            .ensure_order(registered.table, range.clone(), &identity);
        self.stores
            .manager
            .for_each_row_from(registered.table, range, &identity, start, |row| {
                rows.push(row.to_vec());
                if rows.len() < count {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            });

        PredicateReading { total, rows }
    }
}
