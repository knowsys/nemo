//! The translation of a staged program for a loading method:
//! its validation in the engine's stores, and the reading of its input.
//!
//! A loading method changes the engine only if its translation is done.
//! It takes a [Checkpoint] before the translation,
//! and [translate](Engine::translate) returns the engine to it otherwise:
//! if the translation fails, if it needs remote resources that are not fetched yet,
//! or if it would have to read a stored import again.
//!
//! The written program of a staged program is validated first, in [ScratchStores],
//! so that its problems are reported against the statements as written
//! ([validate_written](Engine::validate_written)).

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::Dictionary,
    function::EvaluationContext,
    management::{TableId, TableManager},
    trie::RowBuffer,
    value::{DataValue, ErrorCounts, LabelTypes, Type},
};

use crate::{
    engine::{
        Engine,
        compile::{
            compiled::CompiledProgram,
            import_plan::Instability,
            translation::{
                InputReader, ReadingSetup, TranslationState, Validation, ValidationPurpose,
                ValidationSetup, ValidationStores, Validator,
            },
        },
        remote::{LoadKind, ResourceRequest, SuspendedLoad},
        staging::{Staged, refuse_unstable},
        stores::Registered,
        written::WrittenProgram,
    },
    model::Statement,
    pipeline::{RevisionId, StatementId},
};

/// Stores that a validation registers and encodes in, in place of the engine's,
/// so that the engine's stores stay as they were.
///
/// They are the engine's tables without their rows, a dictionary, registered predicates
/// and error counts.
pub(super) struct ScratchStores {
    /// The engine's tables, under their ids, without their rows.
    manager: TableManager,
    /// A dictionary separate from the engine's.
    dictionary: Dictionary,
    /// The registered predicates that the validation starts from.
    predicates: HashMap<String, Registered>,
    /// Error counts separate from the engine's.
    errors: ErrorCounts,
}

impl ScratchStores {
    /// Returns the predicates registered in these stores.
    fn into_predicates(self) -> HashMap<String, Registered> {
        self.predicates
    }
}

/// A staged program as a loading method translates it.
pub(super) struct StagedProgram {
    /// The revision that is compiled.
    pub(super) revision: RevisionId,
    /// The ids of the revision's statements, in program order.
    pub(super) ids: Vec<StatementId>,
    /// The revision's statements, in program order.
    pub(super) statements: Vec<Statement>,
    /// The written program, which diagnostics refer to.
    pub(super) written: WrittenProgram,
    /// The pipeline stages that changed the written program, in order.
    pub(super) stages: Vec<&'static str>,
    /// The written predicates that every pipeline stage kept whole,
    /// each with the number of columns that a written atom gives it by position.
    pub(super) whole: Vec<(String, usize)>,
    /// Whether the engine wrote the program to answer a node query,
    /// so that no validation of its own preceded the stages.
    pub(super) query: bool,
}

/// What a translation that is done leaves to store.
pub(super) struct TranslatedProgram {
    /// The compiled program.
    pub(super) compiled: CompiledProgram,
    /// The rows of the program's facts and imports, by table.
    pub(super) facts: HashMap<TableId, RowBuffer>,
    /// The rows given through [import_rows](crate::engine::Engine::import_rows) before the
    /// first load, by table.
    pub(super) imported: Vec<(TableId, RowBuffer)>,
}

/// How the translation of a staged program ended.
pub(super) enum Translated {
    /// The translation is done.
    /// The engine has the predicates that it registered and the translation state that it left.
    Done(Box<TranslatedProgram>),
    /// The program is valid, and is stored once these requests have responses.
    Missing(Vec<ResourceRequest>),
    /// The translation cannot commit,
    /// since these stored imports do not cover what the program reads of them.
    Unstable(Vec<Instability>),
}

/// The registered predicates and the translation state of an engine at one moment.
pub(super) struct Checkpoint {
    /// The translation state.
    pub(super) translation: TranslationState,
    /// The registered predicates.
    predicates: HashMap<String, Registered>,
}

impl Engine {
    /// Returns a staged program as a loading method translates it.
    pub(super) fn staged_program(&self, staged: &Staged) -> StagedProgram {
        let (ids, statements) = self.copied_statements(staged.revision);
        let written = WrittenProgram::new(&self.pipeline, staged.written, staged.revision);
        let applications = self.pipeline.applications(staged.revision);
        let whole = written
            .predicates()
            .filter(|&predicate| {
                written.is_protected(predicate)
                    || applications
                        .iter()
                        .all(|application| application.keeps_whole(predicate))
            })
            .filter_map(|predicate| Some((predicate.to_owned(), written.arity(predicate)?)))
            .collect();

        StagedProgram {
            revision: staged.revision,
            ids,
            statements,
            written,
            stages: self.rewriting_stages(staged),
            whole,
            query: false,
        }
    }

    /// Returns the ids of a revision's statements and copies of the statements, in program
    /// order.
    ///
    /// A validation reads the copies, since it reports to the pipeline that holds the
    /// statements.
    fn copied_statements(&self, revision: RevisionId) -> (Vec<StatementId>, Vec<Statement>) {
        self.pipeline
            .statements(revision)
            .map(|(id, statement)| (id, statement.clone()))
            .unzip()
    }

    /// Returns the registered predicates and the translation state as they are now.
    pub(super) fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            translation: self.translation.clone(),
            predicates: self.stores.predicates.clone(),
        }
    }

    /// Returns the engine to a checkpoint.
    ///
    /// Every table registered since, for a predicate or as the scratch table of a bound import,
    /// is dropped with its extensional blocks,
    /// and the registered predicates and the translation state are restored.
    pub(super) fn roll_back(&mut self, checkpoint: Checkpoint) {
        let kept: HashSet<TableId> = checkpoint
            .predicates
            .values()
            .map(|registered| registered.table)
            .chain(checkpoint.translation.scratch.values().copied())
            .collect();
        let stale: Vec<TableId> = self
            .stores
            .predicates
            .values()
            .map(|registered| registered.table)
            .chain(self.translation.scratch.values().copied())
            .filter(|table| !kept.contains(table))
            .collect();
        for table in stale {
            self.stores.extensional.remove(&table);
            self.stores.manager.drop_table(table);
        }

        self.stores.predicates = checkpoint.predicates;
        self.translation = checkpoint.translation;
    }

    /// Translates a staged program, and returns how the translation ended.
    ///
    /// `preloaded` says, per statement, whether its data is already stored.
    /// Unless the translation is done, the engine is returned to `checkpoint`.
    /// A translation that needs remote resources stores nothing,
    /// and the next call for `load` validates the program again,
    /// and stores it with the resources that `load` fetched.
    pub(super) fn translate(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
        preloaded: Vec<bool>,
        checkpoint: Checkpoint,
    ) -> Result<Translated, Diagnostic> {
        let outcome = self.validate_and_read(load, program, preloaded);
        if !matches!(outcome, Ok(Translated::Done(_))) {
            self.roll_back(checkpoint);
        }

        outcome
    }

    /// Validates a staged program, and reads its input if nothing stands in the way.
    ///
    /// The validation registers the program's predicates and reads nothing.
    /// The input is read only if every stored import covers what the program reads of it,
    /// and every remote resource that its imports ask for is fetched.
    /// Whatever happens, the engine has the translation state that names the tables
    /// registered here, which a roll-back drops.
    fn validate_and_read(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
        preloaded: Vec<bool>,
    ) -> Result<Translated, Diagnostic> {
        let context = self.loading_context();
        let purpose = if program.query {
            ValidationPurpose::Query {
                stages: &program.stages,
            }
        } else {
            ValidationPurpose::Load {
                stages: &program.stages,
            }
        };

        // The part of the state that statements determine is rebuilt from the full
        // list of statements. The part that stored data determines is kept,
        // since the facts and imports that are not read again cannot rebuild it.
        // The parameters have the values that the written program's validation gave them.
        let mut state = self.translation.clone();
        state.clear_statement_state();
        state.globals = load.parameters.clone();

        let (stores, mut setup, reading) = self.translation_parts(purpose, context);
        setup.written = Some(&program.written);
        setup.whole = &program.whole;
        let mut validator = Validator::new(stores, setup, state, preloaded);
        let validated = match validator.validate(&program.statements, &program.ids) {
            Ok(Validation::Valid(validated)) => {
                let missing = load.missing(validated.requests());
                if missing.is_empty() {
                    Ok(validated)
                } else {
                    Err(Ok(Translated::Missing(missing)))
                }
            }
            Ok(Validation::Unstable(unstable)) => Err(Ok(Translated::Unstable(unstable))),
            Err(problem) => Err(Err(problem)),
        };
        let validated = match validated {
            Ok(validated) => validated,
            Err(ended) => {
                let (state, _) = validator.finish();
                self.translation = state;
                return ended;
            }
        };

        let fetched = std::mem::take(&mut load.fetched);
        let mut reader = InputReader::new(validator, reading, fetched);
        let compiled = reader.read(*validated);
        let (state, input) = reader.finish();
        self.translation = state;

        Ok(Translated::Done(Box::new(TranslatedProgram {
            compiled: compiled?,
            facts: input.facts,
            imported: input.imported,
        })))
    }

    /// Validates the written revision of a program that a loading method stages,
    /// in stores apart from the engine's, and returns the values of its parameters
    /// and the types that its `@type` definitions declare.
    ///
    /// The statements are judged on their own, as a first load of them would judge them,
    /// so that their problems are reported against the statements as written.
    /// What depends on the stored tables, such as whether a stored import covers what the
    /// rules read or whether the stored values fit a new declaration,
    /// is judged by the translation of the program that the pipeline stages make of them.
    /// That translation then reports only these problems and what reading the data finds.
    ///
    /// The validation of an extension or a `keep` gives the parameters of the loaded program
    /// the values that its load gave them.
    /// The validation of an extension or a replacement names, in an error about a type,
    /// the types that the loaded program held in the column.
    pub(in crate::engine) fn validate_written(
        &mut self,
        written: RevisionId,
        kind: LoadKind,
    ) -> Result<(HashMap<String, DataValue>, LabelTypes), Diagnostic> {
        let (ids, statements) = self.copied_statements(written);

        let mut state = TranslationState::default();
        if kind.keeps_loaded() {
            state.globals = self.translation.globals.clone();
        }
        let previous = self.previous_types();

        // The validation is part of a loading method, and evaluates in its context,
        // so that the parameters' values are those that the load's own evaluations see.
        let context = self.loading_context();
        let mut scratch = self.scratch_stores(HashMap::new());
        let (stores, mut setup, _) =
            self.parts(ValidationPurpose::Validate, Some(&mut scratch), context);
        setup.previous_types = previous.as_ref();
        let mut validator = Validator::new(stores, setup, state, Vec::new());
        if let Validation::Unstable(_) = validator.validate(&statements, &ids)? {
            unreachable!("a validation in stores of its own has no stored import");
        }

        let (state, _) = validator.finish();
        Ok((state.globals, state.label_types))
    }

    /// Returns the column types with which the loaded program was analyzed, by predicate,
    /// for the predicates that it stores with every column,
    /// or `None` if no program is loaded.
    fn previous_types(&self) -> Option<HashMap<String, Vec<Type>>> {
        let loaded = self.loaded.as_ref()?;
        let whole = |(name, registered): &(&String, &Registered)| {
            !self
                .translation
                .plan
                .stored_layout(name, registered.width)
                .prunes()
        };
        let types = self
            .stores
            .predicates
            .iter()
            .filter(whole)
            .filter_map(|(name, registered)| {
                let types = loaded.compiled.column_types.get(&registered.table)?;
                Some((name.clone(), types.clone()))
            })
            .collect();
        Some(types)
    }

    /// Validates a written program that is checked, in stores apart from the engine's,
    /// reporting every problem, and returns the compiled program and the predicates
    /// registered for it.
    pub(in crate::engine) fn check_written(
        &mut self,
        written: RevisionId,
    ) -> Result<(CompiledProgram, HashMap<String, Registered>), Diagnostic> {
        let (ids, statements) = self.copied_statements(written);

        let mut scratch = self.scratch_stores(HashMap::new());
        let (stores, setup, _) =
            self.scratch_translation_parts(ValidationPurpose::Check, &mut scratch);
        let mut validator = Validator::new(stores, setup, TranslationState::default(), Vec::new());
        let compiled = match validator.validate(&statements, &ids)? {
            Validation::Valid(validated) => validated.compiled,
            Validation::Unstable(unstable) => return Err(refuse_unstable(&unstable)),
        };

        Ok((compiled, scratch.into_predicates()))
    }

    /// Returns the stores and the setup of a validation in the engine's stores,
    /// and what reading the validated program's input takes.
    ///
    /// They are borrowed separately,
    /// so that the translation can write the stores while it reads the rest of the engine.
    /// The validation evaluates its ground expressions in `context`.
    pub(in crate::engine) fn translation_parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
        context: EvaluationContext,
    ) -> (ValidationStores<'a>, ValidationSetup<'a>, ReadingSetup<'a>) {
        self.parts(purpose, None, context)
    }

    /// Returns scratch stores beside the engine's tables,
    /// which start from the given registered predicates.
    fn scratch_stores(&self, predicates: HashMap<String, Registered>) -> ScratchStores {
        ScratchStores {
            manager: self.stores.manager.without_rows(),
            dictionary: Dictionary::new(),
            predicates,
            errors: ErrorCounts::default(),
        }
    }

    /// Returns the stores and the setup of a validation in `scratch`,
    /// so that the engine's stores stay as they were.
    ///
    /// The validation still reports to the engine's pipeline.
    /// Its ground expressions are evaluated at the instant chosen for the next run,
    /// if one is chosen, and otherwise at the current instant, which this does not choose.
    fn scratch_translation_parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
        scratch: &'a mut ScratchStores,
    ) -> (ValidationStores<'a>, ValidationSetup<'a>, ReadingSetup<'a>) {
        let context = self.run.next_context.unwrap_or_else(EvaluationContext::now);
        self.parts(purpose, Some(scratch), context)
    }

    /// Returns the stores and the setup of a validation,
    /// and what reading the validated program's input takes.
    ///
    /// The stores are `scratch` if it is given, and the engine's otherwise.
    fn parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
        scratch: Option<&'a mut ScratchStores>,
        context: EvaluationContext,
    ) -> (ValidationStores<'a>, ValidationSetup<'a>, ReadingSetup<'a>) {
        let (manager, dictionary, predicates, errors) = match scratch {
            Some(scratch) => (
                &mut scratch.manager,
                &mut scratch.dictionary,
                &mut scratch.predicates,
                &mut scratch.errors,
            ),
            None => (
                &mut self.stores.manager,
                &mut self.stores.dictionary,
                &mut self.stores.predicates,
                &mut self.run.errors,
            ),
        };

        (
            ValidationStores {
                manager,
                dictionary,
                predicates,
                pipeline: &mut self.pipeline,
            },
            ValidationSetup {
                resources: &self.settings.resources,
                retain_import_columns: self.settings.retain_import_columns,
                purpose,
                written: None,
                whole: &[],
                previous_types: None,
                context,
                imported: self.unloaded_rows.blocks(),
            },
            ReadingSetup {
                import_directory: self.settings.import_directory.as_deref(),
                telemetry: &self.settings.telemetry,
                errors,
            },
        )
    }
}
