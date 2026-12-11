//! The translation of a staged program for a program method:
//! its validation in the engine's stores.
//!
//! A program method changes the engine only if its translation succeeds.
//! It takes a [Checkpoint] before the translation,
//! and [translate](Engine::translate) returns the engine to it if the translation fails.
//!
//! The written program of a staged program is validated first, in [ScratchStores],
//! so that its problems are reported against the statements as written
//! ([validate_written](Engine::validate_written)).

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::Dictionary,
    management::{TableId, TableManager},
    trie::RowBuffer,
    value::{DataValue, ErrorCounts, ReferencedTypes, Type},
};

use crate::{
    engine::{
        Engine,
        check::Checked,
        compile::{
            compiled::CompiledProgram,
            translation::{
                InputReader, ReadingSetup, TranslationState, ValidatedProgram, ValidationPurpose,
                ValidationSetup, ValidationStores, Validator, imports::ImportReading,
            },
        },
        evaluate::read::UnreadImports,
        imported_rows::RowBlock,
        link::InputBinding,
        staging::StagedLoad,
        stores::Registered,
        written::WrittenProgram,
    },
    model::{Directive, ParameterDirective, PrefixDirective, Statement},
    pipeline::Pipeline,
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

/// What a program method knows about the program of a pipeline that the transformations ran over,
/// beside the pipeline: the program is translated from the pipeline's latest revision.
pub(super) struct StagedProgram {
    /// The written program, which diagnostics refer to.
    pub(super) written: WrittenProgram,
    /// The transformations that changed the written program, in order.
    pub(super) transformations: Vec<&'static str>,
    /// The written predicates that every transformation kept whole,
    /// each with its number of arguments, as the written statements fix it.
    pub(super) whole: Vec<(String, usize)>,
    /// Whether the engine wrote the program to answer a node query,
    /// so that no validation of its own preceded the transformations.
    pub(super) query: bool,
}

/// What a translation that succeeded leaves to store.
///
/// The engine has the predicates that it registered and the translation state that it left.
pub(super) struct TranslatedProgram {
    /// The compiled program.
    pub(super) compiled: CompiledProgram,
    /// The rows of the program's facts, by table.
    pub(super) facts: HashMap<TableId, RowBuffer>,
    /// The rows given through [add_rows](crate::engine::Engine::add_rows) that the translation
    /// checked against the program, by table.
    pub(super) imported: Vec<(TableId, RowBuffer)>,
    /// The imports that no run has read yet, which the next run reads.
    pub(super) unread: UnreadImports,
}

/// The registered predicates and the translation state of an engine at one moment.
pub(super) struct Checkpoint {
    /// The translation state.
    pub(super) translation: TranslationState,
    /// The registered predicates.
    predicates: HashMap<String, Registered>,
}

/// Returns the `@parameter` directives of a pipeline's written revision,
/// each with the value that is set for its parameter in place of the stated one.
fn written_parameters(pipeline: &Pipeline) -> impl Iterator<Item = &ParameterDirective> {
    pipeline
        .statements(pipeline.written())
        .filter_map(|(_, statement)| match statement {
            Statement::Directive(Directive::Parameter(parameter)) => Some(parameter),
            _ => None,
        })
}

/// Returns the statements of a pipeline's latest revision, in program order:
/// the program as the transformations left it, which a program method translates.
pub(super) fn staged_statements(pipeline: &Pipeline) -> Vec<&Statement> {
    pipeline
        .statements(pipeline.latest())
        .map(|(_, statement)| statement)
        .collect()
}

impl Engine {
    /// Returns what a program method knows about the program of a pipeline that the transformations
    /// ran over.
    pub(super) fn staged_program(&self, pipeline: &Pipeline) -> StagedProgram {
        let written = WrittenProgram::new(pipeline);
        let applications = pipeline.applications();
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
            written,
            transformations: applications
                .iter()
                .rev()
                .map(|application| application.transformation_name())
                .collect(),
            whole,
            query: false,
        }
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
            self.stores.shared.forget(table);
            self.stores.manager.drop_table(table);
        }

        self.stores.predicates = checkpoint.predicates;
        self.translation = checkpoint.translation;
    }

    /// Translates the staged program of a program method, which is the latest revision of
    /// its pipeline.
    ///
    /// `preloaded` says, per statement, whether its data is already stored:
    /// the rows of a fact, or the rows of an import that a run read.
    /// `added` are rows given through [add_rows](Engine::add_rows) that the translation
    /// checks against the program and encodes.
    /// If the translation fails, with the problems that
    /// [validate_staged](Self::validate_staged) describes, the engine is returned to
    /// `checkpoint`.
    pub(super) fn translate(
        &mut self,
        load: &StagedLoad,
        program: &StagedProgram,
        preloaded: Vec<bool>,
        added: &[RowBlock],
        checkpoint: Checkpoint,
    ) -> Result<TranslatedProgram, Vec<Diagnostic>> {
        let outcome = self.validate_staged(load, program, preloaded, added);
        if outcome.is_err() {
            self.roll_back(checkpoint);
        }

        outcome
    }

    /// Validates a staged program, which registers its predicates and encodes its facts,
    /// and checks and encodes the `added` rows.
    ///
    /// The imports that need reading are left for the next run.
    /// Whatever happens, the engine has the translation state that names the tables
    /// registered here, which a roll-back drops.
    ///
    /// The problems of the program with its data, such as a block of `added` rows that it
    /// refuses, are reported and the validation goes on
    /// (see [report_data_problem](Validator::report_data_problem)).
    /// The method fails with all of them, which it takes out of the reports,
    /// and with nothing else, since a problem that ends the validation after them can follow
    /// from what they refused.
    /// Otherwise it fails with the one problem that ended the validation,
    /// which is all that the validation of a query program returns.
    fn validate_staged(
        &mut self,
        load: &StagedLoad,
        program: &StagedProgram,
        preloaded: Vec<bool>,
        added: &[RowBlock],
    ) -> Result<TranslatedProgram, Vec<Diagnostic>> {
        let purpose = if program.query {
            ValidationPurpose::Query {
                transformations: &program.transformations,
            }
        } else {
            ValidationPurpose::Load {
                transformations: &program.transformations,
            }
        };

        // The part of the state that statements determine is rebuilt from the full
        // list of statements. The part that stored data determines is kept,
        // since the facts and imports that are not read again cannot rebuild it.
        // The parameters have the values that the written program's validation gave them.
        let mut state = self.translation.clone();
        state.clear_statement_state();
        state.globals = load.parameters.clone();
        // A predicate without a table is open only while a statement opens it:
        // an `@input`, or an import whose number of columns is not known yet.
        let registered = &self.stores.predicates;
        state.open.retain(|name| registered.contains_key(name));

        let reports = self.reports.mark();
        let (stores, mut setup, reading) = self.translation_parts(purpose);
        setup.written = Some(&program.written);
        setup.whole = &program.whole;
        setup.imported = added;
        let mut validator = Validator::new(stores, setup, state, preloaded);
        let validated = match validator.validate(&load.pipeline, load.pipeline.latest()) {
            Ok(validated) => validated,
            Err(problem) => {
                let (state, _) = validator.finish();
                self.translation = state;
                let refused = self.reports.take_errors_since(reports);
                return Err(if refused.is_empty() {
                    vec![problem]
                } else {
                    refused
                });
            }
        };

        let mut reader = InputReader::new(validator, reading, HashMap::new());
        let imported = reader.encode_waiting_rows();
        let (state, facts) = reader.finish();
        self.translation = state;
        let refused = self.reports.take_errors_since(reports);
        if !refused.is_empty() {
            return Err(refused);
        }

        let ValidatedProgram {
            compiled,
            imports,
            exports,
        } = *validated;
        let imports = imports
            .into_iter()
            .filter(|resolved| {
                !resolved.import.reads_nothing
                    && !matches!(resolved.reading, ImportReading::Nothing)
            })
            .collect();
        Ok(TranslatedProgram {
            compiled,
            facts,
            imported: imported.map_err(|problem| vec![problem])?,
            unread: UnreadImports { imports, exports },
        })
    }

    /// Validates the written revision of the pipeline that a program method stages,
    /// in stores apart from the engine's, and returns the values of its parameters
    /// and the types that its `@type` definitions declare.
    ///
    /// The statements are judged on their own, as a first program of them would be judged,
    /// so that their problems are reported against the statements as written.
    /// Each problem is reported and the validation goes on,
    /// so the program passes if no error is reported.
    /// Fails for a problem that ends the validation early.
    /// What depends on the stored tables, such as whether the rows added through `add_rows`
    /// fit the program, is judged by the translation of the program that the transformations
    /// make of them.
    /// That translation then finds only these problems.
    ///
    /// In an engine with a program, the validation names, in an error about a type,
    /// the types that the engine's program held in the column.
    /// If the program declares every parameter of the engine's program as that program does,
    /// these parameters keep the values that they have there,
    /// so a value such as `STRUUID()` is not evaluated again.
    /// `bindings` are the inputs of modules that the program's own `@use`s bind,
    /// whose bound predicates the validation checks.
    pub(in crate::engine) fn validate_written(
        &mut self,
        pipeline: &Pipeline,
        bindings: &[InputBinding],
    ) -> Result<(HashMap<String, DataValue>, ReferencedTypes), Diagnostic> {
        let mut state = TranslationState::default();
        if let Some(held) = &self.loaded {
            let declared: Vec<&ParameterDirective> = written_parameters(pipeline).collect();
            if written_parameters(&held.pipeline).all(|parameter| declared.contains(&parameter)) {
                state.globals = self.translation.globals.clone();
            }
        }
        let previous = self.previous_types(&mut state.referenced_types);

        let mut scratch = self.scratch_stores(HashMap::new());
        let (stores, mut setup, _) = self.parts(ValidationPurpose::Validate, Some(&mut scratch));
        setup.previous_types = previous.as_ref();
        setup.bindings = bindings;
        let mut validator = Validator::new(stores, setup, state, Vec::new());
        validator.validate(pipeline, pipeline.written())?;

        let (state, _) = validator.finish();
        Ok((state.globals, state.referenced_types))
    }

    /// Returns the column types with which the engine's program was analyzed, by predicate,
    /// or `None` if the engine has no program.
    ///
    /// The types are carried into `types`, which gets a copy of every place that they
    /// refer to in the analysis of the engine's program.
    fn previous_types(&self, types: &mut ReferencedTypes) -> Option<HashMap<String, Vec<Type>>> {
        let loaded = self.loaded.as_ref()?;
        let analyzed = &loaded.compiled.types;
        let previous = self
            .stores
            .predicates
            .iter()
            .filter_map(|(name, registered)| {
                let columns = analyzed.columns_of(registered.table)?;
                let carried = columns
                    .iter()
                    .map(|column| types.carried(column, analyzed))
                    .collect();
                Some((name.clone(), carried))
            })
            .collect();
        Some(previous)
    }

    /// Validates the written revision of a pipeline that is checked, in stores apart from the
    /// engine's,
    /// going on after each problem, and returns the compiled program and the predicates
    /// registered for it.
    /// `bindings` are the inputs of modules that the program's own `@use`s bind,
    /// whose bound predicates the validation checks.
    /// `prefixes_around` are the `@prefix` directives around a `@module` block that is checked
    /// as a program of its own, innermost last, which a problem with a prefix that the block
    /// does not declare shows.
    /// `incomplete` says whether the program is
    /// [incomplete](crate::model::Program::incomplete).
    pub(in crate::engine) fn check_written(
        &mut self,
        pipeline: &Pipeline,
        checked: Checked,
        bindings: &[InputBinding],
        prefixes_around: &[PrefixDirective],
        incomplete: bool,
    ) -> Result<(CompiledProgram, HashMap<String, Registered>), Diagnostic> {
        // The rows given through `add_rows` are those that wait for a program,
        // or those that the engine's program holds. A block has none.
        let held =
            (checked == Checked::Program && self.loaded.is_some()).then(|| self.held_added_rows());
        let mut scratch = self.scratch_stores(HashMap::new());
        let (stores, mut setup, _) =
            self.scratch_translation_parts(ValidationPurpose::Check, &mut scratch);
        setup.bindings = bindings;
        setup.prefixes_around = prefixes_around;
        setup.incomplete = incomplete;
        if checked == Checked::Block {
            setup.imported = &[];
        } else if let Some(held) = &held {
            setup.imported = held;
        }
        let mut validator = Validator::new(stores, setup, TranslationState::default(), Vec::new());
        let compiled = validator.validate(pipeline, pipeline.written())?.compiled;
        validator.report_imported_values();

        Ok((compiled, scratch.into_predicates()))
    }

    /// Returns the stores and the setup of a validation in the engine's stores,
    /// and what reading the validated program's input takes.
    ///
    /// They are borrowed separately,
    /// so that the translation can write the stores while it reads the rest of the engine.
    pub(in crate::engine) fn translation_parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
    ) -> (ValidationStores<'a>, ValidationSetup<'a>, ReadingSetup<'a>) {
        self.parts(purpose, None)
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
    /// The validation still adds to the engine's reports.
    fn scratch_translation_parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
        scratch: &'a mut ScratchStores,
    ) -> (ValidationStores<'a>, ValidationSetup<'a>, ReadingSetup<'a>) {
        self.parts(purpose, Some(scratch))
    }

    /// Returns the stores and the setup of a validation,
    /// and what reading the validated program's input takes.
    ///
    /// The stores are `scratch` if it is given, and the engine's otherwise.
    fn parts<'a>(
        &'a mut self,
        purpose: ValidationPurpose<'a>,
        scratch: Option<&'a mut ScratchStores>,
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
                sources: &self.sources,
                reports: &mut self.reports,
            },
            ValidationSetup {
                resources: &self.settings.resources,
                import_directory: self.settings.import_directory.as_deref(),
                purpose,
                written: None,
                whole: &[],
                bindings: &[],
                prefixes_around: &[],
                previous_types: None,
                context: self.context,
                imported: self.unloaded_rows.blocks(),
                incomplete: false,
            },
            ReadingSetup {
                access: self.settings.access(),
                telemetry: &self.settings.telemetry,
                errors,
            },
        )
    }
}
