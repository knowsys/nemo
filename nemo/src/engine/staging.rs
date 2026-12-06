//! Loading, extending and replacing a program,
//! and adding rows through [add_rows](crate::engine::Engine::add_rows).
//!
//! A loading method first *stages* its program: it makes a pipeline with the program as the
//! written revision, validates it, and runs the pipeline stages over it.
//! It then [translates](translate) the staged program, which validates what the stages made
//! of it and reads its input, and stores the input rows.
//! The loading methods share these steps, and differ in what they keep:
//! a first load starts from nothing,
//! and an extension, a replacement and a `keep_predicates` [change] the loaded program,
//! keeping what the statements that it shares with the new program stored.
//!
//! A loading method that fails leaves the engine as it was, and its pipeline is dropped.
//! One that succeeds puts its pipeline in the place of the loaded program's.

mod change;
mod context;
mod query;
mod rebuild;
mod rows;
mod translate;

use std::{
    collections::{HashMap, HashSet},
    ops::Range,
    sync::Arc,
};

use nemo_physical::{
    diagnostics::{Diagnostic, Severity},
    management::{ColumnOrder, Revision, TableId},
    trie::RowBuffer,
    value::{DataValue, LabelTypes},
};

pub(in crate::engine) use self::query::{
    InputRows, PredicateReading, QueryProgram, ReadRequest, Reading,
};

use self::translate::{StagedProgram, Translated};
use crate::{
    analysis::NameScope,
    diagnostics::EngineError,
    engine::{
        Engine, PredicateSelection,
        compile::compiled::CompiledProgram,
        evaluate::extensional::ExtensionalOrigin,
        imported_rows::UnloadedRows,
        link::is_instance_parameter,
        loaded::LoadedProgram,
        remote::{LoadKind, LoadMarks, Progress, ResourceRequest, SuspendedLoad, Suspension},
        reports::ReportMark,
        transform::{
            filter_pushdown::FilterPushdown, fold::FoldConstants, parameters::SubstituteParameters,
            projection_pushdown::ProjectionPushdown, sparql_rewrite, unused::UnusedStatements,
        },
    },
    model::{Directive, Program, Statement},
    pipeline::{Pipeline, Stages},
};

/// The names of the engine's own stages, which no other stage may have:
/// the two that run before the list, and those that the list starts with.
const OWN_STAGES: [&str; 6] = [
    SubstituteParameters::NAME,
    FoldConstants::NAME,
    UnusedStatements::NAME,
    sparql_rewrite::SparqlRewrite::NAME,
    FilterPushdown::NAME,
    ProjectionPushdown::NAME,
];

/// The pipeline stages of an engine (see [stages](Engine::stages)).
#[derive(Debug, Clone)]
pub(crate) struct EngineStages {
    /// The stages, in order.
    pub(crate) list: Stages,
    /// The engine's own stages that the list starts with,
    /// which the list may contain where a stage has one of their names.
    own: Stages,
}

impl EngineStages {
    /// Makes `stages` the list, with the names of the engine's own stages reserved.
    ///
    /// # Panics
    ///
    /// Panics if a stage of `stages` has the name of one of the engine's own stages but is not
    /// that stage.
    pub(crate) fn set(&mut self, mut stages: Stages) {
        assert!(
            stages.takes_names_from(&self.own, &OWN_STAGES),
            "a stage has the name of one of the engine's own stages: {:?}",
            stages.names()
        );
        stages.reserve(&OWN_STAGES);
        self.list = stages;
    }
}

impl Default for EngineStages {
    /// Returns the engine's own pipeline stages, with their names reserved,
    /// and those of the stages that run before the list.
    fn default() -> Self {
        let mut own = Stages::new();
        own.push(UnusedStatements);
        own.push(sparql_rewrite::SparqlRewrite);
        own.push(FilterPushdown);
        own.push(ProjectionPushdown);
        own.reserve(&OWN_STAGES);
        Self {
            list: own.clone(),
            own,
        }
    }
}

/// How far a loading method got with its staged program.
enum Loaded {
    /// The program is translated and its data is stored.
    /// This is the compiled program, which the engine holds from now on.
    Done(CompiledProgram),
    /// The method needs the responses to these requests, and has changed nothing.
    Missing(Vec<ResourceRequest>),
}

/// Fails for a program that is not linked,
/// which is a program with a `@use` directive or a `@module` block.
///
/// [link](Engine::link) instantiates the directives and removes the blocks.
fn expect_linked(program: &Program) -> Result<(), Diagnostic> {
    let unlinked = program
        .statements
        .iter()
        .find_map(|statement| match statement {
            Statement::Directive(Directive::Use(using)) => {
                Some((using.span, "this module is not linked"))
            }
            Statement::Module(block) => Some((block.span, "linking removes this block")),
            _ => None,
        });
    match unlinked {
        None => Ok(()),
        Some((span, label)) => {
            let mut problem = EngineError::NotLinked.diagnostic();
            if let Some(span) = span {
                problem = problem.with_label(span, label);
            }

            Err(problem)
        }
    }
}

impl Engine {
    /// Runs the pipeline stages over a first program and loads it.
    pub(in crate::engine) fn begin_load(
        &mut self,
        program: Program,
    ) -> Result<Progress, Diagnostic> {
        if self.loaded.is_some() {
            return Err(EngineError::AlreadyLoaded
                .diagnostic()
                .with_hint("extend the loaded program to add to it, or replace it"));
        }

        tracing::info!(statements = program.statements.len(), "loading a program");
        self.start_loading(LoadKind::Load, program)
    }

    /// Returns the loaded program of a method that extends or replaces it.
    fn held(&self) -> &LoadedProgram {
        self.loaded
            .as_ref()
            .expect("the method was given a loaded program to change")
    }

    /// Stages the program of a loading method, and translates it as far as it gets
    /// (see [continue_loading](Self::continue_loading)).
    ///
    /// A `keep_predicates` stages the loaded program again, with no statement added.
    /// It leaves a program that was linked for the next loading method as it is,
    /// with its reports and its sources.
    /// A failed extension or `keep_predicates` takes back what it reported
    /// (see [fail](Self::fail)).
    fn start_loading(&mut self, kind: LoadKind, program: Program) -> Result<Progress, Diagnostic> {
        // The reports of linking the program are the program's too.
        let reports = self.reports.mark();
        let program_reports = match kind {
            LoadKind::Keep => reports,
            _ => self.linked_from.take().unwrap_or(reports),
        };
        let marks = LoadMarks {
            reports,
            program_reports,
        };
        let written = self.write(kind, program);
        let load = self.stage_for(kind, written, marks)?;

        // The sources that only earlier calls needed go, now that this call's program is staged.
        if kind != LoadKind::Keep {
            self.sweep_sources(Some(&load.pipeline));
        }

        self.continue_loading(load, reports)
    }

    /// Records a selection of predicates to keep.
    /// If a program is loaded, it is staged again, so that the stages leave the selected
    /// predicates whole, and translated as far as it gets
    /// (see [continue_loading](Self::continue_loading)).
    ///
    /// The program is written again with no statement added, and then [changes](change) the
    /// loaded program, which stores what the loaded program left out and keeps the rest.
    /// Neither a value set for a parameter nor a program linked for the next loading method
    /// is touched.
    /// If the method fails or is discarded, the selection is withdrawn (see [fail](Self::fail)).
    pub(in crate::engine) fn keep_selected(
        &mut self,
        selection: PredicateSelection,
    ) -> Result<Progress, Diagnostic> {
        self.settings.kept.push(selection);
        if self.loaded.is_none() {
            return Ok(Progress::Done);
        }

        tracing::info!("keeping more predicates of the loaded program");
        self.start_loading(LoadKind::Keep, Program::default())
    }

    /// Runs the pipeline stages over the written revision of a loading method,
    /// which began at `marks`, and returns the method's state before any request.
    ///
    /// The program as written is validated on its own before the stages run,
    /// in stores apart from the engine's, which also resolves its parameters.
    /// So the stages see only a program that passes,
    /// the type analysis and the stratification are checked on the written statements,
    /// and the translation of the program that the stages make of it reports only what
    /// reading the data finds.
    /// The parameter stage then replaces the parameters by their values,
    /// and the registered stages follow.
    ///
    /// A method whose program could not be written, or does not pass, ends here
    /// (see [fail](Self::fail)).
    fn stage_for(
        &mut self,
        kind: LoadKind,
        written: Result<Pipeline, Diagnostic>,
        marks: LoadMarks,
    ) -> Result<SuspendedLoad, Diagnostic> {
        let staged = written.and_then(|mut pipeline| {
            let (parameters, label_types) = self.validate_written(&pipeline, kind)?;
            let stages = self.stages_with(&parameters, label_types, &pipeline);
            pipeline.apply(&stages);
            Ok((pipeline, parameters))
        });

        match staged {
            Ok((pipeline, parameters)) => Ok(SuspendedLoad::new(kind, pipeline, parameters, marks)),
            Err(problem) => Err(self.fail(kind, marks, problem)),
        }
    }

    /// Returns the stages that a written program passes through:
    /// the parameter stage with the given values,
    /// constant folding with the types that `@type` definitions declare,
    /// then the registered stages.
    ///
    /// The conditions are evaluated in the context of the loading method.
    pub(in crate::engine) fn stages_with(
        &mut self,
        parameters: &HashMap<String, DataValue>,
        label_types: LabelTypes,
        pipeline: &Pipeline,
    ) -> Stages {
        let folding = FoldConstants::new(label_types, self.loading_context());
        let statements = pipeline
            .statements(pipeline.written())
            .map(|(_, statement)| statement);
        let substitution = SubstituteParameters::new(parameters, statements);
        self.settings
            .stages
            .list
            .preceded_by(folding)
            .preceded_by(substitution)
    }

    /// Continues a loading method from its staged program.
    ///
    /// The method waits while a request it sent has no response.
    /// Otherwise it translates the program and stores its data.
    /// If the translation needs remote resources that are not fetched yet,
    /// the method is suspended for them, having changed nothing.
    /// A method that fails also changes nothing, and its pipeline is dropped.
    ///
    /// The reports made since `reports` are rewritten to refer to the written program,
    /// as is the error.
    /// An extension and a `keep_predicates` drop those that the engine reported already:
    /// they validate the loaded statements again, whose warnings their load reported.
    pub(in crate::engine) fn continue_loading(
        &mut self,
        mut load: SuspendedLoad,
        reports: ReportMark,
    ) -> Result<Progress, Diagnostic> {
        load.take_responses();
        if load.slots.has_pending() {
            return Ok(self.suspend(Suspension::Load(load)));
        }

        let program = self.staged_program(&load.pipeline);
        let outcome = match load.kind {
            LoadKind::Load => self.load_staged(&mut load, &program),
            LoadKind::Extend | LoadKind::Keep | LoadKind::Replace => {
                self.change_staged(&mut load, &program)
            }
        };
        let known = if load.kind.keeps_loaded() {
            ReportMark::FIRST
        } else {
            reports
        };
        self.reports
            .present_since(reports, known, |report| program.written.present(report));

        match outcome {
            Ok(Loaded::Done(compiled)) => {
                let (rules, strata) = (compiled.rules.len(), compiled.strata.len());
                self.run.skeletons.clear();
                self.run.last_applied.resize(compiled.rules.len(), 0);
                self.loaded = Some(LoadedProgram {
                    pipeline: load.pipeline,
                    written: program.written,
                    compiled: Arc::new(compiled),
                });

                // The reports about a replaced program go with it.
                // An extension appends to the loaded program, and keeps them.
                if load.kind == LoadKind::Replace {
                    self.reports.forget_before(load.marks.program_reports);
                }

                tracing::debug!(
                    method = load.kind.method(),
                    rules,
                    strata,
                    predicates = self.stores.predicates.len(),
                    input = self.input_fact_count(),
                    "program loaded"
                );

                Ok(Progress::Done)
            }
            Ok(Loaded::Missing(missing)) => {
                load.add_requests(missing, &mut self.request_ids);
                Ok(self.suspend(Suspension::Load(load)))
            }
            Err(problem) => {
                let problem = program.written.present(problem);
                Err(self.fail(load.kind, load.marks, problem))
            }
        }
    }

    /// Ends a loading method that failed, and returns its error.
    ///
    /// A failed extension or `keep_predicates` takes back the warnings that it reported,
    /// which are about a program that the engine does not hold, as a discarded one does,
    /// and a failed `keep_predicates` withdraws its selection.
    /// A failed load or replacement keeps them, so that a front end can show them beside the error.
    fn fail(&mut self, kind: LoadKind, marks: LoadMarks, problem: Diagnostic) -> Diagnostic {
        if kind.keeps_loaded() {
            self.reports.take_since(marks.reports);
        }
        self.withdraw_selection(kind);

        problem
    }

    /// Withdraws the selection of a `keep_predicates` that failed or was discarded,
    /// so that the engine keeps what it kept before it.
    ///
    /// The selection is the last one recorded,
    /// since no other `keep_predicates` runs while a method is suspended.
    /// Any other method recorded none.
    pub(in crate::engine) fn withdraw_selection(&mut self, kind: LoadKind) {
        if kind == LoadKind::Keep {
            self.settings.kept.pop();
        }
    }

    /// Translates a staged first program and stores its data.
    ///
    /// The program's facts and imports go into revision 0.
    /// The rows added through [add_rows](Engine::add_rows) before the load get a revision
    /// of their own, as such rows do after a load.
    fn load_staged(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
    ) -> Result<Loaded, Diagnostic> {
        let checkpoint = self.checkpoint();
        let translated = match self.translate(load, program, Vec::new(), checkpoint)? {
            Translated::Done(translated) => *translated,
            Translated::Missing(missing) => return Ok(Loaded::Missing(missing)),
        };

        self.assert_stored_types_of(&translated.compiled, &translated.facts);
        self.store_input(translated.facts, Revision(0), ExtensionalOrigin::Load);
        self.run.step = 1;

        if !translated.imported.is_empty() {
            let imported = translated
                .imported
                .iter()
                .map(|(table, rows)| (table, rows));
            self.assert_stored_types_of(&translated.compiled, imported);
            self.store_input(translated.imported, Revision(1), ExtensionalOrigin::AddRows);
            self.run.step = 2;
        }

        self.unloaded_rows = UnloadedRows::default();

        Ok(Loaded::Done(translated.compiled))
    }

    /// Checks the rows that a loading method is about to store against the column types that
    /// its program was analyzed with (see [assert_stored_types](Self::assert_stored_types)).
    fn assert_stored_types_of<'r>(
        &self,
        compiled: &CompiledProgram,
        rows: impl IntoIterator<Item = (&'r TableId, &'r RowBuffer)>,
    ) {
        for (&table, rows) in rows {
            self.assert_stored_types(&compiled.column_types, table, rows);
        }
    }

    /// Stores input rows at one revision, as an extensional block of each table that gains
    /// rows, and returns the tables that gained rows.
    ///
    /// A table holds each row once (see [unstored_rows](Self::unstored_rows)).
    fn store_input(
        &mut self,
        rows: impl IntoIterator<Item = (TableId, RowBuffer)>,
        revision: Revision,
        origin: ExtensionalOrigin,
    ) -> Vec<TableId> {
        let mut grown = Vec::new();
        for (table, rows) in rows {
            let rows = self.unstored_rows(table, rows);
            let order = ColumnOrder::identity(rows.arity());
            let stored = self.stores.manager.add_rows(table, revision, order, rows);
            if stored > 0 {
                self.record_extensional(table, revision, origin);
                grown.push(table);
            }
        }

        grown
    }

    /// Returns the rows that a table does not hold as input facts yet.
    ///
    /// A row that the table holds as a derived row is returned too, since a later run may drop
    /// the derived rows, and the table is invalidated:
    /// the next run drops its derived rows and derives them again, past the input rows.
    fn unstored_rows(&mut self, table: TableId, rows: RowBuffer) -> RowBuffer {
        if self.stores.manager.blocks(table).is_empty() {
            return rows;
        }

        let extensional: Vec<Range<Revision>> = self
            .stores
            .extensional
            .get(&table)
            .map(|blocks| blocks.iter().map(|block| block.range.clone()).collect())
            .unwrap_or_default();
        let mut unstored = RowBuffer::new(rows.arity());
        let mut derived = false;
        for index in 0..rows.len() {
            let row = rows.row(index);
            match self.stores.manager.revision_of(table, row) {
                None => unstored.push_row(row),
                Some(revision) if extensional.iter().any(|range| range.contains(&revision)) => {}
                Some(_) => {
                    derived = true;
                    unstored.push_row(row);
                }
            }
        }
        if derived {
            self.run.invalidated.insert(table);
        }

        unstored
    }

    /// Gives the `@parameter` declarations of a program the values set through
    /// [set_parameter](Engine::set_parameter), whatever values they state.
    ///
    /// Only the declarations of the program itself are given values.
    /// The values of a module instance's parameters come from its `@use`.
    /// For an `extension`, the parameters of the loaded program count as declared.
    /// Fails for a value whose parameter is not declared.
    fn supply_parameters(&self, program: &mut Program, extension: bool) -> Result<(), Diagnostic> {
        if self.settings.parameters.is_empty() {
            return Ok(());
        }

        let mut declared: Vec<String> = Vec::new();
        for statement in &mut program.statements {
            let Statement::Directive(Directive::Parameter(parameter)) = statement else {
                continue;
            };

            let name = &parameter.variable.name;
            if is_instance_parameter(name) {
                continue;
            }

            if let Some(value) = self.settings.parameters.get(name) {
                parameter.value = Some(value.clone());
            }

            declared.push(name.clone());
        }

        if extension {
            let loaded = self.translation.globals.keys();
            declared.extend(loaded.filter(|name| !is_instance_parameter(name)).cloned());
        }

        let Some(unknown) = self
            .settings
            .parameters
            .keys()
            .find(|name| !declared.contains(name))
        else {
            return Ok(());
        };

        let mut problem = EngineError::UnknownParameter {
            name: unknown.clone(),
        }
        .diagnostic();
        if !declared.is_empty() {
            declared.sort();
            declared.dedup();
            problem = problem.with_note(format!(
                "the program declares: `${}`",
                declared.join("`, `$")
            ));
        }

        Err(problem)
    }

    /// Makes the pipeline of the program that a loading method or a check is given.
    ///
    /// Its written revision is the program, or, for an extension and a `keep_predicates`,
    /// the loaded written program with the program appended.
    /// The program's parameters first get the values set through
    /// [set_parameter](Engine::set_parameter).
    /// The stages over the pipeline keep whole the predicates that the calls of
    /// [keep_predicates](Engine::keep_predicates) select.
    /// They keep every column of every import after
    /// [keep_import_columns](Engine::keep_import_columns),
    /// which an extension and a `keep_predicates` take from the pipeline of the loaded program,
    /// so that they read no import again that its load narrowed.
    ///
    /// Fails for a program that is not linked,
    /// for a value set for a parameter that the program does not declare,
    /// and for an extension that changes the `@base`, a prefix or a parameter of the loaded
    /// program.
    /// A `keep_predicates` adds no statement, and checks none of these.
    pub(in crate::engine) fn write(
        &mut self,
        kind: LoadKind,
        mut program: Program,
    ) -> Result<Pipeline, Diagnostic> {
        if kind != LoadKind::Keep {
            expect_linked(&program)?;
            self.supply_parameters(&mut program, kind == LoadKind::Extend)?;
            self.sources.reserve_files(&program);
        }

        let every_column = if kind.keeps_loaded() {
            self.check_extension(&program)?;
            let held = &self.held().pipeline;
            let mut statements = held.program(held.written()).statements;
            statements.append(&mut program.statements);
            program.statements = statements;
            held.retains_import_columns()
        } else {
            self.settings.retain_import_columns
        };

        let mut pipeline = Pipeline::new(program);
        pipeline.keep(self.selected_predicates(&pipeline));
        if every_column {
            pipeline.retain_import_columns();
        }

        Ok(pipeline)
    }

    /// Returns the predicates of a pipeline's written program that the calls of
    /// [keep_predicates](Engine::keep_predicates) select.
    ///
    /// A selection by role leaves out the predicates that no statement derives or gives
    /// facts, since no stage can leave out facts that they do not have.
    fn selected_predicates(&self, pipeline: &Pipeline) -> HashSet<String> {
        let mut predicates = HashSet::new();
        if self.settings.kept.is_empty() {
            return predicates;
        }

        let statements: Vec<&Statement> = pipeline
            .statements(pipeline.written())
            .map(|(_, statement)| statement)
            .collect();
        let scope = NameScope::of(statements.iter().copied());
        let intensional = || scope.intensional_predicates(statements.iter().copied());
        let extensional = || scope.extensional_predicates(statements.iter().copied());
        for selection in &self.settings.kept {
            match selection {
                PredicateSelection::Named(names) => predicates.extend(names.iter().cloned()),
                PredicateSelection::Intensional => predicates.extend(intensional()),
                PredicateSelection::Extensional => predicates.extend(extensional()),
                PredicateSelection::All => {
                    predicates.extend(intensional().into_iter().chain(extensional()))
                }
            }
        }

        predicates
    }

    /// Registers `text` under `name` for this call, parses and [links](Self::link) it,
    /// and passes the linked program to `call`.
    ///
    /// The source is dropped once nothing points into it (see [sources](Self::sources)).
    /// `call` is a loading method, such as [load](Self::load), or another function that
    /// accepts a linked program;
    /// [load_source](Self::load_source), [extend_program_text](Self::extend_program_text) and
    /// [replace_source](Self::replace_source) are this method with [load](Self::load),
    /// [extend_program](Self::extend_program) and [replace](Self::replace).
    /// If parsing reports an error, the text is rejected with everything parsing reported.
    /// Warnings alone do not stop it.
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more,
    /// every diagnostic of a parse that reported an error,
    /// or the error of linking or of `call`.
    pub fn with_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
        call: impl FnOnce(&mut Engine, Program) -> Result<(), Diagnostic>,
    ) -> Result<(), Vec<Diagnostic>> {
        let file = self
            .add_transient_source(name, text)
            .map_err(|refused| vec![refused])?;
        let (program, diagnostics) = self.parse_source(file);
        if diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity() == Severity::Error)
        {
            return Err(diagnostics);
        }

        self.link(program)
            .and_then(|linked| call(self, linked))
            .map_err(|failed| vec![failed])
    }
}
