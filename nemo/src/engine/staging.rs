//! Loading, extending and reloading a program,
//! and adding rows through [import_rows](crate::engine::Engine::import_rows).
//!
//! A loading method first *stages* its program: it adds the program to the pipeline as the
//! written revision, validates it, and runs the pipeline stages over it.
//! It then [translates](translate) the staged program, which validates what the stages made
//! of it and reads its input, and stores the input rows.
//! The three loading methods share these steps, and differ in what they keep:
//! a first load starts from nothing, an [extension](extend) keeps everything that is stored,
//! and a [reload] keeps the input rows of the predicates that the change leaves alone.
//!
//! A loading method that fails leaves the engine as it was,
//! and the pipeline without the statements of its program.
//! A reload that succeeds leaves the pipeline without the statements of the program that it
//! replaced.

mod context;
mod extend;
mod query;
mod rebuild;
mod reload;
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
        transform::{
            filter_pushdown::FilterPushdown, fold::FoldConstants, parameters::SubstituteParameters,
            projection_pushdown::ProjectionPushdown, sparql_rewrite, unused::UnusedStatements,
        },
    },
    model::{Directive, Program, Statement},
    pipeline::{ReportMark, RevisionId, Stages},
};

/// A program staged in the pipeline: its written revision,
/// and the revision that the pipeline stages made of it.
#[derive(Debug, Clone, Copy)]
pub(super) struct Staged {
    /// The written revision.
    pub(super) written: RevisionId,
    /// The revision that is compiled.
    pub(super) revision: RevisionId,
}

/// The pipeline stages of an engine: its own,
/// and those added through [stages_mut](Engine::stages_mut).
#[derive(Debug, Clone)]
pub(crate) struct EngineStages(pub(crate) Stages);

impl Default for EngineStages {
    /// Returns the engine's own pipeline stages, with their names reserved,
    /// and those of the stages that run before the list.
    fn default() -> Self {
        let mut stages = Stages::new();
        stages.push(UnusedStatements);
        stages.push(sparql_rewrite::SparqlRewrite);
        stages.push(FilterPushdown);
        stages.push(ProjectionPushdown);
        stages.reserve(&[
            SubstituteParameters::NAME,
            FoldConstants::NAME,
            UnusedStatements::NAME,
            sparql_rewrite::SparqlRewrite::NAME,
            FilterPushdown::NAME,
            ProjectionPushdown::NAME,
        ]);
        Self(stages)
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

/// Fails for a program that is not linked, which is a program with a `@use` directive.
///
/// [link](Engine::link) instantiates these directives.
fn expect_linked(program: &Program) -> Result<(), Diagnostic> {
    let using = program
        .statements
        .iter()
        .find_map(|statement| match statement {
            Statement::Directive(Directive::Use(using)) => Some(using),
            _ => None,
        });
    match using {
        None => Ok(()),
        Some(using) => {
            let mut problem = EngineError::NotLinked.diagnostic();
            if let Some(span) = using.span {
                problem = problem.with_label(span, "this module is not linked");
            }

            Err(problem)
        }
    }
}

impl Engine {
    /// Runs the pipeline stages over a first program and loads it.
    pub(in crate::engine) fn load_program(
        &mut self,
        program: Program,
    ) -> Result<Progress, Diagnostic> {
        if self.loaded.is_some() {
            return Err(EngineError::AlreadyLoaded
                .diagnostic()
                .with_hint("extend the loaded program to add to it, or reload to replace it"));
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
    /// A program that fails to stage leaves no statement in the pipeline.
    /// A failed extension also takes back what it reported (see [fail](Self::fail)).
    fn start_loading(&mut self, kind: LoadKind, program: Program) -> Result<Progress, Diagnostic> {
        // The reports of linking the program are the program's too.
        let reports = self.pipeline.mark_reports();
        let marks = LoadMarks {
            reports,
            program_reports: self.linked_from.take().unwrap_or(reports),
            statements: self.pipeline.mark(),
        };
        let written = if kind == LoadKind::Extend {
            self.write_extension(program)
        } else {
            self.write(program)
        };
        let load = self.stage_for(kind, written, marks)?;

        // The sources that only earlier calls needed go, now that this call's program is staged.
        self.pipeline.sweep_sources();

        self.continue_loading(load, reports)
    }

    /// Records a selection of predicates to keep.
    /// If a program is loaded, it is staged again, so that the stages leave the selected
    /// predicates whole, and translated as far as it gets
    /// (see [continue_loading](Self::continue_loading)).
    ///
    /// The program is written again with no statement added, and then goes the way of an
    /// extension, which stores what the loaded program left out and keeps the rest.
    /// Neither a value set for a parameter nor a program linked for the next loading method
    /// is touched.
    /// If the method fails or is discarded, the selection is withdrawn (see [fail](Self::fail)).
    pub(in crate::engine) fn keep_selected(
        &mut self,
        selection: PredicateSelection,
    ) -> Result<Progress, Diagnostic> {
        self.settings.kept.push(selection);
        let Some(loaded) = &self.loaded else {
            return Ok(Progress::Done);
        };

        tracing::info!("keeping more predicates of the loaded program");
        let loaded = loaded.written.revision();
        let reports = self.pipeline.mark_reports();
        let marks = LoadMarks {
            reports,
            program_reports: reports,
            statements: self.pipeline.mark(),
        };
        let nothing = self.pipeline.load(Program::default());
        let written = self.pipeline.merge(loaded, nothing);
        self.keep_in(written);
        let load = self.stage_for(LoadKind::Keep, Ok(written), marks)?;

        self.continue_loading(load, reports)
    }

    /// Stages the written revision of a loading method, which began at `marks`,
    /// and returns the method's state before any request.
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
        written: Result<RevisionId, Diagnostic>,
        marks: LoadMarks,
    ) -> Result<SuspendedLoad, Diagnostic> {
        let staged = written.and_then(|written| {
            let (parameters, label_types) = self.validate_written(written, kind)?;
            let stages = self.stages_with(&parameters, label_types, written);
            let revision = self.pipeline.apply(&stages, written);
            Ok((Staged { written, revision }, parameters))
        });

        match staged {
            Ok((staged, parameters)) => Ok(SuspendedLoad::new(kind, staged, parameters, marks)),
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
        written: RevisionId,
    ) -> Stages {
        let folding = FoldConstants::new(label_types, self.loading_context());
        let statements = self
            .pipeline
            .statements(written)
            .map(|(_, statement)| statement);
        let substitution = SubstituteParameters::new(parameters, statements);
        self.settings
            .stages
            .0
            .preceded_by(folding)
            .preceded_by(substitution)
    }

    /// Continues a loading method from its staged program.
    ///
    /// The method waits while a request it sent has no response.
    /// Otherwise it translates the program and stores its data.
    /// If the translation needs remote resources that are not fetched yet,
    /// the method is suspended for them, having changed nothing.
    /// A method that fails also changes nothing,
    /// and leaves none of its program's statements in the pipeline.
    ///
    /// The reports made since `reports` are rewritten to refer to the written program,
    /// as is the error.
    /// An extension and a `keep` drop those that the engine reported already:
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

        let program = self.staged_program(&load.staged);
        let outcome = match load.kind {
            LoadKind::Load => self.load_staged(&mut load, &program),
            LoadKind::Extend | LoadKind::Keep => self.extend_staged(&mut load, &program),
            LoadKind::Reload => self.reload_staged(&mut load, &program),
        };
        let known = if load.kind.keeps_loaded() {
            ReportMark::FIRST
        } else {
            reports
        };
        self.pipeline
            .present_reports(reports, known, |report| program.written.present(report));

        match outcome {
            Ok(Loaded::Done(compiled)) => {
                let (rules, strata) = (compiled.rules.len(), compiled.strata.len());
                self.run.skeletons.clear();
                self.run.last_applied.resize(compiled.rules.len(), 0);
                self.loaded = Some(LoadedProgram {
                    written: program.written,
                    revision: program.revision,
                    compiled: Arc::new(compiled),
                });

                // The statements of a replaced program go with it, and so do the reports
                // about it. An extension appends to the loaded program, and keeps both.
                if load.kind == LoadKind::Reload {
                    self.pipeline.forget_before(load.marks.statements);
                    self.pipeline
                        .forget_reports_before(load.marks.program_reports);
                }

                tracing::debug!(
                    method = load.kind.method(),
                    rules,
                    strata,
                    predicates = self.stores.predicates.len(),
                    loaded = self.loaded_facts(),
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
    /// Its statements leave the pipeline.
    /// A failed extension or `keep` also takes back the warnings that it reported,
    /// which are about a program that the engine does not hold, as a discarded one does,
    /// and a failed `keep` withdraws its selection.
    /// A failed load or reload keeps them, so that a front end can show them beside the error.
    fn fail(&mut self, kind: LoadKind, marks: LoadMarks, problem: Diagnostic) -> Diagnostic {
        self.pipeline.rewind(marks.statements);
        if kind.keeps_loaded() {
            self.pipeline.take_reports(marks.reports);
        }
        self.withdraw_selection(kind);

        problem
    }

    /// Withdraws the selection of a `keep` that failed or was discarded,
    /// so that the engine keeps what it kept before it.
    ///
    /// The selection is the last one recorded,
    /// since no other `keep` runs while a method is suspended.
    /// Any other method recorded none.
    pub(in crate::engine) fn withdraw_selection(&mut self, kind: LoadKind) {
        if kind == LoadKind::Keep {
            self.settings.kept.pop();
        }
    }

    /// Translates a staged first program and stores its data.
    ///
    /// The program's facts and imports go into revision 0.
    /// The rows added through [import_rows](Engine::import_rows) before the load get a revision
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
            self.store_input(
                translated.imported,
                Revision(1),
                ExtensionalOrigin::ImportRows,
            );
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

    /// Adds a program to the pipeline as a written revision, and returns the revision.
    ///
    /// The program's parameters first get the values set through
    /// [set_parameter](Engine::set_parameter).
    /// Fails for a program that is not linked,
    /// and for a value set for a parameter that the program does not declare.
    pub(in crate::engine) fn write(
        &mut self,
        mut program: Program,
    ) -> Result<RevisionId, Diagnostic> {
        expect_linked(&program)?;
        self.supply_parameters(&mut program, false)?;
        let written = self.pipeline.load(program);
        self.keep_in(written);
        Ok(written)
    }

    /// Makes the stages over a written revision keep whole the predicates of its statements
    /// that the calls of [keep](Engine::keep) select,
    /// and keep every column of every import after
    /// [retain_import_columns](Engine::retain_import_columns).
    ///
    /// A selection by role leaves out the predicates that no statement derives or gives
    /// facts, since no stage can leave out facts that they do not have.
    pub(in crate::engine) fn keep_in(&mut self, written: RevisionId) {
        if self.settings.retain_import_columns {
            self.pipeline.retain_import_columns(written);
        }
        if self.settings.kept.is_empty() {
            return;
        }

        let statements: Vec<&Statement> = self
            .pipeline
            .statements(written)
            .map(|(_, statement)| statement)
            .collect();
        let scope = NameScope::of(statements.iter().copied());
        let intensional = || scope.intensional_predicates(statements.iter().copied());
        let extensional = || scope.extensional_predicates(statements.iter().copied());
        let mut predicates = HashSet::new();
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

        self.pipeline.keep(written, predicates);
    }

    /// Returns the pipeline stages that changed a staged program, in order,
    /// or none if the compiled revision has the same statements as the written one.
    pub(super) fn rewriting_stages(&self, staged: &Staged) -> Vec<&'static str> {
        let same = |left: RevisionId, right: RevisionId| {
            let ids = |revision| self.pipeline.statements(revision).map(|(id, _)| id);
            ids(left).eq(ids(right))
        };
        if same(staged.written, staged.revision) {
            return Vec::new();
        }

        let mut stages = Vec::new();
        for pair in self.pipeline.lineage(staged.revision).windows(2) {
            if let Some(stage) = self.pipeline.stage(pair[1])
                && !stages.contains(&stage)
                && !same(pair[0], pair[1])
            {
                stages.push(stage);
            }
        }

        stages
    }

    /// Registers `text` under `name` for this call, parses and [links](Self::link) it,
    /// and passes the linked program to `call`.
    ///
    /// The source is dropped once nothing points into it (see [sources](Self::sources)).
    /// `call` is a loading method, such as [load](Self::load), or another function that
    /// accepts a linked program;
    /// [load_source](Self::load_source), [extend_source](Self::extend_source) and
    /// [reload_source](Self::reload_source) are this method with [load](Self::load),
    /// [extend](Self::extend) and [reload](Self::reload).
    /// If parsing reports an error, the text is rejected with everything parsing reported.
    /// Warnings alone do not stop it.
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more,
    /// every diagnostic of a parse that reported an error,
    /// or the error of linking or of `call`.
    pub fn with_source(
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
