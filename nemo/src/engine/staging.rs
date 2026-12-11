//! Setting and replacing the engine's program,
//! and adding rows through [add_rows](crate::engine::Engine::add_rows).
//!
//! A *program method* ([set_program](crate::engine::Engine::set_program),
//! and, in an engine with a program, a change of a setting that the program depends on)
//! first links its program and *stages* it: it makes a pipeline with the program as the
//! written revision, validates it, and runs the transformations over it.
//! Linking, the checks of the modules that the program uses and the validation go on after a
//! problem, and the method fails with all the errors that they find before the transformations
//! run.
//! A change of a setting links nothing: it stages the engine's program again as it was linked.
//! The method then [translates](translate) the staged program, which validates what the
//! transformations made of it, and stores the rows of its facts.
//! The translation goes on after a problem of the program with its data,
//! such as a block of rows given through [add_rows](crate::engine::Engine::add_rows) that the
//! program refuses, and the method fails with all of them.
//! The imports are left for the next run to [read](super::evaluate::read).
//! The program methods share these steps, and differ in what they keep:
//! a first program starts from nothing,
//! and a replacement and a change of a setting [change] the engine's program,
//! keeping what the statements that it shares with the new program stored.
//!
//! A program method that fails leaves the engine as it was, and its pipeline is dropped.
//! One that succeeds puts its pipeline in the place of the engine's.

mod change;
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
    value::{DataValue, ReferencedTypes},
};

pub(in crate::engine) use self::query::{
    InputRows, PredicateReading, QueryProgram, ReadRequest, Reading,
};

use self::translate::StagedProgram;
use crate::{
    analysis::NameScope,
    diagnostics::{self, EngineError},
    engine::{
        Engine, PredicateSelection, check,
        compile::compiled::CompiledProgram,
        evaluate::{extensional::ExtensionalOrigin, read::ReadImport},
        link::{InputBinding, InstanceNames, Linked, ModuleFiles, is_instance_parameter},
        loaded::LoadedProgram,
        reports::ReportMark,
        resources::Resources,
        settings::Settings,
        transform::{
            filter_pushdown::FilterPushdown, fold::FoldConstants, parameters::SubstituteParameters,
            projection_pushdown::ProjectionPushdown, sparql_rewrite, unused::UnusedStatements,
        },
    },
    model::{Directive, Program, Statement, Term},
    pipeline::{Pipeline, Transformations},
};

/// The names of the engine's own transformations, which no other transformation may have:
/// the two that run before the list, and those that the list starts with.
const OWN_TRANSFORMATIONS: [&str; 6] = [
    SubstituteParameters::NAME,
    FoldConstants::NAME,
    UnusedStatements::NAME,
    sparql_rewrite::SparqlRewrite::NAME,
    FilterPushdown::NAME,
    ProjectionPushdown::NAME,
];

/// The transformations of an engine (see
/// [program_transformations](Engine::program_transformations)).
#[derive(Debug, Clone)]
pub(crate) struct EngineTransformations {
    /// The transformations, in order.
    pub(crate) list: Transformations,
    /// The engine's own transformations that the list starts with,
    /// which the list may contain where a transformation has one of their names.
    own: Transformations,
}

impl EngineTransformations {
    /// Makes `transformations` the list,
    /// with the names of the engine's own transformations reserved.
    ///
    /// # Panics
    ///
    /// Panics if a transformation of `transformations` has the name of one of the engine's own
    /// transformations but is not that transformation.
    pub(crate) fn set(&mut self, mut transformations: Transformations) {
        assert!(
            transformations.takes_names_from(&self.own, &OWN_TRANSFORMATIONS),
            "a transformation has the name of one of the engine's own transformations: {:?}",
            transformations.names()
        );
        transformations.reserve(&OWN_TRANSFORMATIONS);
        self.list = transformations;
    }
}

impl Default for EngineTransformations {
    /// Returns the engine's own transformations, with their names reserved,
    /// and those of the transformations that run before the list.
    fn default() -> Self {
        let mut own = Transformations::new();
        own.push(UnusedStatements);
        own.push(sparql_rewrite::SparqlRewrite);
        own.push(FilterPushdown);
        own.push(ProjectionPushdown);
        own.reserve(&OWN_TRANSFORMATIONS);
        Self {
            list: own.clone(),
            own,
        }
    }
}

/// The program methods.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum LoadKind {
    /// [set_program](Engine::set_program) in an engine without a program.
    Load,
    /// [set_program](Engine::set_program) in an engine with a program.
    Replace,
    /// A change of a setting that the program depends on,
    /// which stages the engine's program again as it was linked
    /// (see [restage](Engine::restage)).
    Restage,
    /// A change of the data that read imports read,
    /// which reads them again (see [reread](Engine::reread)).
    Reread,
}

impl LoadKind {
    /// Returns what the program method does, for the log.
    fn activity(self) -> &'static str {
        match self {
            LoadKind::Load => "setting the program",
            LoadKind::Replace => "replacing the program",
            LoadKind::Restage => "staging the program again",
            LoadKind::Reread => "reading imports again",
        }
    }
}

/// A program method after the transformations ran over its program.
pub(in crate::engine) struct StagedLoad {
    /// The program method.
    pub(in crate::engine) kind: LoadKind,
    /// The program that the engine was given, as it was given.
    pub(in crate::engine) given: Program,
    /// Whether the method linked the given program, and did not take the engine's program as
    /// it was linked.
    pub(in crate::engine) linked: bool,
    /// The parameters that the written program itself declares,
    /// each with the value that its declaration states.
    pub(in crate::engine) stated: Vec<(String, Option<Term>)>,
    /// The pipeline of the program: its written revision, and what the transformations made of it.
    ///
    /// It becomes the engine's if the method succeeds, and is dropped otherwise.
    pub(in crate::engine) pipeline: Pipeline,
    /// The inputs of modules that the written program's own `@use`s bind.
    pub(in crate::engine) bindings: Vec<InputBinding>,
    /// The names of the module instances in the written program.
    pub(in crate::engine) instances: InstanceNames,
    /// The values of the program's parameters, by name, which the parameter transformation put in
    /// their place.
    pub(in crate::engine) parameters: HashMap<String, DataValue>,
    /// The predicates, by resolved name, whose imports are read again,
    /// which the method rebuilds whether their statements change or not.
    pub(in crate::engine) reread: Vec<String>,
}

impl Engine {
    /// Sets a program: the first, or one that replaces the engine's.
    ///
    /// A program is set with the statements that it has, so the engine links and holds it as
    /// a complete one, in which what is missing is a problem.
    pub(in crate::engine) fn begin_set(&mut self, program: Program) -> Result<(), Vec<Diagnostic>> {
        let program = Program {
            incomplete: false,
            ..program
        };
        let kind = if self.loaded.is_some() {
            LoadKind::Replace
        } else {
            LoadKind::Load
        };
        self.start_loading(kind, program, Vec::new())
    }

    /// Returns the engine's program, for a method that changes it.
    fn held(&self) -> &LoadedProgram {
        self.loaded
            .as_ref()
            .expect("the method was given an engine with a program to change")
    }

    /// Links, writes and stages the program of a program method, translates it, and stores
    /// the rows of its facts (see [finish_loading](Self::finish_loading)).
    ///
    /// A change of a setting and a change of the data that imports read pass no program,
    /// and link nothing: they write the engine's program again as it was linked,
    /// with the values that are set for its parameters now.
    /// A change of the data rebuilds the predicates in `reread`.
    /// The method fails with the errors that staging finds (see [stage_for](Self::stage_for)),
    /// or with those of the translation (see [finish_loading](Self::finish_loading)),
    /// and takes back what it reported as [fail](Self::fail) describes.
    pub(in crate::engine) fn start_loading(
        &mut self,
        kind: LoadKind,
        program: Program,
        reread: Vec<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        tracing::info!(statements = program.statements.len(), "{}", kind.activity());

        let reports = self.reports.mark();
        let links = !matches!(kind, LoadKind::Restage | LoadKind::Reread);
        let mut files = ModuleFiles::default();
        let (given, linked, module_errors) = match kind {
            LoadKind::Restage | LoadKind::Reread => {
                (self.held().given.clone(), self.held_linked(), Vec::new())
            }
            LoadKind::Load | LoadKind::Replace => {
                let (linked, module_errors) = self.link_checked(program.clone(), &mut files);
                (program, linked, module_errors)
            }
        };
        // The reports of linking stay while the program is linked as it is,
        // so a change of a setting, which reports the problems of the program anew, keeps them.
        self.reports.own_by_linking_since(reports);

        let Linked {
            mut program,
            bindings,
            instances,
            ..
        } = linked;
        let stated = self.supply_parameters(&mut program);
        let pipeline = self.write(program);
        let mut load = self.stage_for(kind, given, pipeline, bindings, module_errors, reports)?;
        load.linked = links;
        load.stated = stated;
        load.instances = instances;
        load.reread = reread;

        // The sources that only earlier calls needed go, now that this call's program is staged.
        // No linking follows, so the module files that nothing else points into go too.
        self.sweep_sources(&load.pipeline, &load.given, &ModuleFiles::default());

        self.finish_loading(load, reports)
    }

    /// Returns the engine's program as it was linked,
    /// with the inputs that it binds and the names of its module instances.
    ///
    /// It is the written program of the engine,
    /// in which each parameter has the value that its declaration states.
    fn held_linked(&self) -> Linked {
        let held = self.held();
        let mut program = held.pipeline.program(held.pipeline.written());
        for statement in &mut program.statements {
            if let Statement::Directive(Directive::Parameter(parameter)) = statement
                && let Some((_, stated)) = held
                    .stated
                    .iter()
                    .find(|(name, _)| *name == parameter.variable.name)
            {
                parameter.value = stated.clone();
            }
        }

        Linked {
            program,
            modules: Vec::new(),
            bindings: held.bindings.clone(),
            instances: held.instances.clone(),
            prefixes_around: Vec::new(),
        }
    }

    /// Links a given program, and checks each module that it instantiates on its own
    /// (see [module_errors](Self::module_errors)).
    ///
    /// Returns the linked program and the errors of all of its modules.
    /// The problems of linking are added to the reports.
    /// `files` are the module files of the load, which each of its linkings reads through.
    fn link_checked(
        &mut self,
        program: Program,
        files: &mut ModuleFiles,
    ) -> (Linked, Vec<Diagnostic>) {
        let given = program.clone();
        let linked = self.link_program(program, files);
        let mut module_errors = Vec::new();
        for module in &linked.modules {
            module_errors.extend(self.module_errors(&given, module, files));
        }

        (linked, module_errors)
    }

    /// Stages the engine's program again after a change of a setting that it depends on,
    /// if the engine has a program, and stores what the change needs
    /// (see [finish_loading](Self::finish_loading)).
    ///
    /// The program is written and staged with the new setting as it was linked,
    /// so the change reads no module,
    /// and the result is compared with the engine's program as a replacement is:
    /// a statement that the change leaves as it was keeps what it stored.
    /// If the program does not pass with the new setting, `undo` puts the setting back,
    /// the engine stays as it was, and the errors are returned.
    pub(in crate::engine) fn restage(
        &mut self,
        undo: impl FnOnce(&mut Settings),
    ) -> Result<(), Vec<Diagnostic>> {
        if self.loaded.is_none() {
            return Ok(());
        }

        let staged = self.start_loading(LoadKind::Restage, Program::default(), Vec::new());
        if staged.is_err() {
            undo(&mut self.settings);
        }

        staged
    }

    /// Rebuilds the given predicates after a change of the data that their read imports read,
    /// so that the next run reads their imports again (see [finish_loading](Self::finish_loading)).
    ///
    /// The written program of the engine is staged again with no change,
    /// so every other statement keeps what it stored.
    /// If that fails, `undo` puts the setting back,
    /// the engine stays as it was, and the errors are returned.
    pub(in crate::engine) fn reread(
        &mut self,
        predicates: Vec<String>,
        undo: impl FnOnce(&mut Settings),
    ) -> Result<(), Vec<Diagnostic>> {
        if predicates.is_empty() {
            return Ok(());
        }

        let staged = self.start_loading(LoadKind::Reread, Program::default(), predicates);
        if staged.is_err() {
            undo(&mut self.settings);
        }

        staged
    }

    /// Returns the predicates of the read imports that `affected` selects, by resolved name.
    pub(in crate::engine) fn read_predicates(
        &self,
        affected: impl Fn(&ReadImport) -> bool,
    ) -> Vec<String> {
        let mut predicates: Vec<String> = self
            .read_imports
            .iter()
            .filter(|read| affected(read))
            .map(|read| read.predicate.clone())
            .collect();
        predicates.sort_unstable();
        predicates.dedup();
        predicates
    }

    /// Returns the predicates, by resolved name, of the read imports that read the resource
    /// of the given name.
    pub(in crate::engine) fn predicates_read_from(&self, name: &str) -> Vec<String> {
        self.read_predicates(|read| {
            read.resource
                .as_deref()
                .is_some_and(|resource| Resources::same(resource, name))
        })
    }

    /// Records a selection of predicates to keep.
    /// If the engine has a program, it is [staged again](Self::restage), so that the
    /// transformations leave the selected predicates whole,
    /// which stores the facts that the program left out and keeps the rest.
    /// If that fails, the selection is withdrawn.
    pub(in crate::engine) fn keep_selected(
        &mut self,
        selection: PredicateSelection,
    ) -> Result<(), Vec<Diagnostic>> {
        self.settings.kept.push(selection);
        self.restage(|settings| {
            settings.kept.pop();
        })
    }

    /// Runs the transformations over the written revision `pipeline` of a program method,
    /// which began at the report mark `reports`.
    ///
    /// The program as written is validated on its own before the transformations run,
    /// in stores apart from the engine's, which also resolves its parameters.
    /// So the transformations see only a program that passes,
    /// the type analysis and the stratification are checked on the written statements,
    /// and the translation of the program that the transformations make of it reports nothing new.
    /// The parameter transformation then replaces the parameters by their values,
    /// and the registered transformations follow.
    /// `bindings` are the inputs of modules that the program's own `@use`s bind.
    ///
    /// The method ends here (see [fail](Self::fail)) if linking or the validation reported an
    /// error, or if `module_errors`, the errors that the checks of the program's modules
    /// found, are not empty.
    /// It fails with the errors reported since `reports`,
    /// a problem that ended the validation early after them,
    /// and the errors of the modules,
    /// in the order and without the repeats of a [check](Engine::check_program).
    fn stage_for(
        &mut self,
        kind: LoadKind,
        given: Program,
        mut pipeline: Pipeline,
        bindings: Vec<InputBinding>,
        module_errors: Vec<Diagnostic>,
        reports: ReportMark,
    ) -> Result<StagedLoad, Vec<Diagnostic>> {
        let validated = match self.validate_written(&pipeline, &bindings) {
            Ok(validated) => Some(validated),
            Err(problem) => {
                self.reports.add(problem, &self.sources);
                None
            }
        };
        let reported = self.reports.take_errors_since(reports);
        let errors = check::with_module_errors(reported, module_errors);
        let Some((parameters, referenced_types)) = validated.filter(|_| errors.is_empty()) else {
            return Err(self.fail(kind, reports, errors));
        };

        let transformations = self.transformations_with(&parameters, referenced_types, &pipeline);
        pipeline.apply(&transformations);

        Ok(StagedLoad {
            kind,
            given,
            linked: true,
            stated: Vec::new(),
            pipeline,
            bindings,
            instances: InstanceNames::default(),
            parameters,
            reread: Vec::new(),
        })
    }

    /// Returns the transformations that a written program passes through:
    /// the parameter transformation with the given values,
    /// constant folding with the types that `@type` definitions declare,
    /// then the registered transformations.
    pub(in crate::engine) fn transformations_with(
        &mut self,
        parameters: &HashMap<String, DataValue>,
        referenced_types: ReferencedTypes,
        pipeline: &Pipeline,
    ) -> Transformations {
        let folding = FoldConstants::new(referenced_types, self.context);
        let statements = pipeline
            .statements(pipeline.written())
            .map(|(_, statement)| statement);
        let substitution = SubstituteParameters::new(parameters, statements);
        self.settings
            .transformations
            .list
            .preceded_by(folding)
            .preceded_by(substitution)
    }

    /// Translates the staged program of a program method, and stores the rows of its facts.
    ///
    /// A method that fails changes nothing, and its pipeline is dropped.
    ///
    /// The reports made since `reports` are rewritten to refer to the written program,
    /// as are the errors of a translation that fails, which are the problems of the program
    /// with its data (see [translate](Self::translate)).
    /// A change of the data that imports read drops those that the engine reported already:
    /// it validates the statements of the engine's program again, whose warnings were
    /// reported when it was set.
    fn finish_loading(
        &mut self,
        load: StagedLoad,
        reports: ReportMark,
    ) -> Result<(), Vec<Diagnostic>> {
        let program = self.staged_program(&load.pipeline);
        let outcome = match load.kind {
            LoadKind::Load => self.load_staged(&load, &program),
            LoadKind::Replace | LoadKind::Restage | LoadKind::Reread => {
                self.change_staged(&load, &program)
            }
        };
        let known = if load.kind == LoadKind::Reread {
            ReportMark::FIRST
        } else {
            reports
        };
        // Every method reports the values that its program leaves unused,
        // so those that the engine's program left unused go with it.
        if outcome.is_ok() {
            self.reports.forget_unused_values_before(reports);
        }
        self.reports
            .present_since(reports, known, |report| program.written.present(report));

        match outcome {
            Ok(compiled) => {
                let (rules, strata) = (compiled.rules.len(), compiled.strata.len());
                self.run.skeletons.clear();
                self.run.last_applied.resize(compiled.rules.len(), 0);
                self.loaded = Some(LoadedProgram {
                    given: load.given,
                    stated: load.stated,
                    pipeline: load.pipeline,
                    written: program.written,
                    bindings: load.bindings,
                    instances: load.instances,
                    compiled: Arc::new(compiled),
                });

                // A replacement and a method that stages the whole program again report the
                // problems of the whole program, so the earlier reports about the program go,
                // and those of its linking too if the method linked it again.
                // A change of the data that imports read keeps them, since it changes nothing
                // that the program is checked for.
                // The reports about reading imports stay while the rows read do.
                if matches!(load.kind, LoadKind::Replace | LoadKind::Restage) {
                    self.reports.forget_before(reports, load.linked);
                }

                tracing::debug!(
                    rules,
                    strata,
                    predicates = self.stores.predicates.len(),
                    input = self.input_fact_count(),
                    unread = self.unread.imports.len(),
                    "program set"
                );

                Ok(())
            }
            Err(problems) => {
                let problems = problems
                    .into_iter()
                    .map(|problem| program.written.present(problem))
                    .collect();
                Err(self.fail(load.kind, reports, problems))
            }
        }
    }

    /// Ends a program method that failed, and returns its errors,
    /// each with the location of every label that points into a registered source.
    ///
    /// The errors are not among the reports.
    /// A method that fails in an engine with a program takes back the warnings that it reported
    /// since `reports`, which are about a program that the engine does not hold.
    /// A failed `set_program` in an engine without a program keeps them,
    /// so that a front end can show them beside the errors.
    fn fail(
        &mut self,
        kind: LoadKind,
        reports: ReportMark,
        errors: Vec<Diagnostic>,
    ) -> Vec<Diagnostic> {
        debug_assert!(
            !errors.is_empty()
                && errors
                    .iter()
                    .all(|error| error.severity() == Severity::Error),
            "a program method fails with at least one error, and with errors only: {errors:?}"
        );
        if kind != LoadKind::Load {
            self.reports.take_since(reports);
        }

        errors
            .into_iter()
            .map(|error| self.sources.locate(error))
            .collect()
    }

    /// Translates a staged first program and stores the rows of its facts.
    ///
    /// The program's facts go into revision 0.
    /// The rows added through [add_rows](Engine::add_rows) before the program get a revision
    /// of their own, as such rows do after it.
    /// If the translation fails, they wait for the next program.
    fn load_staged(
        &mut self,
        load: &StagedLoad,
        program: &StagedProgram,
    ) -> Result<CompiledProgram, Vec<Diagnostic>> {
        let checkpoint = self.checkpoint();
        let waiting = std::mem::take(&mut self.unloaded_rows);
        let translated =
            match self.translate(load, program, Vec::new(), waiting.blocks(), checkpoint) {
                Ok(translated) => translated,
                Err(problems) => {
                    self.unloaded_rows = waiting;
                    return Err(problems);
                }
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

        self.unread = translated.unread;
        self.read_imports.clear();

        Ok(translated.compiled)
    }

    /// Checks the rows that a program method is about to store against the column types that
    /// its program was analyzed with (see [assert_stored_types](Self::assert_stored_types)).
    fn assert_stored_types_of<'r>(
        &self,
        compiled: &CompiledProgram,
        rows: impl IntoIterator<Item = (&'r TableId, &'r RowBuffer)>,
    ) {
        for (&table, rows) in rows {
            self.assert_stored_types(&compiled.types, table, rows);
        }
    }

    /// Stores input rows at one revision, as an extensional block of each table that gains
    /// rows, and returns the tables that gained rows.
    ///
    /// A table holds each row once (see [unstored_rows](Self::unstored_rows)).
    pub(in crate::engine) fn store_input(
        &mut self,
        rows: impl IntoIterator<Item = (TableId, RowBuffer)>,
        revision: Revision,
        origin: ExtensionalOrigin,
    ) -> Vec<TableId> {
        let mut grown = Vec::new();
        for (table, rows) in rows {
            let rows = self.unstored_rows(table, rows, origin);
            let order = ColumnOrder::identity(rows.arity());
            let stored = self.stores.manager.add_rows(table, revision, order, rows);
            if stored > 0 {
                self.record_extensional(table, revision, origin);
                grown.push(table);
            }
        }

        grown
    }

    /// Returns the rows of `origin` that a table does not hold as input facts yet.
    ///
    /// A row that the table holds as an input fact of the other origin is
    /// [recorded](crate::engine::evaluate::extensional::SharedRows) instead.
    /// A row that the table holds as a derived row is returned too, since a later run may drop
    /// the derived rows, and the table is invalidated:
    /// the next run drops its derived rows and derives them again, past the input rows.
    fn unstored_rows(
        &mut self,
        table: TableId,
        rows: RowBuffer,
        origin: ExtensionalOrigin,
    ) -> RowBuffer {
        if self.stores.manager.blocks(table).is_empty() {
            return rows;
        }

        let extensional: Vec<(Range<Revision>, ExtensionalOrigin)> = self
            .stores
            .extensional
            .get(&table)
            .map(|blocks| {
                blocks
                    .iter()
                    .map(|block| (block.range.clone(), block.origin))
                    .collect()
            })
            .unwrap_or_default();
        let mut unstored = RowBuffer::new(rows.arity());
        let mut shared = RowBuffer::new(rows.arity());
        let mut derived = false;
        for index in 0..rows.len() {
            let row = rows.row(index);
            let Some(revision) = self.stores.manager.revision_of(table, row) else {
                unstored.push_row(row);
                continue;
            };

            match extensional
                .iter()
                .find(|(range, _)| range.contains(&revision))
            {
                Some((_, held)) if *held != origin => shared.push_row(row),
                Some(_) => {}
                None => {
                    derived = true;
                    unstored.push_row(row);
                }
            }
        }
        if derived {
            self.run.invalidated.insert(table);
        }
        if !shared.is_empty() {
            self.stores.shared.record(table, origin, shared);
        }

        unstored
    }

    /// Gives the `@parameter` declarations of a program the values set through
    /// [set_parameter](Engine::set_parameter), whatever values they state,
    /// and returns each parameter that the program declares with the value that its
    /// declaration states.
    ///
    /// Only the declarations of the program itself are given values.
    /// The values of a module instance's parameters come from its `@use`.
    /// A value whose parameter is not declared waits for a program that declares the
    /// parameter, with a warning that the declaration is [missing](diagnostics::missing).
    pub(in crate::engine) fn supply_parameters(
        &mut self,
        program: &mut Program,
    ) -> Vec<(String, Option<Term>)> {
        let mut stated = Vec::new();
        for statement in &mut program.statements {
            let Statement::Directive(Directive::Parameter(parameter)) = statement else {
                continue;
            };

            let name = &parameter.variable.name;
            if is_instance_parameter(name) {
                continue;
            }

            let value = match self.settings.parameters.get(name) {
                Some(value) => parameter.value.replace(value.clone()),
                None => parameter.value.clone(),
            };
            stated.push((name.clone(), value));
        }

        let declared: Vec<&str> = stated.iter().map(|(name, _)| name.as_str()).collect();
        let mut unused: Vec<&String> = self
            .settings
            .parameters
            .keys()
            .filter(|name| !declared.contains(&name.as_str()))
            .collect();
        unused.sort();
        for name in unused {
            let warning = EngineError::UnusedParameterValue { name: name.clone() }.diagnostic();
            let warning = with_declared_parameters(warning, &declared);
            let warning = diagnostics::missing(warning, program.incomplete);
            self.reports.add_unused_value_report(warning, &self.sources);
        }

        stated
    }

    /// Returns the error of a value for a parameter that the engine's program does not
    /// declare, or `None` if the program declares it or the engine has no program.
    pub(in crate::engine) fn undeclared_parameter(&self, name: &str) -> Option<Diagnostic> {
        let held = self.loaded.as_ref()?;
        let declared: Vec<&str> = held.stated.iter().map(|(name, _)| name.as_str()).collect();
        if declared.contains(&name) {
            return None;
        }

        let problem = EngineError::UnknownParameter {
            name: name.to_owned(),
        }
        .diagnostic();
        Some(with_declared_parameters(problem, &declared))
    }

    /// Makes the pipeline of a linked program, which is its written revision.
    ///
    /// The transformations over the pipeline keep whole the predicates that the calls of
    /// [keep_predicates](Engine::keep_predicates) select,
    /// and every column of every import after
    /// [keep_import_columns](Engine::keep_import_columns).
    pub(in crate::engine) fn write(&mut self, program: Program) -> Pipeline {
        self.sources.reserve_files(&program);

        let mut pipeline = Pipeline::new(program);
        pipeline.keep(self.selected_predicates(&pipeline));
        if self.settings.retain_import_columns {
            pipeline.retain_import_columns();
        }

        pipeline
    }

    /// Returns the predicates of a pipeline's written program that the calls of
    /// [keep_predicates](Engine::keep_predicates) select.
    ///
    /// A selection by role leaves out the predicates that no statement derives or gives
    /// facts, since no transformation can leave out facts that they do not have.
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

    /// Registers `text` under `name`, parses it, and passes the parsed program to `call`.
    ///
    /// `call` is a method that takes a program, such as [set_program](Self::set_program),
    /// or any other function that takes one.
    /// [set_program_text](Self::set_program_text) is this method with
    /// [set_program](Self::set_program).
    /// A text with a parse error is not passed on. Warnings alone do not stop it.
    /// The engine drops the source once nothing points into it (see [sources](Self::sources)).
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more,
    /// every diagnostic of a parse that reported an error,
    /// or the errors of `call`.
    pub fn with_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
        call: impl FnOnce(&mut Engine, Program) -> Result<(), Vec<Diagnostic>>,
    ) -> Result<(), Vec<Diagnostic>> {
        let (program, diagnostics) = self
            .parse_program_text(name, text)
            .map_err(|refused| vec![refused])?;
        if diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity() == Severity::Error)
        {
            return Err(diagnostics);
        }

        call(self, program)
    }
}

/// Returns a diagnostic about a parameter that a program does not declare,
/// with a note that lists the parameters that the program does declare, if it declares any.
fn with_declared_parameters(diagnostic: Diagnostic, declared: &[&str]) -> Diagnostic {
    if declared.is_empty() {
        return diagnostic;
    }

    let mut declared = declared.to_vec();
    declared.sort_unstable();
    declared.dedup();
    diagnostic.with_note(format!(
        "the program declares: `${}`",
        declared.join("`, `$")
    ))
}
