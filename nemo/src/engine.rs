//! The reasoning engine, which evaluates a program to its fixpoint.
//!
//! An [Engine] owns the physical stores (the tables and the dictionary),
//! the program [pipeline](crate::pipeline), and the compiled rules.
//! Its public functions are its *methods*:
//! - The *loading methods*, [load](Engine::load), [extend](Engine::extend) and
//!   [reload](Engine::reload), translate a program.
//!   Facts become stored rows, and rules are compiled into executable form.
//! - [reason](Engine::reason) evaluates the rules semi-naively to the fixpoint.
//!   One call of it to its end is a *run*.
//! - [rows](Engine::rows) and the other result methods read the stored facts back as values.
//!
//! The *written program* is the program as the loading methods received it.
//! The pipeline stages may rewrite it, and what the engine evaluates is the
//! *compiled program*.
//! Results, traces and diagnostics refer to the written program.
//!
//! A diagnostic that a method returns or [reports](Engine::reports) has the
//! [location](crate::diagnostics::Location) of every label that points into a source
//! registered with the engine: the name of the source, the line and the column.
//!
//! The engine covers Datalog with expressions (filters, assignments, head computations),
//! stratified negation, aggregates, existential rules (the restricted chase),
//! and global parameters.
//! Other features are reported as unsupported.
//!
//! The engine's submodules, in the order a program passes through them:
//! - `link` instantiates the modules a program uses, before the program is loaded.
//! - `transform` contains the engine's own pipeline stages.
//! - `compile` translates statements into executable rules.
//! - `evaluate` applies the rules until the fixpoint.
//! - `trace` explains why a fact holds.
//! - `results` reads the stored facts back.
//!
//! Alongside them:
//! - `staging` implements the loading methods.
//! - `check` implements the check of a program.
//! - `imported_rows` keeps the rows given through [import_rows](Engine::import_rows).
//! - [remote] implements the methods suspended for data from the network.
//! - `cancel` implements cancellation.

mod cancel;
mod check;
mod compile;
mod evaluate;
mod imported_rows;
mod link;
mod loaded;
pub mod remote;
mod results;
mod settings;
mod staging;
mod stored_types;
mod stores;
mod trace;
mod transform;
mod written;

#[cfg(test)]
mod tests;
pub use cancel::CancelToken;
pub use check::{CheckReport, InferredTypes, RuleTypes};
pub use results::{
    PredicateCursor, RowChunk,
    export::{ExportFormat, ExportSpec},
    predicates::{PredicateInfo, PredicateRole, PredicateSelection},
};

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_physical::{
    diagnostics::{Diagnostic, Location, Span},
    management::Revision,
    value::{DataValue, ErrorCounts, IriRef, Type, ValueRef},
};

use crate::{
    diagnostics::{
        AboutResource, EngineError,
        render::{Renderer, SourceLookup},
    },
    engine::{
        compile::translation::TranslationState,
        evaluate::run_state::RunState,
        loaded::LoadedProgram,
        remote::{Client, ClientSlot, PendingRequest, Progress, RequestId, Response, Suspension},
        settings::Settings,
        stores::Stores,
    },
    model::{Directive, Fact, FileId, Identifier, Program, Statement, Term},
    pipeline::{Pipeline, RegisteredSource, ReportMark, RevisionText, Stages, StatementId},
    telemetry::{EngineEvent, EngineTimings, EventSink},
    trace::{
        TraceResponse, WrittenRule,
        query::{
            NodeResponse, TableEntriesForTreeNodesQuery, TreeForTableQuery, TreeForTableResponse,
        },
    },
};

/// The reasoning engine over one program.
///
/// A panic inside a method is a bug in Nemo.
/// It can leave the engine half-updated,
/// so after a panic unwinds out of a method, the engine must be dropped, not used again.
///
/// # Example
///
/// ```
/// use nemo::{engine::Engine, model::Program};
///
/// let (program, diagnostics) = Program::parse(
///     "edge(1, 2) . edge(2, 3) .
///      reach(?x, ?y) :- edge(?x, ?y) .
///      reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
/// );
/// assert!(diagnostics.is_empty());
///
/// let mut engine = Engine::new();
/// engine.load(program)?;
/// engine.reason()?;
/// assert!(engine.is_at_fixpoint());
/// assert_eq!(engine.count("reach")?, 3);
/// # Ok::<(), nemo::diagnostics::Diagnostic>(())
/// ```
#[derive(Debug, Default)]
pub struct Engine {
    /// The program pipeline, which stores the registered sources, the revisions of the
    /// loaded program, and the reports.
    pipeline: Pipeline,
    /// The stored data: the tables, the dictionary, and the registered predicates.
    stores: Stores,
    /// The program that the engine holds, or `None` before [load](Self::load).
    loaded: Option<LoadedProgram>,
    /// The translation state kept between translations.
    ///
    /// An extension, and the rows added through [import_rows](Self::import_rows) after a
    /// load, are translated against it.
    translation: TranslationState,
    /// What the runs have done so far, and where the next run continues.
    run: RunState,
    /// What the user set the engine up with, such as its parameters and its client.
    settings: Settings,
    /// The rows added through [import_rows](Self::import_rows) before a program is loaded,
    /// one block per predicate.
    ///
    /// The first [load](Self::load) checks them against the program and stores them.
    /// They stay here until a load succeeds.
    unloaded_rows: imported_rows::UnloadedRows,
    /// Where the reports about a program that is being linked begin,
    /// if [link](Self::link) was called since the last loading method or check began.
    ///
    /// The loading method that follows counts the reports from here on as its program's.
    linked_from: Option<ReportMark>,
    /// The method suspended for data from the network, if any (see [pending](Self::pending)).
    suspension: Option<Suspension>,
    /// The last id given to a request of a suspended method.
    request_ids: u64,
}

impl Engine {
    /// Creates an empty engine.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a source text under a name, and returns the file id for spans into it.
    ///
    /// If the text is parsed with this id, every diagnostic, from the parser or the engine,
    /// points into the registered text.
    /// The id differs from the file id of every program that the engine was given before,
    /// also of a program whose text is not registered.
    /// The source stays registered for the engine's lifetime.
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more.
    pub fn add_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<FileId, Diagnostic> {
        let (name, text) = Self::source_within_limit(name.into(), text.into())?;
        Ok(self.pipeline.add_source(name, text))
    }

    /// Registers a source text for one call, as [add_source](Self::add_source) does,
    /// except that the source is dropped once the engine holds nothing that points into it
    /// (see [sources](Self::sources)).
    pub(in crate::engine) fn add_transient_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<FileId, Diagnostic> {
        let (name, text) = Self::source_within_limit(name.into(), text.into())?;
        Ok(self.pipeline.add_transient_source(name, text))
    }

    /// Returns a source's name and text,
    /// or [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more,
    /// which the 32-bit offsets of a span cannot address.
    fn source_within_limit(name: String, text: String) -> Result<(String, String), Diagnostic> {
        if u32::try_from(text.len()).is_err() {
            return Err(EngineError::SourceTooLarge { name: name.clone() }
                .diagnostic()
                .with_resource(name));
        }

        Ok((name, text))
    }

    /// Reads a program file and registers it under its path.
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_UNREADABLE](crate::codes::SOURCE_UNREADABLE) if the file cannot be read,
    /// and [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) if it is 4 GiB or larger.
    pub fn read_source(&mut self, path: &Path) -> Result<FileId, Diagnostic> {
        let name = path.display().to_string();
        let text = std::fs::read_to_string(path).map_err(|error| {
            EngineError::SourceUnreadable {
                name: name.clone(),
                reason: error.to_string(),
            }
            .diagnostic()
            .with_resource(name.clone())
        })?;

        self.add_source(name, text)
    }

    /// Parses a registered source with its own file id.
    ///
    /// The spans of the program and of the diagnostics then point into the registered text,
    /// and the labels of the diagnostics have their locations in it.
    ///
    /// # Panics
    ///
    /// Panics for an id that [add_source](Self::add_source) or
    /// [read_source](Self::read_source) did not return.
    pub fn parse_source(&self, file: FileId) -> (Program, Vec<Diagnostic>) {
        let text = self
            .source(file)
            .expect("the engine handed out the file id");
        let (program, diagnostics) = Program::parse_with_file(text, file);
        let diagnostics = diagnostics
            .into_iter()
            .map(|diagnostic| self.pipeline.locate(diagnostic))
            .collect();
        (program, diagnostics)
    }

    /// Returns the text registered under a file id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub fn source(&self, file: FileId) -> Option<&str> {
        self.pipeline.text(file)
    }

    /// Returns the name registered under a file id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub fn file_name(&self, file: FileId) -> Option<&str> {
        self.pipeline.file_name(file)
    }

    /// Returns every registered source.
    ///
    /// Besides the sources registered with [add_source](Self::add_source) and
    /// [read_source](Self::read_source), these are the sources that the engine registered
    /// itself: the texts given to [with_source](Self::with_source),
    /// [check_source](Self::check_source) and the methods built on them,
    /// and the module files and module instances that [link](Self::link) read.
    /// So a diagnostic can be rendered against the text that its spans point into.
    ///
    /// The engine keeps a source that it registered itself while something that it holds
    /// points into the source: a statement of the loaded program,
    /// of a program whose loading method is suspended, or a [report](Self::reports).
    /// When the next loading method or check begins, it drops the others.
    /// The sources of a call are therefore registered until the next such call,
    /// and their file ids are given to no other source.
    pub fn sources(&self) -> impl Iterator<Item = RegisteredSource<'_>> {
        self.pipeline.sources()
    }

    /// Returns a diagnostic as text, which quotes the lines of the registered sources that the
    /// diagnostic's labels point at.
    ///
    /// The text ends with a newline and contains no escape sequences.
    /// A [Renderer] over the engine writes the colours of a terminal.
    pub fn render(&self, diagnostic: &Diagnostic) -> String {
        Renderer::plain(self).show(diagnostic)
    }

    /// Returns the location where a span starts in a registered source:
    /// the name of the source, the line and the column.
    /// Returns `None` for a span whose file id the engine did not hand out.
    pub fn location(&self, span: Span) -> Option<Location> {
        self.pipeline.location(span)
    }

    /// Returns a result whose error has the location of every label
    /// that points into a registered source.
    fn located<T>(&self, result: Result<T, Diagnostic>) -> Result<T, Diagnostic> {
        result.map_err(|problem| self.pipeline.locate(problem))
    }

    /// Sets the directory against which relative import resources are resolved,
    /// instead of the directory of the file that contains the import.
    ///
    /// A module's own imports are still resolved against the module's directory,
    /// so that a module can ship the data it reads.
    pub fn set_import_directory(&mut self, directory: impl Into<PathBuf>) {
        self.settings.import_directory = Some(directory.into());
    }

    /// Registers an in-memory resource under a name.
    ///
    /// An import of a resource with that name reads these bytes instead of the filesystem.
    /// This makes data that exists only in memory available to `@import` directives,
    /// such as a browser blob or a text built in another language.
    pub fn add_resource(&mut self, name: impl Into<String>, bytes: impl Into<Arc<[u8]>>) {
        self.settings.resources.insert(name.into(), bytes.into());
    }

    /// Sets the value of a parameter, which a program declares with `@parameter`.
    ///
    /// The loading methods and [check](Self::check) give the parameter this value in every
    /// program that they are given afterwards, whatever value its declaration states.
    /// The loaded program keeps the values it was loaded with,
    /// so a value set after a load takes effect with the next [reload](Self::reload).
    /// `name` is the name of the parameter, with or without its `$`.
    ///
    /// The value is a term, which may read other parameters, as `$limit * 2` does.
    /// A Rust integer, float, boolean or string converts into a term,
    /// [Term::value] returns the term of a [DataValue], and [Term::parse] reads a term from
    /// text.
    ///
    /// Only a parameter that the program itself declares takes its value from here:
    /// a parameter of a module gets its value from the `@use` of the module.
    /// While a value is set for a parameter that a program does not declare,
    /// the loading methods refuse the program.
    /// [unset_parameter](Self::unset_parameter) removes a value.
    ///
    /// # Example
    ///
    /// ```
    /// use nemo::{engine::Engine, model::Program};
    ///
    /// let (program, _) = Program::parse(
    ///     "@parameter $limit: int .
    ///      n(1) . n(2) . n(3) .
    ///      small(?x) :- n(?x), ?x < $limit .",
    /// );
    ///
    /// let mut engine = Engine::new();
    /// engine.set_parameter("limit", 3);
    /// engine.load(program)?;
    /// engine.reason()?;
    /// assert_eq!(engine.count("small")?, 2);
    /// # Ok::<(), nemo::diagnostics::Diagnostic>(())
    /// ```
    pub fn set_parameter(&mut self, name: &str, value: impl Into<Term>) {
        self.settings
            .parameters
            .insert(parameter_name(name).to_owned(), value.into());
    }

    /// Removes the value that [set_parameter](Self::set_parameter) set for a parameter,
    /// and returns whether one was set.
    ///
    /// The programs given to the loading methods afterwards have the value that the
    /// parameter's declaration states.
    pub fn unset_parameter(&mut self, name: &str) -> bool {
        self.settings
            .parameters
            .remove(parameter_name(name))
            .is_some()
    }

    /// Makes imports store every declared column, including those that no rule reads.
    ///
    /// By default, imports are loaded partially:
    /// the columns no rule reads are skipped, and the rows no rule can use are discarded.
    /// This does not change what the rules derive.
    /// A skipped column is still read, so a row that is malformed there is dropped and
    /// reported as in a whole load,
    /// but rows that differ only in skipped columns are stored as one.
    /// Call this before tracing, which names facts by all their columns.
    ///
    /// The rows that no rule can use are still discarded,
    /// and if only rules read a SPARQL import, the engine may still leave it unloaded,
    /// and ask the endpoint during reasoning for just the facts that the rules look up.
    /// [keep](Self::keep) keeps every fact of an import.
    ///
    /// It takes effect for programs loaded afterwards.
    pub fn retain_import_columns(&mut self) {
        self.settings.retain_import_columns = true;
    }

    /// Makes the engine keep every fact of the selected predicates,
    /// as it does for the program's [outputs](Self::outputs).
    ///
    /// A selected predicate is loaded or derived even if no output needs it.
    /// An imported predicate that is selected keeps every column and every row,
    /// and a SPARQL import of one is fetched whole, by its query as written, and kept.
    /// So [rows](Self::rows), [count](Self::count), tracing and exports cover every fact of a
    /// selected predicate.
    /// [outputs](Self::outputs) still returns only the program's outputs,
    /// and a name that the program does not use selects nothing.
    ///
    /// Each call adds to the selection, which holds for every program loaded afterwards.
    /// A selection by role selects by the roles that each program gives its predicates.
    ///
    /// If a program is loaded, the call also takes effect for it:
    /// the facts and imports that the load left out for the selected predicates are stored
    /// now, and an import that was stored in part is read again, whole.
    /// The next [reason](Self::reason) derives what is missing,
    /// as after an [extension](Self::extend) with the same statements.
    ///
    /// # Errors
    ///
    /// Without a loaded program, the call fails only with
    /// [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED),
    /// if another method is suspended for data from the network.
    /// With one, it also returns the first problem of the data that it reads,
    /// and [NO_CLIENT](crate::codes::NO_CLIENT) or
    /// [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) as [load](Self::load) does.
    /// A call that fails changes nothing, and selects nothing.
    ///
    /// # Panics
    ///
    /// Panics as [extend](Self::extend) does.
    pub fn keep(&mut self, selection: PredicateSelection) -> Result<(), Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.start_keep(selection);
        let kept = self.complete(progress);
        self.located(kept)
    }

    /// Selects predicates to keep as [keep](Self::keep) does, but sends no request.
    ///
    /// If the imports that a loaded program must now read need data from the network,
    /// it returns [Progress::Suspended] with their requests, with the loaded program unchanged.
    /// [resume](Self::resume) then continues with the responses,
    /// and [discard_pending](Self::discard_pending) withdraws the selection.
    ///
    /// # Errors
    ///
    /// Returns what [keep](Self::keep) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    ///
    /// # Panics
    ///
    /// Panics as [keep](Self::keep) does.
    pub fn start_keep(&mut self, selection: PredicateSelection) -> Result<Progress, Diagnostic> {
        self.refuse_while_suspended("keeping predicates")?;
        let progress = self.choosing_context(|engine| engine.keep_selected(selection));
        self.located(progress)
    }

    /// Returns the pipeline stages that run over every loaded program,
    /// so that more stages can be added.
    ///
    /// The list starts with the engine's own stages:
    /// `unused`, `sparql` and `filter`.
    /// The engine's stages `parameters` and `fold` run before the list.
    /// The names of these five stages are reserved: the list refuses an added stage that has
    /// one, also after the engine's stage of that name is removed,
    /// as it refuses a second stage of any name.
    /// A stage rewrites the program through a [Commit](crate::pipeline::Commit),
    /// and maps a proof over what it wrote back onto what it read,
    /// so that results, traces and diagnostics refer to the written program.
    /// Changes take effect for programs loaded afterwards.
    pub fn stages_mut(&mut self) -> &mut Stages {
        &mut self.settings.stages.0
    }

    /// Sends the engine's telemetry [EngineEvent]s to the given sink.
    ///
    /// [telemetry](crate::telemetry) describes the events
    /// and the ready-made [Recorder](crate::telemetry::Recorder).
    /// Without a sink, events cost nothing.
    pub fn set_telemetry(&mut self, sink: Arc<dyn EventSink<EngineEvent>>) {
        self.settings.telemetry.install(sink);
    }

    /// Returns a handle that cancels the method the engine is running.
    ///
    /// The handle can be cloned and used from any thread,
    /// and every handle of the engine sets the same flag.
    /// [CancelToken] says which methods check it.
    pub fn cancel_token(&self) -> CancelToken {
        self.settings.cancel.clone()
    }

    /// Links a program: instantiates every module it uses with `@use`,
    /// and resolves every module-qualified name.
    ///
    /// The result is a program that the loading methods accept.
    /// A program without a `@use` is returned unchanged.
    /// A `@use` names a module relative to the directory of the file that contains it,
    /// or to the working directory for a program without a file,
    /// or inside a [module root](Self::add_module_root).
    /// A text registered with [add_module](Self::add_module) is read instead of the module's file.
    /// Warnings are added to the [reports](Self::reports).
    ///
    /// The module files and the module instances are registered as [sources](Self::sources)
    /// for the linked program.
    /// The next loading method or check keeps them only if it is given that program,
    /// so a linked program is loaded or checked before another program is.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the modules:
    /// a file that cannot be read or does not parse, a cycle, an alias used twice,
    /// a name that an instance does not offer, or a binding or a parameter that does not fit.
    pub fn link(&mut self, program: Program) -> Result<Program, Diagnostic> {
        let mark = self.pipeline.mark_reports();
        self.linked_from.get_or_insert(mark);

        let linked = self.link_program(program);
        self.located(linked)
    }

    /// Loads a program: stores its facts, reads its imports, and compiles its rules.
    ///
    /// The program becomes the written program:
    /// results, traces and diagnostics refer to its statements,
    /// not to what the pipeline stages rewrite them into.
    /// A program that uses modules must be [linked](Self::link) first.
    /// A relative resource is resolved against the
    /// [import directory](Self::set_import_directory) if one is set,
    /// and otherwise against the directory of the file that contains the import.
    ///
    /// Only what the program's [outputs](Self::outputs) need is loaded:
    /// a rule, a fact or an import that no output needs, directly or through rules,
    /// is left out, and its predicate is neither stored nor derived.
    /// A rule with a condition without variables that is false never fires,
    /// so it needs nothing, as when a parameter switches it off.
    /// A predicate that the program declares `@input` is kept as an output is,
    /// so that the rows given to it are stored.
    /// [keep](Self::keep) selects more predicates to keep, before the load or after it.
    ///
    /// Remote imports are fetched through the engine's [client](Self::set_client)
    /// before anything is registered or stored.
    /// Facts and option values evaluate `NOW()` at the same instant as the next run
    /// (see [reason](Self::reason)).
    ///
    /// # Errors
    ///
    /// - Returns [ALREADY_LOADED](crate::codes::ALREADY_LOADED) if the engine already holds a
    ///   program (see [has_program](Self::has_program)).
    /// - Returns [NOT_LINKED](crate::codes::NOT_LINKED) for a program that is not linked.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if another method is suspended
    ///   for data from the network (see [pending](Self::pending)).
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if a value is
    ///   [set](Self::set_parameter) for a parameter that the program does not declare.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) if the imports need data from the network but
    ///   the engine has no client, and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) if the
    ///   [cancel token](Self::cancel_token) stops the wait for the responses.
    ///   The load then changes nothing.
    /// - Otherwise, returns the first problem of the program or its data.
    ///
    /// A load that fails registers no predicate, so another program can be loaded instead.
    ///
    /// # Panics
    ///
    /// Panics if a pipeline stage rewrites the program into one that translation refuses,
    /// although the program as written passes: the stage has a bug.
    pub fn load(&mut self, program: Program) -> Result<(), Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.start_load(program);
        let loaded = self.complete(progress);
        self.located(loaded)
    }

    /// Loads a program as [load](Self::load) does, but sends no request.
    ///
    /// If the imports need data from the network, it returns [Progress::Suspended] with their
    /// requests, having registered and stored nothing.
    /// [resume](Self::resume) then continues the load with the responses.
    ///
    /// # Errors
    ///
    /// Returns what [load](Self::load) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    ///
    /// # Panics
    ///
    /// Panics as [load](Self::load) does.
    pub fn start_load(&mut self, program: Program) -> Result<Progress, Diagnostic> {
        self.refuse_while_suspended("loading")?;
        let progress = self.choosing_context(|engine| engine.load_program(program));
        self.located(progress)
    }

    /// Extends the loaded program with new statements.
    ///
    /// The new facts are stored and the new imports read.
    /// The pipeline stages run over the whole program again, and it is compiled again,
    /// since its strata and join orders depend on every rule.
    /// The tables are kept, and every loaded rule that the stages rewrite as before continues
    /// semi-naive evaluation where it left off.
    /// If the extension makes the stages rewrite a loaded rule differently,
    /// what the old rewrite derived is dropped at the next run and derived again.
    ///
    /// The [outputs](Self::outputs) are those of the extended program,
    /// and only what they need is kept, as in a [load](Self::load).
    /// So if the loaded program declares no output and the extension declares one,
    /// the other predicates, which were outputs until then, are left out
    /// unless the declared outputs need them.
    /// The next [reason](Self::reason) continues to the new fixpoint,
    /// and evaluates `NOW()` at the same instant as the extension's facts and option values.
    /// If a new statement adds facts to a predicate that a rule reads under negation or
    /// aggregation, the derived facts that depend on it are dropped and derived again.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded,
    ///   [NOT_LINKED](crate::codes::NOT_LINKED) for an extension that is not linked,
    ///   and [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if another method is suspended for
    ///   data from the network.
    /// - Returns [EXTENSION_DECLARES_BASE](crate::codes::EXTENSION_DECLARES_BASE),
    ///   [EXTENSION_REBINDS_PREFIX](crate::codes::EXTENSION_REBINDS_PREFIX) or
    ///   [EXTENSION_REDEFINES_PARAMETER](crate::codes::EXTENSION_REDEFINES_PARAMETER) for an
    ///   extension that declares a `@base` other than the loaded program's,
    ///   binds one of its prefixes to another IRI, or declares one of its parameters again.
    ///   These would change the meaning of the loaded statements,
    ///   so they need [reload](Self::reload).
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if a value is
    ///   [set](Self::set_parameter) for a parameter that neither the extension nor the loaded
    ///   program declares.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) or
    ///   [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) as [load](Self::load) does,
    ///   with the loaded program unchanged.
    /// - Otherwise, returns the first problem of the extension or its data.
    ///
    /// # Panics
    ///
    /// Panics if a pipeline stage rewrites the program into one that translation refuses,
    /// although the program as written passes: the stage has a bug.
    pub fn extend(&mut self, program: Program) -> Result<(), Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.start_extend(program);
        let extended = self.complete(progress);
        self.located(extended)
    }

    /// Extends the loaded program as [extend](Self::extend) does, but sends no request.
    ///
    /// If the extension's imports need data from the network, it returns
    /// [Progress::Suspended] with their requests, with the loaded program unchanged.
    /// [resume](Self::resume) then continues the extension with the responses.
    ///
    /// # Errors
    ///
    /// Returns what [extend](Self::extend) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    ///
    /// # Panics
    ///
    /// Panics as [extend](Self::extend) does.
    pub fn start_extend(&mut self, program: Program) -> Result<Progress, Diagnostic> {
        self.refuse_while_suspended("extending")?;
        let progress = self.choosing_context(|engine| engine.extend_program(program));
        self.located(progress)
    }

    /// Replaces the loaded program, which is how statements are retracted.
    ///
    /// Every derived row is dropped, every rule starts over,
    /// and the next [reason](Self::reason) derives everything again from the input facts.
    /// It evaluates `NOW()` at the same instant as the program's facts and option values.
    ///
    /// The dictionary and the registered resources are kept.
    /// The [reports](Self::reports) about the replaced program are dropped.
    /// So are the input facts of every predicate whose defining statements
    /// (facts, imports, declarations) are unchanged, and in particular,
    /// unchanged imports are not read again.
    /// Every predicate whose defining statements changed is *rebuilt*.
    /// Any other changed directive, such as `@prefix`, `@base`, `@parameter` or `@type`,
    /// can change the meaning of any value, so it rebuilds every predicate.
    /// The rows added through [import_rows](Self::import_rows) to a rebuilt predicate
    /// cannot be reproduced from statements, so they are dropped, with a warning.
    /// A predicate whose `@input` the new program leaves out is rebuilt too.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded,
    ///   [NOT_LINKED](crate::codes::NOT_LINKED) for a program that is not linked,
    ///   and [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if another method is suspended for
    ///   data from the network.
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if a value is
    ///   [set](Self::set_parameter) for a parameter that the program does not declare.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) or
    ///   [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) as [load](Self::load) does,
    ///   with the loaded program unchanged.
    /// - Otherwise, returns the first problem of the program or its data.
    ///
    /// # Panics
    ///
    /// Panics if a pipeline stage rewrites the program into one that translation refuses,
    /// although the program as written passes: the stage has a bug.
    pub fn reload(&mut self, program: Program) -> Result<(), Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.start_reload(program);
        let reloaded = self.complete(progress);
        self.located(reloaded)
    }

    /// Replaces the loaded program as [reload](Self::reload) does, but sends no request.
    ///
    /// If the changed imports need data from the network, it returns [Progress::Suspended]
    /// with their requests, with the loaded program unchanged.
    /// [resume](Self::resume) then continues the reload with the responses.
    ///
    /// # Errors
    ///
    /// Returns what [reload](Self::reload) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    ///
    /// # Panics
    ///
    /// Panics as [reload](Self::reload) does.
    pub fn start_reload(&mut self, program: Program) -> Result<Progress, Diagnostic> {
        self.refuse_while_suspended("reloading")?;
        let progress = self.choosing_context(|engine| engine.reload_program(program));
        self.located(progress)
    }

    /// Checks a program without loading it.
    ///
    /// The check resolves the parameters, validates the directives, compiles the rules,
    /// and stratifies the whole program, but reads no imported data and stores no facts.
    /// A parameter has the value [set](Self::set_parameter) for it, as in a load.
    /// A parameter without a value, which a load refuses, stands for any value of its
    /// declared type, as an `@input` predicate stands for any rows its declaration allows.
    ///
    /// Unlike [load](Self::load), a check does not stop at the first problem.
    /// It reports every problem it found, warnings included,
    /// with the types that the type analysis inferred.
    /// Its diagnostics are in the returned report only,
    /// and the engine's [reports](Self::reports) stay as they were.
    /// Since it reads no data, a check suits a program while it is edited.
    /// A check stores nothing, so the engine can still load a program afterwards.
    /// Like a load, it needs a [linked](Self::link) program and an engine without a program.
    /// Otherwise, the report contains the error that [load](Self::load) would return.
    pub fn check(&mut self, program: Program) -> CheckReport {
        // A check ends the linking of its program, as a loading method does.
        self.linked_from = None;

        let mark = self.pipeline.mark_reports();
        let statements = self.pipeline.mark();
        let checked = self.check_inner(program);
        self.pipeline.rewind(statements);

        let (types, aborted) = match self.located(checked) {
            Ok(types) => (Some(types), None),
            Err(problem) => (None, Some(problem)),
        };
        let mut reports = self.pipeline.take_reports(mark);
        reports.extend(aborted);
        CheckReport::new(reports, types)
    }

    /// Registers a program text, parses and [links](Self::link) it, and [loads](Self::load) it.
    ///
    /// # Errors
    ///
    /// Returns the diagnostics of the step that failed, as [with_source](Self::with_source) does.
    pub fn load_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.with_source(name, text, |engine, program| engine.load(program))
    }

    /// Registers a program text, parses and [links](Self::link) it,
    /// and [extends](Self::extend) the loaded program with it.
    ///
    /// # Errors
    ///
    /// Returns the diagnostics of the step that failed, as [with_source](Self::with_source) does.
    pub fn extend_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.with_source(name, text, |engine, program| engine.extend(program))
    }

    /// Registers a program text, parses and [links](Self::link) it,
    /// and [replaces](Self::reload) the loaded program by it.
    ///
    /// # Errors
    ///
    /// Returns the diagnostics of the step that failed, as [with_source](Self::with_source) does.
    pub fn reload_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.with_source(name, text, |engine, program| engine.reload(program))
    }

    /// Adds rows computed in memory, rather than read from a file, to a predicate that the
    /// program declares with `@input`.
    ///
    /// The `@input` tells the pipeline stages that rows come from outside the program,
    /// so they leave its predicate alone,
    /// and the type analysis lets it hold any value that the `@input`'s columns allow.
    /// The rows are checked against the program as its facts are,
    /// and a [reload](Self::reload) keeps them unless it rebuilds their predicate,
    /// which it reports.
    /// Before [load](Self::load), the rows are kept, and the load checks and stores them with
    /// the program's facts.
    /// A load that fails keeps them, so that a corrected program can be loaded with them.
    /// [discard_rows](Self::discard_rows) drops a predicate's kept rows, for rows that need
    /// correcting themselves.
    /// After a load, the rows are checked against the loaded program,
    /// and stored in the predicate's table as a new revision.
    /// The next [reason](Self::reason) treats them as new facts and continues to the new
    /// fixpoint, dropping and deriving again the facts that depend on the predicate through
    /// negation or aggregation.
    /// The predicate is given by its resolved name, as for [rows](Self::rows).
    ///
    /// # Errors
    ///
    /// A refused call adds no row.
    /// A row that the program refuses gets the diagnostic that a fact with its values would
    /// get, with a note that names the row; before a load, the load returns it.
    ///
    /// - Returns [FACTS_WITHOUT_INPUT](crate::codes::FACTS_WITHOUT_INPUT) for a predicate that the
    ///   program does not declare with `@input`: after a load at once,
    ///   and before one from the load.
    /// - Returns [NULL_IN_FACT](crate::codes::NULL_IN_FACT) for a row that contains a null,
    ///   since nulls are only created by reasoning.
    /// - Returns [ARITY_MISMATCH](crate::codes::ARITY_MISMATCH) for a row with another number of
    ///   values than the predicate's other rows or than the program uses it with,
    ///   and [FACT_OUTSIDE_DECLARATION](crate::codes::FACT_OUTSIDE_DECLARATION) for a value that
    ///   the predicate's declaration does not allow.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a method is suspended for
    ///   data from the network.
    pub fn import_rows(
        &mut self,
        predicate: &str,
        rows: impl IntoIterator<Item = Vec<DataValue>>,
    ) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("giving facts")?;
        let admitted = self
            .choosing_context(|engine| engine.admit_rows(predicate, rows).map(|()| Progress::Done))
            .map(drop);
        self.located(admitted)
    }

    /// Drops the rows given through [import_rows](Self::import_rows) to a predicate that wait
    /// for the first [load](Self::load), and returns whether there were any.
    ///
    /// Rows that a load stored stay in the predicate's table.
    /// The predicate is given by its resolved name, as for [import_rows](Self::import_rows).
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a method is suspended for data
    /// from the network, since a suspended load reads the kept rows when it continues.
    pub fn discard_rows(&mut self, predicate: &str) -> Result<bool, Diagnostic> {
        self.refuse_while_suspended("discarding given facts")?;
        Ok(self.unloaded_rows.discard(predicate))
    }

    /// Sets the client through which the plain methods ([load](Self::load),
    /// [extend](Self::extend), [reload](Self::reload), [reason](Self::reason)) send their
    /// requests for data from the network, or removes it.
    ///
    /// A new engine has the HTTP client of the `http` feature if it is built with that
    /// feature, and no client otherwise.
    /// Without a client, a plain method that needs data from the network fails.
    /// The `start_*` methods, such as [start_load](Self::start_load), never send a request:
    /// they return the requests, and [resume](Self::resume) accepts the responses.
    ///
    /// Returns the client that was set before, which can be set again later.
    pub fn set_client(
        &mut self,
        client: Option<Box<dyn Client + Send>>,
    ) -> Option<Box<dyn Client + Send>> {
        std::mem::replace(&mut self.settings.client, ClientSlot(client)).0
    }

    /// Returns the requests that the suspended method needs responses to,
    /// or none if no method is suspended.
    ///
    /// A method is suspended after a `start_*` method or [resume](Self::resume) returned
    /// [Progress::Suspended].
    /// A run is also suspended after the [cancel token](Self::cancel_token) stopped
    /// [reason](Self::reason) while its client waited for the responses of a fetch.
    pub fn pending(&self) -> Vec<PendingRequest> {
        self.suspension
            .as_ref()
            .map_or_else(Vec::new, Suspension::pending)
    }

    /// Continues the suspended method with responses to its requests.
    ///
    /// Each response is given under the id that [pending](Self::pending) listed for its
    /// request.
    /// It is either the body's bytes or the failure that prevented them.
    /// While some request has no response yet, the method stays suspended,
    /// and the result lists the requests still pending.
    /// Once every request has a response, the method continues where it was suspended:
    /// a loading method completes its translation,
    /// and a run continues at the rule application that fetched.
    /// It may then be suspended again, for new requests.
    ///
    /// A failure is final, so retry a failed request before passing its failure in.
    /// A run's request that was too large for the server (status 413 or 414),
    /// or whose response the server cut off partway, typically at its time limit,
    /// is listed again in smaller pieces if the engine can split it.
    /// With no method suspended and no response given, this does nothing.
    ///
    /// # Errors
    ///
    /// Returns what the continued method returns.
    ///
    /// # Panics
    ///
    /// Panics if a response is given under an id that [pending](Self::pending) does not list,
    /// or two responses under one id, and as the continued method does.
    pub fn resume(
        &mut self,
        responses: impl IntoIterator<Item = (RequestId, Response)>,
    ) -> Result<Progress, Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.pass_responses(responses);
        self.located(progress)
    }

    /// Discards the suspended method, if there is one, and returns whether there was.
    ///
    /// A suspended loading method has changed nothing, so the engine is as before the method.
    /// A suspended run stops with the tables consistent, as after a cancellation,
    /// and reports the requests that its fetches skipped so far.
    /// The next [reason](Self::reason) continues toward the fixpoint.
    pub fn discard_pending(&mut self) -> bool {
        let suspended = self.suspension.is_some();
        self.abandon();
        suspended
    }

    /// Evaluates the rules semi-naively to the fixpoint, stratum by stratum.
    ///
    /// The predicates that a stratum negates are final before the stratum starts.
    /// A run evaluates in one [context](nemo_physical::function::EvaluationContext),
    /// so every `NOW()` in it reads the same instant.
    /// The facts loaded since the last run evaluated their `NOW()` at this instant too.
    /// The instant is that of the first successful call, since the last run,
    /// of a loading method or of [import_rows](Self::import_rows) after a load.
    /// Without such a call, it is the instant at which the run starts.
    /// The bound imports, which are the imports with a `where` clause, fetch their data through
    /// the engine's [client](Self::set_client).
    /// If the cancel token stopped a run while its client waited for responses,
    /// the run is still suspended, and this method continues it.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded,
    ///   and [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a loading method is suspended
    ///   for data from the network.
    /// - Returns [CANCELLED](crate::codes::CANCELLED) if the [cancel token](Self::cancel_token) is
    ///   cancelled.
    ///   The run checks the token between rule applications,
    ///   and stops there with the tables consistent and its progress recorded.
    ///   A later call continues toward the fixpoint.
    /// - Returns [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) if the token stops the wait for the
    ///   responses of a fetch.
    ///   The run then stays suspended, and a later call continues it.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) if a bound import needs data from the network
    ///   but the engine has no client.
    ///   The run then stops as after a cancellation.
    /// - Otherwise, returns the first failure of a rule application.
    pub fn reason(&mut self) -> Result<(), Diagnostic> {
        let progress = self.start_reason();
        let reasoned = self.complete(progress);
        self.located(reasoned)
    }

    /// Reasons as [reason](Self::reason) does, but sends no request.
    ///
    /// If a bound import needs data from the network, it returns [Progress::Suspended] with
    /// the requests.
    /// [resume](Self::resume) then continues the run at that rule application with the
    /// responses.
    /// If a run is already suspended, it returns that run's pending requests again.
    ///
    /// # Errors
    ///
    /// Returns what [reason](Self::reason) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    pub fn start_reason(&mut self) -> Result<Progress, Diagnostic> {
        self.settings.cancel.clear();
        match &self.suspension {
            Some(Suspension::Load(_)) => self.refuse_while_suspended("reasoning")?,
            Some(suspended) if suspended.has_pending() => {
                return Ok(Progress::Suspended(self.pending()));
            }
            _ => {}
        }

        let progress = self.reason_until_suspended();
        self.located(progress)
    }

    /// Starts or continues a run, until the fixpoint or until the run is suspended for data
    /// from the network.
    ///
    /// The run's reports and error name written predicates only
    /// ([present](crate::engine::written::WrittenProgram::present)).
    pub(in crate::engine) fn reason_until_suspended(&mut self) -> Result<Progress, Diagnostic> {
        let mark = self.pipeline.mark_reports();
        let outcome = self.reason_to_fixpoint();
        let Some(LoadedProgram { written, .. }) = &self.loaded else {
            return outcome;
        };

        self.pipeline
            .map_reports(mark, |report| written.present(report));
        outcome.map_err(|problem| written.present(problem))
    }

    /// Returns every predicate of the program, sorted by name.
    ///
    /// Predicates introduced by pipeline stages are not listed.
    pub fn predicates(&self) -> Vec<PredicateInfo> {
        let mut names = self.listed();
        names.sort();

        names
            .into_iter()
            .filter_map(|name| self.predicate(&name))
            .collect()
    }

    /// Returns the description of a predicate of the program,
    /// or `None` for a name the program never used.
    ///
    /// Its [role](PredicateRole) follows the written program.
    /// A predicate is intensional if a written rule or fact gives it facts.
    /// It is extensional if a written import or `@input` gives it facts,
    /// or if rows were added to it through [import_rows](Self::import_rows).
    /// A predicate that is only read counts as extensional, even if it holds no facts.
    pub fn predicate(&self, name: &str) -> Option<PredicateInfo> {
        Some(PredicateInfo {
            name: name.to_owned(),
            arity: self.arity_of(name)?,
            role: self.role_of(name),
        })
    }

    /// Returns the types of the values that each column of a predicate can hold,
    /// as the type analysis inferred them.
    ///
    /// Each type is an upper bound, which includes the types of the nested fields of tuples
    /// and maps.
    /// Returns `None` for a name the program never used,
    /// and for a predicate the engine does not store whole.
    /// [TypeSyntax](crate::values::TypeSyntax) writes a type in declaration syntax.
    pub fn column_types(&self, predicate: &str) -> Option<&[Type]> {
        let table = self.whole_predicate(predicate).ok()?.table;

        self.loaded
            .as_ref()?
            .compiled
            .column_types
            .get(&table)
            .map(Vec::as_slice)
    }

    /// Returns the number of input facts that the program's predicates hold:
    /// the rows of its facts and imports, and the rows added through
    /// [import_rows](Self::import_rows).
    pub fn loaded_facts(&self) -> usize {
        self.fact_counts().loaded
    }

    /// Returns the number of facts that reasoning stored in the program's predicates,
    /// including the rows that bound imports fetched.
    pub fn derived_facts(&self) -> usize {
        self.fact_counts().derived
    }

    /// Returns the stored rows of a predicate, decoded into values.
    ///
    /// This reads a [cursor](Self::cursor) to its end in one call.
    /// For large results, read in bounded chunks through the cursor instead.
    ///
    /// # Errors
    ///
    /// Returns what [cursor](Self::cursor) returns.
    pub fn rows(&mut self, predicate: &str) -> Result<Vec<Vec<DataValue>>, Diagnostic> {
        let mut cursor = self.cursor(predicate)?;
        let mut rows = Vec::with_capacity(cursor.remaining());
        while !cursor.is_done() {
            let chunk = self.read_chunk(&mut cursor, PredicateCursor::BUDGET)?;
            rows.extend(chunk.rows());
        }

        Ok(rows)
    }

    /// Returns whether a cursor still reads the rows it was opened on,
    /// which holds while nothing changes its predicate's table.
    ///
    /// A cursor on a predicate that a [reload](Self::reload) rebuilt is not valid.
    /// [read_chunk](Self::read_chunk) refuses a cursor that is not valid.
    pub fn is_valid(&self, cursor: &PredicateCursor) -> bool {
        // A reload drops the table of a predicate that it rebuilds,
        // and the table manager answers only for the tables it holds.
        let held = self
            .stores
            .predicates
            .values()
            .any(|registered| registered.table == cursor.table);

        // The blocks are compared first, since counting the rows of a range panics if the range
        // does not align with the table's blocks, which a merge of blocks can cause.
        held && self.stores.manager.blocks(cursor.table) == cursor.blocks
            && self
                .stores
                .manager
                .row_count(cursor.table, cursor.range.clone())
                == cursor.rows
    }

    /// Returns the number of stored rows of a predicate, counted without decoding any values.
    ///
    /// # Errors
    ///
    /// Returns what [cursor](Self::cursor) returns.
    pub fn count(&self, predicate: &str) -> Result<usize, Diagnostic> {
        let table = self.whole_predicate(predicate)?.table;

        Ok(self
            .stores
            .manager
            .row_count(table, Revision(0)..Revision(self.run.step.max(1))))
    }

    /// Returns the program's export directives as specifications, in directive order,
    /// or none before [load](Self::load).
    pub fn exports(&self) -> &[ExportSpec] {
        self.loaded
            .as_ref()
            .map_or(&[], |loaded| loaded.compiled.exports.as_slice())
    }

    /// Writes the rows of every export directive into the given directory.
    ///
    /// Each export is written to the file that [ExportSpec::file_name] names,
    /// or to the standard output if its resource name is empty.
    /// An output that the program declares but never uses is written as an empty file.
    /// Rows with values that do not fit a declared column format are dropped, with a warning.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded,
    /// and the failure to write a file.
    pub fn export(&mut self, directory: impl AsRef<Path>) -> Result<(), Diagnostic> {
        let specs = self.exports().to_vec();
        self.export_specs(directory, &specs)
    }

    /// Checks that facts can be traced, without tracing them.
    ///
    /// Each fact must name a predicate of the program and fit it,
    /// as [trace](Self::trace) requires.
    /// The check needs a loaded program but no fixpoint,
    /// so it finds a fact that cannot be traced before [reason](Self::reason) does its work.
    /// It stores nothing.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded.
    /// - Returns the error that [trace](Self::trace) returns for a fact that names no
    ///   predicate of the program, or that does not fit its predicate.
    pub fn check_facts(&mut self, facts: &[Fact]) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }

        self.ground_facts(facts).map(drop)
    }

    /// Traces facts: returns for each whether it holds after reasoning,
    /// and if it does, the derivation that explains why.
    ///
    /// The derivations of all the facts form one graph of facts,
    /// in the types of [trace](crate::trace).
    /// The facts are ground atoms over the program's predicates,
    /// and their named arguments are resolved as in the program text.
    /// Traces describe the facts at the fixpoint,
    /// so the engine must be [at the fixpoint](Self::is_at_fixpoint).
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if no program is loaded,
    ///   [PENDING_UPDATES](crate::codes::PENDING_UPDATES) if the engine holds updates that
    ///   [reason](Self::reason) has not processed, and [UNFINISHED](crate::codes::UNFINISHED) if
    ///   the last run did not reach the fixpoint.
    /// - Returns an error for a fact that names no predicate of the program,
    ///   or that does not fit its predicate.
    pub fn trace(&mut self, facts: &[Fact]) -> Result<TraceResponse, Diagnostic> {
        self.traceable()?;
        let resolved = self.ground_facts(facts)?;
        let traced = trace::proof::run(self, resolved);
        self.located(traced)
    }

    /// Answers a `treeForTable` query of the [query format](crate::trace::query).
    ///
    /// The response contains the selected facts of a predicate, with their derivations
    /// expanded.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM),
    /// [PENDING_UPDATES](crate::codes::PENDING_UPDATES) or [UNFINISHED](crate::codes::UNFINISHED)
    /// as [trace](Self::trace) does, and an error for a query that does not fit the written
    /// program.
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a method is suspended for
    /// data from the network, since the query runs a program of its own.
    pub fn tree_for_table(
        &mut self,
        query: TreeForTableQuery,
    ) -> Result<TreeForTableResponse, Diagnostic> {
        self.refuse_while_suspended("a trace query")?;
        self.traceable()?;
        let answered = trace::query::tree_for_table(self, query);
        self.located(answered)
    }

    /// Answers a `tableEntriesForTreeNodes` query of the [query format](crate::trace::query).
    ///
    /// The response lists, per node of the tree that the query describes,
    /// the facts consistent with all of its constraints, with parents before children.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM),
    /// [PENDING_UPDATES](crate::codes::PENDING_UPDATES) or [UNFINISHED](crate::codes::UNFINISHED)
    /// as [trace](Self::trace) does, and an error for a query that does not fit the written
    /// program.
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a method is suspended for
    /// data from the network, since the query runs a program of its own.
    pub fn table_entries_for_tree_nodes(
        &mut self,
        query: TableEntriesForTreeNodesQuery,
    ) -> Result<Vec<NodeResponse>, Diagnostic> {
        self.refuse_while_suspended("a trace query")?;
        self.traceable()?;
        let answered = trace::query::table_entries_for_tree_nodes(self, query);
        self.located(answered)
    }

    /// Returns the rule with the given statement index, by which traces and queries refer to it.
    ///
    /// A statement index is the position of a statement in the written program, counted from 0.
    /// The rule is a rule of the written program or a bound import,
    /// with its text, `#[name]` and source position.
    /// Returns `None` for an index that names no such statement.
    pub fn rule(&self, id: usize) -> Option<WrittenRule> {
        let statement = self.loaded.as_ref()?.written.statement(id)?;
        match self.pipeline.statement(statement) {
            Statement::Rule(_) => {}
            Statement::Directive(Directive::Import(import)) if import.is_bound() => {}
            _ => return None,
        }

        Some(trace::proof::written_rule(self, statement))
    }

    /// Returns whether the engine holds a program.
    ///
    /// [load](Self::load) needs an engine without a program,
    /// and most other methods need one with a program.
    pub fn has_program(&self) -> bool {
        self.loaded.is_some()
    }

    /// Returns a value in term syntax that the program reads back as the same value,
    /// for example in a fact given to [trace](Self::trace).
    ///
    /// Under a base IRI, a bare name is relative to the base,
    /// so every IRI is written in angle brackets, which the program parses as the IRI they
    /// enclose.
    pub fn term_text(&self, value: ValueRef<'_>) -> String {
        if self.translation.scope.base().is_some() {
            value.bracketed().to_string()
        } else {
            value.to_string()
        }
    }

    /// Returns a predicate's name written so that the program reads it back as the same name.
    ///
    /// The name is written bare if it is read back unchanged,
    /// and in angle brackets otherwise or under a base IRI, as for [term_text](Self::term_text).
    pub fn predicate_text(&self, predicate: &str) -> String {
        if self.translation.scope.base().is_some() {
            IriRef::new(predicate).bracketed().to_string()
        } else {
            Identifier::bare(predicate).to_string()
        }
    }

    /// Returns whether the stored facts are at the fixpoint of the program,
    /// which holds if the last run reached it and nothing was added since.
    ///
    /// The tracing methods, such as [trace](Self::trace), require it.
    pub fn is_at_fixpoint(&self) -> bool {
        self.loaded.is_some() && self.run.dirty.is_empty() && self.run.fixpoint
    }

    /// Returns the number of rule applications so far.
    pub fn applications(&self) -> u64 {
        self.run.applied
    }

    /// Returns the wall-clock times and work counts of the reasoning so far.
    pub fn timings(&self) -> EngineTimings {
        let mut timings = self.run.timings;
        timings.stored_orders = self
            .stores
            .predicates
            .values()
            .map(|registered| self.stores.manager.stored_orders(registered.table) as u64)
            .sum();
        timings
    }

    /// Returns the number of bytes currently allocated by the stored tables and the dictionary.
    ///
    /// Transient buffers are not counted.
    /// Their high-water mark is
    /// [WorkCounts::buffer_bytes](nemo_physical::plan::WorkCounts::buffer_bytes)
    /// in [EngineTimings::counts].
    pub fn memory_bytes(&self) -> usize {
        self.stores.manager.memory_bytes() + self.stores.dictionary.memory().total()
    }

    /// Returns the written program, and the program after every pipeline stage that rewrote it,
    /// each as text.
    ///
    /// Returns none before [load](Self::load).
    pub fn revisions(&self) -> Vec<RevisionText> {
        let Some(LoadedProgram { revision, .. }) = self.loaded else {
            return Vec::new();
        };

        let mut revisions = Vec::new();
        let mut previous: Option<&[StatementId]> = None;
        for revision in self.pipeline.lineage(revision) {
            let statements = self.pipeline.revision_statements(revision);

            // A stage that rewrote nothing is left out.
            if previous == Some(statements) {
                continue;
            }

            previous = Some(statements);
            revisions.push(RevisionText {
                stage: self.pipeline.stage(revision).unwrap_or("loaded"),
                text: self.pipeline.program(revision).to_string(),
            });
        }

        revisions
    }

    /// Returns the rendered texts of the compiled program's rules, by position.
    ///
    /// A rule's position is its index among the rules of the compiled program,
    /// which are the rules after the pipeline stages rewrote them.
    /// Telemetry events and [join_order](Self::join_order) name rules by their position,
    /// while traces name them by statement index (see [rule](Self::rule)).
    /// A bound import is a rule here too, rendered as its directive.
    /// Returns none before [load](Self::load).
    pub fn compiled_rules(&self) -> Vec<&str> {
        let Some(loaded) = &self.loaded else {
            return Vec::new();
        };

        loaded
            .compiled
            .sources
            .iter()
            .map(|source| source.text.as_str())
            .collect()
    }

    /// Returns the join order chosen for the rule at a [position](Self::compiled_rules),
    /// as variable ids in the order the join binds them,
    /// or `None` if there is no rule at that position.
    pub fn join_order(&self, position: usize) -> Option<Vec<usize>> {
        self.loaded
            .as_ref()?
            .compiled
            .rules
            .get(position)
            .map(|rule| rule.order.clone())
    }

    /// Returns the diagnostics that the methods reported so far,
    /// such as the warnings of loading and reasoning.
    ///
    /// A [reload](Self::reload) that succeeds drops the reports about the program that it
    /// replaces: those made before the new program was [linked](Self::link) and loaded.
    pub fn reports(&self) -> &[Diagnostic] {
        self.pipeline.reports()
    }

    /// Returns the evaluation errors counted across all rule applications, by kind.
    ///
    /// A row whose evaluation fails is dropped and counted here.
    pub fn evaluation_errors(&self) -> ErrorCounts {
        self.run.errors
    }
}

/// Returns the name of a parameter without the `$` that it is written with in a program.
fn parameter_name(name: &str) -> &str {
    name.strip_prefix('$').unwrap_or(name)
}

/// An engine looks up the sources that are registered with it.
impl SourceLookup for Engine {
    fn text(&self, file: FileId) -> &str {
        self.source(file).unwrap_or_default()
    }

    fn name(&self, file: FileId) -> Option<&str> {
        self.file_name(file)
    }
}
