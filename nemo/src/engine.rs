//! The reasoning engine, which evaluates a program to its fixpoint.
//!
//! An [Engine] holds one program and its facts:
//! - [set_program](Engine::set_program) and [extend_program](Engine::extend_program) give it a
//!   program. Its facts become the *input facts*, and its rules are ready to apply.
//! - [reason](Engine::reason) reads the program's imports, whose rows become input facts too,
//!   and applies the rules until they derive no new facts.
//!   One call of it to its end is a *run*.
//! - [rows](Engine::rows) and the other result methods return the facts.
//!
//! The *written program* is the program as [set_program](Engine::set_program) and
//! [extend_program](Engine::extend_program) received it,
//! with the copy of a module that each `@use` makes.
//! The engine may rewrite the program before it evaluates it,
//! but results, traces and diagnostics always refer to the written program.
//! [set_stages](Engine::set_stages) adds rewrites of your own.
//!
//! A diagnostic that a method returns or [reports](Engine::reports) has the
//! [location](crate::diagnostics::Location) of every label that points into a source
//! registered with the engine: the name of the source, the line and the column.
//!
//! # Settings
//!
//! The settings that a program depends on, such as the value of a parameter, the stages or the
//! text of a module, can be changed before the program is set or after it.
//! A change after it takes effect for the engine's program at once:
//! the engine links and stages the programs that it was given again,
//! and compares the result with its program as [set_program](Engine::set_program) compares a
//! new program, keeping what the change does not affect.
//! If the programs no longer pass with the new setting,
//! the method returns the error, and the setting and the engine stay as they were.

// The engine's submodules, in the order a program passes through them:
// - `link` instantiates the modules a program uses, before the program is staged.
// - `transform` contains the engine's own pipeline stages.
// - `compile` translates statements into executable rules.
// - `evaluate` reads the imports and applies the rules until the fixpoint.
// - `trace` explains why a fact holds.
// - `results` reads the stored facts back.
//
// Alongside them:
// - `staging` implements the program methods.
// - `check` implements the check of a program.
// - `imported_rows` keeps the rows given through `Engine::add_rows`.
// - `remote` implements the runs suspended for data from the network.
// - `cancel` implements cancellation.

mod cancel;
mod check;
mod compile;
mod evaluate;
mod imported_rows;
mod link;
mod loaded;
pub mod remote;
mod reports;
mod results;
mod settings;
mod sources;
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
pub use sources::RegisteredSource;

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_physical::{
    diagnostics::{Diagnostic, Location, Span},
    dictionary::LabelScope,
    function::EvaluationContext,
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
        evaluate::{
            read::{ReadImport, UnreadImports},
            run_state::RunState,
        },
        loaded::LoadedProgram,
        remote::{Client, ClientSlot, PendingRequest, Progress, RequestId, Response, Suspension},
        reports::Reports,
        settings::Settings,
        sources::Sources,
        stores::Stores,
    },
    model::{Directive, Fact, Identifier, Program, SourceId, Statement, Term},
    pipeline::{RevisionText, Stages},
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
/// engine.set_program(program)?;
/// engine.reason()?;
/// assert!(engine.is_at_fixpoint());
/// assert_eq!(engine.row_count("reach")?, 3);
/// # Ok::<(), nemo::diagnostics::Diagnostic>(())
/// ```
#[derive(Debug)]
pub struct Engine {
    /// The registered source texts, which spans point into.
    sources: Sources,
    /// The reports that the methods made so far.
    reports: Reports,
    /// The stored data: the tables, the dictionary, and the registered predicates.
    stores: Stores,
    /// The program that the engine holds, or `None` before [set_program](Self::set_program).
    loaded: Option<LoadedProgram>,
    /// The imports of the program that no run has read yet.
    unread: UnreadImports,
    /// The imports of the program that a run read, whose rows are stored.
    read_imports: Vec<ReadImport>,
    /// The label scopes of the blank nodes of the RDF documents that runs read, by resource,
    /// kept while imports of the program are unread.
    ///
    /// So an import that a later run reads agrees on the blank nodes of its document with the
    /// imports of the document read before.
    documents: HashMap<String, LabelScope>,
    /// The translation state kept between translations.
    ///
    /// An extension, and the rows added through [add_rows](Self::add_rows) after the
    /// program was set, are translated against it.
    translation: TranslationState,
    /// What the runs have done so far, and where the next run continues.
    run: RunState,
    /// What the user set the engine up with, such as its parameters and its client.
    settings: Settings,
    /// The rows added through [add_rows](Self::add_rows) before a program is set,
    /// one block per predicate.
    ///
    /// The first [set_program](Self::set_program) checks them against the program and stores
    /// them.
    /// They stay here until it succeeds.
    unloaded_rows: imported_rows::UnloadedRows,
    /// The run suspended for data from the network, if any
    /// (see [pending_requests](Self::pending_requests)).
    suspension: Option<Suspension>,
    /// The last id given to a request of a suspended run.
    request_ids: u64,
    /// The context of every evaluation, whose `NOW()` is the instant at which the engine was
    /// created.
    context: EvaluationContext,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    /// Creates an empty engine.
    ///
    /// Every `NOW()` in the engine's programs returns the instant at which the engine was
    /// created.
    pub fn new() -> Self {
        Self {
            sources: Sources::default(),
            reports: Reports::default(),
            stores: Stores::default(),
            loaded: None,
            unread: UnreadImports::default(),
            read_imports: Vec::new(),
            documents: HashMap::new(),
            translation: TranslationState::default(),
            run: RunState::default(),
            settings: Settings::default(),
            unloaded_rows: imported_rows::UnloadedRows::default(),
            suspension: None,
            request_ids: 0,
            context: EvaluationContext::now(),
        }
    }

    /// Registers a source text under a name, and returns the source id for spans into it.
    ///
    /// If the text is parsed with this id, every diagnostic, from the parser or the engine,
    /// points into the registered text.
    /// The id differs from the source id of every program that the engine was given before,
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
    ) -> Result<SourceId, Diagnostic> {
        let (name, text) = Self::source_within_limit(name.into(), text.into())?;
        Ok(self.sources.add(name, text))
    }

    /// Registers a source text for one call, as [add_source](Self::add_source) does,
    /// except that the source is dropped once the engine holds nothing that points into it
    /// (see [sources](Self::sources)).
    pub(in crate::engine) fn add_transient_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<SourceId, Diagnostic> {
        let (name, text) = Self::source_within_limit(name.into(), text.into())?;
        Ok(self.sources.add_transient(name, text))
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
    pub fn add_source_file(&mut self, path: &Path) -> Result<SourceId, Diagnostic> {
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

    /// Parses a registered source with its own source id.
    ///
    /// The spans of the program and of the diagnostics then point into the registered text,
    /// and the labels of the diagnostics have their locations in it.
    ///
    /// # Panics
    ///
    /// Panics for an id that [add_source](Self::add_source) or
    /// [add_source_file](Self::add_source_file) did not return.
    pub fn parse_source(&self, file: SourceId) -> (Program, Vec<Diagnostic>) {
        let text = self
            .source_text(file)
            .expect("the engine handed out the source id");
        let (program, diagnostics) = Program::parse_with_file(text, file);
        let diagnostics = diagnostics
            .into_iter()
            .map(|diagnostic| self.sources.locate(diagnostic))
            .collect();
        (program, diagnostics)
    }

    /// Returns the text registered under a source id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub fn source_text(&self, file: SourceId) -> Option<&str> {
        self.sources.text(file)
    }

    /// Returns the name registered under a source id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub fn source_name(&self, file: SourceId) -> Option<&str> {
        self.sources.file_name(file)
    }

    /// Returns every registered source.
    ///
    /// Besides the sources registered with [add_source](Self::add_source) and
    /// [add_source_file](Self::add_source_file), these are the sources that the engine registered
    /// itself: the texts given to [with_program_text](Self::with_program_text),
    /// [check_program_text](Self::check_program_text) and the methods built on them,
    /// and the module files that linking a program read, with one source for each copy of a
    /// module that a `@use` makes.
    /// So a diagnostic can be rendered against the text that its spans point into.
    ///
    /// A source that the engine registered itself stays while the engine's program or a
    /// [report](Self::reports) points into it;
    /// the next [set_program](Self::set_program), [extend_program](Self::extend_program) or
    /// check drops the others.
    /// A source id is given to no second source.
    pub fn sources(&self) -> impl Iterator<Item = RegisteredSource<'_>> {
        self.sources.iter()
    }

    /// Returns a diagnostic as text, which quotes the lines of the registered sources that the
    /// diagnostic's labels point at.
    ///
    /// The text ends with a newline and contains no escape sequences.
    /// A [Renderer] over the engine writes the colours of a terminal.
    pub fn render_diagnostic(&self, diagnostic: &Diagnostic) -> String {
        Renderer::plain(self).show(diagnostic)
    }

    /// Returns the location where a span starts in a registered source:
    /// the name of the source, the line and the column.
    /// Returns `None` for a span whose source id the engine did not hand out.
    pub fn location(&self, span: Span) -> Option<Location> {
        self.sources.location(span)
    }

    /// Returns a result whose error has the location of every label
    /// that points into a registered source.
    fn located<T>(&self, result: Result<T, Diagnostic>) -> Result<T, Diagnostic> {
        result.map_err(|problem| self.sources.locate(problem))
    }

    /// Sets the directory against which relative import resources are resolved,
    /// instead of the directory of the file that contains the import.
    ///
    /// A module's own imports are still resolved against the module's directory,
    /// so that a module can ship the data it reads.
    ///
    /// The predicates of the imports that a run read through a relative path,
    /// apart from those that a [registered resource](Self::set_resource) serves,
    /// are [rebuilt](Self::set_program), so that the next [reason](Self::reason) reads their
    /// imports in the new directory.
    /// Setting the directory that is set already changes nothing.
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
    /// A call that fails changes nothing.
    pub fn set_import_directory(
        &mut self,
        directory: impl Into<PathBuf>,
    ) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("setting the import directory")?;
        let directory = directory.into();
        if self.settings.import_directory.as_ref() == Some(&directory) {
            return Ok(());
        }

        let previous = self.settings.import_directory.replace(directory);
        let resources = &self.settings.resources;
        let predicates = self.read_predicates(|read| {
            read.relative
                && read
                    .resource
                    .as_ref()
                    .is_some_and(|resource| !resources.contains_key(resource))
        });
        self.reread(predicates, |settings| settings.import_directory = previous)
    }

    /// Registers an in-memory resource under a name.
    ///
    /// An import of a resource with that name reads these bytes instead of the filesystem.
    /// This makes data that exists only in memory available to `@import` directives,
    /// such as a browser blob or a text built in another language.
    /// Registering a name again replaces its bytes.
    ///
    /// The predicates of the imports of the resource that a run read are
    /// [rebuilt](Self::set_program), so that the next [reason](Self::reason) reads the new
    /// bytes.
    /// Bytes equal to those registered under the name change nothing.
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
    /// A call that fails changes nothing.
    pub fn set_resource(
        &mut self,
        name: impl Into<String>,
        bytes: impl Into<Arc<[u8]>>,
    ) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("registering a resource")?;
        let name = name.into();
        let bytes = bytes.into();
        if self
            .settings
            .resources
            .get(&name)
            .is_some_and(|registered| **registered == *bytes)
        {
            return Ok(());
        }

        let previous = self.settings.resources.insert(name.clone(), bytes);
        let predicates = self.read_predicates(|read| read.resource.as_ref() == Some(&name));
        self.reread(predicates, |settings| match previous {
            Some(previous) => {
                settings.resources.insert(name, previous);
            }
            None => {
                settings.resources.remove(&name);
            }
        })
    }

    /// Sets the value of a parameter, which a program declares with `@parameter`.
    ///
    /// The parameter has this value in the engine's program,
    /// and in every program given to [set_program](Self::set_program),
    /// [extend_program](Self::extend_program) and [check_program](Self::check_program),
    /// whatever value its declaration states.
    /// If the engine has a program, the value [takes effect for it](crate::engine#settings) at
    /// once.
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
    /// [set_program](Self::set_program) refuses the program.
    /// [unset_parameter](Self::unset_parameter) removes a value.
    ///
    /// # Errors
    ///
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    ///   data from the network.
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if the engine's program
    ///   does not declare the parameter,
    ///   and otherwise the first problem of the engine's program with the value.
    ///
    /// A call that fails changes nothing.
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
    /// engine.set_parameter("limit", 3)?;
    /// engine.set_program(program)?;
    /// engine.reason()?;
    /// assert_eq!(engine.row_count("small")?, 2);
    ///
    /// engine.set_parameter("limit", 4)?;
    /// engine.reason()?;
    /// assert_eq!(engine.row_count("small")?, 3);
    /// # Ok::<(), nemo::diagnostics::Diagnostic>(())
    /// ```
    pub fn set_parameter(&mut self, name: &str, value: impl Into<Term>) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("setting a parameter")?;
        let name = parameter_name(name).to_owned();
        let value = value.into();
        if self.settings.parameters.get(&name) == Some(&value) {
            return Ok(());
        }

        let previous = self.settings.parameters.insert(name.clone(), value);
        self.restage(|settings| match previous {
            Some(previous) => {
                settings.parameters.insert(name, previous);
            }
            None => {
                settings.parameters.remove(&name);
            }
        })
    }

    /// Removes the value that [set_parameter](Self::set_parameter) set for a parameter,
    /// and returns whether one was set.
    ///
    /// The parameter then has the value that its declaration states,
    /// in the engine's program and in the programs given afterwards.
    /// If the engine has a program, the change [takes effect for it](crate::engine#settings)
    /// at once.
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network,
    /// and the first problem of the engine's program without the value,
    /// such as a declaration that states no value.
    /// A call that fails changes nothing.
    pub fn unset_parameter(&mut self, name: &str) -> Result<bool, Diagnostic> {
        self.refuse_while_suspended("removing the value of a parameter")?;
        let name = parameter_name(name);
        let Some(previous) = self.settings.parameters.remove(name) else {
            return Ok(false);
        };

        self.restage(|settings| {
            settings.parameters.insert(name.to_owned(), previous);
        })?;
        Ok(true)
    }

    /// Makes imports store every declared column, including those that no rule reads.
    ///
    /// By default, imports are read partially:
    /// the columns no rule reads are skipped, and the rows no rule can use are discarded.
    /// This does not change what the rules derive.
    /// A skipped column is still read, so a row that is malformed there is dropped and
    /// reported as when the column is kept,
    /// but rows that differ only in skipped columns are stored as one.
    /// Call this before tracing, which names facts by all their columns.
    ///
    /// The rows that no rule can use are still discarded.
    /// [keep_predicates](Self::keep_predicates) keeps an import in full.
    ///
    /// If the engine has a program, the change [takes effect for it](crate::engine#settings)
    /// at once, and the next [reason](Self::reason) reads the imports that left out columns
    /// again.
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
    /// A call that fails changes nothing.
    pub fn keep_import_columns(&mut self) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("keeping every column of the imports")?;
        if self.settings.retain_import_columns {
            return Ok(());
        }

        self.settings.retain_import_columns = true;
        self.restage(|settings| settings.retain_import_columns = false)
    }

    /// Makes the engine keep the selected predicates in full,
    /// as it keeps the program's [outputs](Self::outputs).
    ///
    /// A predicate is *kept in full* if the engine stores every one of its facts.
    /// A selected predicate is read or derived even if no output needs it,
    /// and an imported one keeps every column and every row.
    /// [rows](Self::rows), [row_count](Self::row_count), tracing and exports need a predicate
    /// that is kept in full.
    /// [outputs](Self::outputs) still returns only the program's outputs,
    /// and a name that the program does not use selects nothing.
    ///
    /// Each call adds to the selection, which holds for the engine's program and every program
    /// set afterwards.
    /// A selection by role selects by the roles that each program gives its predicates.
    ///
    /// If the engine has a program, the selection [takes effect for it](crate::engine#settings)
    /// at once: the facts that the program left out for the selected predicates are stored now.
    /// The next [reason](Self::reason) reads the imports that were left out,
    /// reads an import that was read in part again, whole,
    /// and derives what is missing.
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for data
    /// from the network, and the first problem of the engine's program with the selection.
    /// A call that fails changes nothing, and selects nothing.
    ///
    /// # Panics
    ///
    /// Panics as [set_program](Self::set_program) does.
    pub fn keep_predicates(&mut self, selection: PredicateSelection) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("keeping predicates")?;
        let kept = self.keep_selected(selection);
        self.located(kept)
    }

    /// Returns the stages that rewrite every program before the engine evaluates it.
    ///
    /// A stage is a [Transformation](crate::pipeline::Transformation).
    /// The list starts with the engine's own stages,
    /// `unused`, `sparql`, `filter` and `projection`;
    /// two more, `parameters` and `fold`, run before the list.
    /// The names of these six stages are reserved: the list refuses an added stage that has
    /// one, also after the engine's stage of that name is removed,
    /// as it refuses a second stage of any name.
    pub fn stages(&self) -> &Stages {
        &self.settings.stages.list
    }

    /// Sets the stages that rewrite every program before the engine evaluates it.
    ///
    /// To add, remove or move a stage, change a copy of [stages](Self::stages) and set it.
    /// If the engine has a program, the change [takes effect for it](crate::engine#settings)
    /// at once.
    ///
    /// A stage must write a program that the engine accepts whenever it accepts the program
    /// that the stage read.
    /// The methods that stage a program, such as [set_program](Self::set_program) and this one,
    /// panic on a stage that does not.
    ///
    /// # Example
    ///
    /// ```
    /// use nemo::engine::Engine;
    ///
    /// let mut engine = Engine::new();
    /// let mut stages = engine.stages().clone();
    /// stages.remove("sparql");
    /// engine.set_stages(stages)?;
    /// assert_eq!(engine.stages().names(), ["unused", "filter", "projection"]);
    /// # Ok::<(), nemo::diagnostics::Diagnostic>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
    /// A call that fails changes nothing.
    ///
    /// # Panics
    ///
    /// Panics if a stage has the name of one of the engine's own stages but is not that
    /// stage.
    pub fn set_stages(&mut self, stages: Stages) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("setting the stages")?;
        let previous = self.settings.stages.list.clone();
        self.settings.stages.set(stages);
        self.restage(|settings| settings.stages.list = previous)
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

    /// Sets the engine's program: its facts become input facts,
    /// and its imports and rules are ready for [reason](Self::reason), which reads the imports.
    ///
    /// The program becomes the written program, which results, traces and diagnostics
    /// refer to.
    /// It is linked first: each `@use` makes a copy of the module that it names,
    /// and every module-qualified name is resolved.
    /// A `@use` names a module relative to the directory of the file that contains it,
    /// or to the working directory for a program without a file,
    /// or inside a [module root](Self::set_module_root).
    /// A text registered with [set_module](Self::set_module) is read instead of the module's file.
    /// The module files and the copies of the modules are [sources](Self::sources) of the program.
    /// A relative import resource is resolved against the
    /// [import directory](Self::set_import_directory) if one is set,
    /// and otherwise against the directory of the file that contains the import.
    ///
    /// Only what the program's [outputs](Self::outputs) need is kept:
    /// a rule, a fact or an import that no output needs, directly or through rules,
    /// is left out, and its predicate is neither stored nor derived.
    /// A rule with a condition without variables that is false never fires,
    /// so it needs nothing, as when a parameter switches it off.
    /// A predicate that the program declares `@input` is kept as an output is,
    /// so that the rows given to it are stored.
    /// [keep_predicates](Self::keep_predicates) selects more predicates to keep,
    /// before the program is set or after.
    ///
    /// If the engine has a program, the new program replaces it,
    /// which is how statements are retracted.
    /// The new program is compared with the engine's, statement by statement,
    /// and the engine keeps what the change does not affect:
    ///
    /// - A fact that both programs have is not stored again,
    ///   and an import that both have is not read again once a run has read it.
    /// - A fact that only the new program has is stored,
    ///   and an import that only the new program has is read by the next run.
    ///   Their facts are added to those of their predicates.
    /// - A predicate that loses a fact, an import or its `@input`, or whose `@declare`
    ///   changes, is *rebuilt*: its facts are dropped, the facts that the new program has for
    ///   it are stored anew, and the next run reads its imports anew.
    ///   The rows added through [add_rows](Self::add_rows) to a rebuilt predicate are stored
    ///   anew too, checked against the new program as the rows of its facts are.
    /// - A rule that both programs have keeps the facts that it derived,
    ///   unless the change removes facts that they depend on, or a rule for the same predicate.
    /// - A predicate that a removed rule derived loses its derived facts,
    ///   and so do the predicates that depend on it or on a rebuilt predicate.
    ///   They lose all of them, also those that still hold,
    ///   and the rules of the new program derive these again,
    ///   with new random values and new nulls.
    ///
    /// So setting the same program again keeps everything,
    /// and a new program that only adds facts, imports and rules does what an
    /// [extension](Self::extend_program) with them does.
    /// [discard_derived_facts](Self::discard_derived_facts) makes the engine derive everything
    /// again.
    ///
    /// Any other directive that the change adds, removes or alters,
    /// such as `@prefix`, `@base`, `@parameter` or `@type`,
    /// can change the meaning of any name or value,
    /// so it rebuilds every predicate and drops every derived fact.
    /// `@output` and `@export` are exceptions, since they store no facts.
    /// The programs are compared as the engine evaluates them, after its rewrites.
    /// So a statement that was not edited also counts as changed if the engine now rewrites
    /// it differently, and as removed if no output needs it any more.
    ///
    /// The next [reason](Self::reason) drops the derived facts that no longer hold,
    /// and continues to the fixpoint of the new program.
    /// Until then, the predicates that were not rebuilt still hold them.
    ///
    /// The registered resources are kept.
    /// The [reports](Self::reports) about the replaced program are dropped,
    /// apart from the warnings about reading the imports whose rows are kept,
    /// such as rows that were left out as malformed and requests that failed.
    ///
    /// # Errors
    ///
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended
    ///   for data from the network (see [pending_requests](Self::pending_requests)).
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if a value is
    ///   [set](Self::set_parameter) for a parameter that the program does not declare.
    /// - Returns the error that [add_rows](Self::add_rows) describes for a row that the program
    ///   refuses, among the rows added before the first program and those added to a predicate
    ///   that the program rebuilds.
    ///   [discard_added_rows](Self::discard_added_rows) drops such rows.
    /// - Returns the first problem with the modules that the program uses:
    ///   a file that cannot be read or does not parse, a cycle, an alias used twice,
    ///   a name that a module does not offer, or a binding or a parameter that does not fit.
    /// - Otherwise, returns the first problem of the program.
    ///
    /// A call that fails changes nothing.
    ///
    /// # Panics
    ///
    /// Panics if a stage added through [set_stages](Self::set_stages) rewrites the program
    /// into one that the engine refuses.
    pub fn set_program(&mut self, program: Program) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("setting the program")?;
        let set = self.begin_set(program);
        self.located(set)
    }

    /// Extends the engine's program with new statements.
    ///
    /// The new facts are stored, the next [reason](Self::reason) reads the new imports,
    /// and the facts derived so far are kept.
    /// The statements are linked first, as [set_program](Self::set_program) links a program.
    ///
    /// The [outputs](Self::outputs) are those of the extended program,
    /// and only what they need is kept, as for [set_program](Self::set_program).
    /// So if the engine's program declares no output and the extension declares one,
    /// the other predicates, which were outputs until then, are left out
    /// unless the declared outputs need them.
    /// The next [reason](Self::reason) continues to the new fixpoint.
    /// If a new statement adds facts to a predicate that a rule reads under negation or
    /// aggregation, the derived facts that depend on it are dropped and derived again.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    ///   and [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    ///   data from the network.
    /// - Returns [EXTENSION_DECLARES_BASE](crate::codes::EXTENSION_DECLARES_BASE),
    ///   [EXTENSION_REBINDS_PREFIX](crate::codes::EXTENSION_REBINDS_PREFIX) or
    ///   [EXTENSION_REDEFINES_PARAMETER](crate::codes::EXTENSION_REDEFINES_PARAMETER) for an
    ///   extension that declares a `@base` other than the program's,
    ///   binds one of its prefixes to another IRI, or declares one of its parameters again.
    ///   These would change the meaning of the program's statements,
    ///   so they need [set_program](Self::set_program).
    /// - Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if a value is
    ///   [set](Self::set_parameter) for a parameter that neither the extension nor the
    ///   program declares.
    /// - Returns the first problem with the modules that the extension uses,
    ///   as [set_program](Self::set_program) does.
    /// - Otherwise, returns the first problem of the extension.
    ///
    /// A call that fails changes nothing.
    ///
    /// # Panics
    ///
    /// Panics if a stage added through [set_stages](Self::set_stages) rewrites the program
    /// into one that the engine refuses.
    pub fn extend_program(&mut self, program: Program) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("extending the program")?;
        let extended = self.begin_extension(program);
        self.located(extended)
    }

    /// Checks a program without setting it.
    ///
    /// The check links the program and finds every problem that
    /// [set_program](Self::set_program) would find, but stores nothing.
    /// A parameter has the value [set](Self::set_parameter) for it, as for `set_program`,
    /// and the rows given through [add_rows](Self::add_rows) are checked as `set_program`
    /// checks them.
    /// A parameter without a value, which `set_program` refuses, stands for any value of its
    /// declared type, as an `@input` predicate stands for any rows its declaration allows.
    /// The check also checks each `@module` block that no `@use` reaches as a program of its
    /// own, and does the same for the blocks that the program uses if the program does not
    /// link.
    ///
    /// Unlike `set_program`, a check does not stop at the first problem.
    /// It reports every problem it found, warnings included,
    /// with the types that the type analysis inferred.
    /// Its diagnostics are in the returned report only,
    /// and the engine's [reports](Self::reports) stay as they were.
    /// Since it stores nothing, a check suits a program while it is edited,
    /// also in an engine that holds a program, which stays as it is.
    pub fn check_program(&mut self, program: Program) -> CheckReport {
        let mark = self.reports.mark();
        let paths = link::block_paths(&program);
        let mut reached = HashSet::new();
        let checked = self.check_inner(&program, &mut reached);

        let types = match checked {
            Ok(types) => Some(types),
            Err(problem) => {
                self.reports.add(problem, &self.sources);
                None
            }
        };
        if !paths.is_empty() {
            self.check_blocks(&program, paths, reached);
        }

        CheckReport::new(self.reports.take_since(mark), types)
    }

    /// Registers a program text, parses it, and [sets](Self::set_program) it as the
    /// engine's program.
    ///
    /// # Errors
    ///
    /// Returns the diagnostics of the step that failed,
    /// as [with_program_text](Self::with_program_text) does.
    pub fn set_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.with_program_text(name, text, |engine, program| engine.set_program(program))
    }

    /// Registers a program text, parses it,
    /// and [extends](Self::extend_program) the engine's program with it.
    ///
    /// # Errors
    ///
    /// Returns the diagnostics of the step that failed,
    /// as [with_program_text](Self::with_program_text) does.
    pub fn extend_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.with_program_text(name, text, |engine, program| engine.extend_program(program))
    }

    /// Adds rows computed in memory, rather than read from a file, to a predicate that the
    /// program declares with `@input`.
    ///
    /// The predicate can hold any value that the `@input`'s columns allow.
    /// The rows are checked against the program as its facts are.
    /// Before a program is set, the rows wait,
    /// and [set_program](Self::set_program) checks and stores them with the program's facts.
    /// A call of it that fails keeps them, so that a corrected program can be set with them.
    /// With a program, the rows are checked against the program,
    /// and stored as facts of the predicate.
    /// A program that [replaces](Self::set_program) the engine's keeps them,
    /// and checks them against itself if it rebuilds their predicate.
    /// [discard_added_rows](Self::discard_added_rows) drops a predicate's rows,
    /// for rows that need correcting themselves or no longer apply.
    /// The next [reason](Self::reason) treats them as new facts and continues to the new
    /// fixpoint, dropping and deriving again the facts that depend on the predicate through
    /// negation or aggregation.
    /// The predicate is given by its resolved name, as for [rows](Self::rows).
    ///
    /// # Errors
    ///
    /// A refused call adds no row.
    /// A row that the program refuses gets the diagnostic that a fact with its values would
    /// get, with a note that names the row; before a program is set,
    /// and for a predicate that a new program rebuilds,
    /// [set_program](Self::set_program) returns it.
    ///
    /// - Returns [FACTS_WITHOUT_INPUT](crate::codes::FACTS_WITHOUT_INPUT) for a predicate that the
    ///   program does not declare with `@input`: with a program at once,
    ///   and otherwise from `set_program`.
    /// - Returns [NULL_IN_FACT](crate::codes::NULL_IN_FACT) for a row that contains a null,
    ///   since nulls are only created by reasoning.
    /// - Returns [ARITY_MISMATCH](crate::codes::ARITY_MISMATCH) for a row with another number of
    ///   values than the predicate's other rows or than the program uses it with,
    ///   and [FACT_OUTSIDE_DECLARATION](crate::codes::FACT_OUTSIDE_DECLARATION) for a value that
    ///   the predicate's declaration does not allow.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    ///   data from the network.
    pub fn add_rows(
        &mut self,
        predicate: &str,
        rows: impl IntoIterator<Item = Vec<DataValue>>,
    ) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("giving facts")?;
        let admitted = self.admit_rows(predicate, rows);
        self.located(admitted)
    }

    /// Drops the rows given through [add_rows](Self::add_rows) to a predicate,
    /// and returns whether there were any.
    ///
    /// Before a program is set, these are the rows that wait for it.
    /// With a program, they are dropped from the predicate's facts,
    /// and the program's own facts and imports keep their rows, also those equal to a given row.
    /// The next [reason](Self::reason) then drops the facts derived from the dropped rows,
    /// and derives again what still follows.
    /// The predicate is given by its resolved name, as for [add_rows](Self::add_rows).
    ///
    /// # Errors
    ///
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for data
    /// from the network.
    pub fn discard_added_rows(&mut self, predicate: &str) -> Result<bool, Diagnostic> {
        self.refuse_while_suspended("discarding given facts")?;
        let waiting = self.unloaded_rows.discard(predicate);
        let stored = self.drop_added_rows(predicate);
        Ok(waiting || stored)
    }

    /// Sets the client through which [reason](Self::reason) sends its requests for data from
    /// the network, or removes it.
    ///
    /// A new engine has the HTTP client of the `http` feature if it is built with that
    /// feature, and no client otherwise.
    /// Without a client, a run that needs data from the network fails.
    /// [start_reason](Self::start_reason) never sends a request:
    /// it returns the requests, and [resume](Self::resume) accepts the responses.
    ///
    /// Returns the client that was set before, which can be set again later.
    pub fn set_client(
        &mut self,
        client: Option<Box<dyn Client + Send>>,
    ) -> Option<Box<dyn Client + Send>> {
        std::mem::replace(&mut self.settings.client, ClientSlot(client)).0
    }

    /// Returns the requests that the suspended run needs responses to,
    /// or none if no run is suspended.
    ///
    /// A run is suspended after [start_reason](Self::start_reason) or [resume](Self::resume)
    /// returned [Progress::Suspended].
    /// It is also suspended after the [cancel token](Self::cancel_token) stopped
    /// [reason](Self::reason) while its client waited for the responses.
    pub fn pending_requests(&self) -> Vec<PendingRequest> {
        self.suspension
            .as_ref()
            .map_or_else(Vec::new, Suspension::pending)
    }

    /// Continues the suspended run with responses to its requests.
    ///
    /// Each response is given under the id that [pending_requests](Self::pending_requests) listed
    /// for its request.
    /// It is either the body's bytes or the failure that prevented them.
    /// While some request has no response yet, the run stays suspended,
    /// and the result lists the requests still pending.
    /// Once every request has a response, the run continues where it was suspended:
    /// before it read the imports, or at the rule application that fetched.
    /// It may then be suspended again, for new requests.
    ///
    /// A failure is final, so retry a failed request before passing its failure in.
    /// A request of a rule application that was too large for the server (status 413 or 414),
    /// or whose response the server cut off partway, typically at its time limit,
    /// is listed again in smaller pieces if the engine can split it.
    /// With no run suspended and no response given, this does nothing.
    ///
    /// # Errors
    ///
    /// Returns what the continued run returns.
    ///
    /// # Panics
    ///
    /// Panics if a response is given under an id that
    /// [pending_requests](Self::pending_requests) does not list, or two responses under one id,
    /// and as the continued run does.
    pub fn resume(
        &mut self,
        responses: impl IntoIterator<Item = (RequestId, Response)>,
    ) -> Result<Progress, Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.pass_responses(responses);
        self.located(progress)
    }

    /// Discards the suspended run, if there is one, and returns whether there was.
    ///
    /// A run suspended before it read the imports has read nothing.
    /// A run suspended in a rule application stops with the facts consistent,
    /// as after a cancellation, and reports the requests that its fetches skipped so far.
    /// The next [reason](Self::reason) continues toward the fixpoint.
    pub fn cancel_suspended(&mut self) -> bool {
        let suspended = self.suspension.is_some();
        self.abandon();
        suspended
    }

    /// Reads the imports that no run has read yet,
    /// and applies the rules until they derive no new facts, which is the fixpoint.
    ///
    /// The rows of the imports become input facts.
    /// The run fetches remote imports through the engine's [client](Self::set_client)
    /// before it reads any import, and reads each import once.
    /// The imports with a `where` clause fetch their data at their rule applications,
    /// through the client too.
    ///
    /// Every `NOW()` returns the instant at which the engine was [created](Self::new).
    /// If the cancel token stopped a run while its client waited for responses,
    /// the run is still suspended, and this method continues it.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program.
    /// - Returns the first problem of the data that an import reads,
    ///   such as a file that cannot be read or a request that failed.
    ///   The run then applies no rule, and keeps the rows of the imports that it read whole:
    ///   the next run reads the others.
    /// - Returns [CANCELLED](crate::codes::CANCELLED) if the [cancel token](Self::cancel_token) is
    ///   cancelled.
    ///   The run checks the token between imports and between rule applications,
    ///   and stops there with the facts consistent.
    ///   A later call continues toward the fixpoint.
    /// - Returns [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) if the token stops the wait for the
    ///   responses to the run's requests.
    ///   The run then stays suspended, and a later call continues it.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) if the run needs data from the network but
    ///   the engine has no client.
    ///   The run then stops as after a cancellation.
    /// - Otherwise, returns the first failure of a rule application.
    pub fn reason(&mut self) -> Result<(), Diagnostic> {
        let progress = self.start_reason();
        let reasoned = self.complete(progress);
        self.located(reasoned)
    }

    /// Reasons as [reason](Self::reason) does, but sends no request.
    ///
    /// If the run needs data from the network, for its imports or for an import with a
    /// `where` clause, it returns [Progress::Suspended] with the requests.
    /// [resume](Self::resume) then continues the run where it was suspended, with the
    /// responses.
    /// If a run is already suspended, it returns that run's pending requests again.
    ///
    /// # Errors
    ///
    /// Returns what [reason](Self::reason) returns, except [NO_CLIENT](crate::codes::NO_CLIENT)
    /// and [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
    pub fn start_reason(&mut self) -> Result<Progress, Diagnostic> {
        self.settings.cancel.clear();
        if let Some(suspended) = &self.suspension
            && suspended.has_pending()
        {
            return Ok(Progress::Suspended(self.pending_requests()));
        }

        let progress = self.reason_until_suspended();
        self.located(progress)
    }

    /// Drops every fact that reasoning derived,
    /// so that the next [reason](Self::reason) derives them all again from the input facts.
    ///
    /// The program and its input facts stay, so no import that a run read is read again.
    /// An import with a `where` clause fetches its data again in the next run,
    /// and the [reports](Self::reports) about its earlier fetches are dropped.
    /// A rule that calls `RAND()` computes new values,
    /// and a rule with an existential variable creates new nulls.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    /// and [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
    pub fn discard_derived_facts(&mut self) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("discarding derived facts")?;
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }

        self.drop_every_derived();
        Ok(())
    }

    /// Starts or continues a run, until the fixpoint or until the run is suspended for data
    /// from the network.
    ///
    /// The run's reports and error name written predicates only
    /// ([present](crate::engine::written::WrittenProgram::present)).
    pub(in crate::engine) fn reason_until_suspended(&mut self) -> Result<Progress, Diagnostic> {
        let mark = self.reports.mark();
        let outcome = self.reason_to_fixpoint();
        let Some(LoadedProgram { written, .. }) = &self.loaded else {
            return outcome;
        };

        self.reports
            .map_since(mark, |report| written.present(report));
        outcome.map_err(|problem| written.present(problem))
    }

    /// Returns every predicate of the program, sorted by name.
    ///
    /// Only the predicates that the program names are listed.
    /// Each is listed by its *resolved name*: its name with the program's `@base` and
    /// `@prefix` declarations applied, which results and diagnostics use too.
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
    /// or if rows were added to it through [add_rows](Self::add_rows).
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
    /// and for a predicate that is not [kept in full](Self::keep_predicates).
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
    /// [add_rows](Self::add_rows).
    pub fn input_fact_count(&self) -> usize {
        self.fact_counts().loaded
    }

    /// Returns the number of facts that reasoning stored in the program's predicates,
    /// including the rows that the imports with a `where` clause fetched.
    pub fn derived_fact_count(&self) -> usize {
        self.fact_counts().derived
    }

    /// Returns the stored rows of a predicate, decoded into values.
    ///
    /// This reads a [cursor](Self::cursor) to its end in one call.
    /// For large results, read in bounded chunks through the cursor instead.
    /// A predicate whose number of arguments only its imports give has no rows
    /// until a run reads a row of them.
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
    /// which holds while its predicate's stored rows do not change.
    ///
    /// A cursor on a predicate that a [replacement](Self::set_program) rebuilt is not valid.
    /// [read_chunk](Self::read_chunk) refuses a cursor that is not valid.
    pub fn is_cursor_valid(&self, cursor: &PredicateCursor) -> bool {
        // A cursor without a table was opened on a predicate without rows,
        // and is valid while the predicate has none.
        let Some(table) = cursor.table else {
            return self.is_unsized(&cursor.predicate);
        };

        // A replacement drops the table of a predicate that it rebuilds,
        // and the table manager answers only for the tables it holds.
        let held = self
            .stores
            .predicates
            .values()
            .any(|registered| registered.table == table);

        // The blocks are compared first, since counting the rows of a range panics if the range
        // does not align with the table's blocks, which a merge of blocks can cause.
        held && self.stores.manager.blocks(table) == cursor.blocks
            && self.stores.manager.row_count(table, cursor.range.clone()) == cursor.rows
    }

    /// Returns the number of stored rows of a predicate, counted without decoding any values.
    ///
    /// A predicate whose number of arguments only its imports give has no rows
    /// until a run reads a row of them.
    ///
    /// # Errors
    ///
    /// Returns what [cursor](Self::cursor) returns.
    pub fn row_count(&self, predicate: &str) -> Result<usize, Diagnostic> {
        if self.is_unsized(predicate) {
            return Ok(0);
        }

        let table = self.whole_predicate(predicate)?.table;

        Ok(self
            .stores
            .manager
            .row_count(table, Revision(0)..Revision(self.run.step.max(1))))
    }

    /// Returns the program's export directives as specifications, in directive order,
    /// or none before [set_program](Self::set_program).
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
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    /// and the failure to write a file.
    pub fn export(&mut self, directory: impl AsRef<Path>) -> Result<(), Diagnostic> {
        let specs = self.exports().to_vec();
        self.export_only(directory, &specs)
    }

    /// Checks that facts can be traced, without tracing them.
    ///
    /// Each fact must name a predicate of the program and fit it,
    /// as [trace](Self::trace) requires.
    /// The check needs a program but no fixpoint,
    /// so it finds a fact that cannot be traced before [reason](Self::reason) does its work.
    /// A fact of a predicate whose number of arguments only its imports give
    /// is checked once a run has read a row of them.
    /// The check stores nothing.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program.
    /// - Returns the error that [trace](Self::trace) returns for a fact that names no
    ///   predicate of the program, or that does not fit its predicate.
    pub fn check_traceable(&mut self, facts: &[Fact]) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }

        let sized: Vec<Fact> = facts
            .iter()
            .filter(|fact| {
                self.translation
                    .resolve(&fact.predicate)
                    .is_none_or(|name| !self.is_unsized(&name))
            })
            .cloned()
            .collect();
        self.ground_facts(&sized).map(drop)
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
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    ///   [PENDING_UPDATES](crate::codes::PENDING_UPDATES) if facts or statements were added
    ///   since the last run, and [UNFINISHED](crate::codes::UNFINISHED) if the last run did
    ///   not reach the fixpoint.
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
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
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
    /// Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    /// data from the network.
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
    /// The rule is a rule of the written program or an import with a `where` clause,
    /// with its text, `#[name]` and source position.
    /// Returns `None` for an index that names no such statement.
    pub fn written_rule(&self, id: usize) -> Option<WrittenRule> {
        let loaded = self.loaded.as_ref()?;
        let statement = loaded.pipeline.written_statement(id)?;
        match loaded.pipeline.statement(statement) {
            Statement::Rule(_) => {}
            Statement::Directive(Directive::Import(import)) if import.is_bound() => {}
            _ => return None,
        }

        Some(trace::proof::written_rule(self, statement))
    }

    /// Returns whether the engine holds a program, which most methods need.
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
    /// which holds if the last run reached it and nothing was added since,
    /// so that nothing is left for [reason](Self::reason) to read or derive.
    ///
    /// The tracing methods, such as [trace](Self::trace), require it.
    pub fn is_at_fixpoint(&self) -> bool {
        self.loaded.is_some() && self.run.dirty.is_empty() && self.run.fixpoint
    }

    /// Returns the number of rule applications so far.
    pub fn rule_application_count(&self) -> u64 {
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

    /// Returns the number of bytes that the stored facts occupy.
    ///
    /// The buffers of a rule application are not counted;
    /// [EngineTimings::counts] has their peak size.
    pub fn memory_bytes(&self) -> usize {
        self.stores.manager.memory_bytes() + self.stores.dictionary.memory().total()
    }

    /// Returns the written program, and the program after every stage that rewrote it
    /// (see [stages](Self::stages)), each as text.
    ///
    /// The written program has the stage name `written`.
    /// After an [extension](Self::extend_program), it is the program that was set
    /// followed by the extension.
    /// Returns none before [set_program](Self::set_program).
    pub fn revisions(&self) -> Vec<RevisionText> {
        let Some(LoadedProgram { pipeline, .. }) = &self.loaded else {
            return Vec::new();
        };

        // A stage that rewrote nothing is left out.
        pipeline
            .distinct_revisions()
            .map(|revision| RevisionText {
                stage: pipeline.stage(revision).unwrap_or("written"),
                text: pipeline.program(revision).to_string(),
            })
            .collect()
    }

    /// Returns the texts of the rules that the engine evaluates, by position.
    ///
    /// A rule's position is its index among these rules,
    /// which are the written rules after the stages rewrote them
    /// (see [stages](Self::stages)).
    /// Telemetry events name rules by their position,
    /// while traces name them by statement index (see [written_rule](Self::written_rule)).
    /// An import with a `where` clause is a rule here too, rendered as its directive.
    /// Returns none before [set_program](Self::set_program).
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
    #[cfg(test)]
    pub(crate) fn join_order(&self, position: usize) -> Option<Vec<usize>> {
        self.loaded
            .as_ref()?
            .compiled
            .rules
            .get(position)
            .map(|rule| rule.order.clone())
    }

    /// Returns the diagnostics that the methods reported so far,
    /// such as the warnings about the program, its imports and its runs.
    ///
    /// A [replacement](Self::set_program) that succeeds drops the reports about the program that
    /// it replaces, which were made before the call began,
    /// apart from the warnings about reading the imports whose rows it keeps.
    pub fn reports(&self) -> &[Diagnostic] {
        self.reports.all()
    }

    /// Returns the number of evaluation errors of all rule applications, by kind.
    ///
    /// An *evaluation error* is an operation whose result has no value,
    /// such as a division by zero.
    /// The row that needs the value is dropped and counted here.
    pub fn evaluation_error_counts(&self) -> ErrorCounts {
        self.run.errors
    }
}

/// Returns the name of a parameter without the `$` that it is written with in a program.
fn parameter_name(name: &str) -> &str {
    name.strip_prefix('$').unwrap_or(name)
}

/// An engine looks up the sources that are registered with it.
impl SourceLookup for Engine {
    fn text(&self, file: SourceId) -> &str {
        self.source_text(file).unwrap_or_default()
    }

    fn name(&self, file: SourceId) -> Option<&str> {
        self.source_name(file)
    }
}
