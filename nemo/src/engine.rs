//! The reasoning engine, which computes the facts that follow from a program.
//!
//! An [Engine] is used in three steps:
//!
//! 1. [set_program](Engine::set_program) gives the engine a program.
//! 2. [reason](Engine::reason) reads the program's imports and applies its rules until no new
//!    fact follows.
//!    The engine is then at the *fixpoint*.
//! 3. [rows](Engine::rows) and the other result methods return the facts.
//!
//! # Outputs
//!
//! The engine computes only what the program's outputs need.
//! The outputs are the predicates that the program declares with `@output`
//! ([declared_outputs](Engine::declared_outputs)) or exports
//! ([export_specs](Engine::export_specs)).
//! If it declares none, they are all predicates that have rules or facts.
//! An output is *kept in full*: the engine has every one of its facts.
//! The result methods, tracing and exports refuse a predicate that is not kept in full.
//! [keep_predicates](Engine::keep_predicates) selects more predicates to keep in full.
//!
//! # Changes
//!
//! The program, its facts and the settings can change at any time, also after reasoning:
//!
//! - [set_program](Engine::set_program) replaces the program.
//!   To add statements to the engine's program or to remove some,
//!   set a changed copy of [program](Engine::program).
//! - [add_rows](Engine::add_rows) adds facts.
//! - A setting, such as the [value of a parameter](Engine::set_parameter), holds for the
//!   engine's program and for every program that the engine is given later.
//!
//! After a change, the results are out of date until the next [reason](Engine::reason),
//! which computes only what the change requires.
//!
//! A method that makes a change either succeeds, or fails and leaves the engine as it was.
//! Two kinds of error are common to these methods, so their own docs do not list them:
//!
//! - The errors that the engine's program has after the change,
//!   such as a parameter value of the wrong type.
//!   The method returns every one that it finds.
//! - [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) while reasoning is
//!   [suspended](#data-from-the-network).
//!
//! # Modules
//!
//! A program reads the modules that its `@use` directives name when it is *linked*,
//! and only [set_program](Engine::set_program) links a program: the one that it sets.
//!
//! Until it is set again, the engine's program keeps the modules that it has read.
//! A module file that changes on disk,
//! a text registered through [register_resource](Engine::register_resource) or
//! [register_module](Engine::register_module),
//! a resource removed through [unregister_resource](Engine::unregister_resource),
//! a root declared through [register_module_root](Engine::register_module_root)
//! and [forbid_file_access](Engine::forbid_file_access)
//! take effect when a program is set next.
//! So a module and the program that uses it can change together:
//! register the module, then set the program.
//! Setting the engine's [program](Engine::program) again reads its modules again.
//!
//! # Data from the network
//!
//! [reason](Engine::reason) fetches remote data through the engine's
//! [client](Engine::set_remote_client).
//! [start_reason](Engine::start_reason) sends nothing and returns the requests instead,
//! so that they can be sent in another way (see [remote]).
//! Reasoning is then *suspended* until [resume](Engine::resume) has the responses,
//! or [cancel_suspended](Engine::cancel_suspended) gives up on them.
//!
//! # Diagnostics
//!
//! A diagnostic that a method returns or [reports](Engine::reports) has the
//! [location](crate::diagnostics::Location) of every label that points into a source
//! registered with the engine: the name of the source, the line and the column.
//!
//! # The written program
//!
//! The engine may rewrite a program before it evaluates it,
//! through its [transformations](Engine::program_transformations), to which you can add your own.
//! Results, traces and diagnostics always refer to the *written program*:
//! the program as the engine was given it, with the copy of a module that each `@use` makes.
//! A predicate of such a copy is named by its *path*: the alias of the `@use`, `::`,
//! and the predicate's name in the module, as in `closure::reach`.
//! The path of a predicate of a module that another module uses has the aliases of both
//! `@use`s, as in `closure::inner::step`.

// The engine's submodules, in the order a program passes through them:
// - `link` instantiates the modules a program uses, before the program is staged.
// - `transform` contains the engine's own transformations.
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
mod resources;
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
pub use link::ModuleLookups;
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
    value::{DataValue, ErrorCounts, IriForm, IriRef, TermPart, Type, ValueRef},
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
    pipeline::{RevisionText, Transformations},
    telemetry::{EngineEvent, EngineStatistics, EventSink},
    trace::{
        TraceResponse, WrittenRule,
        query::{
            NodeResponse, TableEntriesForTreeNodesQuery, TreeForTableQuery, TreeForTableResponse,
        },
    },
    values::TypeSyntax,
};

/// The reasoning engine over one program.
///
/// The [module documentation](crate::engine) says how an engine is used.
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
/// engine.set_program(program).expect("the program is set");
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
    /// A program that replaces the engine's, and the rows added through
    /// [add_rows](Self::add_rows) after the program was set, are translated against it.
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
    pub fn register_source(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<SourceId, Diagnostic> {
        let (name, text) = Self::source_within_limit(name.into(), text.into())?;
        Ok(self.sources.add(name, text))
    }

    /// Registers a source text for one call, as [register_source](Self::register_source) does,
    /// except that the source is dropped once the engine holds nothing that points into it
    /// (see [sources](Self::sources)).
    pub(in crate::engine) fn register_transient_source(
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
    pub fn register_source_file(&mut self, path: &Path) -> Result<SourceId, Diagnostic> {
        let name = path.display().to_string();
        let text = std::fs::read_to_string(path).map_err(|error| {
            EngineError::SourceUnreadable {
                name: name.clone(),
                reason: error.to_string(),
            }
            .diagnostic()
            .with_resource(name.clone())
        })?;

        self.register_source(name, text)
    }

    /// Parses a registered source with its own source id.
    ///
    /// The spans of the program and of the diagnostics then point into the registered text,
    /// and the labels of the diagnostics have their locations in it.
    ///
    /// # Panics
    ///
    /// Panics for an id that [register_source](Self::register_source) or
    /// [register_source_file](Self::register_source_file) did not return.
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

    /// Registers a program text under a name and parses it,
    /// as [parse_source](Self::parse_source) parses a registered source.
    ///
    /// The program that is set or checked next takes the text over if it has a statement of it.
    /// The engine then keeps the text while its program or a [report](Self::reports) points
    /// into it, and drops it otherwise (see [sources](Self::sources)).
    ///
    /// # Errors
    ///
    /// Returns [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more.
    pub fn parse_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> Result<(Program, Vec<Diagnostic>), Diagnostic> {
        let file = self.register_transient_source(name, text)?;
        Ok(self.parse_source(file))
    }

    /// Returns the text registered under a source id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub(crate) fn source_text(&self, file: SourceId) -> Option<&str> {
        self.sources.text(file)
    }

    /// Returns the name registered under a source id, or `None` for an id under which no source
    /// is registered (see [sources](Self::sources)).
    pub(crate) fn source_name(&self, file: SourceId) -> Option<&str> {
        self.sources.file_name(file)
    }

    /// Returns every registered source, so that a diagnostic can be rendered against the text that
    /// it points into.
    ///
    /// Besides the sources registered with [register_source](Self::register_source) and
    /// [register_source_file](Self::register_source_file), the engine registers sources itself:
    ///
    /// - the texts given to [set_program_text](Self::set_program_text) and the other methods that
    ///   take a program as text,
    /// - the files of the modules that a program uses,
    ///   and the copy of a module that each `@use` makes,
    ///   unless the module is a block of a program whose text is not registered.
    ///
    /// The engine drops a source that it registered itself once neither its program nor a
    /// [report](Self::reports) points into it.
    /// A source id is never given to a second source.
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
    pub fn span_location(&self, span: Span) -> Option<Location> {
        self.sources.location(span)
    }

    /// Returns a result whose error has the location of every label
    /// that points into a registered source.
    fn located<T>(&self, result: Result<T, Diagnostic>) -> Result<T, Diagnostic> {
        result.map_err(|problem| self.sources.locate(problem))
    }

    /// Sets the directory against which the relative resources of imports are resolved.
    ///
    /// Without it, a relative resource is resolved against the directory of the file that contains
    /// the import, or against the working directory for a program without a file.
    /// A module's own imports are always resolved against the module's directory,
    /// so that a module can ship the data that it reads.
    /// The next [reason](Self::reason) reads the imports with a relative resource again,
    /// in the new directory.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn set_import_directory(
        &mut self,
        directory: impl Into<PathBuf>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("setting the import directory")
            .map_err(|refused| vec![refused])?;
        let directory = directory.into();
        if self.settings.import_directory.as_ref() == Some(&directory) {
            return Ok(());
        }

        let previous = self.settings.import_directory.replace(directory);
        let predicates = self.read_predicates(|read| read.follows_import_directory);
        self.reread(predicates, |settings| settings.import_directory = previous)
    }

    /// Registers bytes in memory as the resource with the given name.
    ///
    /// The resource stands in for the file or the URL of that name:
    /// an `@import` that would read the file or fetch the URL reads these bytes,
    /// and a `@use` reads them as the text of its module's file.
    /// A name that is no URL is the path of the file, relative to the working directory
    /// unless it is absolute.
    /// So `lib/tc.rls` is the file of `lib::tc` for a program in the working directory,
    /// and `lib/numbers.csv` is the resource `numbers.csv` of an import in that module
    /// ([set_import_directory](Self::set_import_directory) says which directory the relative
    /// resource of an import lies in).
    /// Two writings of one path, as `./data/p.csv` and `data/p.csv`, name one resource.
    /// The empty name stands for standard input.
    /// A text registered through [register_module](Self::register_module) takes precedence over the
    /// resource of the module's file.
    /// This serves data and modules that exist only in memory.
    ///
    /// Registering a name again replaces its bytes, and changes nothing if the bytes are
    /// those registered.
    /// The next [reason](Self::reason) reads the imports of a resource with other bytes again.
    /// A program reads its modules [when it is linked](crate::engine#modules),
    /// so the engine's program keeps the module text that it has.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn register_resource(
        &mut self,
        name: impl Into<String>,
        bytes: impl Into<Arc<[u8]>>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("registering a resource")
            .map_err(|refused| vec![refused])?;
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

        let previous = self.settings.resources.insert(&name, bytes);
        let predicates = self.predicates_read_from(&name);
        self.reread(predicates, |settings| match previous {
            Some(previous) => {
                settings.resources.insert(&name, previous);
            }
            None => {
                settings.resources.remove(&name);
            }
        })
    }

    /// Removes the resource registered under a name, and returns whether there was one.
    ///
    /// The name then stands for its file or its URL alone, as a name that was never registered
    /// does.
    /// The next [reason](Self::reason) reads the imports of the resource again, from there.
    /// A program reads its modules [when it is linked](crate::engine#modules),
    /// so the engine's program keeps the module text that it has.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn unregister_resource(&mut self, name: &str) -> Result<bool, Vec<Diagnostic>> {
        self.refuse_while_suspended("removing a resource")
            .map_err(|refused| vec![refused])?;
        let Some(previous) = self.settings.resources.remove(name) else {
            return Ok(false);
        };

        let predicates = self.predicates_read_from(name);
        self.reread(predicates, |settings| {
            settings.resources.insert(name, previous);
        })?;
        Ok(true)
    }

    /// Sets the value of a parameter that the program declares with `@parameter`.
    ///
    /// The value replaces the one that the declaration states, in the engine's program and in
    /// every program that the engine is given later.
    /// [unset_parameter](Self::unset_parameter) removes it.
    /// A module's parameters cannot be set here. They get their values from the module's `@use`.
    ///
    /// `name` is the parameter's name, with or without its `$`.
    /// A Rust integer, float, boolean or string converts into the value,
    /// and [Term::value] makes one from a [DataValue].
    /// [Term::parse] reads a value from text, which can use other parameters, as `$limit * 2` does.
    ///
    /// # Errors
    ///
    /// Returns [UNKNOWN_PARAMETER](crate::codes::UNKNOWN_PARAMETER) if the engine's program does
    /// not declare the parameter, and otherwise the errors of the program with the value.
    /// An engine without a program takes a value for any name,
    /// and a program that does not declare the parameter is then set with an
    /// [UNUSED_PARAMETER_VALUE](crate::codes::UNUSED_PARAMETER_VALUE) warning.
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
    /// engine.set_parameter("limit", 3).expect("the value is set");
    /// engine.set_program(program).expect("the program is set");
    /// engine.reason()?;
    /// assert_eq!(engine.row_count("small")?, 2);
    ///
    /// engine.set_parameter("limit", 4).expect("the value is set");
    /// engine.reason()?;
    /// assert_eq!(engine.row_count("small")?, 3);
    /// # Ok::<(), nemo::diagnostics::Diagnostic>(())
    /// ```
    pub fn set_parameter(
        &mut self,
        name: &str,
        value: impl Into<Term>,
    ) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("setting a parameter")
            .map_err(|refused| vec![refused])?;
        let name = parameter_name(name).to_owned();
        let value = value.into();
        if let Some(problem) = self.undeclared_parameter(&name) {
            return Err(vec![problem]);
        }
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
    /// The parameter then has the value that its declaration states.
    ///
    /// # Errors
    ///
    /// Returns the errors of the engine's program without the value,
    /// such as a declaration that states no value.
    pub fn unset_parameter(&mut self, name: &str) -> Result<bool, Vec<Diagnostic>> {
        self.refuse_while_suspended("removing the value of a parameter")
            .map_err(|refused| vec![refused])?;
        let name = parameter_name(name);
        let Some(previous) = self.settings.parameters.remove(name) else {
            return Ok(false);
        };

        self.restage(|settings| {
            settings.parameters.insert(name.to_owned(), previous);
        })?;
        Ok(true)
    }

    /// Makes the engine read no files, and not standard input.
    ///
    /// An import of a resource that is neither remote nor registered through
    /// [register_resource](Self::register_resource) then fails with
    /// [NO_SUCH_RESOURCE](crate::codes::NO_SUCH_RESOURCE), which names the resource.
    /// A `@use` finds a module file only among the registered resources and the texts
    /// registered through [register_module](Self::register_module).
    /// This suits an engine that has no files to read,
    /// and one that must not read the files of its machine.
    /// It cannot be taken back.
    ///
    /// The engine's program keeps the modules that it has read,
    /// and the rows that its imports have read from files.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn forbid_file_access(&mut self) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("forbidding file access")?;
        self.settings.forbids_files = true;
        Ok(())
    }

    /// Makes imports keep every column, also the columns that no rule reads.
    ///
    /// By default, an import leaves out the columns and the rows that no rule can use,
    /// which does not change what the rules derive.
    /// With every column kept, a trace shows an imported fact with all its arguments.
    /// The rows that no rule can use are still left out.
    /// [keep_predicates](Self::keep_predicates) keeps an import in full.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn keep_import_columns(&mut self) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("keeping every column of the imports")
            .map_err(|refused| vec![refused])?;
        if self.settings.retain_import_columns {
            return Ok(());
        }

        self.settings.retain_import_columns = true;
        self.restage(|settings| settings.retain_import_columns = false)
    }

    /// Selects predicates to [keep in full](crate::engine#outputs), as the program's outputs are.
    ///
    /// A selected predicate can be read, traced and exported even if no output needs it.
    /// The selection adds to earlier ones, and holds for every program that the engine is given.
    /// A name that a program does not use selects nothing.
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn keep_predicates(
        &mut self,
        selection: PredicateSelection,
    ) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("keeping predicates")
            .map_err(|refused| vec![refused])?;
        self.keep_selected(selection)
    }

    /// Returns the transformations that rewrite every program before the engine evaluates it.
    ///
    /// A transformation is a [Transformation](crate::pipeline::Transformation).
    /// The list starts with the engine's own transformations: `unused`, `sparql`, `filter` and
    /// `projection`.
    /// Two more, `parameters` and `fold`, run before the list.
    /// The names of these six transformations are reserved,
    /// so the list refuses an added transformation that
    /// has one, as it refuses a second transformation of any name.
    pub fn program_transformations(&self) -> &Transformations {
        &self.settings.transformations.list
    }

    /// Sets the transformations that rewrite every program before the engine evaluates it.
    ///
    /// To add, remove or move a transformation, change a copy of
    /// [program_transformations](Self::program_transformations) and set it.
    /// A transformation must write a program that the engine accepts whenever it accepts the
    /// program that the transformation read.
    ///
    /// # Example
    ///
    /// ```
    /// use nemo::engine::Engine;
    ///
    /// let mut engine = Engine::new();
    /// let mut transformations = engine.program_transformations().clone();
    /// transformations.remove("sparql");
    /// engine.set_program_transformations(transformations)?;
    /// assert_eq!(engine.program_transformations().names(), ["unused", "filter", "projection"]);
    /// # Ok::<(), Vec<nemo::diagnostics::Diagnostic>>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    ///
    /// # Panics
    ///
    /// - Panics if a transformation has the name of one of the engine's own transformations but is
    ///   not that transformation.
    /// - Panics if a transformation writes a program that the engine refuses.
    ///   While such a transformation is set, the other methods that make a
    ///   [change](crate::engine#changes) panic too.
    pub fn set_program_transformations(
        &mut self,
        transformations: Transformations,
    ) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("setting the transformations")
            .map_err(|refused| vec![refused])?;
        let previous = self.settings.transformations.list.clone();
        self.settings.transformations.set(transformations);
        self.restage(|settings| settings.transformations.list = previous)
    }

    /// Sends the engine's telemetry [EngineEvent]s to the given sink.
    ///
    /// [telemetry](crate::telemetry) describes the events
    /// and the ready-made [Recorder](crate::telemetry::Recorder).
    /// Without a sink, events cost nothing.
    pub fn set_telemetry(&mut self, sink: Arc<dyn EventSink<EngineEvent>>) {
        self.settings.telemetry.install(sink);
    }

    /// Returns a handle that stops the engine's reasoning from another thread.
    ///
    /// [CancelToken] says what a cancelled [reason](Self::reason) returns.
    pub fn cancel_token(&self) -> CancelToken {
        self.settings.cancel.clone()
    }

    /// Sets the engine's program, or replaces the one that it has.
    ///
    /// The call checks the program and reads the modules that its `@use` directives name.
    /// A module's file is looked up relative to the file that contains the `@use`,
    /// or to the working directory for a program without a file
    /// (see also [register_module_root](Self::register_module_root) and
    /// [register_module](Self::register_module)).
    /// Each module is checked on its own,
    /// for every value of the declared types of its inputs and parameters,
    /// and each `@use` must bind the module's inputs to predicates that fit them.
    /// The next [reason](Self::reason) computes the program's facts.
    ///
    /// If the program replaces another, the engine keeps what both programs share:
    /// an import that both have is not read again,
    /// and the next `reason` computes only what the change requires.
    /// So statements are added to the engine's program, or removed from it,
    /// by setting a changed copy of [program](Self::program).
    ///
    /// # Errors
    ///
    /// - Returns the errors of the program and of the modules that it uses.
    /// - Returns [BINDING_ARITY](crate::codes::BINDING_ARITY) or
    ///   [BINDING_OUTSIDE_INPUT](crate::codes::BINDING_OUTSIDE_INPUT) for a `@use` that binds an
    ///   input of a module to a predicate with another number of arguments,
    ///   or with values of other types than the input declares.
    /// - Returns an error for each predicate whose rows added through [add_rows](Self::add_rows)
    ///   do not fit the program.
    ///
    /// # Panics
    ///
    /// Panics if a transformation added through
    /// [set_program_transformations](Self::set_program_transformations) writes a program that the
    /// engine refuses.
    pub fn set_program(&mut self, program: Program) -> Result<(), Vec<Diagnostic>> {
        self.refuse_while_suspended("setting the program")
            .map_err(|refused| vec![refused])?;
        self.begin_set(program)
    }

    /// Returns the engine's program as [set_program](Self::set_program) was given it,
    /// or `None` for an engine without a program.
    /// The engine's program is not [incomplete](Program::incomplete),
    /// also if the given one was.
    ///
    /// # Example
    ///
    /// A changed copy of the program is set to add statements to it:
    ///
    /// ```
    /// use nemo::engine::Engine;
    ///
    /// let mut engine = Engine::new();
    /// engine
    ///     .set_program_text("ancestors.rls", "parent(alice, bob) . parent(bob, carla) .")
    ///     .expect("the program is set");
    /// engine.reason().expect("reasoning succeeds");
    ///
    /// let mut program = engine.program().cloned().expect("the engine has a program");
    /// let (more, problems) = engine
    ///     .parse_program_text("more.rls", "ancestor(?x, ?y) :- parent(?x, ?y) .")
    ///     .expect("the text is small");
    /// assert!(problems.is_empty());
    /// program.statements.extend(more.statements);
    /// engine.set_program(program).expect("the program is set");
    /// engine.reason().expect("reasoning succeeds");
    ///
    /// assert_eq!(engine.row_count("ancestor").expect("`ancestor` is an output"), 2);
    /// ```
    pub fn program(&self) -> Option<&Program> {
        self.loaded.as_ref().map(|loaded| &loaded.given)
    }

    /// Checks a program without setting it.
    ///
    /// The check finds every problem that [set_program](Self::set_program) would return.
    /// The report lists them with the warnings, has the types that the check inferred,
    /// and says where the check looked for module files.
    /// The check reads no import and leaves the engine as it was,
    /// so it suits a program that is being edited.
    ///
    /// The check uses the engine's settings and the rows added through
    /// [add_rows](Self::add_rows), as `set_program` does.
    /// A parameter without a value, which `set_program` refuses,
    /// stands for any value of its declared type.
    /// Every `@module` block of the program is checked, also one that no `@use` names.
    /// Each module that the program uses is checked on its own, as `set_program` does,
    /// and an error of it is reported once, in the module's text.
    ///
    /// For an [incomplete](Program::incomplete) program, the check leaves out problems that
    /// `set_program` would return, since a statement that did not parse may be what the
    /// program lacks.
    /// It does not report that something is missing that a statement could give,
    /// such as the declaration of a prefix or of a parameter,
    /// or the facts without which a rule can never fire.
    /// Nor does it report a problem with a `@use` of one of the program's `@module` blocks,
    /// or with a name that is read through such a `@use`,
    /// since the block may lack a statement too.
    pub fn check_program(&mut self, program: Program) -> CheckReport {
        let mark = self.reports.mark();
        let paths = link::block_paths(&program);
        let mut reached = HashSet::new();
        let mut modules = Vec::new();
        let mut files = link::ModuleFiles::default();
        let checked = self.check_inner(&program, &mut reached, &mut modules, &mut files);

        let types = match checked {
            Ok(types) => Some(types),
            Err(problem) => {
                self.reports.add(problem, &self.sources);
                None
            }
        };
        if !paths.is_empty() {
            self.check_blocks(&program, paths, reached, &mut modules, &mut files);
        }

        let module_mark = self.reports.mark();
        self.check_modules(&program, modules, &mut files);
        let module_errors = self.reports.take_since(module_mark);
        let reports = check::with_module_errors(self.reports.take_since(mark), module_errors);

        CheckReport::new(reports, types).with_module_lookups(files.lookups())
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
        self.with_program_text(name, text, Engine::set_program)
    }

    /// Adds facts to a predicate that the program declares with `@input`.
    ///
    /// Each row holds the values of one fact,
    /// and must fit the predicate as a fact written in the program would.
    /// Rows can be added before the program is set.
    /// [set_program](Self::set_program) then checks them.
    /// The rows stay when the program is replaced,
    /// until [discard_added_rows](Self::discard_added_rows) removes them.
    /// `predicate` is the predicate's [resolved name](Self::predicates).
    ///
    /// # Errors
    ///
    /// - Returns [FACTS_WITHOUT_INPUT](crate::codes::FACTS_WITHOUT_INPUT) if the program does not
    ///   declare the predicate with `@input`.
    /// - Returns [ARITY_MISMATCH](crate::codes::ARITY_MISMATCH) for a row with the wrong number
    ///   of values, and [FACT_OUTSIDE_DECLARATION](crate::codes::FACT_OUTSIDE_DECLARATION) for a
    ///   value that the predicate's declaration does not allow.
    /// - Returns [NULL_IN_FACT](crate::codes::NULL_IN_FACT) for a row that contains a null.
    ///
    /// The diagnostic has a note that names the row.
    pub fn add_rows(
        &mut self,
        predicate: &str,
        rows: impl IntoIterator<Item = Vec<DataValue>>,
    ) -> Result<(), Diagnostic> {
        self.refuse_while_suspended("giving facts")?;
        let admitted = self.admit_rows(predicate, rows);
        self.located(admitted)
    }

    /// Removes the rows that [add_rows](Self::add_rows) added to a predicate,
    /// and returns whether there were any.
    ///
    /// The facts that the program states or imports for the predicate stay,
    /// also those equal to a removed row.
    /// `predicate` is the predicate's [resolved name](Self::predicates).
    ///
    /// # Errors
    ///
    /// Returns only the errors that [every change](crate::engine#changes) can return.
    pub fn discard_added_rows(&mut self, predicate: &str) -> Result<bool, Diagnostic> {
        self.refuse_while_suspended("discarding given facts")?;
        let waiting = self.unloaded_rows.discard(predicate);
        let stored = self.drop_added_rows(predicate);
        Ok(waiting || stored)
    }

    /// Sets the client through which [reason](Self::reason) fetches data from the network,
    /// or removes it.
    ///
    /// A new engine has the HTTP client of the `http` feature if it is built with that feature,
    /// and no client otherwise.
    /// Without a client, a `reason` that needs data from the network fails.
    /// [start_reason](Self::start_reason) needs no client.
    ///
    /// Returns the client that was set before, which can be set again later.
    pub fn set_remote_client(
        &mut self,
        client: Option<Box<dyn Client + Send>>,
    ) -> Option<Box<dyn Client + Send>> {
        std::mem::replace(&mut self.settings.client, ClientSlot(client)).0
    }

    /// Returns the requests that [suspended](crate::engine#data-from-the-network) reasoning waits
    /// for, or none if reasoning is not suspended.
    ///
    /// Reasoning is suspended after [start_reason](Self::start_reason) or [resume](Self::resume)
    /// returned [Progress::Suspended].
    /// It is also suspended after the [cancel token](Self::cancel_token) stopped
    /// [reason](Self::reason) while it waited for the network.
    pub fn pending_requests(&self) -> Vec<PendingRequest> {
        self.suspension
            .as_ref()
            .map_or_else(Vec::new, Suspension::pending)
    }

    /// Continues [suspended](crate::engine#data-from-the-network) reasoning with responses to its
    /// requests.
    ///
    /// Each response is given under the id that [pending_requests](Self::pending_requests) lists
    /// for its request.
    /// It is either the body's bytes or the failure that prevented them.
    /// Reasoning continues once every request has a response,
    /// and may then be suspended again, for new requests.
    /// Until then, the result lists the requests that are still pending.
    ///
    /// A failure is final, so retry a failed request before passing its failure in.
    /// The engine may list a request again in smaller pieces if the request was too large for the
    /// server (status 413 or 414), or if the server cut the response off.
    /// With nothing suspended and no response given, this does nothing.
    ///
    /// # Errors
    ///
    /// Returns what [start_reason](Self::start_reason) returns.
    ///
    /// # Panics
    ///
    /// Panics if a response is given under an id that
    /// [pending_requests](Self::pending_requests) does not list, or two responses under one id.
    pub fn resume(
        &mut self,
        responses: impl IntoIterator<Item = (RequestId, Response)>,
    ) -> Result<Progress, Diagnostic> {
        self.settings.cancel.clear();
        let progress = self.pass_responses(responses);
        self.located(progress)
    }

    /// Ends the suspension, if reasoning is [suspended](crate::engine#data-from-the-network),
    /// and returns whether it was.
    ///
    /// The pending requests are dropped.
    /// The engine keeps the facts that it has, as after a cancelled [reason](Self::reason),
    /// and the next `reason` continues from them.
    pub fn cancel_suspended(&mut self) -> bool {
        let suspended = self.suspension.is_some();
        self.abandon();
        suspended
    }

    /// Reads the program's imports and applies its rules until no new fact follows.
    ///
    /// A later call computes only what changed since.
    /// Each import is read once, so a later call does not notice a file that changed in between.
    /// Remote data is fetched through the engine's [client](Self::set_remote_client).
    /// A call that returns an error keeps the work that it finished,
    /// and the next call continues from there.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program.
    /// - Returns the first problem with the data of an import,
    ///   such as a file that cannot be read or a request that failed.
    /// - Returns the first failure of a rule application.
    /// - Returns [CANCELLED](crate::codes::CANCELLED) if the
    ///   [cancel token](Self::cancel_token) stopped it.
    /// - Returns [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED) if the cancel token stopped it
    ///   while it waited for the network.
    ///   Reasoning is then [suspended](crate::engine#data-from-the-network),
    ///   and the next call continues it.
    /// - Returns [NO_CLIENT](crate::codes::NO_CLIENT) if it needs data from the network and the
    ///   engine has no client.
    pub fn reason(&mut self) -> Result<(), Diagnostic> {
        let progress = self.start_reason();
        let reasoned = self.complete(progress);
        self.located(reasoned)
    }

    /// Reasons as [reason](Self::reason) does, but sends no request.
    ///
    /// If it needs data from the network, it returns [Progress::Suspended] with the requests.
    /// Reasoning is then [suspended](crate::engine#data-from-the-network) until
    /// [resume](Self::resume) has the responses.
    /// If reasoning is suspended already, it returns the pending requests again.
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

    /// Discards every derived fact, so that the next [reason](Self::reason) derives them all
    /// again.
    ///
    /// No import is read again, but an import with a `where` clause fetches its data again.
    /// A rule that calls `RAND()` computes new values,
    /// and a rule with an existential variable creates new nulls.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program.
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

    /// Returns the program's predicates, sorted by name.
    ///
    /// Each is listed by its *resolved name*: its name with the program's `@base` and `@prefix`
    /// declarations applied.
    /// Results and diagnostics use this name, and the methods that take a predicate expect it.
    /// A predicate is listed once its number of arguments is known.
    /// An output that no other statement names has none,
    /// and an imported predicate whose number of arguments only its data shows has one once
    /// [reason](Self::reason) has read a row of it.
    pub fn predicates(&self) -> Vec<PredicateInfo> {
        let mut names = self.listed();
        names.sort();

        names
            .into_iter()
            .filter_map(|name| self.predicate(&name))
            .collect()
    }

    /// Returns the description of a predicate of the program,
    /// or `None` for a name that [predicates](Self::predicates) does not list.
    ///
    /// [PredicateRole] explains the roles.
    pub fn predicate(&self, name: &str) -> Option<PredicateInfo> {
        Some(PredicateInfo {
            name: name.to_owned(),
            arity: self.arity_of(name)?,
            role: self.role_of(name),
        })
    }

    /// Returns the types of the values that each argument of a predicate can hold,
    /// as the type analysis inferred them.
    ///
    /// Each type is an upper bound, which includes the types of the nested fields of tuples
    /// and maps.
    /// Returns `None` for a name the program never used,
    /// for a predicate whose number of arguments is not known,
    /// and for a predicate that is not [kept in full](Self::keep_predicates).
    /// [type_text](Self::type_text) writes a type in declaration syntax.
    pub fn argument_types(&self, predicate: &str) -> Option<&[Type]> {
        let table = self.whole_predicate(predicate).ok()?.table;

        self.loaded.as_ref()?.compiled.types.columns_of(table)
    }

    /// Returns a type of the engine's program in declaration syntax.
    ///
    /// A type that contains itself, such as the type of a list, is written with an equation:
    /// `T where T = nil() | cons(int, T)`.
    pub fn type_text(&self, datatype: &Type) -> String {
        match &self.loaded {
            Some(loaded) => TypeSyntax::within(datatype, &loaded.compiled.types),
            None => TypeSyntax::of(datatype),
        }
        .to_string()
    }

    /// Returns the number of facts that the program was given: the facts that it states,
    /// the rows that its imports read, and the rows added through [add_rows](Self::add_rows).
    pub fn input_fact_count(&self) -> usize {
        self.fact_counts().input
    }

    /// Returns the number of facts that reasoning derived,
    /// including the rows that the imports with a `where` clause fetched.
    pub fn derived_fact_count(&self) -> usize {
        self.fact_counts().derived
    }

    /// Returns the rows of a predicate, one for each of its facts.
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
            let chunk = self.read_rows(&mut cursor, PredicateCursor::DEFAULT_LIMIT)?;
            rows.extend(chunk.rows());
        }

        Ok(rows)
    }

    /// Returns whether a cursor still reads the rows it was opened on,
    /// which holds while its predicate's rows do not change.
    pub(crate) fn is_cursor_valid(&self, cursor: &PredicateCursor) -> bool {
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

    /// Returns the number of rows of a predicate, counted without reading them.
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
    pub fn export_specs(&self) -> &[ExportSpec] {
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
        let specs = self.export_specs().to_vec();
        self.export_only(directory, &specs)
    }

    /// Checks that facts can be traced, without tracing them.
    ///
    /// Each fact must name a predicate of the program and fit it,
    /// as [trace](Self::trace) requires.
    /// The check needs a program but no fixpoint,
    /// so it finds a fact that cannot be traced before [reason](Self::reason) does its work.
    /// Before the fixpoint, a fact that names a null by a number that no null has yet is not
    /// checked, since reasoning can still create that null.
    /// Nor is a fact of a predicate that gets its number of arguments from an import that is
    /// not read yet.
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

        let settled = self.is_at_fixpoint();
        let resolvable: Vec<Fact> = facts
            .iter()
            .filter(|fact| {
                self.given_predicate(&fact.predicate)
                    .is_none_or(|name| !self.awaits_import(&name))
            })
            .filter(|fact| settled || !self.awaits_null(fact))
            .cloned()
            .collect();
        self.ground_facts(&resolvable).map(drop)
    }

    /// Traces facts: returns for each whether it holds after reasoning,
    /// and if it does, the derivation that explains why.
    ///
    /// The derivations of all the facts form one graph of facts,
    /// in the types of [trace](crate::trace).
    /// The facts are ground atoms over the program's predicates,
    /// and their named arguments are resolved as in the program text.
    /// A predicate of a module is named as the program names it, as in `closure::reach(1, 2)`,
    /// or by its [path](crate::engine#the-written-program) if the module does not offer it.
    /// They are written outside the program, so an error about a fact has no label,
    /// and a note quotes the fact where a label would mark a place in it.
    /// A blank node in a fact names a null by the number that the engine writes for it,
    /// as in `_:0`, or else by the label of a blank node of the program.
    /// The engine must be [at the fixpoint](Self::is_at_fixpoint).
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program.
    /// - Returns [PENDING_UPDATES](crate::codes::PENDING_UPDATES) or
    ///   [UNFINISHED](crate::codes::UNFINISHED) if the engine is not at the fixpoint.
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
    /// - Returns what [trace](Self::trace) returns if the engine has no program or is not at the
    ///   fixpoint.
    /// - Returns an error for a query that does not fit the program.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) while reasoning is
    ///   [suspended](crate::engine#data-from-the-network).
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
    /// - Returns what [trace](Self::trace) returns if the engine has no program or is not at the
    ///   fixpoint.
    /// - Returns an error for a query that does not fit the program.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) while reasoning is
    ///   [suspended](crate::engine#data-from-the-network).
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
    /// A statement index is the position of a statement in the
    /// [written program](crate::engine#the-written-program), counted from 0.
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

    /// Returns a predicate's name as results and traces write it.
    ///
    /// A predicate of a module is written as its [path](crate::engine#the-written-program),
    /// by which a fact given to [trace](Self::trace) names it too.
    /// Any other name is written so that the program reads it back as the same name:
    /// bare if it is read back unchanged,
    /// and in angle brackets otherwise or under a base IRI, as for [term_text](Self::term_text).
    /// So is the path of a predicate whose name in its module is not bare.
    pub fn predicate_text(&self, predicate: &str) -> String {
        let has_path = self
            .loaded
            .as_ref()
            .is_some_and(|loaded| loaded.instances.path(predicate).is_some());
        let bare =
            self.translation.scope.base().is_none() && Identifier::is_bare_predicate(predicate);
        if has_path || bare {
            predicate.to_owned()
        } else {
            IriRef::new(predicate).bracketed().to_string()
        }
    }

    /// Returns the parts of a value written in term syntax, in order,
    /// with each IRI abbreviated by the program's `@prefix` and `@base` declarations:
    /// as a prefixed name, else as a bare name, or else in angle brackets
    /// (see [IriAbbreviations](crate::values::IriAbbreviations)).
    ///
    /// Each part has a kind, which says what it is, and an IRI, a label and a datatype
    /// have the IRI that they name.
    /// The texts of the parts, one after the other, are a term that the program reads back
    /// as the value, unless the value contains a null.
    /// [term_text](Self::term_text) writes a value without prefixes.
    pub fn term_parts(&self, value: ValueRef<'_>) -> Vec<TermPart> {
        value.term_parts(IriForm::Abbreviated(self.translation.scope.abbreviations()))
    }

    /// Returns whether the results are up to date: the last [reason](Self::reason) finished,
    /// and nothing changed since that it would have to compute.
    ///
    /// Tracing requires it.
    pub fn is_at_fixpoint(&self) -> bool {
        self.loaded.is_some() && self.run.dirty.is_empty() && self.run.fixpoint
    }

    /// Returns the number of rule applications so far.
    pub fn rule_application_count(&self) -> u64 {
        self.run.applied
    }

    /// Returns the wall-clock times and work counts of the reasoning so far.
    pub fn statistics(&self) -> EngineStatistics {
        let mut statistics = self.run.timings;
        statistics.stored_orders = self
            .stores
            .predicates
            .values()
            .map(|registered| self.stores.manager.stored_orders(registered.table) as u64)
            .sum();
        statistics
    }

    /// Returns the number of bytes that the stored facts occupy.
    ///
    /// The buffers of a rule application are not counted.
    /// [EngineStatistics::counts] has their peak size.
    pub fn memory_bytes(&self) -> usize {
        self.stores.manager.memory_bytes() + self.stores.dictionary.memory().total()
    }

    /// Returns the [written program](crate::engine#the-written-program),
    /// and the program after every transformation that changed it
    /// (see [program_transformations](Self::program_transformations)), each as text.
    ///
    /// The written program has the transformation name `written`.
    /// Returns none before [set_program](Self::set_program).
    pub fn program_revisions(&self) -> Vec<RevisionText> {
        let Some(LoadedProgram { pipeline, .. }) = &self.loaded else {
            return Vec::new();
        };

        // A transformation that rewrote nothing is left out.
        pipeline
            .distinct_revisions()
            .map(|revision| RevisionText {
                transformation: pipeline.transformation(revision).unwrap_or("written"),
                text: pipeline.program(revision).to_string(),
            })
            .collect()
    }

    /// Returns the texts of the rules that the engine evaluates, by position.
    ///
    /// A rule's position is its index among these rules,
    /// which are the written rules after the transformations rewrote them
    /// (see [program_transformations](Self::program_transformations)).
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
    /// such as the warnings about the program and its imports.
    ///
    /// When [set_program](Self::set_program) replaces a program,
    /// it drops the reports about the replaced program,
    /// except the warnings about the imports whose data it keeps.
    pub fn reports(&self) -> &[Diagnostic] {
        self.reports.all()
    }

    /// Returns the number of evaluation errors of all rule applications, by kind.
    ///
    /// An *evaluation error* is an operation whose result has no value,
    /// such as a division by zero.
    /// The row that needs the value is dropped and counted here,
    /// and [reason](Self::reason) reports the errors of each kind with a
    /// [DROPPED_DERIVATIONS](crate::codes::DROPPED_DERIVATIONS) warning per predicate.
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
