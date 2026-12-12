//! The `Engine` class, which holds a program, reasons, and returns the results.

use std::{
    collections::VecDeque,
    sync::{
        Mutex, MutexGuard, TryLockError,
        mpsc::{self, RecvTimeoutError},
    },
    time::Duration,
};

use pyo3::{
    prelude::*,
    types::{PyList, PyTuple},
};

use nemo::{
    diagnostics::{Severity, render::SourceTexts},
    engine::{PredicateCursor, PredicateSelection},
    trace::TraceResponse,
    values::DataValue,
};

use crate::{
    errors::{Diagnostic, NemoError, raise, resolve, value_error},
    program::Program,
    values::{TermPart, to_python, to_value},
};

/// How often a running call checks for Ctrl-C.
const SIGNAL_POLL: Duration = Duration::from_millis(50);

/// Registers the texts of a program with an engine and parses them there,
/// so that diagnostics point into the texts.
///
/// `texts` holds the name and the text of each, and `places` says where each statement of the
/// program is found: the position of its text, and its position among the text's statements.
/// Returns the program with the diagnostics of parsing,
/// or the error of a text that the engine refuses.
fn attach(
    engine: &mut nemo::engine::Engine,
    texts: Vec<(String, String)>,
    places: &[(usize, usize)],
) -> Result<(nemo::model::Program, Vec<nemo::diagnostics::Diagnostic>), nemo::diagnostics::Diagnostic>
{
    let mut parsed = Vec::with_capacity(texts.len());
    let mut diagnostics = Vec::new();
    let mut incomplete = false;
    for (name, text) in texts {
        let (program, problems) = engine.parse_program_text(name, text)?;
        incomplete |= program.incomplete;
        parsed.push(program.statements);
        diagnostics.extend(problems);
    }
    let statements = places
        .iter()
        .map(|&(text, statement)| parsed[text][statement].clone())
        .collect();
    let program = nemo::model::Program {
        incomplete,
        ..nemo::model::Program::new(statements)
    };

    Ok((program, diagnostics))
}

/// The state behind the engine's lock: the engine,
/// and the sources against which its diagnostics are rendered.
///
/// The two change together, so one lock protects both.
#[derive(Debug, Default)]
pub(crate) struct Inner {
    /// The wrapped engine.
    pub engine: nemo::engine::Engine,
    /// The texts of the engine's sources, for rendering diagnostics.
    pub sources: SourceTexts,
    /// The engine's program, as `set_program` was given it.
    program: Option<Py<Program>>,
}

impl Inner {
    /// Returns the `DiagnosticsError` of one diagnostic, rendered against the engine's sources.
    fn raise(&self, py: Python<'_>, diagnostic: nemo::diagnostics::Diagnostic) -> PyErr {
        raise(py, vec![diagnostic], &self.sources)
    }
}

/// The reasoning engine, which computes the facts that follow from a program.
///
/// `set_program` gives the engine a program.
/// `reason()` reads the program's imports and applies its rules until no new fact follows,
/// which is the *fixpoint*.
/// `rows` and the other result methods return the facts.
///
/// The engine computes only what the program's outputs need.
/// The outputs are the predicates that the program declares `@output` or exports,
/// or all predicates that have rules or facts if it declares none.
/// An output is *kept in full*: the engine has every one of its facts.
/// `rows` and tracing raise `DiagnosticsError` for a predicate that is not kept in full,
/// and `keep_predicates` selects more predicates to keep in full.
///
/// The program, its facts and the settings can change at any time, also after reasoning.
/// After a change, the results are out of date until the next `reason()`,
/// which computes only what the change requires.
/// A method that raises leaves the engine as it was.
/// While reasoning is suspended (see `cancel_suspended`), the methods that make a change
/// raise `DiagnosticsError` with code N6304.
///
/// A program reads the modules that its `@use` directives name when it is set.
/// Until it is set again, the engine's program keeps the modules that it has read.
/// A module file that changes on disk, a text that `register_resource` or `register_module`
/// provides, a resource that `unregister_resource` removes,
/// a root that `register_module_root` declares and `forbid_file_access`
/// take effect when a program is set next.
/// So a module and the program that uses it change together:
/// provide the module, then set the program.
///
/// One method runs at a time, except `cancel`.
/// A method called from another Python thread while one runs raises `NemoError` instead of
/// waiting.
#[pyclass(frozen, module = "nmo")]
#[derive(Debug)]
pub struct Engine {
    /// The engine and its sources, behind the lock that lets one method run at a time.
    inner: Mutex<Inner>,
    /// The engine's cancel token, kept outside the lock,
    /// so that another thread can cancel a running method.
    token: nemo::engine::CancelToken,
}

impl Default for Engine {
    fn default() -> Self {
        let inner = Inner::default();
        let token = inner.engine.cancel_token();
        Self {
            inner: Mutex::new(inner),
            token,
        }
    }
}

impl Engine {
    /// Runs `call`, which changes a setting of the engine, with the GIL released,
    /// and raises its errors.
    ///
    /// The engine's sources are copied before the errors are rendered against them.
    fn change_setting<T: Send>(
        &self,
        py: Python<'_>,
        call: impl FnOnce(&mut nemo::engine::Engine) -> Result<T, Vec<nemo::diagnostics::Diagnostic>>
        + Send,
    ) -> PyResult<T> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        let engine = &mut inner.engine;
        let outcome = py.detach(|| call(engine));
        inner.sources.mirror(inner.engine.sources());
        outcome.map_err(|diagnostics| raise(py, diagnostics, &inner.sources))
    }

    /// Runs `call` with the GIL released, on a thread of its own,
    /// while this thread polls for signals every [SIGNAL_POLL].
    ///
    /// It returns as soon as the call ends.
    /// Ctrl-C cancels the call through the engine's cancel token.
    /// Once the call has stopped, `KeyboardInterrupt` is raised in place of its outcome.
    fn interruptible<T: Send>(
        &self,
        py: Python<'_>,
        call: impl FnOnce() -> T + Send,
    ) -> PyResult<T> {
        let token = self.token.clone();
        let mut interrupt: Option<PyErr> = None;
        let outcome = py.detach(|| {
            std::thread::scope(|scope| {
                // The wait ends when the worker sends on the channel as it ends,
                // or when a worker that panics drops the sender.
                let (sender, receiver) = mpsc::channel();
                let worker = scope.spawn(move || {
                    let outcome = call();
                    sender.send(()).ok();
                    outcome
                });
                while let Err(RecvTimeoutError::Timeout) = receiver.recv_timeout(SIGNAL_POLL) {
                    if interrupt.is_none()
                        && let Err(signal) = Python::attach(|py| py.check_signals())
                    {
                        token.cancel();
                        interrupt = Some(signal);
                    }
                }
                match worker.join() {
                    Ok(outcome) => outcome,
                    Err(panic) => std::panic::resume_unwind(panic),
                }
            })
        });
        match interrupt {
            Some(signal) => Err(signal),
            None => Ok(outcome),
        }
    }

    /// Locks the engine's state.
    ///
    /// Raises `NemoError` if a method is running in another thread,
    /// or if an earlier method panicked.
    fn lock(&self) -> PyResult<MutexGuard<'_, Inner>> {
        match self.inner.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::WouldBlock) => Err(NemoError::new_err(
                "the engine is busy in another thread; wait for that call to finish",
            )),
            Err(TryLockError::Poisoned(_)) => Err(NemoError::new_err(
                "the engine is unusable because an earlier call failed with an internal error",
            )),
        }
    }
}

#[pymethods]
impl Engine {
    /// Creates an empty engine.
    ///
    /// Every `NOW()` in the engine's programs returns the instant at which the engine was created.
    #[new]
    fn new() -> Self {
        Self::default()
    }

    /// Adds facts to a predicate that the program declares with `@input`.
    ///
    /// `rows` is an iterable of rows, each an iterable of Python values,
    /// which are converted to Nemo values.
    /// Each row holds the values of one fact,
    /// and must fit the predicate as a fact written in the program would.
    /// Rows can be added before `set_program`, which then checks them.
    /// The rows stay when the program is replaced, until `discard_added_rows` removes them.
    /// Raises `ValueError` or `TypeError` for a value that does not convert,
    /// and `DiagnosticsError` for a row that does not fit the predicate,
    /// or with code N6202 for a predicate without `@input`.
    fn add_rows(&self, py: Python<'_>, predicate: &str, rows: &Bound<'_, PyAny>) -> PyResult<()> {
        let mut converted: Vec<Vec<DataValue>> = Vec::new();
        for row in rows.try_iter()? {
            let row = row?;
            let mut values = Vec::new();
            for value in row.try_iter()? {
                values.push(to_value(&value?)?);
            }
            converted.push(values);
        }
        let mut inner = self.lock()?;
        inner
            .engine
            .add_rows(predicate, converted)
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Removes the rows that `add_rows` added to a predicate,
    /// and returns whether there were any.
    ///
    /// The facts that the program states or imports for the predicate stay.
    fn discard_added_rows(&self, py: Python<'_>, predicate: &str) -> PyResult<bool> {
        let mut inner = self.lock()?;
        inner
            .engine
            .discard_added_rows(predicate)
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Provides a resource in memory under `name`.
    ///
    /// The resource stands in for the file or the URL of that name:
    /// an `@import` that would read it reads `content`, a `str` or `bytes`.
    /// A name that is no URL is the path of the file, so `./data/p.csv` and `data/p.csv` name
    /// one resource, which an import of `p.csv` reads under the import directory `data`.
    /// A `@use` reads it as the module whose file has that name: `@use lib::tc` reads the
    /// resource `lib/tc.rls`, and an `@import` in that module reads a resource next to it.
    /// Providing a name again replaces its content, and changes nothing if the content is
    /// the same.
    /// The next `reason()` reads the imports of a resource with other content again.
    /// A program reads its modules when it is linked (see `Engine`),
    /// so the engine's program keeps the module text that it has.
    /// Raises `TypeError` if `content` is neither a `str` nor `bytes`.
    fn register_resource(
        &self,
        py: Python<'_>,
        name: &str,
        content: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let bytes: Vec<u8> = match content.extract::<String>() {
            Ok(text) => text.into_bytes(),
            Err(_) => content.extract::<Vec<u8>>()?,
        };
        self.change_setting(py, |engine| engine.register_resource(name, bytes))
    }

    /// Removes the resource that `register_resource` provided under `name`,
    /// and returns whether there was one.
    ///
    /// The name then stands for its file or its URL alone, as a name that was never provided
    /// does, and the next `reason()` reads the imports of the resource again, from there.
    /// A program reads its modules when it is linked (see `Engine`),
    /// so the engine's program keeps the module text that it has.
    fn unregister_resource(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        self.change_setting(py, |engine| engine.unregister_resource(name))
    }

    /// Provides the text of a module under `name`, the name with which a `@use` refers to it,
    /// such as `lib::tc`.
    ///
    /// A `@use` of the module then reads this text and not the module's file.
    /// Providing a name again replaces its text.
    /// A program reads its modules when it is linked (see `Engine`),
    /// so the engine's program keeps the module text that it has.
    /// Raises `DiagnosticsError` if `name` is not a module name.
    fn register_module(&self, py: Python<'_>, name: &str, text: &str) -> PyResult<()> {
        self.change_setting(py, |engine| {
            engine
                .register_module(name, text)
                .map_err(|problem| vec![problem])
        })
    }

    /// Declares a module root, a directory whose modules a `@use` refers to as `name::module`.
    ///
    /// Declaring a name again replaces its directory.
    /// A program reads its modules when it is linked (see `Engine`),
    /// so the engine's program keeps the modules that it has.
    /// Raises `DiagnosticsError` if `name` is not a single plain name, or is `super`.
    fn register_module_root(&self, py: Python<'_>, name: &str, directory: &str) -> PyResult<()> {
        self.change_setting(py, |engine| {
            engine
                .register_module_root(name, directory)
                .map_err(|problem| vec![problem])
        })
    }

    /// Sets the value of a parameter that the program declares with `@parameter`.
    ///
    /// The value replaces the one that the declaration states, in the engine's program and in
    /// every program that the engine is given later.
    /// `unset_parameter` removes it.
    /// `name` is the parameter's name, with or without its `$`,
    /// and `value` is a Python value, which is converted to a Nemo value.
    /// Raises `ValueError` or `TypeError` for a value that does not convert,
    /// and `ValueError` for a null.
    /// Raises `DiagnosticsError` if the engine's program has a problem with the value,
    /// with code N6006 if it does not declare the parameter.
    /// An engine without a program takes a value for any name,
    /// and a program that does not declare the parameter is then set with the warning N6007,
    /// which `reports` returns.
    fn set_parameter(&self, py: Python<'_>, name: &str, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let value = to_value(value)?;
        let term = nemo::model::Term::value(&value)
            .ok_or_else(|| value_error("a null cannot be the value of a parameter"))?;
        self.change_setting(py, |engine| engine.set_parameter(name, term))
    }

    /// Removes the value that `set_parameter` set for a parameter,
    /// and returns whether one was set.
    ///
    /// The parameter then has the value that its declaration states.
    /// Raises `DiagnosticsError` if the engine's program has a problem without the value,
    /// such as a declaration that states none.
    fn unset_parameter(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        self.change_setting(py, |engine| engine.unset_parameter(name))
    }

    /// Sets the directory against which the relative resources of imports are resolved.
    ///
    /// Without it, they are resolved against the directory of the program file that contains
    /// the import, or the working directory for a program parsed from text.
    /// The next `reason()` reads the imports with a relative resource again,
    /// in the new directory.
    fn set_import_directory(&self, py: Python<'_>, directory: &str) -> PyResult<()> {
        self.change_setting(py, |engine| engine.set_import_directory(directory))
    }

    /// Makes the engine read no files, and not standard input.
    ///
    /// An `@import` then reads only a resource that is remote or that `register_resource`
    /// provided, and `reason` raises `DiagnosticsError` with code N5513 for any other,
    /// which names the resource.
    /// A `@use` finds a module only among what `register_resource` and `register_module` provided.
    /// The engine's program keeps the modules that it has read,
    /// and the rows that its imports have read from files.
    /// This cannot be taken back.
    fn forbid_file_access(&self, py: Python<'_>) -> PyResult<()> {
        self.change_setting(py, |engine| {
            engine.forbid_file_access().map_err(|problem| vec![problem])
        })
    }

    /// Makes imports keep every column, also the columns that no rule reads.
    ///
    /// By default, an import leaves out the columns and the rows that no rule can use,
    /// which does not change what the rules derive.
    /// With every column kept, a trace shows an imported fact with all its arguments.
    /// The rows that no rule can use are still left out.
    /// `keep_predicates` keeps an import in full.
    fn keep_import_columns(&self, py: Python<'_>) -> PyResult<()> {
        self.change_setting(py, nemo::engine::Engine::keep_import_columns)
    }

    /// Selects predicates to keep in full, as the program's outputs are (see `Engine`).
    ///
    /// A selected predicate can be read and traced even if no output needs it.
    /// `predicates` is an iterable of predicate names, or a role: `"intensional"` selects every
    /// predicate that rules or facts define, `"extensional"` every one that gets its facts
    /// from imports or `add_rows`, and `"all"` both.
    /// A predicate with the role `"both"` is selected by either.
    /// The selection adds to earlier ones, and holds for every program that the engine is given.
    /// Raises `ValueError` for a string that is not a role.
    fn keep_predicates(&self, py: Python<'_>, predicates: &Bound<'_, PyAny>) -> PyResult<()> {
        let selection = match predicates.extract::<String>() {
            Ok(role) => match role.as_str() {
                "intensional" => PredicateSelection::Intensional,
                "extensional" => PredicateSelection::Extensional,
                "all" => PredicateSelection::All,
                _ => {
                    return Err(value_error(format!(
                        "`{role}` is not a role (`intensional`, `extensional` or `all`); to \
                         name a predicate, pass a list, as [\"{role}\"]"
                    )));
                }
            },
            Err(_) => PredicateSelection::Named(
                predicates
                    .try_iter()?
                    .map(|name| name?.extract())
                    .collect::<PyResult<_>>()?,
            ),
        };
        self.change_setting(py, |engine| engine.keep_predicates(selection))
    }

    /// Sets the engine's program, or replaces the one that it has.
    ///
    /// The next `reason()` computes the program's facts.
    /// If the program replaces another, the engine keeps what both programs share:
    /// an import that both have is not read again,
    /// and the next `reason()` computes only what the change requires.
    /// So statements are added to the engine's program, or removed from it,
    /// by setting a program made from the statements of `program()`.
    /// Raises `DiagnosticsError` if a text of the program does not parse,
    /// if the program or a module that it uses has a problem,
    /// or if a row added through `add_rows` does not fit the program.
    /// The GIL is released while it runs.
    fn set_program(&self, py: Python<'_>, program: Py<Program>) -> PyResult<()> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        let (texts, places) = (program.get().texts(), program.get().places());
        let engine = &mut inner.engine;
        let outcome = py.detach(|| {
            let (model, parsing) =
                attach(engine, texts, &places).map_err(|problem| vec![problem])?;
            if parsing
                .iter()
                .any(|problem| problem.severity() == Severity::Error)
            {
                return Err(parsing);
            }

            engine.set_program(model)
        });
        // Linking reads the program's modules, so their sources are copied before the
        // outcome is rendered against them.
        inner.sources.mirror(inner.engine.sources());
        match outcome {
            Ok(()) => {
                inner.program = Some(program);
                Ok(())
            }
            Err(diagnostics) => Err(raise(py, diagnostics, &inner.sources)),
        }
    }

    /// Returns the engine's program as `set_program` was given it,
    /// or `None` for an engine without a program.
    fn program(&self, py: Python<'_>) -> PyResult<Option<Py<Program>>> {
        let inner = self.lock()?;
        Ok(inner.program.as_ref().map(|program| program.clone_ref(py)))
    }

    /// Discards every derived fact, so that the next `reason()` derives them all again.
    ///
    /// No import is read again, but an import with a `where` clause fetches its data again.
    /// Raises `DiagnosticsError` if the engine has no program.
    fn discard_derived_facts(&self, py: Python<'_>) -> PyResult<()> {
        let mut inner = self.lock()?;
        inner
            .engine
            .discard_derived_facts()
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Checks a program without setting it, and returns its diagnostics.
    ///
    /// The check finds every problem that `set_program` would raise,
    /// and returns them with the warnings.
    /// It reads no import and leaves the engine as it was.
    /// It uses the engine's settings and the rows added through `add_rows`,
    /// as `set_program` does.
    /// Every `@module` block of the program is checked, also one that no `@use` names.
    ///
    /// For a program that is not `ok`, a statement that did not parse may be what the
    /// program lacks.
    /// The check then does not report that something is missing that a statement could give,
    /// such as the declaration of a prefix or of a parameter,
    /// or the facts without which a rule can never fire.
    /// Nor does it report a problem with a `@use` of one of the program's `@module` blocks,
    /// or with a name that is read through such a `@use`,
    /// since the block may lack a statement too.
    fn check_program(&self, program: &Program) -> PyResult<Vec<Diagnostic>> {
        let mut inner = self.lock()?;
        let Inner {
            engine, sources, ..
        } = &mut *inner;
        let attached = attach(engine, program.texts(), &program.places());
        // The diagnostics of parsing are rendered before the check,
        // after which the engine no longer has a text of which no statement parsed.
        sources.mirror(engine.sources());
        let (model, parsing) = match attached {
            Ok(parsed) => parsed,
            Err(refused) => return Ok(vec![resolve(&refused, sources)]),
        };
        let mut diagnostics: Vec<Diagnostic> = parsing
            .iter()
            .map(|diagnostic| resolve(diagnostic, sources))
            .collect();

        let checked = engine.check_program(model).into_diagnostics();
        sources.mirror(engine.sources());
        diagnostics.extend(
            checked
                .iter()
                .map(|diagnostic| resolve(diagnostic, sources)),
        );
        Ok(diagnostics)
    }

    /// Reads the program's imports and applies its rules until no new fact follows.
    ///
    /// A later call computes only what changed since.
    /// Each import is read once, so a later call does not notice a file that changed in between.
    /// Remote imports are fetched.
    /// A request is retried up to five times if the server asks to wait (status 429 or 503)
    /// or is overloaded (status 502 or 504).
    /// The GIL is released while it runs.
    /// Ctrl-C stops it and raises `KeyboardInterrupt`.
    /// A call that is stopped or raises keeps the work that it finished,
    /// and the next `reason()` continues from there.
    /// Raises `DiagnosticsError` if the engine has no program, if an import cannot be read,
    /// or if a rule application fails.
    fn reason(&self, py: Python<'_>) -> PyResult<()> {
        let mut inner = self.lock()?;
        let engine = &mut inner.engine;
        let outcome = self.interruptible(py, || engine.reason())?;
        outcome.map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Stops a `reason()` that runs in another thread.
    ///
    /// The `reason()` finishes the import or the rule application that it is at,
    /// or stops waiting for the network, and raises `DiagnosticsError`.
    /// In the thread that runs `reason()`, Ctrl-C stops it instead.
    /// A call while no `reason()` runs has no effect.
    fn cancel(&self) {
        self.token.cancel();
    }

    /// Ends the suspension, if reasoning is suspended, and returns whether it was.
    ///
    /// Reasoning is *suspended* if it is stopped while it waits for data from the network.
    /// The next `reason()` continues it.
    /// Until then, the methods that change the program, its facts or a setting raise
    /// `DiagnosticsError` with code N6304.
    /// After this call they work again,
    /// and the next `reason()` continues from the facts that the engine has.
    fn cancel_suspended(&self) -> PyResult<bool> {
        Ok(self.lock()?.engine.cancel_suspended())
    }

    /// Traces facts, and returns the trace response as a dict.
    ///
    /// `facts` is one fact as a string, such as `"reach(a, b)"`, or a list of such strings,
    /// and the terminating `.` may be left out.
    /// A predicate of a module is named as the program names it, as in
    /// `"closure::reach(1, 2)"`.
    /// The response lists, for each fact, its node if the fact holds,
    /// and the nodes of the derivations.
    /// A node's `rule` is the dict of its rule, and its `premises` are the nodes of its
    /// premises, so a derivation can be walked like a tree,
    /// and a fact that several derivations use is one dict.
    /// Raises `DiagnosticsError` for a text that is not a fact, or if the facts cannot be
    /// traced, for example after a change that `reason()` has not computed yet.
    fn trace(&self, py: Python<'_>, facts: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let mut inner = self.lock()?;
        let facts = trace_facts(py, facts, &inner)?;
        let response = inner
            .engine
            .trace(&facts)
            .map_err(|diagnostic| inner.raise(py, diagnostic))?;
        let value = into_python(py, &response)?;
        linked(py, &response, value.bind(py))?;
        Ok(value)
    }

    /// Traces facts as `trace` does, and returns the response as ASCII proof trees.
    fn trace_ascii(&self, py: Python<'_>, facts: &Bound<'_, PyAny>) -> PyResult<String> {
        let mut inner = self.lock()?;
        let facts = trace_facts(py, facts, &inner)?;
        let response = inner
            .engine
            .trace(&facts)
            .map_err(|diagnostic| inner.raise(py, diagnostic))?;
        Ok(response.ascii())
    }

    /// Answers a `treeForTable` query, as the explanation view of the Nemo web application
    /// sends it, given as a dict.
    ///
    /// The response, also a dict, contains the facts that the query selects,
    /// with their derivations expanded.
    /// The query and the response use the web application's camelCase keys.
    /// Raises `NemoError` for a query that does not have the shape the web application sends,
    /// and `DiagnosticsError` if the engine cannot answer it.
    fn tree_for_table(&self, py: Python<'_>, query: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let query = from_python(py, query)?;
        let mut inner = self.lock()?;
        let response = inner
            .engine
            .tree_for_table(query)
            .map_err(|diagnostic| inner.raise(py, diagnostic))?;
        into_python(py, &response)
    }

    /// Answers a `tableEntriesForTreeNodes` query, as the explanation view of the Nemo web
    /// application sends it, given as a dict.
    ///
    /// The response is a list of dicts, one for each node of the tree that the query
    /// describes, with the node's facts, parents before children.
    /// The query and the response use the web application's camelCase keys.
    /// Raises as `tree_for_table` does.
    fn table_entries_for_tree_nodes(
        &self,
        py: Python<'_>,
        query: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        let query = from_python(py, query)?;
        let mut inner = self.lock()?;
        let response = inner
            .engine
            .table_entries_for_tree_nodes(query)
            .map_err(|diagnostic| inner.raise(py, diagnostic))?;
        into_python(py, &response)
    }

    /// Returns the rule with the number `id`, by which traces and queries refer to it,
    /// or `None` if no rule has that number.
    ///
    /// The number is the position of the rule's statement in the program, counted from 0.
    /// A rule is a rule statement or an import with a `where` clause.
    /// The rule is a dict with `rule`, its number, `text`, its text,
    /// `name`, its `#[name]`, if it has one, `source`, where it is written, if that is known,
    /// and `instances`, the `@use` directives through which its module is used, outermost
    /// first, for a rule of a module.
    /// In the text, a predicate of a module is written as in a trace's facts,
    /// as in `closure::reach`.
    /// A `source` is a dict with `file`, `start`, `end`, `line` and `column`,
    /// and an instance a dict with `text` and `source`.
    fn written_rule(&self, py: Python<'_>, id: usize) -> PyResult<Py<PyAny>> {
        let inner = self.lock()?;
        match inner.engine.written_rule(id) {
            Some(rule) => into_python(py, &rule),
            None => Ok(py.None()),
        }
    }

    /// Returns the rows of a predicate, as a list of tuples of converted values.
    ///
    /// For large results, iterate over `cursor` instead.
    /// A predicate whose number of arguments is not known, such as an `@output` that no other
    /// statement names, has no rows.
    /// Raises `DiagnosticsError` for a predicate that the program does not have,
    /// or that is not kept in full (see `Engine`),
    /// and `ValueError` for a map whose keys convert to the same dict key.
    fn rows(&self, py: Python<'_>, predicate: &str) -> PyResult<Vec<Py<PyAny>>> {
        let mut inner = self.lock()?;
        let rows = inner
            .engine
            .rows(predicate)
            .map_err(|diagnostic| inner.raise(py, diagnostic))?;
        rows.into_iter()
            .map(|row| {
                let values: Vec<Py<PyAny>> = row
                    .iter()
                    .map(|value| to_python(py, value.as_ref()))
                    .collect::<PyResult<_>>()?;
                Ok(PyTuple::new(py, values)?.unbind().into_any())
            })
            .collect()
    }

    /// Returns an iterator over a predicate's rows, which holds only a bounded number of rows
    /// at a time, however large the predicate is.
    ///
    /// Raises `DiagnosticsError` as `rows` does.
    fn cursor(slf: Py<Self>, py: Python<'_>, predicate: &str) -> PyResult<Cursor> {
        let cursor = {
            let engine = slf.get();
            let inner = engine.lock()?;
            inner
                .engine
                .cursor(predicate)
                .map_err(|diagnostic| inner.raise(py, diagnostic))?
        };
        Ok(Cursor {
            engine: slf,
            cursor: Mutex::new((cursor, VecDeque::new())),
        })
    }

    /// Returns the parts of a value written in Nemo syntax, in order,
    /// with each IRI abbreviated by the program's `@prefix` and `@base` declarations.
    ///
    /// The texts of the parts, one after the other, are a term that the program reads back as
    /// the value, unless the value contains a null.
    /// `value` is converted as a value of `add_rows` is.
    /// Raises `TypeError` or `ValueError` for a value that does not convert.
    fn term_parts(&self, value: &Bound<'_, PyAny>) -> PyResult<Vec<TermPart>> {
        let value = to_value(value)?;
        let inner = self.lock()?;

        Ok(inner
            .engine
            .term_parts(value.as_ref())
            .into_iter()
            .map(TermPart::from)
            .collect())
    }

    /// Returns the number of rows of a predicate.
    ///
    /// Raises `DiagnosticsError` as `rows` does.
    fn row_count(&self, py: Python<'_>, predicate: &str) -> PyResult<usize> {
        let inner = self.lock()?;
        inner
            .engine
            .row_count(predicate)
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Returns the program's predicates, sorted by name,
    /// each as a tuple of its name, its number of arguments and its role.
    ///
    /// The name has the program's `@base` and `@prefix` declarations applied,
    /// and the methods that take a predicate expect it in this form.
    /// The role is `"intensional"` for a predicate that only rules and facts define,
    /// `"both"` for one that rules or facts define and that can also get facts from imports
    /// or an `@input`, and `"extensional"` for any other.
    /// A predicate is listed once its number of arguments is known.
    /// An output that no other statement names has none,
    /// and an imported predicate whose number of arguments only its data shows has one once
    /// `reason()` has read a row of it.
    fn predicates(&self) -> PyResult<Vec<(String, usize, &'static str)>> {
        Ok(self
            .lock()?
            .engine
            .predicates()
            .into_iter()
            .map(|info| (info.name, info.arity, info.role.name()))
            .collect())
    }

    /// Returns the inferred types of a predicate's arguments, each written as in a type
    /// declaration, such as `int`.
    ///
    /// A type that contains itself is written with an equation,
    /// such as `T where T = nil() | cons(int, T)`.
    ///
    /// Returns `None` for a predicate that the program never used,
    /// for one whose number of arguments is not known,
    /// and for one that is not kept in full (see `keep_predicates`).
    fn argument_types(&self, predicate: &str) -> PyResult<Option<Vec<String>>> {
        let inner = self.lock()?;
        let engine = &inner.engine;
        Ok(engine.argument_types(predicate).map(|types| {
            types
                .iter()
                .map(|datatype| engine.type_text(datatype))
                .collect()
        }))
    }

    /// Writes the program's exports into `directory`.
    ///
    /// Raises `DiagnosticsError` if the engine has no program, or if a file cannot be written.
    fn export(&self, py: Python<'_>, directory: &str) -> PyResult<()> {
        let mut inner = self.lock()?;
        inner
            .engine
            .export(directory)
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Returns a predicate's rows as an Arrow stream.
    ///
    /// The stream implements the Arrow C stream interface (`__arrow_c_stream__`),
    /// so libraries that accept it read it directly,
    /// as in `polars.DataFrame(stream)` or `pyarrow.table(stream)`.
    /// It needs no pyarrow.
    /// The arrays hold the exact values.
    /// A column whose values are all of one kind has that kind's Arrow type,
    /// and a kind that Arrow lacks, such as an IRI, is marked by an Arrow extension name,
    /// such as `nemo.iri`.
    /// A column with values of several kinds is a struct with one field per kind,
    /// of which one is set in each row.
    /// Raises `DiagnosticsError` as `rows` does.
    #[cfg(feature = "arrow")]
    fn arrow_stream(&self, py: Python<'_>, predicate: &str) -> PyResult<crate::arrow::ArrowStream> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        crate::arrow::stream(py, &mut inner.engine, &inner.sources, predicate)
    }

    /// Returns a predicate's rows as a `pyarrow.Table`, which needs pyarrow.
    #[cfg(feature = "arrow")]
    fn to_arrow(&self, py: Python<'_>, predicate: &str) -> PyResult<Py<PyAny>> {
        let stream = self.arrow_stream(py, predicate)?;
        let table = py.import("pyarrow")?.getattr("table")?;
        Ok(table.call1((stream,))?.unbind())
    }

    /// Returns a predicate's rows as a `pandas.DataFrame`, which needs pyarrow and pandas.
    ///
    /// The columns are named `column0`, `column1` and so on.
    /// A column whose values are all booleans, all integers of 64 bits, all floats or all
    /// doubles has the pandas type `bool`, `int64`, `float32` or `float64`.
    /// A column whose values are all strings or all IRIs has the type that pandas gives strings,
    /// and holds each IRI as its text.
    /// A column whose values are all dateTimes of whole microseconds in the years 1 to 9999,
    /// either all without an offset or all with the same offset,
    /// has the type `datetime64[us]`, with the offset as its time zone.
    /// Every other column, such as one of dates or one with values of several kinds,
    /// is an `object` column of the values that `rows` returns.
    /// For columns that keep the Arrow types of `to_arrow`, use
    /// `engine.to_arrow(predicate).to_pandas(types_mapper=pandas.ArrowDtype)`.
    /// Raises `DiagnosticsError` and `ValueError` as `rows` does.
    #[cfg(feature = "arrow")]
    fn to_pandas(&self, py: Python<'_>, predicate: &str) -> PyResult<Py<PyAny>> {
        // The engine is unlocked before pandas builds the frame,
        // so that other threads can use it meanwhile.
        let rows = {
            let mut inner = self.lock()?;
            let inner = &mut *inner;
            crate::arrow::PredicateRows::read(py, &mut inner.engine, &inner.sources, predicate)?
        };
        Ok(rows.data_frame(py)?.unbind())
    }

    /// Returns the diagnostics that the methods reported so far,
    /// such as the warnings about the program and its imports.
    fn reports(&self) -> PyResult<Vec<Diagnostic>> {
        let inner = self.lock()?;
        Ok(inner
            .engine
            .reports()
            .iter()
            .map(|diagnostic| resolve(diagnostic, &inner.sources))
            .collect())
    }

    /// Returns the number of evaluation errors of all rule applications, by kind,
    /// such as `{"division by zero": 1}`. Kinds without errors are left out.
    ///
    /// An *evaluation error* is an operation whose result has no value,
    /// such as a division by zero. The fact that needs the value is not inferred.
    fn evaluation_error_counts(&self) -> PyResult<std::collections::HashMap<String, u64>> {
        Ok(self
            .lock()?
            .engine
            .evaluation_error_counts()
            .iter()
            .map(|(kind, count)| (kind.to_string(), count))
            .collect())
    }

    /// Returns the number of facts that the program was given: the facts that it states,
    /// the rows that its imports read, and the rows added through `add_rows`.
    #[getter]
    fn input_fact_count(&self) -> PyResult<usize> {
        Ok(self.lock()?.engine.input_fact_count())
    }

    /// Returns the number of facts that reasoning added: the derived facts,
    /// and the facts that imports fetched during reasoning.
    #[getter]
    fn derived_fact_count(&self) -> PyResult<usize> {
        Ok(self.lock()?.engine.derived_fact_count())
    }

    /// Returns the number of rule applications performed so far.
    #[getter]
    fn rule_application_count(&self) -> PyResult<u64> {
        Ok(self.lock()?.engine.rule_application_count())
    }

    /// Returns the number of bytes of memory that the engine's facts currently use.
    #[getter]
    fn memory_bytes(&self) -> PyResult<usize> {
        Ok(self.lock()?.engine.memory_bytes())
    }

    /// Returns the wall-clock time that reasoning spent in each of its phases, in nanoseconds.
    ///
    /// The keys are `read`, the time of reading the imports, `apply`, the time of applying the
    /// rules, `store`, the time of adding the derived facts to their predicates, and
    /// `consolidate`, the time of merging a predicate's facts between rounds of rule
    /// applications.
    fn statistics(&self) -> PyResult<std::collections::HashMap<&'static str, u64>> {
        let statistics = self.lock()?.engine.statistics();
        Ok(std::collections::HashMap::from([
            ("read", statistics.read),
            ("apply", statistics.apply),
            ("store", statistics.store),
            ("consolidate", statistics.consolidate),
        ]))
    }

    /// Returns the engine as `Engine(N predicates, M facts)`,
    /// or as `Engine(busy)` while a method runs.
    fn __repr__(&self) -> String {
        match self.inner.try_lock() {
            Ok(inner) => format!(
                "Engine({} predicates, {} facts)",
                inner.engine.predicates().len(),
                inner.engine.input_fact_count() + inner.engine.derived_fact_count()
            ),
            Err(_) => String::from("Engine(busy)"),
        }
    }
}

/// An iterator over a predicate's rows, which holds only a bounded number of rows at a time.
#[pyclass(frozen, module = "nmo")]
#[derive(Debug)]
pub struct Cursor {
    /// The engine whose rows the cursor reads.
    engine: Py<Engine>,
    /// The engine's cursor, and the rows read but not yet returned.
    cursor: Mutex<(PredicateCursor, VecDeque<Vec<DataValue>>)>,
}

#[pymethods]
impl Cursor {
    /// Returns the number of rows not yet returned.
    ///
    /// Raises `NemoError` while another thread uses the cursor.
    #[getter]
    fn remaining(&self) -> PyResult<usize> {
        let state = self
            .cursor
            .try_lock()
            .map_err(|_| NemoError::new_err("the cursor is busy in another thread"))?;
        Ok(state.0.remaining() + state.1.len())
    }

    /// Moves the cursor past the next `rows` rows without reading them,
    /// or past all that are left if they are fewer.
    ///
    /// Raises `NemoError` while another thread uses the cursor.
    fn skip(&self, rows: usize) -> PyResult<()> {
        let mut state = self
            .cursor
            .try_lock()
            .map_err(|_| NemoError::new_err("the cursor is busy in another thread"))?;
        let (cursor, buffered) = &mut *state;

        // The rows read but not yet returned come first.
        let buffered_rows = rows.min(buffered.len());
        buffered.drain(..buffered_rows);
        cursor.skip(rows - buffered_rows);
        Ok(())
    }

    /// Returns the cursor itself.
    fn __iter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    /// Returns the next row as a tuple of converted values.
    ///
    /// Raises `NemoError` while another thread uses the cursor or the engine,
    /// and `DiagnosticsError` if the rows cannot be read.
    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        let mut state = self
            .cursor
            .try_lock()
            .map_err(|_| NemoError::new_err("the cursor is busy in another thread"))?;
        let (cursor, buffered) = &mut *state;
        if buffered.is_empty() && !cursor.is_done() {
            let mut inner = self.engine.get().lock()?;
            let chunk = inner
                .engine
                .read_rows(cursor, PredicateCursor::DEFAULT_LIMIT)
                .map_err(|diagnostic| inner.raise(py, diagnostic))?;
            buffered.extend(chunk.rows());
        }
        let Some(row) = buffered.pop_front() else {
            return Ok(None);
        };
        let values: Vec<Py<PyAny>> = row
            .iter()
            .map(|value| to_python(py, value.as_ref()))
            .collect::<PyResult<_>>()?;
        Ok(Some(PyTuple::new(py, values)?.unbind().into_any()))
    }
}

/// Returns the facts of a `trace` call, given as one fact string or as a sequence of them.
///
/// Each is parsed with its terminating `.` optional,
/// and a text that is not a fact raises `DiagnosticsError`.
fn trace_facts(
    py: Python<'_>,
    facts: &Bound<'_, PyAny>,
    inner: &Inner,
) -> PyResult<Vec<nemo::model::Fact>> {
    let texts: Vec<String> = match facts.extract::<String>() {
        Ok(text) => vec![text],
        Err(_) => facts.extract()?,
    };
    texts
        .iter()
        .map(|text| {
            nemo::model::Fact::parse_loose(text).map_err(|diagnostic| inner.raise(py, diagnostic))
        })
        .collect()
}

/// Returns a protocol value made from Python objects, converted through their JSON form.
///
/// Raises `NemoError` if the JSON does not have the value's shape.
fn from_python<T: serde::de::DeserializeOwned>(
    py: Python<'_>,
    value: &Bound<'_, PyAny>,
) -> PyResult<T> {
    let json = py
        .import("json")?
        .getattr("dumps")?
        .call1((value,))?
        .extract::<String>()?;
    serde_json::from_str(&json)
        .map_err(|error| NemoError::new_err(format!("invalid query: {error}")))
}

/// Replaces the ids in the Python value of a trace response with the dicts they refer to.
///
/// A node's `rule` becomes the rule's dict, and its `premises` become the premises' nodes.
/// A traced fact's `node` becomes the node's dict.
fn linked(py: Python<'_>, response: &TraceResponse, value: &Bound<'_, PyAny>) -> PyResult<()> {
    let nodes = value.get_item("nodes")?.cast_into::<PyList>()?;
    let rules = value.get_item("rules")?.cast_into::<PyList>()?;
    for (node, linked) in response.nodes.iter().zip(nodes.iter()) {
        let Some(derivation) = &node.derivation else {
            continue;
        };
        linked.set_item("rule", rules.get_item(derivation.rule)?)?;
        let premises = derivation
            .premises
            .iter()
            .map(|&premise| nodes.get_item(premise))
            .collect::<PyResult<Vec<_>>>()?;
        linked.set_item("premises", PyList::new(py, premises)?)?;
    }
    for (traced, linked) in response
        .facts
        .iter()
        .zip(value.get_item("facts")?.try_iter()?)
    {
        if let Some(node) = traced.node {
            linked?.set_item("node", nodes.get_item(node)?)?;
        }
    }
    Ok(())
}

/// Returns a value of the trace format as Python objects, through its JSON form,
/// with the web application's camelCase keys unchanged.
fn into_python<T: serde::Serialize>(py: Python<'_>, value: &T) -> PyResult<Py<PyAny>> {
    let json =
        serde_json::to_string(value).map_err(|error| NemoError::new_err(error.to_string()))?;
    Ok(py
        .import("json")?
        .getattr("loads")?
        .call1((json,))?
        .unbind())
}
