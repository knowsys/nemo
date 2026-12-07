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
    diagnostics::render::SourceTexts,
    engine::{PredicateCursor, PredicateSelection},
    trace::TraceResponse,
    values::{DataValue, TypeSyntax},
};

use crate::{
    errors::{Diagnostic, NemoError, raise, resolve, value_error},
    program::Program,
    values::{to_python, to_value},
};

/// How often a running call checks for Ctrl-C.
const SIGNAL_POLL: Duration = Duration::from_millis(50);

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
}

impl Inner {
    /// Returns the `DiagnosticsError` of one diagnostic, rendered against the engine's sources.
    fn raise(&self, py: Python<'_>, diagnostic: nemo::diagnostics::Diagnostic) -> PyErr {
        raise(py, vec![diagnostic], &self.sources)
    }
}

/// The reasoning engine for one program, which holds the program, reasons, and returns the
/// results.
///
/// `reason()` reads the program's imports and applies the rules until they derive no new facts,
/// the *fixpoint*.
/// One method runs at a time, except `cancel`.
/// A method called from another Python thread while one runs raises `NemoError` instead of
/// waiting.
///
/// The settings that a program depends on can be changed before `set_program` or after it:
/// `set_parameter`, `unset_parameter`, `set_module`, `set_module_root`,
/// `keep_import_columns` and `keep_predicates`.
/// A change after it takes effect for the engine's program at once,
/// which keeps what the change does not affect, as `set_program` keeps it.
/// If the program no longer passes with the new setting,
/// the method raises `DiagnosticsError`, and the setting stays as it was.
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
    /// Passes `program` to `call`, a program method of the engine,
    /// and raises the diagnostics of a failure.
    ///
    /// [Engine::with_program_text](nemo::engine::Engine::with_program_text) parses the program's
    /// text again, under the engine's own source id.
    /// The call runs with the GIL released.
    fn with_program_text(
        &self,
        py: Python<'_>,
        program: &Program,
        call: impl FnOnce(
            &mut nemo::engine::Engine,
            nemo::model::Program,
        ) -> Result<(), nemo::diagnostics::Diagnostic>
        + Send,
    ) -> PyResult<()> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        let name = program.name.as_str();
        let text = program.text.clone();
        let engine = &mut inner.engine;
        let outcome =
            py.detach(|| engine.with_program_text(name, text, |engine, model| call(engine, model)));
        // Linking reads the program's modules, so their sources are copied before the
        // outcome is rendered against them.
        inner.sources.mirror(inner.engine.sources());
        outcome.map_err(|diagnostics| raise(py, diagnostics, &inner.sources))
    }

    /// Runs `call`, which changes a setting of the engine, with the GIL released,
    /// and raises its error.
    ///
    /// A change of a setting links the engine's program again,
    /// so the sources of the modules that it reads are copied before the error is rendered
    /// against them.
    fn change_setting<T: Send>(
        &self,
        py: Python<'_>,
        call: impl FnOnce(&mut nemo::engine::Engine) -> Result<T, nemo::diagnostics::Diagnostic> + Send,
    ) -> PyResult<T> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        let engine = &mut inner.engine;
        let outcome = py.detach(|| call(engine));
        inner.sources.mirror(inner.engine.sources());
        outcome.map_err(|diagnostic| raise(py, vec![diagnostic], &inner.sources))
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

    /// Adds rows from memory to a predicate that the program declares with `@input`.
    ///
    /// `rows` is an iterable of rows, each an iterable of Python values,
    /// which are converted to Nemo values.
    /// Rows given before `set_program` become input facts with the program's facts,
    /// and `set_program` checks them as it checks those.
    /// Rows given after it are new facts, and the next `reason()` continues to the new fixpoint.
    /// Raises `ValueError` or `TypeError` for a value that does not convert,
    /// and `DiagnosticsError` for a row that the predicate does not accept,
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

    /// Drops the rows given through `add_rows` to a predicate,
    /// and returns whether there were any.
    ///
    /// Before `set_program`, these are the rows that wait for it:
    /// a failed `set_program` keeps them, and this drops the ones that need correcting.
    /// With a program, they are dropped from the predicate's facts,
    /// and the program's own facts and imports keep their rows.
    /// The next `reason()` drops the facts derived from the dropped rows,
    /// and derives again what still follows.
    /// Raises `DiagnosticsError` with code N6304 while reasoning is suspended.
    fn discard_added_rows(&self, py: Python<'_>, predicate: &str) -> PyResult<bool> {
        let mut inner = self.lock()?;
        inner
            .engine
            .discard_added_rows(predicate)
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Provides a resource in memory under `name`.
    ///
    /// An `@import` of a resource with that name reads `content`, a `str` or `bytes`,
    /// instead of the file system.
    /// The imports of the resource that `reason()` read are read again by the next `reason()`,
    /// unless `content` is what the resource holds already.
    /// Raises `TypeError` if `content` is neither,
    /// and `DiagnosticsError` with code N6304 while reasoning is suspended.
    fn set_resource(&self, py: Python<'_>, name: &str, content: &Bound<'_, PyAny>) -> PyResult<()> {
        let bytes: Vec<u8> = match content.extract::<String>() {
            Ok(text) => text.into_bytes(),
            Err(_) => content.extract::<Vec<u8>>()?,
        };
        self.change_setting(py, |engine| engine.set_resource(name, bytes))
    }

    /// Provides the text of a module under `name`, the name with which a `@use` refers to it,
    /// such as `lib::tc`.
    ///
    /// A `@use` of the module then reads this text instead of its file.
    /// If the engine has a program, the text takes effect for it at once (see `Engine`).
    /// Raises `DiagnosticsError` if `name` is not a module name,
    /// or if the engine's program has a problem with the text.
    fn set_module(&self, py: Python<'_>, name: &str, text: &str) -> PyResult<()> {
        self.change_setting(py, |engine| engine.set_module(name, text))
    }

    /// Declares a module root, a directory whose modules a `@use` refers to as `name::module`.
    ///
    /// If the engine has a program, the root takes effect for it at once (see `Engine`).
    /// Raises `DiagnosticsError` if `name` is not a single plain name, or is `super`,
    /// or if the engine's program has a problem with the root.
    fn set_module_root(&self, py: Python<'_>, name: &str, directory: &str) -> PyResult<()> {
        self.change_setting(py, |engine| engine.set_module_root(name, directory))
    }

    /// Sets the value of a parameter, which a program declares with `@parameter`.
    ///
    /// The parameter has this value in the engine's program (see `Engine`),
    /// and in every program given to `set_program`, `extend_program` and `check_program`,
    /// whatever value its declaration states.
    /// `name` is the name of the parameter, with or without its `$`,
    /// and `value` is a Python value, which is converted to a Nemo value.
    /// While a value is set for a parameter that a program does not declare,
    /// setting the program raises `DiagnosticsError` with code N6006,
    /// until `unset_parameter` removes the value.
    /// Raises `ValueError` or `TypeError` for a value that does not convert,
    /// and `ValueError` for a null.
    /// Raises `DiagnosticsError` if the engine's program has a problem with the value,
    /// with code N6006 if it does not declare the parameter.
    fn set_parameter(&self, py: Python<'_>, name: &str, value: &Bound<'_, PyAny>) -> PyResult<()> {
        let value = to_value(value)?;
        let term = nemo::model::Term::value(&value)
            .ok_or_else(|| value_error("a null cannot be the value of a parameter"))?;
        self.change_setting(py, |engine| engine.set_parameter(name, term))
    }

    /// Removes the value that `set_parameter` set for a parameter,
    /// and returns whether one was set.
    ///
    /// The parameter then has the value that its declaration states,
    /// in the engine's program and in the programs given afterwards.
    /// Raises `DiagnosticsError` if the engine's program has a problem without the value,
    /// such as a declaration that states none.
    fn unset_parameter(&self, py: Python<'_>, name: &str) -> PyResult<bool> {
        self.change_setting(py, |engine| engine.unset_parameter(name))
    }

    /// Sets the directory against which relative import resources are resolved.
    ///
    /// Without it, they are resolved against the directory of the program file that contains
    /// the import, or the working directory for a program parsed from text.
    /// The imports that `reason()` read through a relative path are read again by the next
    /// `reason()`, apart from those that a resource provided through `set_resource` serves.
    /// Raises `DiagnosticsError` with code N6304 while reasoning is suspended.
    fn set_import_directory(&self, py: Python<'_>, directory: &str) -> PyResult<()> {
        self.change_setting(py, |engine| engine.set_import_directory(directory))
    }

    /// Makes imports keep every column, including those that no rule reads,
    /// so that a trace names imported facts by all their columns.
    ///
    /// The rows that no rule can use are left out either way,
    /// so an import may still not be kept in full (see `keep_predicates`).
    /// `keep_predicates` keeps every column and row of an import.
    /// If the engine has a program, the change takes effect for it at once (see `Engine`),
    /// and the next `reason()` reads the imports that left out columns again.
    fn keep_import_columns(&self, py: Python<'_>) -> PyResult<()> {
        self.change_setting(py, nemo::engine::Engine::keep_import_columns)
    }

    /// Keeps every fact of the given predicates.
    ///
    /// A predicate is *kept in full* if every one of its facts is stored.
    /// Outputs are kept in full, and so is every predicate that this selects.
    /// The outputs are the predicates that the program declares `@output` or exports,
    /// or, if it declares neither, those that its rules and facts define.
    /// `rows`, `cursor`, `row_count`, tracing and exports need a predicate that is kept in full.
    /// `predicates` is an iterable of predicate names, or a role: `"intensional"` selects every
    /// predicate that rules or facts define, `"extensional"` every one that gets its facts
    /// from imports or `add_rows`, and `"all"` both. A predicate with the role `"both"` is
    /// selected by either.
    /// A selected import keeps every column and row.
    ///
    /// Each call adds to the predicates, for the engine's program and every program set
    /// afterwards.
    /// If the engine has a program, the selection takes effect for it at once (see `Engine`):
    /// the selected predicates gain the facts that the program left out,
    /// and the next `reason()` reads the imports that were left out and derives the rest.
    /// Raises `ValueError` for a string that is not a role,
    /// and `DiagnosticsError` with code N6304 while reasoning is suspended.
    /// A call that raises selects nothing.
    fn keep_predicates(&self, py: Python<'_>, predicates: &Bound<'_, PyAny>) -> PyResult<()> {
        let selection = match predicates.extract::<String>() {
            Ok(role) => match role.as_str() {
                "intensional" => PredicateSelection::Intensional,
                "extensional" => PredicateSelection::Extensional,
                "all" => PredicateSelection::All,
                _ => {
                    return Err(value_error(format!(
                        "`{role}` is not a role, which is `intensional`, `extensional` or `all`; \
                         give predicate names in a list, as [\"{role}\"]"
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

    /// Sets the engine's program: its facts become input facts,
    /// and its imports and rules are ready for `reason()`, which reads the imports.
    ///
    /// Relative resources are resolved against the directory of the program's file
    /// (see `set_import_directory`).
    ///
    /// If the engine has a program, `program` replaces it,
    /// and the engine keeps what the change does not affect.
    /// A fact or an import that both programs have is not read again,
    /// and a rule that both have keeps the facts that it derived.
    /// A predicate that loses a fact, an import or its `@input`, or whose `@declare`
    /// changes, is read anew, and the rows added to it through `add_rows` are checked against
    /// the new program, which raises `DiagnosticsError` if it refuses one.
    /// The next `reason()` drops the derived facts that no longer hold,
    /// and continues to the fixpoint of the new program.
    /// Until then, reads still return them.
    /// A changed `@prefix`, `@base`, `@parameter` or `@type` can change the meaning of any
    /// name or value, so every predicate is then read anew and every derived fact dropped.
    /// Raises `DiagnosticsError` if the program does not parse or has a problem,
    /// and with code N6304 while reasoning is suspended.
    fn set_program(&self, py: Python<'_>, program: &Program) -> PyResult<()> {
        self.with_program_text(py, program, |engine, model| engine.set_program(model))
    }

    /// Extends the engine's program with the statements of `program`.
    ///
    /// The new facts are stored,
    /// and the next `reason()` reads the new imports and continues to the new fixpoint.
    /// An extension cannot change what the program's statements mean,
    /// so a new `@base`, a prefix bound to another IRI, or a parameter declared again
    /// raises `DiagnosticsError`, since these need `set_program`.
    fn extend_program(&self, py: Python<'_>, program: &Program) -> PyResult<()> {
        self.with_program_text(py, program, |engine, model| engine.extend_program(model))
    }

    /// Drops every fact that reasoning derived,
    /// so that the next `reason()` derives them all again from the input facts.
    ///
    /// The program and its input facts stay, so no import that a run read is read again.
    /// An import with a `where` clause fetches its data again,
    /// and the reports about its earlier fetches are dropped.
    /// Raises `DiagnosticsError` if the engine has no program,
    /// and with code N6304 while reasoning is suspended.
    fn discard_derived_facts(&self, py: Python<'_>) -> PyResult<()> {
        let mut inner = self.lock()?;
        inner
            .engine
            .discard_derived_facts()
            .map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Checks a program without setting it, and returns its diagnostics.
    ///
    /// No data is read and nothing is stored.
    /// The rows given through `add_rows` are checked as `set_program` checks them.
    /// Each `@module` block that no `@use` reaches is checked too, as a program of its own,
    /// and so is each block that the program uses if the program does not link.
    /// Every problem, warnings included, is returned rather than raised.
    fn check_program(&self, program: &Program) -> PyResult<Vec<Diagnostic>> {
        let mut inner = self.lock()?;
        let inner = &mut *inner;
        let diagnostics = inner
            .engine
            .check_program_text(program.name.as_str(), program.text.clone())
            .into_diagnostics();
        inner.sources.mirror(inner.engine.sources());
        Ok(diagnostics
            .iter()
            .map(|diagnostic| resolve(diagnostic, &inner.sources))
            .collect())
    }

    /// Reads the imports that no earlier call has read, and reasons to the fixpoint:
    /// it applies the rules until they derive no new facts.
    ///
    /// Remote imports are fetched.
    /// A request is retried up to five times if the server asks to wait (status 429 or 503)
    /// or is overloaded (status 502 or 504).
    /// The GIL is released while it runs.
    /// Ctrl-C cancels it between imports, between rule applications, or while it waits for data
    /// from the network, and raises `KeyboardInterrupt`; `reason()` continues where it stopped.
    /// Raises `DiagnosticsError` if the engine has no program, if an import cannot be read,
    /// or if a rule application fails.
    /// An import that cannot be read stops the call before any rule is applied,
    /// and the next `reason()` reads the imports that this one did not read in full.
    fn reason(&self, py: Python<'_>) -> PyResult<()> {
        let mut inner = self.lock()?;
        let engine = &mut inner.engine;
        let outcome = self.interruptible(py, || engine.reason())?;
        outcome.map_err(|diagnostic| inner.raise(py, diagnostic))
    }

    /// Cancels the method that is running in another thread.
    ///
    /// Reasoning stops between rule applications,
    /// and a method that waits for data from the network stops waiting.
    /// The cancelled method then raises `DiagnosticsError`.
    /// In the thread that runs the method, Ctrl-C cancels it instead.
    /// A cancellation before a method starts has no effect.
    fn cancel(&self) {
        self.token.cancel();
    }

    /// Discards reasoning that is suspended for data from the network,
    /// and returns whether there was any.
    ///
    /// Reasoning that is cancelled while it waits for data from the network is *suspended*:
    /// `reason()` continues it, and until then the methods that change the program or its
    /// facts, such as `set_program` and `add_rows`, raise `DiagnosticsError` with code N6304.
    /// Discarding it stops it as a cancellation between rule applications does,
    /// and the next `reason()` continues toward the fixpoint.
    fn cancel_suspended(&self) -> PyResult<bool> {
        Ok(self.lock()?.engine.cancel_suspended())
    }

    /// Traces facts, and returns the trace response as a dict.
    ///
    /// `facts` is one fact as a string, such as `"reach(a, b)"`, or a list of such strings,
    /// and the terminating `.` may be left out.
    /// The response lists, for each fact, its node if the fact holds,
    /// and the nodes of the derivations.
    /// A node's `rule` is the dict of its rule, and its `premises` are the nodes of its
    /// premises, so a derivation can be walked like a tree,
    /// and a fact that several derivations use is one dict.
    /// Raises `DiagnosticsError` for a text that is not a fact, or if the facts cannot be
    /// traced, for example while the engine holds updates that `reason()` has not processed.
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
    /// The number is the position of the rule's statement in the written program, counted
    /// from 0.
    /// A rule is a rule statement or an import with a `where` clause.
    /// The rule is a dict with `rule`, its number, `text`, its text as written,
    /// `name`, its `#[name]`, if it has one, `source`, where it is written, if that is known,
    /// and `instances`, the `@use` directives through which its module is used, outermost
    /// first, for a rule of a module.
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
    /// Raises `DiagnosticsError` for a predicate that the program does not have,
    /// or that is not kept in full (see `keep_predicates`),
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

    /// Returns every predicate of the program, sorted by name,
    /// as a tuple of its name, its number of arguments and its role.
    ///
    /// The role is `"intensional"` for a predicate that only rules and facts define,
    /// `"both"` for one that rules or facts define and that can also get facts from imports
    /// or an `@input`, and `"extensional"` for any other.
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
    /// Returns `None` for a predicate that the program never used,
    /// or that is not kept in full (see `keep_predicates`).
    fn column_types(&self, predicate: &str) -> PyResult<Option<Vec<String>>> {
        Ok(self.lock()?.engine.column_types(predicate).map(|types| {
            types
                .iter()
                .map(|datatype| TypeSyntax::of(datatype).to_string())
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
    /// A column whose values are all integers, all doubles or all booleans becomes an Arrow
    /// array of that type, and every other column becomes text.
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
    #[cfg(feature = "arrow")]
    fn to_pandas(&self, py: Python<'_>, predicate: &str) -> PyResult<Py<PyAny>> {
        let table = self.to_arrow(py, predicate)?;
        Ok(table.bind(py).call_method0("to_pandas")?.unbind())
    }

    /// Returns the reports, such as warnings, that the engine has collected about its program
    /// and its runs.
    fn reports(&self) -> PyResult<Vec<Diagnostic>> {
        let inner = self.lock()?;
        Ok(inner
            .engine
            .reports()
            .iter()
            .map(|diagnostic| resolve(diagnostic, &inner.sources))
            .collect())
    }

    /// Returns the number of input facts: the program's facts, the rows of its imports,
    /// and the rows given through `add_rows`.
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
    fn timings(&self) -> PyResult<std::collections::HashMap<&'static str, u64>> {
        let timings = self.lock()?.engine.timings();
        Ok(std::collections::HashMap::from([
            ("read", timings.read),
            ("apply", timings.apply),
            ("store", timings.store),
            ("consolidate", timings.consolidate),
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
                .read_chunk(cursor, PredicateCursor::BUDGET)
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
