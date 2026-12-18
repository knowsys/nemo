//! What the tests share: programs parsed from source, engines reasoned
//! to their fixpoint, the one error of a failed call, a predicate's rows as text,
//! a client responding to an engine's requests, and temporary directories.

// The unit tests use the same temporary directories.
#[path = "../../src/testing/temp_directory.rs"]
mod temp_directory;

pub(crate) use temp_directory::TempDirectory;

use std::sync::{Arc, Mutex};

use nemo::{
    engine::{
        Engine, PredicateRole,
        remote::{Client, Failure, Progress, Request, Response},
    },
    model::Program,
    telemetry::{EngineEvent, EventSink},
};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::DataValue,
};

/// Parses a program, panicking on diagnostics.
pub(crate) fn parse(source: &str) -> Program {
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
    program
}

/// Parses a program against a source registered with the engine,
/// panicking on diagnostics.
///
/// Registering is what lets the spans of results and reports resolve to
/// a file.
pub(crate) fn parse_into(engine: &mut Engine, source: &str) -> Program {
    let file = engine
        .register_source("test.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
    program
}

/// Returns the error of a call that failed with exactly one error, and panics if it failed
/// with more.
pub(crate) fn one_error(errors: Vec<Diagnostic>) -> Diagnostic {
    match <[Diagnostic; 1]>::try_from(errors) {
        Ok([error]) => error,
        Err(errors) => panic!("one error expected: {errors:#?}"),
    }
}

/// Sets the engine's program again with the statements of `source` after its own.
pub(crate) fn extend(engine: &mut Engine, source: &str) -> Result<(), Vec<Diagnostic>> {
    extend_with(engine, parse(source))
}

/// Sets the engine's program again with the statements of `more` after its own.
pub(crate) fn extend_with(engine: &mut Engine, more: Program) -> Result<(), Vec<Diagnostic>> {
    let mut program = engine.program().cloned().expect("the engine has a program");
    program.statements.extend(more.statements);
    engine.set_program(program)
}

/// Registers `text` under `name`, parses it, and sets the engine's program again with its
/// statements after the program's own.
pub(crate) fn extend_text(
    engine: &mut Engine,
    name: &str,
    text: &str,
) -> Result<(), Vec<Diagnostic>> {
    engine.with_program_text(name, text, extend_with)
}

/// Parses a program, sets it, and reasons to the fixpoint.
pub(crate) fn run(source: &str) -> Engine {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, source);
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
}

/// Sets a program and reasons to the fixpoint.
///
/// Panics if setting the program fails with more than one error.
pub(crate) fn set_and_reason(engine: &mut Engine, program: Program) -> Result<(), Diagnostic> {
    engine.set_program(program).map_err(one_error)?;
    engine.reason()
}

/// Returns the rows of a predicate as displayed values, sorted.
pub(crate) fn rows(engine: &mut Engine, predicate: &str) -> Vec<String> {
    let mut rows: Vec<String> = engine
        .rows(predicate)
        .expect("the predicate exists")
        .into_iter()
        .map(|row| {
            row.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(",")
        })
        .collect();
    rows.sort();
    rows
}

/// Returns the rows of a predicate, each as its displayed values, sorted.
pub(crate) fn cells(engine: &mut Engine, predicate: &str) -> Vec<Vec<String>> {
    let mut rows: Vec<Vec<String>> = engine
        .rows(predicate)
        .expect("the predicate exists")
        .into_iter()
        .map(|row| row.iter().map(DataValue::to_string).collect())
        .collect();
    rows.sort();
    rows
}

/// Returns the number of stored rows of a predicate.
pub(crate) fn count(engine: &mut Engine, predicate: &str) -> usize {
    engine.rows(predicate).expect("the predicate exists").len()
}

/// Sets a program over in-memory resources, given by name and content, and reasons to the
/// fixpoint.
///
/// Returns the engine, with its reports.
pub(crate) fn load_resources(source: &str, resources: &[(&str, &str)]) -> Engine {
    let program = parse(source);
    let mut engine = Engine::new();
    for (name, content) in resources {
        engine
            .register_resource(*name, content.as_bytes().to_vec())
            .expect("the engine has no program");
    }

    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
}

/// Returns the `count` that the first warning of the given code reports,
/// or `None` if there is no such warning.
pub(crate) fn reported_count(engine: &Engine, code: Code) -> Option<u64> {
    engine.reports().iter().find_map(|report| {
        (report.code() == code).then(|| {
            report
                .field("count")
                .and_then(|count| count.parse().ok())
                .expect("the warning reports its count")
        })
    })
}

/// Records the resources of the imports that an engine reads.
#[derive(Debug, Default)]
pub(crate) struct Reads(Mutex<Vec<String>>);

impl EventSink<EngineEvent> for Reads {
    fn record(&self, event: &EngineEvent) {
        if let EngineEvent::Imported { resource, .. } = event {
            self.0
                .lock()
                .expect("no test panics while it records")
                .push(resource.clone());
        }
    }
}

impl Reads {
    /// Installs a new recorder in the engine, and returns it.
    pub(crate) fn install(engine: &mut Engine) -> Arc<Self> {
        let reads = Arc::new(Self::default());
        engine.set_telemetry(reads.clone());
        reads
    }

    /// Returns the resources read since the last call, sorted.
    pub(crate) fn take(&self) -> Vec<String> {
        let mut read =
            std::mem::take(&mut *self.0.lock().expect("no test panics while it records"));
        read.sort();
        read
    }
}

/// Returns the problems that a check of a source reports.
pub(crate) fn check(source: &str) -> Vec<Diagnostic> {
    let program = parse(source);
    Engine::new().check_program(program).into_diagnostics()
}

/// What a responder returns for a request: the body, or why there is none.
type RespondFn = dyn Fn(&Request) -> Result<String, Failure> + Send + Sync;

/// A make-believe remote side: a client responding to an engine's requests,
/// remembering every request it responded to.
///
/// Clones share what they remember.
#[derive(Clone)]
pub(crate) struct Responder(Arc<ResponderState>);

/// What the clones of a responder share.
struct ResponderState {
    /// The response to a request.
    respond: Box<RespondFn>,
    /// Every request responded to, in order.
    seen: Mutex<Vec<Request>>,
}

impl Client for Responder {
    fn fetch_all(&self, requests: &[Request], _: &dyn Fn() -> bool) -> Option<Vec<Response>> {
        Some(
            requests
                .iter()
                .map(|request| self.respond_to(request))
                .collect(),
        )
    }
}

impl Responder {
    /// Creates a responder returning the given function's result for each request.
    pub(crate) fn new(
        respond: impl Fn(&Request) -> Result<String, Failure> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(ResponderState {
            respond: Box::new(respond),
            seen: Mutex::new(Vec::new()),
        }))
    }

    /// Responds to one request, remembering it.
    pub(crate) fn respond_to(&self, request: &Request) -> Response {
        self.0
            .seen
            .lock()
            .expect("no test panics holding the lock")
            .push(request.clone());
        (self.0.respond)(request).map(|body| Arc::from(body.as_bytes()))
    }

    /// Creates a responder returning a URL's body for that URL, and a 404 for any other URL.
    pub(crate) fn canned(bodies: &[(&str, &str)]) -> Self {
        let bodies: Vec<(String, String)> = bodies
            .iter()
            .map(|&(url, body)| (url.to_owned(), body.to_owned()))
            .collect();

        Self::new(move |request| {
            bodies
                .iter()
                .find(|(url, _)| *url == request.url)
                .map(|(_, body)| body.clone())
                .ok_or_else(|| Failure::response(404, "no canned body"))
        })
    }

    /// Creates a SPARQL endpoint responding to each query text with the given function.
    pub(crate) fn endpoint(respond: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        Self::new(move |request| Ok(respond(&query_text(request))))
    }

    /// Creates a SPARQL endpoint responding to each query text with the given function,
    /// failures included.
    pub(crate) fn failing_endpoint(
        respond: impl Fn(&str) -> Result<String, Failure> + Send + Sync + 'static,
    ) -> Self {
        Self::new(move |request| respond(&query_text(request)))
    }

    /// Responds to the requests of a suspended engine method, and to those it is suspended
    /// for next, through `resume`, until the method completes or fails.
    pub(crate) fn complete(
        &self,
        engine: &mut Engine,
        mut progress: Progress,
    ) -> Result<(), Diagnostic> {
        while let Progress::Suspended(pending) = progress {
            let responses: Vec<_> = pending
                .iter()
                .map(|pending| (pending.id, self.respond_to(&pending.request)))
                .collect();
            progress = engine.resume(responses)?;
        }

        Ok(())
    }

    /// Calls an engine method with this responder as the engine's client,
    /// and gives the engine its own client back afterwards.
    pub(crate) fn serve<E>(
        &self,
        engine: &mut Engine,
        call: impl FnOnce(&mut Engine) -> Result<(), E>,
    ) -> Result<(), E> {
        let own = engine.set_remote_client(Some(Box::new(self.clone())));
        let outcome = call(engine);
        engine.set_remote_client(own);
        outcome
    }

    /// Returns the requests responded to so far, in order.
    pub(crate) fn seen(&self) -> Vec<Request> {
        self.0
            .seen
            .lock()
            .expect("no test panics holding the lock")
            .clone()
    }

    /// Returns the query texts of the requests responded to so far, in order.
    pub(crate) fn queries(&self) -> Vec<String> {
        self.seen().iter().map(query_text).collect()
    }
}

/// Returns the query a request carries, as a GET parameter or a form
/// field.
pub(crate) fn query_text(request: &Request) -> String {
    request
        .parameters
        .iter()
        .chain(request.form.iter().flatten())
        .find(|(key, _)| key == "query")
        .map(|(_, text)| text.clone())
        .unwrap_or_default()
}

/// Returns the engine's predicates as name and arity.
pub(crate) fn arities(engine: &Engine) -> Vec<(String, usize)> {
    engine
        .predicates()
        .into_iter()
        .map(|info| (info.name, info.arity))
        .collect()
}

/// Returns the engine's predicates as name and role.
pub(crate) fn roles(engine: &Engine) -> Vec<(String, PredicateRole)> {
    engine
        .predicates()
        .into_iter()
        .map(|info| (info.name, info.role))
        .collect()
}
