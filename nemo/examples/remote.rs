//! Remote imports without a network: a client set with `set_remote_client`,
//! and a run that returns its requests and takes the responses.
//!
//! Usage: `cargo run -p nemo --example remote`

use std::sync::Arc;

use nemo::engine::{
    Engine,
    remote::{Client, Failure, Progress, Request, Response},
};

/// A program that imports from a URL.
const PROGRAM: &str = r#"
    @import city from csv { resource: "https://example.org/cities.csv" } .
    large(?name) :- city(?name, ?people), ?people > 1000000 .
"#;

/// What the URL serves.
const CITIES: &str = "Dresden,563000\nPrague,1357000\nVienna,1973000\n";

/// Returns the response to a request, from memory.
fn respond(request: &Request) -> Response {
    match request.url.as_str() {
        "https://example.org/cities.csv" => Ok(Arc::from(CITIES.as_bytes())),
        _ => Err(Failure::response(404, "nothing is served here")),
    }
}

/// A client that responds from memory.
///
/// Another client may respond from a cache, or send the requests through a proxy.
struct Fixtures;

impl Client for Fixtures {
    fn fetch_all(&self, requests: &[Request], _: &dyn Fn() -> bool) -> Option<Vec<Response>> {
        Some(requests.iter().map(respond).collect())
    }
}

fn main() {
    // `reason` sends the requests of the program's imports through the engine's client.
    // Built with the `http` feature, a new engine has an HTTP client. This one gets its own.
    let mut engine = Engine::new();
    engine.set_remote_client(Some(Box::new(Fixtures)));
    engine
        .set_program_text("cities.rls", PROGRAM)
        .expect("the program is set");
    engine.reason().expect("the client serves the import");
    println!(
        "through the client: {} large cities",
        engine
            .row_count("large")
            .expect("the program derives `large`")
    );

    // `start_reason` sends nothing. It returns the requests, and the run is suspended,
    // having read no import, until `resume` has a response to each of them.
    // In between, the requests can be fetched in any way, such as from an event loop.
    let mut engine = Engine::new();
    engine
        .set_program_text("cities.rls", PROGRAM)
        .expect("the program is set");
    let mut progress = engine.start_reason().expect("the run starts");
    while let Progress::Suspended(pending) = progress {
        for waiting in &pending {
            let request = &waiting.request;
            println!("the run waits for {} {}", request.method(), request.url);
        }
        let responses: Vec<_> = pending
            .iter()
            .map(|waiting| (waiting.id, respond(&waiting.request)))
            .collect();
        progress = engine.resume(responses).expect("the run continues");
    }
    println!(
        "through resume: {} large cities",
        engine
            .row_count("large")
            .expect("the program derives `large`")
    );
}
