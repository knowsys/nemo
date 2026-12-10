//! Runs suspended for their remote data: a run that needs data from the network for the
//! program's imports is suspended before it reads any import, until its requests have
//! responses. `reason` sends the requests through the engine's client, and `start_reason`
//! returns them, for `resume` to take their responses.

use std::sync::Arc;

use nemo::{
    codes,
    engine::{
        Engine,
        remote::{PendingRequest, Progress, RequestId},
    },
    model::Program,
};
use nemo_physical::value::DataValue;

use crate::common::{Responder, TempDirectory, parse, set_and_reason};

use super::load_into;

/// Returns the requests a call left its run suspended for, panicking if the run is done.
fn suspended(progress: Progress) -> Vec<PendingRequest> {
    match progress {
        Progress::Suspended(pending) => pending,
        Progress::Done => panic!("the step needs its remote data"),
    }
}

/// Sets a program and starts a run, which is suspended for the program's remote data.
fn start(engine: &mut Engine, program: Program) -> Vec<PendingRequest> {
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    suspended(
        engine
            .start_reason()
            .unwrap_or_else(|problem| panic!("{problem:?}")),
    )
}

/// A run needing data from the network is suspended before it reads any import, listing the
/// requests with the format's media type and the declared headers, and the responses complete
/// it.
#[test]
fn a_run_of_remote_imports_is_suspended_until_their_responses_come() {
    let program = parse(
        r#"@import p from csv { resource: "https://example.org/data.csv",
             http_headers: { Authorization: "Bearer token-123" } } .
@output p ."#,
    );
    let mut engine = Engine::new();
    let pending = start(&mut engine, program);
    assert_eq!(engine.row_count("p"), Ok(0), "a suspended run read nothing");
    assert_eq!(engine.pending_requests(), pending);
    let [request] = pending.as_slice() else {
        panic!("one request per remote import: {pending:?}");
    };

    assert_eq!(request.request.url, "https://example.org/data.csv");
    assert_eq!(request.request.method(), "GET");
    assert_eq!(request.request.accept, Some("text/csv"));
    assert_eq!(
        request.request.headers,
        vec![("Authorization".to_owned(), "Bearer token-123".to_owned())]
    );

    // Resuming without a response keeps the run suspended, for the same request.
    let again = engine
        .resume([])
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(again, Progress::Suspended(pending.clone()));

    let progress = engine
        .resume([(request.id, Ok(Arc::from(&b"1,alpha\n2,beta\n"[..])))])
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(progress, Progress::Done);
    assert!(engine.pending_requests().is_empty());
    assert!(engine.is_at_fixpoint());

    let mut rows = engine.rows("p").expect("the import was read");
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![DataValue::integer(1), DataValue::iri("alpha")],
            vec![DataValue::integer(2), DataValue::iri("beta")],
        ]
    );
}

/// A response under an id that `pending()` does not list is a bug of the code passing it.
#[test]
#[should_panic(expected = "which `pending_requests()` does not list")]
fn a_response_under_an_id_pending_does_not_list_panics() {
    let program =
        parse(r#"@import p from csv { resource: "https://example.org/p.csv" } . @output p ."#);
    let mut engine = Engine::new();
    let pending = start(&mut engine, program);
    let unknown = RequestId::from(pending[0].id.value() + 100);
    let _ = engine.resume([(unknown, Ok(Arc::from(&b"1\n"[..])))]);
}

/// Two responses under one id are a bug of the code passing them.
#[test]
#[should_panic(expected = "two responses under the id")]
fn two_responses_under_one_id_panic() {
    let program =
        parse(r#"@import p from csv { resource: "https://example.org/p.csv" } . @output p ."#);
    let mut engine = Engine::new();
    let pending = start(&mut engine, program);
    let _ = engine.resume([
        (pending[0].id, Ok(Arc::from(&b"1\n"[..]))),
        (pending[0].id, Ok(Arc::from(&b"2\n"[..]))),
    ]);
}

/// Setting a program reads none of its imports, so it needs neither a client nor the files.
/// Without a client, a run that needs data from the network fails, and reads nothing.
#[test]
fn a_run_without_a_client_reads_nothing() {
    let mut engine = Engine::new();
    engine.set_client(None);
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "https://example.org/p.csv" } .
@import q from csv { resource: "no-such-file.csv" } .
@output p, q ."#,
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let problem = engine.reason().expect_err("nothing sends the request");
    assert_eq!(problem.code(), codes::NO_CLIENT, "{problem:?}");
    assert_eq!(problem.field("first"), Some("https://example.org/p.csv"));
    assert!(engine.pending_requests().is_empty(), "nothing is suspended");
    assert!(engine.has_program());
    assert_eq!(engine.row_count("p"), Ok(0));
}

/// Setting a program sends no request, also with a client: the run asks for the resources.
#[test]
fn setting_a_program_sends_no_request() {
    let mut engine = Engine::new();
    let canned = Responder::canned(&[("https://example.org/p.csv", "1\n")]);
    let program =
        parse(r#"@import p from csv { resource: "https://example.org/p.csv" } . @output p ."#);
    canned
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(canned.seen().is_empty(), "{:?}", canned.seen());

    canned
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(canned.seen().len(), 1);
    assert_eq!(engine.row_count("p"), Ok(1));
}

/// A run that fails keeps the imports that it read before the failure,
/// and the next run reads only the others, so it asks only for their resources.
#[test]
fn a_failed_run_keeps_the_imports_that_it_read() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            r#"@import a from ntriples { resource: "https://example.org/a.nt" } .
@import b from csv { resource: "https://example.org/b.csv" } .
@output a, b ."#,
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let triple = "<https://example.org/s> <https://example.org/p> \"one\" .\n";
    let first = Responder::canned(&[("https://example.org/a.nt", triple)]);
    let problem = first
        .serve(&mut engine, Engine::reason)
        .expect_err("no body is canned for b.csv");
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");
    assert_eq!(engine.row_count("a"), Ok(1), "the failed run kept `a`");

    let two_triples =
        format!("{triple}<https://example.org/s> <https://example.org/p> \"two\" .\n");
    let second = Responder::canned(&[
        ("https://example.org/a.nt", &two_triples),
        ("https://example.org/b.csv", "1\n"),
    ]);
    second
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let seen = second.seen();
    let asked: Vec<&str> = seen.iter().map(|request| request.url.as_str()).collect();
    assert_eq!(asked, ["https://example.org/b.csv"]);
    assert_eq!(engine.row_count("a"), Ok(1), "`a` was not read again");
    assert_eq!(engine.row_count("b"), Ok(1));
}

/// A failed response fails the run, naming the resource, and leaves nothing suspended.
#[test]
fn a_failed_response_fails_the_run() {
    let mut engine = Engine::new();
    let program = parse(
        r#"@import p from csv { resource: "https://example.org/missing.csv" } . @output p ."#,
    );
    let problem = Responder::canned(&[])
        .serve(&mut engine, |engine| set_and_reason(engine, program))
        .expect_err("no body is canned for this URL");
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");
    assert_eq!(
        problem.field("url"),
        Some("https://example.org/missing.csv")
    );
    assert!(
        problem
            .field("reason")
            .is_some_and(|reason| reason.contains("404")),
        "{problem:?}"
    );
    assert!(engine.pending_requests().is_empty());
}

/// Under `on_error: warn`, a failed import reads nothing and warns,
/// and the rest of the program runs.
#[test]
fn a_failed_import_that_warns_reads_nothing() {
    let mut engine = Engine::new();
    let program = parse(
        r#"@import p from csv { resource: "https://example.org/missing.csv", on_error: warn } .
@import q from csv { resource: "https://example.org/data.csv", on_error: warn } .
r(?x) :- p(?x) .
s(?x) :- q(?x, ?y) ."#,
    );
    let canned = Responder::canned(&[("https://example.org/data.csv", "1,one\n")]);
    canned
        .serve(&mut engine, |engine| set_and_reason(engine, program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("r").expect("the rule compiled"),
        Vec::<Vec<DataValue>>::new()
    );
    assert_eq!(
        engine.rows("s").expect("the rule derived"),
        vec![vec![DataValue::integer(1)]]
    );
    let warnings: Vec<_> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::IMPORT_FAILED)
        .collect();
    let [warning] = warnings.as_slice() else {
        panic!("one warning, for the failed import: {:?}", engine.reports());
    };

    assert_eq!(
        warning.field("resource"),
        Some("https://example.org/missing.csv")
    );
}

/// A run asks for its unregistered remote resources only: registered
/// ones and local files are read without a request.
#[test]
fn a_run_asks_for_its_unregistered_remote_resources() {
    let mut engine = Engine::new();
    engine
        .set_resource("https://example.org/known.csv", "7\n".as_bytes().to_vec())
        .expect("the engine has no program");
    let program = parse(
        r#"@prefix ex: <https://example.org/> .
@import p from csv { resource: "https://example.org/data.csv" } .
@import q from ntriples { resource: "https://example.org/graph.nt" } .
@import known from csv { resource: "https://example.org/known.csv" } .
@import local from csv { resource: "local.csv" } .
r(?x) :- p(?x, ?y), known(?x), local(?x) .
s(?o) :- q(?s, ?p, ?o) ."#,
    );
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    std::fs::write(directory.join("local.csv"), "7\n").unwrap();

    let canned = Responder::canned(&[
        ("https://example.org/data.csv", "7,seven\n"),
        (
            "https://example.org/graph.nt",
            "<https://example.org/7> <https://example.org/p> \"seven\" .\n",
        ),
    ]);
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    canned
        .serve(&mut engine, |engine| set_and_reason(engine, program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let seen = canned.seen();
    let asked: Vec<(&str, Option<&str>)> = seen
        .iter()
        .map(|request| (request.url.as_str(), request.accept))
        .collect();
    assert_eq!(
        asked,
        vec![
            ("https://example.org/data.csv", Some("text/csv")),
            (
                "https://example.org/graph.nt",
                Some("application/n-triples")
            ),
        ]
    );
    assert_eq!(
        engine.rows("r").expect("the rule derived"),
        vec![vec![DataValue::integer(7)]]
    );
    assert_eq!(
        engine.rows("s").expect("the rule derived"),
        vec![vec![DataValue::string("seven")]]
    );
}

/// While a run is suspended, the methods that would change the program or the data are
/// refused rather than drop what the run did, and the run can be discarded.
#[test]
fn a_suspended_run_refuses_changes_until_discarded() {
    let mut engine = Engine::new();
    engine
        .add_rows("h", vec![vec![DataValue::integer(1)]])
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let remote = parse(
        r#"@input h .
@import p from csv { resource: "https://example.org/p.csv" } . @output p ."#,
    );
    let pending = start(&mut engine, remote);
    assert_eq!(pending.len(), 1);

    let refusals = [
        (
            "setting the program",
            engine.set_program(parse("g(?x) :- h(?x) .")),
        ),
        (
            "extending the program",
            engine.extend_program(parse("g(?x) :- h(?x) .")),
        ),
        (
            "giving facts",
            engine.add_rows("h", vec![vec![DataValue::integer(2)]]),
        ),
        (
            "discarding given facts",
            engine.discard_added_rows("h").map(drop),
        ),
        ("discarding derived facts", engine.discard_derived_facts()),
        (
            "removing a resource",
            engine.remove_resource("p.csv").map(drop),
        ),
    ];
    // The message says what is refused in words, since the frontends name the methods
    // differently.
    for (activity, refused) in refusals {
        let problem = refused.expect_err("a run is suspended");
        assert_eq!(problem.code(), codes::METHOD_SUSPENDED, "{problem:?}");
        assert_eq!(
            problem.message(),
            format!("{activity} is refused while a run is suspended for 1 remote request")
        );
    }

    assert_eq!(
        engine.start_reason(),
        Ok(Progress::Suspended(pending.clone())),
        "starting a run lists the suspended run's requests again"
    );
    assert_eq!(
        engine.pending_requests(),
        pending,
        "the run is still suspended"
    );

    assert!(engine.cancel_suspended());
    assert!(!engine.cancel_suspended(), "nothing is suspended any more");
    load_into(&mut engine, "@input h . g(?x) :- h(?x) .");
    assert_eq!(
        engine.rows("g").expect("the rule derived"),
        vec![vec![DataValue::integer(1)]]
    );
}

/// The run after an extension or a replacement is suspended for the remote resources of the
/// new imports, the engine's facts readable and untouched until it completes.
#[test]
fn a_run_after_an_extension_or_a_replacement_reads_the_new_imports() {
    let mut engine = Engine::new();
    load_into(&mut engine, "a(1) .");
    let canned = Responder::canned(&[
        ("https://example.org/b.csv", "2\n"),
        ("https://example.org/b2.csv", "1\n3\n"),
    ]);
    let extension = parse(
        r#"@import b from csv { resource: "https://example.org/b.csv" } .
c(?x) :- b(?x) ."#,
    );
    engine
        .extend_program(extension)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(matches!(progress, Progress::Suspended(_)), "{progress:?}");
    assert_eq!(engine.row_count("b"), Ok(0), "a suspended run read nothing");
    assert_eq!(
        engine.rows("a").expect("the program's facts are stored"),
        vec![vec![DataValue::integer(1)]]
    );

    canned
        .complete(&mut engine, progress)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("c").expect("the rule derived"),
        vec![vec![DataValue::integer(2)]]
    );

    let replacement = parse(
        r#"a(1) .
@import b from csv { resource: "https://example.org/b2.csv" } .
c(?x) :- b(?x), a(?x) ."#,
    );
    canned
        .serve(&mut engine, |engine| set_and_reason(engine, replacement))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("c").expect("the rule derived"),
        vec![vec![DataValue::integer(1)]]
    );
    assert_eq!(
        canned.seen().len(),
        2,
        "the runs after the extension and the replacement asked once each"
    );
}

/// A resource name computed with a nondeterministic function is requested once, and its
/// response read, however often the program's translation would compute the name.
#[test]
fn a_computed_resource_name_is_requested_once() {
    let canned = Responder::new(|request| {
        assert!(
            request
                .url
                .starts_with("https://example.org/data.csv?nonce=")
        );
        Ok(String::from("1\n"))
    });
    let mut engine = Engine::new();
    let program = parse(
        r#"@import p from csv { resource: f"https://example.org/data.csv?nonce={?n}" }, ?n = STRUUID() . @output p ."#,
    );
    canned
        .serve(&mut engine, |engine| set_and_reason(engine, program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(canned.seen().len(), 1);
    assert_eq!(
        engine.rows("p").expect("the import was read"),
        vec![vec![DataValue::integer(1)]]
    );
}

/// A run is suspended for the query of a SPARQL import like for any remote import, and the
/// solutions in the response are the import's rows.
#[test]
fn sparql_imports_are_suspended_for_their_query() {
    let program = parse(
        r#"@prefix ex: <http://example.org/> .
@import q from sparql { endpoint: "https://example.org/sparql",
    query: """SELECT ?a ?b WHERE { ?a ex:p ?b }""" } .
@output q ."#,
    );
    let mut engine = Engine::new();
    let pending = start(&mut engine, program);
    let [request] = pending.as_slice() else {
        panic!("one request: {pending:?}");
    };

    assert_eq!(request.request.url, "https://example.org/sparql");
    assert_eq!(request.request.method(), "GET");
    assert_eq!(request.request.accept, Some("text/tab-separated-values"));
    let (_, query) = &request.request.parameters[0];
    assert!(
        query.contains("http://example.org/p"),
        "the prefix resolved into the query text: {query}"
    );

    let progress = engine
        .resume([(
            request.id,
            Ok(Arc::from(&b"?a\t?b\n<http://example.org/x>\t42\n"[..])),
        )])
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(progress, Progress::Done);
    assert_eq!(
        engine.rows("q").expect("the import was read"),
        vec![vec![
            DataValue::iri("http://example.org/x"),
            DataValue::integer(42)
        ]]
    );
}

/// Queries the SPARQL parser renders with fresh, randomly named variables or blank nodes
/// (an aggregate, an anonymous blank node, a sequence path) are requested once each.
#[test]
fn queries_with_fresh_names_are_requested_once() {
    for (query, body) in [
        (
            "SELECT ?h (COUNT(?i) AS ?n) WHERE { ?h <http://e/indicator> ?i } GROUP BY ?h",
            "?h\t?n\n<http://e/a>\t1\n",
        ),
        (
            "SELECT ?h ?n WHERE { ?h <http://e/p> [ <http://e/q> ?n ] }",
            "?h\t?n\n<http://e/a>\t1\n",
        ),
        (
            "SELECT ?h ?n WHERE { ?h <http://e/p>/<http://e/q> ?n }",
            "?h\t?n\n<http://e/a>\t1\n",
        ),
    ] {
        let endpoint = Responder::endpoint(move |_| body.to_owned());
        let mut engine = Engine::new();
        let program = parse(&format!(
            r#"@import q from sparql {{ endpoint: <https://example.org/sparql>, query: "{query}" }} . @output q ."#
        ));
        endpoint
            .serve(&mut engine, |engine| set_and_reason(engine, program))
            .unwrap_or_else(|problem| panic!("{query}: {problem:?}"));
        assert_eq!(endpoint.seen().len(), 1, "{query}");
        assert_eq!(
            engine.rows("q").expect("the import was read"),
            vec![vec![DataValue::iri("http://e/a"), DataValue::integer(1)]],
            "{query}"
        );
    }
}

/// Two imports of the same query text under different bases are two queries,
/// each requested and responded to on its own.
#[test]
fn the_same_text_under_two_bases_is_two_queries() {
    let endpoint = Responder::endpoint(|text| {
        let iri = if text.contains("http://a.example/p") {
            "<http://a.example/x>"
        } else {
            "<http://b.example/x>"
        };
        format!("?x\n{iri}\n")
    });
    let program = parse(
        r#"@import first from sparql { endpoint: <https://example.org/sparql>,
    base: <http://a.example/>, query: "SELECT ?x WHERE { ?x <p> ?y }" } .
@import second from sparql { endpoint: <https://example.org/sparql>,
    base: <http://b.example/>, query: "SELECT ?x WHERE { ?x <p> ?y }" } .
@output first, second ."#,
    );
    let mut engine = Engine::new();
    endpoint
        .serve(&mut engine, |engine| set_and_reason(engine, program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(endpoint.seen().len(), 2);
    assert_eq!(
        engine.rows("first").expect("the import was read"),
        vec![vec![DataValue::iri("http://a.example/x")]]
    );
    assert_eq!(
        engine.rows("second").expect("the import was read"),
        vec![vec![DataValue::iri("http://b.example/x")]]
    );
}
