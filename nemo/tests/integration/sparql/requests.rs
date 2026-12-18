//! The requests of a run: suspending and resuming, halving requests that are too large or cut
//! off, failures under `on_error: warn`, and the same run over HTTP.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
#[cfg(feature = "http")]
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::TcpListener,
};

use nemo::{
    codes,
    engine::{
        CancelToken, Engine,
        remote::{Client, Failure, Progress, Request, Response},
    },
    model::Fact,
};
use nemo_physical::value::DataValue;

use crate::common::{Responder, parse_into, query_text};

use super::{ANCESTORS, ANCESTORS_GENERIC, parent_of, parents, values_blocks};

/// A client whose first wait is cancelled, as Ctrl-C cancels one, and which responds through
/// a responder afterwards.
struct CancelledOnce {
    /// The token of the engine the client serves.
    token: CancelToken,
    /// Whether the first wait happened.
    cancelled: AtomicBool,
    /// The responses after it.
    responder: Responder,
}

impl Client for CancelledOnce {
    fn fetch_all(
        &self,
        requests: &[Request],
        cancelled: &dyn Fn() -> bool,
    ) -> Option<Vec<Response>> {
        if !self.cancelled.swap(true, Ordering::Relaxed) {
            self.token.cancel();
            assert!(cancelled(), "the engine passes its token");
        }

        // As the HTTP client, give up at once on a cancelled token.
        if cancelled() {
            return None;
        }

        self.responder.fetch_all(requests, cancelled)
    }
}

#[test]
fn a_run_cancelled_while_its_client_waits_continues_with_reason() {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, ANCESTORS);
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let responder = parents();
    engine.set_remote_client(Some(Box::new(CancelledOnce {
        token: engine.cancel_token(),
        cancelled: AtomicBool::new(false),
        responder: responder.clone(),
    })));
    let problem = engine.reason().expect_err("the wait is cancelled");
    assert_eq!(problem.code(), codes::WAIT_CANCELLED, "{problem:?}");
    assert_eq!(engine.pending_requests().len(), 1, "the run is suspended");

    // The next call clears the token it inherits, and continues the run.
    engine
        .reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(engine.pending_requests().is_empty());
    assert_eq!(engine.row_count("anc").expect("derived"), 4);
    assert_eq!(responder.queries().len(), 4, "each binding asked once");
}

#[test]
fn a_discarded_run_reports_the_requests_it_skipped() {
    // Two imports bound by the ancestors: the parents fail under `on_error: warn`, so only
    // the mothers derive new ancestors and keep the run fetching.
    let source = r#"
@import parent(?c, ?p) from sparql {
    endpoint: <http://example.org/parents>, on_error: warn,
    query: "SELECT ?c ?p WHERE { ?c <urn:parent> ?p }"
} where anc(?c) .
@import mother(?c, ?m) from sparql {
    endpoint: <http://example.org/mothers>,
    query: "SELECT ?c ?m WHERE { ?c <urn:mother> ?m }"
} where anc(?c) .
anc(<urn:a>) .
anc(?p) :- parent(?c, ?p) .
anc(?m) :- mother(?c, ?m) .
@output anc .
"#;
    let failed_requests = |engine: &Engine| {
        engine
            .reports()
            .iter()
            .filter(|report| report.code() == codes::REQUESTS_FAILED)
            .count()
    };
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, source);
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let mut progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    // Respond until the mothers of `urn:m` are asked for, by which time a parent request failed.
    loop {
        let Progress::Suspended(pending) = progress else {
            panic!("the mothers keep the run fetching");
        };

        let asks_for_m = pending.iter().any(|pending| {
            pending.request.url.contains("mothers")
                && values_blocks(&query_text(&pending.request)).concat() == ["urn:m"]
        });
        if asks_for_m {
            break;
        }

        let responses: Vec<_> = pending
            .iter()
            .map(|pending| {
                let response: Response = if pending.request.url.contains("parents") {
                    Err(Failure::response(503, "Service Unavailable"))
                } else {
                    Ok(Arc::from(&b"?c\t?m\n<urn:a>\t<urn:m>\n"[..]))
                };
                (pending.id, response)
            })
            .collect();
        progress = engine
            .resume(responses)
            .unwrap_or_else(|problem| panic!("{problem:?}"));
    }

    assert_eq!(failed_requests(&engine), 0, "a run reports when it ends");
    assert!(engine.cancel_suspended());
    assert_eq!(failed_requests(&engine), 1, "{:?}", engine.reports());
}

/// The ancestry endpoint behind an HTTP server: roots for a query
/// without bindings, parents for the bindings of one.
#[cfg(feature = "http")]
fn ancestry(text: &str) -> String {
    let blocks = values_blocks(text);
    if blocks.is_empty() {
        return String::from("?r\n<urn:a>\n");
    }

    let mut body = String::from("?c\t?p\n");
    for iri in blocks.into_iter().flatten() {
        if let Some(parent) = parent_of(&iri) {
            body.push_str(&format!("<{iri}>\t<{parent}>\n"));
        }
    }

    body
}

/// Decodes a form-urlencoded value.
#[cfg(feature = "http")]
fn form_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => decoded.push(b' '),
            b'%' if index + 2 < bytes.len() => {
                let hex = std::str::from_utf8(&bytes[index + 1..index + 3]).unwrap_or("");
                decoded.push(u8::from_str_radix(hex, 16).unwrap_or(b'?'));
                index += 2;
            }
            byte => decoded.push(byte),
        }

        index += 1;
    }

    String::from_utf8_lossy(&decoded).into_owned()
}

/// A SPARQL endpoint on a loopback port,
/// responding to every request's query (a GET parameter or a POST form field)
/// with a function of its text.
#[cfg(feature = "http")]
fn serve_endpoint(respond: fn(&str) -> String) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let address = listener.local_addr().expect("an address");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { continue };
            let mut reader = BufReader::new(stream);
            let mut line = String::new();
            reader.read_line(&mut line).ok();
            let target = line.split_whitespace().nth(1).unwrap_or("").to_owned();
            let mut length = 0;
            loop {
                let mut header = String::new();
                if reader.read_line(&mut header).unwrap_or(0) == 0 || header.trim().is_empty() {
                    break;
                }
                if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
                    length = value.trim().parse().unwrap_or(0);
                }
            }

            let mut body = vec![0; length];
            reader.read_exact(&mut body).ok();
            let form = String::from_utf8_lossy(&body).into_owned();
            let parameters = target.split_once('?').map_or("", |(_, query)| query);
            let query = parameters
                .split('&')
                .chain(form.split('&'))
                .find_map(|pair| pair.strip_prefix("query="))
                .map(form_decode)
                .unwrap_or_default();
            let results = respond(&query);
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/tab-separated-values\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{results}",
                results.len()
            );
            reader.get_mut().write_all(response.as_bytes()).ok();
        }
    });
    format!("http://{address}/sparql")
}

/// A reasoning run is suspended in the fetch application for its responses:
/// the store reads as it is, a trace fails, `start_reason()` lists the same
/// requests again, and the responses continue the run where it was suspended.
#[test]
fn a_suspended_run_continues_at_its_application() {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, ANCESTORS);
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let Progress::Suspended(pending) = progress.clone() else {
        panic!("the fetch is suspended");
    };

    assert_eq!(pending.len(), 1, "{pending:?}");
    assert_eq!(engine.pending_requests(), pending);
    assert_eq!(
        values_blocks(&query_text(&pending[0].request)),
        vec![vec!["urn:a".to_owned()]]
    );

    assert_eq!(engine.row_count("anc").expect("readable"), 1);
    let fact = Fact::parse("anc(<urn:a>) .").expect("parses");
    let refused = engine.trace(&[fact]).expect_err("the run is unfinished");
    assert_eq!(refused.code(), codes::UNFINISHED, "{refused:?}");

    assert_eq!(
        engine
            .start_reason()
            .unwrap_or_else(|problem| panic!("{problem:?}")),
        progress,
        "the same requests, the same ids"
    );

    let endpoint = parents();
    endpoint
        .complete(&mut engine, progress)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("anc").expect("derived"), 4);
    assert_eq!(
        endpoint.queries().len(),
        4,
        "the pending request was sent once, then each new binding"
    );
}

/// A change to the store is refused while a run is suspended, and goes through once the run is
/// discarded: nothing advanced, so the next run requests the application's window again.
#[test]
fn a_change_is_refused_while_a_run_is_suspended() {
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, &format!("@input anc .\n{ANCESTORS}"));
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(matches!(progress, Progress::Suspended(_)), "{progress:?}");
    let refused = engine
        .add_rows("anc", vec![vec![DataValue::iri("urn:x")]])
        .expect_err("a run is suspended");
    assert_eq!(refused.code(), codes::METHOD_SUSPENDED, "{refused:?}");
    assert_eq!(
        refused.field("refused"),
        Some("giving facts"),
        "{refused:?}"
    );
    assert_eq!(
        engine.row_count("anc").expect("readable"),
        1,
        "nothing changed"
    );

    assert!(engine.cancel_suspended());
    assert!(
        engine.pending_requests().is_empty(),
        "the suspended run is gone"
    );
    engine
        .add_rows("anc", vec![vec![DataValue::iri("urn:x")]])
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let endpoint = parents();
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("anc").expect("derived"), 5);
    let first = values_blocks(&endpoint.queries()[0]);
    assert_eq!(
        first,
        vec![vec!["urn:a".to_owned(), "urn:x".to_owned()]],
        "the window was asked again, the new row with it"
    );
}

/// A client responding to no request at all.
struct Silent;

impl Client for Silent {
    fn fetch_all(
        &self,
        _requests: &[Request],
        _cancelled: &dyn Fn() -> bool,
    ) -> Option<Vec<Response>> {
        Some(Vec::new())
    }
}

/// A client giving fewer responses than requests fails the requests left over,
/// rather than having them sent again forever.
#[test]
fn a_client_giving_too_few_responses_fails_the_rest() {
    let mut engine = Engine::new();
    engine.set_remote_client(Some(Box::new(Silent)));
    let program = parse_into(
        &mut engine,
        r#"@import q from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?x WHERE { ?x <urn:p> ?y }" } . @output q ."#,
    );
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let problem = engine.reason().expect_err("no response came");
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");
    assert!(
        problem
            .field("reason")
            .is_some_and(|reason| reason.contains("no response")),
        "{problem:?}"
    );
}

/// A request the endpoint responds to only in part, as Virtuoso does at its row limit, splits
/// its `VALUES` block in halves like one it finds too large.
#[test]
fn requests_with_partial_responses_split_until_they_are_whole() {
    let endpoint = Responder::failing_endpoint(|text| {
        let blocks = values_blocks(text);
        if blocks[0].len() > 1 {
            return Err(Failure::partial(200, "it returns at most 1 rows"));
        }

        Ok(format!("?x\t?y\n<{}>\t<urn:seen>\n", blocks[0][0]))
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
@import seen(?x, ?y) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?x ?y WHERE { ?x <urn:p> ?y }"
} where item(?x) .
item(<urn:1>) . item(<urn:2>) .
@output seen .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("seen").expect("fetched"), 2);
    let sizes: Vec<usize> = endpoint
        .queries()
        .iter()
        .map(|text| values_blocks(text)[0].len())
        .collect();
    assert_eq!(sizes, vec![2, 1, 1], "halved");
}

/// A request the endpoint finds too large splits its `VALUES` block in halves until each fits,
/// and a single binding that is still too large fails the run.
#[test]
fn too_large_requests_split_until_they_fit() {
    let endpoint = Responder::failing_endpoint(|text| {
        let blocks = values_blocks(text);
        if blocks[0].len() > 1 {
            return Err(Failure::response(413, "Payload Too Large"));
        }

        Ok(format!("?x\t?y\n<{}>\t<urn:seen>\n", blocks[0][0]))
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
@import seen(?x, ?y) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?x ?y WHERE { ?x <urn:p> ?y }"
} where item(?x) .
item(<urn:1>) . item(<urn:2>) . item(<urn:3>) .
@output seen .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("seen").expect("fetched"), 3);
    let sizes: Vec<usize> = endpoint
        .queries()
        .iter()
        .map(|text| values_blocks(text)[0].len())
        .collect();
    assert_eq!(sizes, vec![3, 1, 2, 1, 1], "halved, then halved again");

    let endpoint =
        Responder::failing_endpoint(|_| Err(Failure::response(413, "Payload Too Large")));
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, ANCESTORS);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let problem = endpoint
        .serve(&mut engine, Engine::reason)
        .expect_err("one binding cannot shrink");
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");
    assert!(
        problem
            .field("reason")
            .is_some_and(|reason| reason.contains("413")),
        "{problem:?}"
    );
}

#[test]
fn cut_off_responses_split_until_they_fit() {
    // As Wikidata's endpoint does at its time limit: a success whose rows
    // end in the exception, here for every request of more than one binding.
    let endpoint = Responder::endpoint(|text| {
        let blocks = values_blocks(text);
        if blocks[0].len() > 1 {
            return String::from("?x\t?y\njava.util.concurrent.TimeoutException\n");
        }

        format!("?x\t?y\n<{}>\t<urn:seen>\n", blocks[0][0])
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
@import seen(?x, ?y) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?x ?y WHERE { ?x <urn:p> ?y }"
} where item(?x) .
item(<urn:1>) . item(<urn:2>) . item(<urn:3>) .
@output seen .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("seen").expect("fetched"), 3);
    let sizes: Vec<usize> = endpoint
        .queries()
        .iter()
        .map(|text| values_blocks(text)[0].len())
        .collect();
    assert_eq!(sizes, vec![3, 1, 2, 1, 1], "halved, then halved again");

    // A single binding cut off cannot shrink: the cut is the error.
    let endpoint =
        Responder::endpoint(|_| String::from("?c\t?p\njava.util.concurrent.TimeoutException\n"));
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, ANCESTORS);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let problem = endpoint
        .serve(&mut engine, Engine::reason)
        .expect_err("one binding cannot shrink");
    assert_eq!(problem.code(), codes::SPARQL_RESPONSE_CUT, "{problem:?}");
}

#[test]
fn responses_ending_partway_through_a_row_split_until_they_fit() {
    // As a connection closing early leaves a response: a success that stops
    // in the middle of a row, here for every request of more than one binding.
    let endpoint = Responder::endpoint(|text| {
        let blocks = values_blocks(text);
        let rows: String = blocks[0]
            .iter()
            .map(|iri| format!("<{iri}>\t<urn:seen>\n"))
            .collect();
        if blocks[0].len() > 1 {
            return format!("?x\t?y\n{}", &rows[..rows.len() / 2 + 3]);
        }

        format!("?x\t?y\n{rows}")
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
@import seen(?x, ?y) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?x ?y WHERE { ?x <urn:p> ?y }"
} where item(?x) .
item(<urn:1>) . item(<urn:2>) . item(<urn:3>) . item(<urn:4>) .
@output seen .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    // Every binding's row, none lost to a cut.
    assert_eq!(engine.row_count("seen").expect("fetched"), 4);
    assert!(
        endpoint
            .queries()
            .iter()
            .any(|text| values_blocks(text)[0].len() == 1),
        "the cut requests were halved"
    );
}

/// A warning about the fetches of an import that the SPARQL rewrite made names the written
/// import that it reads a part of, points at that import, and names nothing that the transformation
/// made.
#[test]
fn a_failed_fetch_of_a_rewritten_rule_names_the_written_import() {
    let endpoint = Responder::failing_endpoint(|text| {
        if values_blocks(text)
            .concat()
            .iter()
            .any(|iri| iri == "urn:b")
        {
            return Err(Failure::response(503, "Service Unavailable"));
        }

        let mut body = String::from("?c\t?p\n");
        for iri in values_blocks(text).into_iter().flatten() {
            if let Some(parent) = parent_of(&iri) {
                body.push_str(&format!("<{iri}>\t<{parent}>\n"));
            }
        }

        Ok(body)
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        &ANCESTORS_GENERIC.replace(
            "endpoint: <http://example.org/sparql>,",
            "endpoint: <http://example.org/sparql>, on_error: warn,",
        ),
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let warnings: Vec<_> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::REQUESTS_FAILED)
        .collect();
    let [warning] = warnings.as_slice() else {
        panic!("one warning: {:?}", engine.reports());
    };
    assert_eq!(warning.field("predicate"), Some("triple"));
    let lines: Vec<u32> = warning
        .labels()
        .iter()
        .filter_map(|label| label.location.as_ref().map(|location| location.line))
        .collect();
    assert_eq!(lines, [2], "the import of `triple` begins on line 2");
    let shown = format!("{warning:?}");
    assert!(
        !shown.contains("_query") && !shown.contains("_bindings"),
        "a transformation's predicate shows: {shown}"
    );
}

/// Under `on_error: warn`, a bound import keeps the solutions of the
/// requests that succeeded, never asks a failed request's bindings
/// again, and warns once with the counts.
/// The warning goes with the derived facts, and the run that fetches again warns again.
#[test]
fn failed_requests_under_warn_keep_what_arrived() {
    let endpoint = Responder::failing_endpoint(|text| {
        if values_blocks(text)
            .concat()
            .iter()
            .any(|iri| iri == "urn:b")
        {
            return Err(Failure::response(503, "Service Unavailable"));
        }

        let mut body = String::from("?c\t?p\n");
        for iri in values_blocks(text).into_iter().flatten() {
            if let Some(parent) = parent_of(&iri) {
                body.push_str(&format!("<{iri}>\t<{parent}>\n"));
            }
        }

        Ok(body)
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        &ANCESTORS.replace(
            "endpoint: <http://example.org/sparql>,",
            "endpoint: <http://example.org/sparql>, on_error: warn,",
        ),
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let mut ancestors = engine.rows("anc").expect("derived");
    ancestors.sort();
    assert_eq!(
        ancestors,
        ["urn:a", "urn:b"]
            .map(|iri| vec![DataValue::iri(iri)])
            .to_vec()
    );
    let warnings: Vec<_> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::REQUESTS_FAILED)
        .collect();
    let [warning] = warnings.as_slice() else {
        panic!("one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.field("failed"), Some("1"));
    assert_eq!(warning.field("sent"), Some("2"));
    assert_eq!(warning.field("unasked"), Some("1"));

    // The failed binding is not asked again.
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(endpoint.queries().len(), 2);

    let warned = |engine: &Engine| {
        engine
            .reports()
            .iter()
            .filter(|report| report.code() == codes::REQUESTS_FAILED)
            .count()
    };
    engine
        .discard_derived_facts()
        .expect("the engine has a program");
    assert_eq!(warned(&engine), 0);
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(warned(&engine), 1);
}

/// Imports whose failures are handled differently are not merged into
/// one query.
#[test]
fn imports_merge_only_under_one_failure_behavior() {
    let source = |second: &str| {
        format!(
            r#"
@import t from sparql {{ endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?o WHERE {{ ?s <urn:p> ?o }}" }} .
@import u from sparql {{ endpoint: <http://example.org/sparql>, {second}
    query: "SELECT ?s ?o WHERE {{ ?s <urn:q> ?o }}" }} .
item(<urn:1>) .
r(?x, ?z) :- item(?x), t(?x, ?y), u(?y, ?z) .
@output r .
"#
        )
    };
    let queries = |second: &str| {
        let endpoint = Responder::endpoint(|_| String::from("?x\t?z\n"));
        let mut engine = Engine::new();
        let program = parse_into(&mut engine, &source(second));
        endpoint
            .serve(&mut engine, |engine| engine.set_program(program))
            .unwrap_or_else(|problem| panic!("{problem:?}"));
        endpoint
            .serve(&mut engine, Engine::reason)
            .unwrap_or_else(|problem| panic!("{problem:?}"));
        endpoint.queries().len()
    };
    assert_eq!(queries(""), 1, "one endpoint, one query");
    assert_eq!(queries("on_error: fail,"), 1, "fail is the default");
    assert!(queries("on_error: warn,") > 1, "the behaviors keep apart");
}

/// A run whose responses the test passes to `resume` ends with the same store as a run whose
/// client fetches over HTTP, for unbound and bound imports, and the `sparql` transformation's
/// rewrites alike.
#[cfg(feature = "http")]
#[test]
fn a_run_resumed_with_responses_ends_as_a_run_over_http() {
    let endpoint_url = serve_endpoint(ancestry);
    let source = format!(
        r#"
@import root from sparql {{ endpoint: <{endpoint_url}>,
    query: "SELECT ?r WHERE {{ ?r <urn:root> ?t }}" }} .
@import parent(?c, ?p) from sparql {{ endpoint: <{endpoint_url}>,
    query: "SELECT ?c ?p WHERE {{ ?c <urn:parent> ?p }}" }} where anc(?c) .
@import triple from sparql {{ endpoint: <{endpoint_url}>,
    query: "SELECT ?s ?p ?o WHERE {{ ?s ?p ?o }}" }} .
anc(?r) :- root(?r) .
anc(?p) :- parent(?c, ?p) .
desc(?c) :- anc(?p), triple(?c, <urn:parent>, ?p) .
@output root . @output anc . @output parent . @output desc .
"#
    );
    let store = |engine: &mut Engine| {
        let mut rows = Vec::new();
        for predicate in ["root", "anc", "parent", "desc"] {
            let mut table = engine.rows(predicate).expect("stored");
            table.sort();
            rows.push((predicate, table));
        }

        rows
    };

    let mut over_http = Engine::new();
    let program = parse_into(&mut over_http, &source);
    over_http
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    over_http
        .reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let mut suspended = Engine::new();
    suspended.set_remote_client(None);
    let program = parse_into(&mut suspended, &source);
    let responder = Responder::endpoint(ancestry);
    suspended
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = suspended
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    responder
        .complete(&mut suspended, progress)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let expected = store(&mut suspended);
    assert_eq!(store(&mut over_http), expected);
    assert_eq!(
        expected[1].1.len(),
        4,
        "the ancestry was followed: {expected:?}"
    );
    assert_eq!(
        expected[3].1.len(),
        3,
        "the rewritten rule ran: {expected:?}"
    );
}

/// The ancestor program whose bound import warns under `on_error: warn`, and its endpoint,
/// which fails each request that asks for `urn:b`.
fn warning_ancestors(engine: &mut Engine) -> (Responder, nemo::model::Program) {
    let endpoint = Responder::failing_endpoint(|text| {
        if values_blocks(text)
            .concat()
            .iter()
            .any(|iri| iri == "urn:b")
        {
            return Err(Failure::response(503, "Service Unavailable"));
        }

        let mut body = String::from("?c\t?p\n");
        for iri in values_blocks(text).into_iter().flatten() {
            if let Some(parent) = parent_of(&iri) {
                body.push_str(&format!("<{iri}>\t<{parent}>\n"));
            }
        }

        Ok(body)
    });
    let program = parse_into(
        engine,
        &ANCESTORS.replace(
            "endpoint: <http://example.org/sparql>,",
            "endpoint: <http://example.org/sparql>, on_error: warn,",
        ),
    );
    (endpoint, program)
}

/// Returns the number of warnings about failed requests among the engine's reports.
fn failed_request_warnings(engine: &Engine) -> usize {
    engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::REQUESTS_FAILED)
        .count()
}

/// A change of a setting that keeps the rows that the fetches of a bound import gave
/// keeps the warning about their failed requests.
#[test]
fn a_setting_keeps_the_warning_of_the_fetches_whose_rows_it_keeps() {
    let mut engine = Engine::new();
    let (endpoint, program) = warning_ancestors(&mut engine);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(failed_request_warnings(&engine), 1);

    let transformations = engine.program_transformations().clone();
    engine
        .set_program_transformations(transformations)
        .expect("the program takes the transformations");
    assert_eq!(engine.rows("anc").expect("derived").len(), 2);
    assert_eq!(failed_request_warnings(&engine), 1);

    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(endpoint.queries().len(), 2, "nothing is fetched again");
    assert_eq!(failed_request_warnings(&engine), 1);
}

/// The warning about the failed requests of a bound import goes with the rows that its
/// fetches gave, when a run drops them to fetch again.
#[test]
fn the_warning_of_fetches_goes_with_their_rows() {
    let mut engine = Engine::new();
    let (endpoint, program) = warning_ancestors(&mut engine);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(failed_request_warnings(&engine), 1);

    // The ancestors start at `urn:c`, whose requests succeed:
    // the run drops the rows that the import fetched for `urn:a` and `urn:b`.
    let program = parse_into(
        &mut engine,
        &ANCESTORS
            .replace(
                "endpoint: <http://example.org/sparql>,",
                "endpoint: <http://example.org/sparql>, on_error: warn,",
            )
            .replace("anc(<urn:a>) .", "anc(<urn:c>) ."),
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.rows("anc").expect("derived").len(), 2);
    assert_eq!(
        failed_request_warnings(&engine),
        0,
        "{:?}",
        engine.reports()
    );
}

/// The warning about the failed requests of a bound import goes when a replacement rebuilds
/// the import's predicate, with the rows that its fetches gave.
#[test]
fn the_warning_of_fetches_goes_with_a_rebuilt_import() {
    let mut engine = Engine::new();
    let (endpoint, program) = warning_ancestors(&mut engine);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(failed_request_warnings(&engine), 1);

    // The import's query changes, so the replacement rebuilds `parent`.
    let program = parse_into(
        &mut engine,
        &ANCESTORS
            .replace(
                "endpoint: <http://example.org/sparql>,",
                "endpoint: <http://example.org/sparql>, on_error: warn,",
            )
            .replace("?c <urn:parent> ?p }", "?c <urn:parent> ?p . }"),
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        failed_request_warnings(&engine),
        0,
        "{:?}",
        engine.reports()
    );

    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        failed_request_warnings(&engine),
        1,
        "{:?}",
        engine.reports()
    );
}
