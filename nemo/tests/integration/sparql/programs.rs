//! Programs with SPARQL imports from check to report: replacements and extensions, declarations,
//! stratification, failed fetches, warnings, and the predicates they list and store.

use nemo::{
    codes,
    engine::{Engine, PredicateRole, PredicateSelection, remote::Failure},
};
use nemo_physical::value::DataValue;

use crate::common::{Responder, arities, extend_with, one_error, parse_into, roles};

use super::{
    ANCESTORS, ANCESTORS_GENERIC, generic_ancestors, parents, parents_generic, values_blocks,
};

/// A replacement projecting a bound import differently gives its fetch a
/// scratch table of the new width.
#[test]
fn replacements_give_a_bound_import_a_scratch_of_its_width() {
    let fetcher = Responder::endpoint(|text| {
        let wide = text.contains("SELECT ?x ?y");
        let mut body = String::from(if wide { "?x\t?y\n" } else { "?x\n" });
        for iri in values_blocks(text).into_iter().flatten() {
            if wide {
                body.push_str(&format!("<{iri}>\t<urn:y>\n"));
            } else {
                body.push_str(&format!("<{iri}>\n"));
            }
        }

        body
    });
    let wide = r#"
        @import q(?x, ?y) from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?x ?y WHERE { ?x <urn:p> ?y }"
        } where b(?x) .
        b(<urn:a>) .
        r(?y) :- q(?x, ?y) .
        @output r .
    "#;
    let narrow = r#"
        @import q(?x) from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?x WHERE { ?x <urn:p> ?y }"
        } where b(?x) .
        b(<urn:a>) .
        r(?x) :- q(?x) .
        @output r .
    "#;
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, wide);
    fetcher
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("r").expect("derived"),
        vec![vec![DataValue::iri("urn:y")]]
    );
    let program = parse_into(&mut engine, narrow);
    fetcher
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("r").expect("derived"),
        vec![vec![DataValue::iri("urn:a")]]
    );
}

/// A negated remote atom is not bound by a local group that depends on
/// the rule's head: the program still stratifies, and the atom is
/// fetched by its own pattern.
#[test]
fn negated_remote_atoms_do_not_close_a_negative_cycle() {
    let fetcher = Responder::endpoint(|_| String::from("?s\t?z\n"));
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
        @import t from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
        } .
        edge(<urn:a>, <urn:b>) . edge(<urn:b>, <urn:c>) .
        reach(<urn:a>) .
        reach(?y) :- reach(?x), edge(?x, ?y), ~t(?y, <urn:blocked>, ?z) .
        @output reach .
        "#,
    );
    fetcher
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("reach").expect("derived"), 3);
}

/// A declaration on an import the SPARQL rewrite specializes is refused like on the import
/// itself, since its columns hold any term an endpoint returns.
#[test]
fn rewritten_imports_carry_their_declarations() {
    let mut checker = Engine::new();
    let problems = checker
        .check_program_text(
            "declared.rls",
            r#"
        @declare t(s: iri, p: iri, o: iri) .
        @import t from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
        } .
        known(?o) :- t(<urn:a>, <urn:knows>, ?o) .
        @output known .
        "#,
        )
        .into_diagnostics();
    assert!(
        problems
            .iter()
            .any(|problem| problem.code() == codes::IMPORT_OUTSIDE_DECLARATION),
        "{problems:?}"
    );
}

/// An extension's rules over the loaded program's imports are rewritten
/// in its scope: the import the loaded rewrite took out comes back for
/// them, fresh names avoid the loaded ones, and each rule reads its own
/// query.
#[test]
fn extensions_rewrite_in_the_scope_of_the_loaded_program() {
    let fetcher = Responder::endpoint(|text| {
        let mut body = String::from("?o\n");
        if text.contains("<urn:a>") {
            body.push_str("<urn:1>\n");
        }
        if text.contains("<urn:b>") {
            body.push_str("<urn:2>\n");
        }

        body
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"
        @import t from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
        } .
        next(?o) :- t(<urn:a>, <urn:p>, ?o) .
        @output next .
        "#,
    );
    fetcher
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let extension = parse_into(
        &mut engine,
        "other(?o) :- t(<urn:b>, <urn:p>, ?o) . @output other .",
    );
    fetcher
        .serve(&mut engine, |engine| extend_with(engine, extension))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(
        engine.rows("next").expect("derived"),
        vec![vec![DataValue::iri("urn:1")]]
    );
    assert_eq!(
        engine.rows("other").expect("derived"),
        vec![vec![DataValue::iri("urn:2")]]
    );
}

/// A failed application, an endpoint that responds with an error, is reported,
/// and the program stays loaded for the next attempt.
/// An import that no output needs is not fetched: not one that nothing reads,
/// whether the program has rules or not, and not one that only a rule that no output needs
/// reads.
/// Declared an output, the import is fetched at load.
#[test]
fn an_import_that_no_output_needs_is_not_fetched() {
    let import = r#"
        @import t from sparql {
            endpoint: <http://example.org/sparql>,
            query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
        } .
    "#;
    let refusing =
        || Responder::failing_endpoint(|_| Err(Failure::response(503, "the endpoint is down")));
    for rules in [
        "",
        "q(1) . p(?x) :- q(?x) .",
        "q(1) . p(?x) :- q(?x) . r(?s) :- t(?s, <urn:name>, ?o) . @output p .",
    ] {
        let endpoint = refusing();
        let mut engine = Engine::new();
        let program = parse_into(&mut engine, &format!("{import}{rules}"));
        endpoint
            .serve(&mut engine, |engine| engine.set_program(program))
            .unwrap_or_else(|problem| panic!("{rules:?}: nothing is fetched: {problem:?}"));
        endpoint
            .serve(&mut engine, Engine::reason)
            .unwrap_or_else(|problem| panic!("{rules:?}: nothing is fetched: {problem:?}"));
        assert!(endpoint.seen().is_empty(), "{rules:?}");
        let refusal = engine.rows("t").expect_err("the import is not loaded");
        assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL, "{rules:?}");
    }

    let endpoint = refusing();
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, &format!("{import}@output t ."));
    let Err(problem) = endpoint.serve(&mut engine, |engine| {
        engine
            .set_program(program)
            .map_err(one_error)
            .and_then(|()| engine.reason())
    }) else {
        panic!("the fetch fails");
    };
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");
}

/// What no output needs is left out before the rules are rewritten to ask the endpoint,
/// so an import that no output needs and whose `where` clause reads another import
/// does not keep the rules over that one from asking for just what they look up.
#[test]
fn an_import_that_no_output_needs_has_no_other_fetched_whole() {
    let unneeded = r#"
@import named(?s, ?n) from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?n WHERE { ?s <urn:name> ?n }"
} where triple(?s, _, _) .
"#;
    let endpoint = parents_generic();
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, &format!("{ANCESTORS_GENERIC}{unneeded}"));
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("anc").expect("an output"), 4);
    let queries = endpoint.queries();
    assert!(
        queries.iter().all(|query| !values_blocks(query).is_empty()),
        "{queries:?}"
    );
}

#[test]
fn a_failed_fetch_keeps_the_program() {
    let refusing =
        Responder::failing_endpoint(|_| Err(Failure::response(503, "the endpoint is down")));
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, ANCESTORS);
    refusing
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let problem = refusing
        .serve(&mut engine, Engine::reason)
        .expect_err("the fetch fails");
    assert_eq!(problem.code(), codes::UNFETCHABLE, "{problem:?}");

    // The import that the label points at starts the second line of the registered text.
    let location = problem.location().expect("the import is labeled");
    assert_eq!(
        (location.source.as_deref(), location.line, location.column),
        (Some("test.rls"), 2, 1),
        "{problem:?}"
    );
    assert!(
        problem
            .field("reason")
            .is_some_and(|reason| reason.contains("503")),
        "{problem:?}"
    );
    assert!(
        engine.pending_requests().is_empty(),
        "a failed run leaves no suspension"
    );
    assert!(
        !engine.compiled_rules().is_empty(),
        "the program is still loaded"
    );
    let again = refusing
        .serve(&mut engine, Engine::reason)
        .expect_err("the fetch fails again");
    assert_eq!(again.code(), codes::UNFETCHABLE, "{again:?}");
    parents()
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("anc").expect("derived"), 4);
}

#[test]
fn a_warning_a_binding_rule_copies_is_reported_once() {
    let mut engine = Engine::new();
    let endpoint = parents_generic();
    let program = parse_into(
        &mut engine,
        r#"
@import triple from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
} .
word("a") . value(1) .
dead(?x, ?y) :- word(?x), value(?x), triple(?x, <urn:parent>, ?y) .
@output dead .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| {
            engine
                .set_program(program)
                .map_err(one_error)
                .and_then(|()| engine.reason())
        })
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let warnings: Vec<_> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::NEVER_FIRES)
        .collect();
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    let json = format!("{warnings:?}");
    assert!(!json.contains("_bindings"), "{json}");
}

#[test]
fn an_import_matched_at_its_endpoint_is_listed_but_not_stored() {
    let mut engine = generic_ancestors();
    assert_eq!(arities(&engine), [("anc".into(), 1), ("triple".into(), 3)]);
    assert_eq!(
        roles(&engine),
        [
            ("anc".into(), PredicateRole::Intensional),
            ("triple".into(), PredicateRole::Extensional),
        ]
    );
    let refusal = engine.rows("triple").expect_err("triple is not stored");
    assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL);
    assert_eq!(
        refusal.message(),
        "`triple` is not kept in full: its facts are fetched from the endpoint as the rules \
         ask for them, and are not kept"
    );
    assert_eq!(
        refusal.hints(),
        ["declare it `@output`, or have the engine keep it and reason again"]
    );

    // The fetched bindings live under hidden names and count toward
    // neither figure.
    assert_eq!(
        (engine.input_fact_count(), engine.derived_fact_count()),
        (1, 3)
    );
}

/// An import that the engine is told to keep is fetched by its written query and stored
/// whole, instead of being asked for the bindings the rules need.
#[test]
fn a_kept_import_is_fetched_whole() {
    let endpoint = Responder::endpoint(|text| {
        assert!(!text.contains("VALUES"), "{text}");
        String::from(
            "?s\t?p\t?o\n\
             <urn:a>\t<urn:parent>\t<urn:b>\n\
             <urn:b>\t<urn:parent>\t<urn:c>\n\
             <urn:x>\t<urn:name>\t\"x\"\n",
        )
    });
    let mut engine = Engine::new();
    engine
        .keep_predicates(PredicateSelection::Extensional)
        .expect("no program is loaded");
    let program = parse_into(&mut engine, ANCESTORS_GENERIC);
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    assert_eq!(engine.row_count("triple").expect("kept in full"), 3);
    assert_eq!(engine.row_count("anc").expect("derived"), 3);
}

#[test]
fn a_derived_predicate_a_fold_imports_is_stored_whole() {
    let fetcher = Responder::endpoint(|text| {
        assert!(text.starts_with("SELECT ?e ?t"), "{text}");
        String::from("?e\t?t\n<urn:x>\t<urn:Event>\n<urn:y>\t<urn:Event>\n")
    });
    let mut engine = Engine::new();
    let endpoint = fetcher;
    let program = parse_into(
        &mut engine,
        r#"
@import triple from sparql {
    endpoint: <http://example.org/sparql>,
    query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }"
} .
event(?e, ?t) :- triple(?e, <urn:type>, ?t) .
kind(?t) :- event(_, ?t) .
@output kind .
"#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    // `kind` reads one column of `event`, and the import standing for
    // its rule still stores both.
    let mut events = engine.rows("event").expect("kept in full");
    events.sort();
    assert_eq!(
        events,
        [
            vec![DataValue::iri("urn:x"), DataValue::iri("urn:Event")],
            vec![DataValue::iri("urn:y"), DataValue::iri("urn:Event")],
        ]
    );
    assert_eq!(
        roles(&engine),
        [
            ("event".into(), PredicateRole::Intensional),
            ("kind".into(), PredicateRole::Intensional),
            ("triple".into(), PredicateRole::Extensional),
        ]
    );
    assert_eq!(
        (engine.input_fact_count(), engine.derived_fact_count()),
        (0, 3)
    );
}

#[test]
fn an_import_the_transformation_answers_at_its_endpoint_is_checked_as_written() {
    // The transformation queries `triple` at its endpoint and removes the import,
    // whose options are still checked.
    let source = ANCESTORS_GENERIC.replace(
        "?s ?p ?o WHERE { ?s ?p ?o }\"",
        "?s ?p ?o WHERE { ?s ?p ?o }\",\n    batch: 0",
    );
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, &source);
    let checked = engine.check_program(program.clone()).into_diagnostics();
    assert!(
        checked
            .iter()
            .any(|problem| problem.code() == codes::BATCH_NOT_A_COUNT),
        "{checked:?}"
    );
    let problem = one_error(
        engine
            .set_program(program)
            .expect_err("the option is refused"),
    );
    assert_eq!(problem.code(), codes::BATCH_NOT_A_COUNT, "{problem:?}");
    assert_eq!(problem.labels().len(), 1, "{problem:?}");
}

#[test]
fn a_rewritten_program_reports_what_reading_finds() {
    // The file's width is found by reading it, in a program the transformation
    // rewrote.
    let source = format!(
        "{ANCESTORS_GENERIC}@import extra from csv {{ resource: \"missing.csv\" }} .\n\
         @output extra .\n"
    );
    let mut engine = Engine::new();
    let program = parse_into(&mut engine, &source);
    engine
        .set_program(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let problem = engine.reason().expect_err("the file is missing");
    assert_eq!(problem.code(), codes::UNREADABLE, "{problem:?}");
}

/// An extension of a program that the SPARQL transformation rewrote is judged on the statements as
/// written, and the stored imports of the rewritten program stay as they are.
#[test]
fn an_extension_after_the_rewrite_keeps_the_stored_imports() {
    let fetcher = Responder::endpoint(|text| {
        if text.contains("?s ?p ?o") || text.starts_with("SELECT ?s") {
            String::from("?s\t?p\t?o\n")
        } else {
            String::from("?o\n<urn:1>\n")
        }
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"@import t from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
next(?o) :- t(<urn:a>, <urn:p>, ?o) .
subject(?s) :- t(?s, _, _) .
@output next, subject ."#,
    );
    fetcher
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let extension = parse_into(&mut engine, "other(1) .");
    fetcher
        .serve(&mut engine, |engine| extend_with(engine, extension))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    fetcher
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert_eq!(engine.row_count("next").expect("derived"), 1);
}

/// A predicate that the written program derives stays readable when the SPARQL transformation folds
/// its rule into an import, since the filter transformation leaves it whole.
#[test]
fn a_folded_derived_predicate_stays_readable() {
    let endpoint = Responder::endpoint(|text| {
        if text.starts_with("SELECT ?e ?t") || text.contains("?t") {
            String::from("?e\t?t\n<urn:x>\t<urn:Event>\n<urn:y>\t<urn:Other>\n")
        } else {
            String::from("?s\t?p\t?o\n")
        }
    });
    let mut engine = Engine::new();
    let program = parse_into(
        &mut engine,
        r#"@import triple from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
typed(?e, ?t) :- triple(?e, <urn:type>, ?t) .
event(?e) :- typed(?e, <urn:Event>) .
@output event ."#,
    );
    endpoint
        .serve(&mut engine, |engine| engine.set_program(program))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    endpoint
        .serve(&mut engine, Engine::reason)
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    assert_eq!(engine.row_count("event").expect("derived"), 1);
    let typed = engine
        .rows("typed")
        .expect("a derived predicate is readable");
    assert_eq!(typed.len(), 2, "{typed:?}");
}
