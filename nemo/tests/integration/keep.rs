//! What the engine keeps beside the program's outputs:
//! the predicates that [keep_predicates](Engine::keep_predicates) selects,
//! before the program is set or after, and the `@input` predicates.

use nemo::{
    codes,
    engine::{Engine, PredicateSelection, remote::Progress},
};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::DataValue,
};

use crate::common::{Responder, count, one_error, parse, rows};

/// Returns the selection of the predicates with the given names.
fn named(names: &[&str]) -> PredicateSelection {
    PredicateSelection::Named(names.iter().map(|&name| name.to_owned()).collect())
}

/// A `keep_predicates` after the load stores what the load left out for the selected predicates,
/// and the next run derives the rest:
/// a rule and a fact that no output needs, an import that no output needs,
/// an import stored without a column that no rule reads,
/// and an import stored without the rows that no rule can use.
#[test]
fn a_keep_after_the_load_brings_back_what_the_load_left_out() {
    let mut engine = Engine::new();
    engine
        .register_resource("spare.csv", b"1\n3\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("wide.csv", b"1,a\n1,b\n2,c\n".to_vec())
        .expect("the engine has no program");
    engine
        .register_resource("narrow.csv", b"1,5\n2,7\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import spare from csv { resource: "spare.csv", format: (int) } .
               @import wide from csv { resource: "wide.csv", format: (int, string) } .
               @import narrow from csv { resource: "narrow.csv", format: (int, int) } .
               base(1) . base(2) .
               left(?x) :- base(?x), spare(?x) .
               q(?x) :- wide(?x, _), narrow(?x, 5) .
               @output q ."#,
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    for predicate in ["left", "base", "spare", "wide", "narrow"] {
        let refusal = engine.rows(predicate).expect_err("it is not kept in full");
        assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL, "{predicate}");
        assert_eq!(
            refusal.hints(),
            ["declare it `@output`, or have the engine keep it and reason again"],
            "{predicate}"
        );
    }

    engine
        .keep_predicates(named(&["left", "spare", "wide", "narrow"]))
        .expect("the resources are read");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "left"), ["1"]);
    assert_eq!(
        rows(&mut engine, "base"),
        ["1", "2"],
        "the kept rule needs it"
    );
    assert_eq!(rows(&mut engine, "spare"), ["1", "3"]);
    assert_eq!(rows(&mut engine, "wide"), ["1,\"a\"", "1,\"b\"", "2,\"c\""]);
    assert_eq!(rows(&mut engine, "narrow"), ["1,5", "2,7"]);
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// A `keep_predicates` that is refused changes nothing and selects nothing:
/// the program reads as before, and a replacement leaves the import out again.
#[test]
fn a_refused_keep_selects_nothing() {
    let source = r#"@import p from csv { resource: "p.csv", format: (int) } .
                    @import r from csv { resource: "https://example.org/r.csv" } .
                    q(?x) :- r(?x) .
                    @output q ."#;
    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program is set");
    let progress = engine.start_reason().expect("the run is suspended");
    assert!(matches!(progress, Progress::Suspended(_)), "{progress:?}");

    let refused = one_error(
        engine
            .keep_predicates(named(&["p"]))
            .expect_err("a run is suspended"),
    );
    assert_eq!(refused.code(), codes::METHOD_SUSPENDED, "{refused:?}");
    assert!(engine.cancel_suspended());
    engine
        .set_program(parse(source))
        .expect("the program is replaced");
    let refusal = engine.rows("p").expect_err("p is still left out");
    assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL);
}

/// The run after a `keep_predicates` reports what it finds in the data that it reads,
/// and the `keep_predicates` does not report again the warnings about the statements,
/// which setting the program reported.
#[test]
fn a_keep_reports_only_what_its_run_reads() {
    let reported =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let mut engine = Engine::new();
    engine
        .register_resource("odd.csv", b"1\nx\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import odd from csv { resource: "odd.csv", format: (int) } .
               q(1) .
               never(?x) :- q(?x), STRLEN(?x) > 2 .
               @output q, never ."#,
        ))
        .expect("the import is not read");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        reported(&engine),
        [codes::NEVER_FIRES, codes::DROPPED_DERIVATIONS]
    );

    engine
        .keep_predicates(named(&["odd"]))
        .expect("the predicate is kept");
    // Staging the program again replaces the reports about it.
    // The warning about the derivations that the first run dropped stays with the facts.
    assert_eq!(
        reported(&engine),
        [codes::DROPPED_DERIVATIONS, codes::NEVER_FIRES]
    );
    engine.reason().expect("the import is read, but for a row");
    assert_eq!(
        reported(&engine),
        [
            codes::DROPPED_DERIVATIONS,
            codes::NEVER_FIRES,
            codes::MALFORMED_ROWS
        ]
    );
    assert_eq!(rows(&mut engine, "odd"), ["1"]);
}

/// A `keep_predicates` leaves the imports that the selected predicates need to the next run,
/// which is suspended for their remote resources like any run.
/// The selection outlasts a run that is discarded.
#[test]
fn a_keep_leaves_the_imports_to_the_next_run() {
    let source = r#"@import p from csv { resource: "https://example.org/p.csv", format: (int) } .
                    q(1) .
                    @output q ."#;
    let canned = Responder::canned(&[("https://example.org/p.csv", "1\n2\n")]);
    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program is set");
    engine.reason().expect("no output needs the import");

    engine
        .keep_predicates(named(&["p"]))
        .expect("the import is not read");
    let progress = engine.start_reason().expect("the run is suspended");
    assert!(matches!(progress, Progress::Suspended(_)), "{progress:?}");
    assert_eq!(count(&mut engine, "q"), 1, "the program's facts are stored");
    let refused = one_error(
        engine
            .keep_predicates(PredicateSelection::All)
            .expect_err("a run is suspended"),
    );
    assert_eq!(refused.code(), codes::METHOD_SUSPENDED, "{refused:?}");
    assert_eq!(
        refused.field("refused"),
        Some("keeping predicates"),
        "{refused:?}"
    );

    assert!(engine.cancel_suspended());
    let progress = engine.start_reason().expect("the run is suspended");
    canned
        .complete(&mut engine, progress)
        .expect("the import is read");
    assert_eq!(rows(&mut engine, "p"), ["1", "2"]);
}

/// An `@input` predicate is kept though no output needs it, with its facts and its rules,
/// so that the rows given to it are stored and can be read.
#[test]
fn an_input_predicate_is_kept_though_no_output_needs_it() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@input given .
             given(1) .
             given(?x) :- seed(?x) .
             seed(2) .
             a(0) .
             @output a .",
        ))
        .expect("the program loads");
    engine
        .add_rows("given", [vec![DataValue::integer(3)]])
        .expect("the predicate takes rows");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "given"), ["1", "2", "3"]);
    assert_eq!(rows(&mut engine, "a"), ["0"]);
}
