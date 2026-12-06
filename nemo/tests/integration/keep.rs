//! What the engine keeps beside the program's outputs:
//! the predicates that [keep_predicates](Engine::keep_predicates) selects,
//! before a load or after it, and the `@input` predicates.

use std::time::Duration;

use nemo::{
    codes,
    engine::{Engine, PredicateSelection, remote::Progress},
};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::DataValue,
};

use crate::common::{Responder, count, parse, rows};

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
    engine.set_resource("spare.csv", b"1\n3\n".to_vec());
    engine.set_resource("wide.csv", b"1,a\n1,b\n2,c\n".to_vec());
    engine.set_resource("narrow.csv", b"1,5\n2,7\n".to_vec());
    engine
        .load(parse(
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

/// A `keep_predicates` that fails changes nothing and selects nothing:
/// the loaded program reads as before, and a replacement leaves the import out again.
#[test]
fn a_keep_that_fails_selects_nothing() {
    let source = r#"@import p from csv { resource: "missing.csv", format: (int) } .
                    q(1) .
                    @output q ."#;
    let mut engine = Engine::new();
    engine.load(parse(source)).expect("the import is not read");
    engine.reason().expect("reasoning reaches the fixpoint");

    engine
        .keep_predicates(named(&["p"]))
        .expect_err("the import's file is missing");
    assert_eq!(count(&mut engine, "q"), 1);
    let refusal = engine.rows("p").expect_err("p is still left out");
    assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL);
    engine
        .replace(parse(source))
        .expect("nothing is selected, so the import is not read");
}

/// A `keep_predicates` reports what it finds in the data that it reads,
/// and not again the warnings about the statements, which the load reported.
#[test]
fn a_keep_reports_only_what_it_reads() {
    let reported =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let mut engine = Engine::new();
    engine.set_resource("odd.csv", b"1\nx\n".to_vec());
    engine
        .load(parse(
            r#"@import odd from csv { resource: "odd.csv", format: (int) } .
               q(1) .
               never(?x) :- q(?x), STRLEN(?x) > 2 .
               @output q, never ."#,
        ))
        .expect("the import is not read");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(reported(&engine), [codes::NEVER_FIRES]);

    engine
        .keep_predicates(named(&["odd"]))
        .expect("the import is read, but for a row");
    assert_eq!(
        reported(&engine),
        [codes::NEVER_FIRES, codes::MALFORMED_ROWS]
    );
    assert_eq!(rows(&mut engine, "odd"), ["1"]);
}

/// A `keep_predicates` gives the parameters the values that the load gave them,
/// as an extension does, so a value that depends on the instant of the load stays.
#[test]
fn a_keep_evaluates_no_parameter_again() {
    let mut engine = Engine::new();
    engine
        .load(parse(
            "@parameter $loaded = NOW() .
             at($loaded) .
             spare(1) .
             @output at .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let at = rows(&mut engine, "at");

    std::thread::sleep(Duration::from_millis(5));
    engine
        .keep_predicates(named(&["spare"]))
        .expect("the fact is stored");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "at"), at);
    assert_eq!(rows(&mut engine, "spare"), ["1"]);
}

/// A `keep_predicates` is suspended for the remote resources that the loaded program must now read,
/// with the loaded program unchanged.
/// Discarding it withdraws its selection, and resuming it stores the import.
#[test]
fn a_keep_is_suspended_for_remote_resources_like_an_extension() {
    let source = r#"@import p from csv { resource: "https://example.org/p.csv", format: (int) } .
                    q(1) .
                    @output q ."#;
    let canned = Responder::canned(&[("https://example.org/p.csv", "1\n2\n")]);
    let mut engine = Engine::new();
    engine.load(parse(source)).expect("the import is not read");
    engine.reason().expect("reasoning reaches the fixpoint");

    let progress = engine
        .start_keep(named(&["p"]))
        .expect("the keep is suspended");
    assert!(matches!(progress, Progress::Suspended(_)), "{progress:?}");
    assert_eq!(count(&mut engine, "q"), 1, "the loaded program reads");
    let refused = engine.reason().expect_err("a keep is suspended");
    assert_eq!(refused.code(), codes::METHOD_SUSPENDED, "{refused:?}");
    assert_eq!(
        refused.field("suspended"),
        Some("keeping predicates"),
        "{refused:?}"
    );
    let refused = engine
        .keep_predicates(PredicateSelection::All)
        .expect_err("a keep is suspended");
    assert_eq!(
        refused.field("refused"),
        Some("keeping predicates"),
        "{refused:?}"
    );

    assert!(engine.cancel_suspended());
    let replaced = engine
        .start_replace(parse(source))
        .expect("the program loads");
    assert!(
        matches!(replaced, Progress::Done),
        "nothing is selected, so the import is not fetched: {replaced:?}"
    );

    let progress = engine
        .start_keep(named(&["p"]))
        .expect("the keep is suspended");
    canned
        .complete(&mut engine, progress)
        .expect("the import is stored");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "p"), ["1", "2"]);
}

/// A `keep_predicates` writes no statement and is no loading method of a program.
/// So it accepts a value that is set for a parameter of a later extension,
/// and leaves the sources of a linked program for the method that loads it.
#[test]
fn a_keep_leaves_parameters_and_linked_sources_to_the_next_loading_method() {
    let mut engine = Engine::new();
    engine
        .load(parse("p(1) . p(2) . q(?x) :- p(?x) . @output q ."))
        .expect("the program loads");
    engine.set_parameter("limit", 1);
    engine
        .set_module("m", "@input above . @output r . r(?x) :- above(?x) .")
        .expect("the module registers");
    let linked = engine
        .link(parse(
            "@parameter $limit = 0 .
             @use m { above: large } as m .
             large(?x) :- p(?x), ?x > $limit .
             @output m::r .",
        ))
        .expect("the module links");
    let sources = engine.sources().count();

    engine
        .keep_predicates(named(&["p"]))
        .expect("no parameter is checked");
    assert_eq!(engine.sources().count(), sources);
    engine.extend_program(linked).expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "m::r"), ["2"]);
}

/// A `keep_predicates` between the linking of a program and its replacement leaves what the linking
/// reported with the program, so the replacement keeps it among the reports about the new program.
#[test]
fn a_keep_leaves_the_reports_of_a_linked_program_with_it() {
    let codes_of =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };
    let mut engine = Engine::new();
    engine
        .set_module("promises", "@output real, ghost . real(1) .")
        .expect("the name is a module name");
    engine
        .load(parse("p(1) . q(?x) :- p(?x) ."))
        .expect("the program loads");
    let linked = engine
        .link(parse(
            "@use promises {} as g . p(1) . answer(?x) :- g::real(?x), p(?x) .",
        ))
        .expect("the module links");
    assert_eq!(codes_of(&engine), [codes::OFFERS_UNWRITTEN]);

    engine
        .keep_predicates(named(&["p"]))
        .expect("the predicate is kept");
    engine.replace(linked).expect("the program is replaced");
    assert_eq!(codes_of(&engine), [codes::OFFERS_UNWRITTEN]);
}

/// An `@input` predicate is kept though no output needs it, with its facts and its rules,
/// so that the rows given to it are stored and can be read.
#[test]
fn an_input_predicate_is_kept_though_no_output_needs_it() {
    let mut engine = Engine::new();
    engine
        .load(parse(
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
