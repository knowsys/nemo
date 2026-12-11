//! Rows given through [add_rows](Engine::add_rows) before the first load to an `@input`
//! of the program: kept apart from the program's statements,
//! and checked against the program as its facts are.

use nemo::{
    codes,
    engine::{Engine, PredicateRole},
    model::Fact,
};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::{DataValue, TupleValue},
};

use crate::common::{cells, count, one_error, parse};

/// One row of integers.
fn integers(values: &[i64]) -> Vec<DataValue> {
    values
        .iter()
        .map(|&value| DataValue::integer(value))
        .collect()
}

/// A row that a declaration refuses fails the load with the diagnostic that a fact with its
/// values gets, and a note that names the row.
/// Of several refused values, the first in row order is reported, as for facts.
#[test]
fn imported_rows_are_refused_as_facts_are() {
    let mut engine = Engine::new();
    engine
        .add_rows(
            "p",
            [
                integers(&[1, 2]),
                vec![DataValue::integer(3), DataValue::string("x")],
                vec![DataValue::string("y"), DataValue::integer(4)],
            ],
        )
        .expect("the rows are checked when a program loads");
    let refusal = one_error(
        engine
            .set_program(parse(
                "@input p . @declare p(int, int) . q(?x) :- p(?x, _) .",
            ))
            .expect_err("the declaration refuses two rows"),
    );
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );
    assert_eq!(refusal.field("column"), Some("2"), "{refusal:?}");
    assert!(
        refusal
            .notes()
            .iter()
            .any(|note| note == "the fact given to the engine is `p(3, \"x\")`"),
        "{refusal:?}"
    );
}

/// A structure in a row is checked against the type name that its column is declared with,
/// as in a fact.
#[test]
fn imported_structures_are_checked_against_their_type_names() {
    let mut engine = Engine::new();
    let point = TupleValue::labeled("point", [DataValue::integer(1), DataValue::string("a")]);
    engine
        .add_rows("p", [vec![DataValue::tuple(point)]])
        .expect("the rows are checked when a program loads");
    let refusal = one_error(
        engine
            .set_program(parse(
                "@type point = point(int, int) . @input p(point) . q(?x) :- p(?x) .",
            ))
            .expect_err("the type of the column refuses the row"),
    );
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );
    assert!(
        refusal
            .notes()
            .iter()
            .any(|note| note.starts_with("the fact given to the engine is `p(")),
        "{refusal:?}"
    );
}

/// A column of an `@input` may hold any value, so a rule that tests for one type of value
/// fires for the rows of that type.
///
/// Debug builds also check every stored row against the analyzed types.
#[test]
fn imported_rows_may_hold_every_type() {
    let mut engine = Engine::new();
    engine
        .add_rows(
            "p",
            [
                integers(&[1]),
                vec![DataValue::string("a")],
                vec![DataValue::iri("b")],
            ],
        )
        .expect("the rows are kept for the load");
    engine
        .set_program(parse(
            "@input p . s(?x) :- p(?x), ISSTRING(?x) . i(?x) :- p(?x), ISIRI(?x) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("s").expect("s is derived"), 1);
    assert_eq!(engine.row_count("i").expect("i is derived"), 1);
    assert!(
        engine
            .reports()
            .iter()
            .all(|report| report.code() != codes::NEVER_FIRES),
        "{:?}",
        engine.reports()
    );
}

/// A call whose rows disagree on their number of values adds none of them,
/// and a later call for the predicate needs as many values per row as the earlier ones.
#[test]
fn imported_rows_keep_one_arity() {
    let mut engine = Engine::new();
    let refusal = engine
        .add_rows("p", [integers(&[1]), integers(&[1, 2])])
        .expect_err("the rows disagree");
    assert_eq!(refusal.code(), codes::ARITY_MISMATCH, "{refusal:?}");
    assert!(
        refusal
            .notes()
            .iter()
            .any(|note| note == "the fact given to the engine is `p(1, 2)`"),
        "{refusal:?}"
    );
    engine
        .add_rows("p", [integers(&[2])])
        .expect("one value per row");
    let refusal = engine
        .add_rows("p", [integers(&[3, 4])])
        .expect_err("the earlier rows have one value");
    assert_eq!(refusal.code(), codes::ARITY_MISMATCH, "{refusal:?}");

    engine
        .set_program(parse("@input p . q(?x) :- p(?x) ."))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        cells(&mut engine, "q"),
        [["2"]],
        "only the accepted call's row"
    );
}

/// Of rows that disagree on their number of values, the one refused is the row without the
/// number that the predicate's rows need, even if it is the first.
#[test]
fn the_row_without_the_predicates_arity_is_refused() {
    let first_refused = |refusal: &Diagnostic, row: &str| {
        assert_eq!(refusal.code(), codes::ARITY_MISMATCH, "{refusal:?}");
        assert!(
            refusal
                .notes()
                .iter()
                .any(|note| note == &format!("the fact given to the engine is `{row}`")),
            "{refusal:?}"
        );
    };
    let mut engine = Engine::new();
    engine
        .add_rows("p", [integers(&[1])])
        .expect("the rows are kept for the load");
    let refusal = engine
        .add_rows("p", [integers(&[2, 3]), integers(&[4])])
        .expect_err("the earlier rows have one value");
    first_refused(&refusal, "p(2, 3)");

    engine
        .set_program(parse("@input p . @input r . q(?x) :- p(?x) . r(5, 6) ."))
        .expect("the program loads");
    let refusal = engine
        .add_rows("r", [integers(&[7]), integers(&[8, 9])])
        .expect_err("the program gives `r` two values");
    first_refused(&refusal, "r(7)");
}

/// A row without values makes a nullary predicate hold, before the load and after it.
#[test]
fn imported_rows_without_values_hold_a_nullary_predicate() {
    let mut engine = Engine::new();
    engine
        .add_rows("ready", [Vec::new()])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse(
            "@input ready . @input later . go(1) :- ready() . wait(2) :- later() .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "go"), [["1"]]);
    assert_eq!(engine.row_count("wait").expect("wait is derived"), 0);

    engine
        .add_rows("later", [Vec::new(), Vec::new()])
        .expect("the predicate is the program's");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "wait"), [["2"]]);
}

/// An `@input` that no rule reads gets its table with the first rows given after the load,
/// and a call that its declaration refuses stores none of its rows.
#[test]
fn an_unread_input_takes_rows_after_the_load() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("@input p(int, int) ."))
        .expect("the program loads");
    let refusal = engine
        .add_rows(
            "p",
            [
                integers(&[3, 4]),
                vec![DataValue::integer(5), DataValue::string("a")],
            ],
        )
        .expect_err("the declaration refuses the second row");
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );
    engine
        .add_rows("p", [integers(&[1, 2])])
        .expect("the declaration accepts the row");
    assert_eq!(cells(&mut engine, "p"), [["1", "2"]]);
}

/// A null inside a structure is refused at the call, as a null is.
#[test]
fn a_null_inside_a_structure_does_not_import() {
    let mut engine = Engine::new();
    let pair = TupleValue::new([DataValue::integer(1), DataValue::null(3)]);
    let refusal = engine
        .add_rows("p", [vec![DataValue::tuple(pair)]])
        .expect_err("no term denotes a null");
    assert_eq!(refusal.code(), codes::NULL_IN_FACT, "{refusal:?}");
}

/// A load that fails keeps the rows, so that a corrected program loads with them.
#[test]
fn a_failed_load_keeps_the_imported_rows() {
    let mut engine = Engine::new();
    engine
        .add_rows("p", [vec![DataValue::string("x")]])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse("@input p . @declare p(int) ."))
        .expect_err("the declaration refuses the row");
    engine
        .set_program(parse("@input p . @declare p(string) . q(?x) :- p(?x) ."))
        .expect("the corrected program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("q is derived"), 1);
}

/// Discarding a predicate's waiting rows drops them alone,
/// so that the rows can be given again and the program loads with them and the other rows.
/// With a program, discarding drops the given rows from the predicate's facts.
#[test]
fn discarded_rows_are_left_out_of_the_load() {
    let program = "@input p . @input r . @declare p(int) . q(?x) :- p(?x) . s(?x) :- r(?x) .";
    let mut engine = Engine::new();
    engine
        .add_rows("p", [vec![DataValue::string("x")]])
        .expect("the rows are kept for the load");
    engine
        .add_rows("r", [integers(&[1])])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse(program))
        .expect_err("the declaration refuses the row");

    assert!(
        engine.discard_added_rows("p").expect("not suspended"),
        "p has rows"
    );
    assert!(
        !engine.discard_added_rows("p").expect("not suspended"),
        "p has none left"
    );
    engine
        .add_rows("r", [integers(&[3])])
        .expect("the rows are kept for the load");
    engine
        .add_rows("p", [integers(&[2])])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse(program))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["2"]]);
    assert_eq!(cells(&mut engine, "s"), [["1"], ["3"]]);

    assert!(
        engine.discard_added_rows("r").expect("not suspended"),
        "r has given rows"
    );
    assert!(cells(&mut engine, "r").is_empty());
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(cells(&mut engine, "s").is_empty());
    assert_eq!(cells(&mut engine, "q"), [["2"]]);
}

/// Rows go to a predicate that the program declares with `@input`.
/// A load refuses rows given before it to any other predicate, and keeps them for a corrected
/// program. After a load, rows for any other predicate are refused.
#[test]
fn imported_rows_need_an_input() {
    let mut engine = Engine::new();
    engine
        .add_rows("given", [integers(&[1])])
        .expect("the rows are kept for the load");
    let refusal = one_error(
        engine
            .set_program(parse("q(?x) :- given(?x) ."))
            .expect_err("`given` is no input"),
    );
    assert_eq!(refusal.code(), codes::FACTS_WITHOUT_INPUT, "{refusal:?}");
    assert_eq!(refusal.field("predicate"), Some("given"), "{refusal:?}");

    engine
        .set_program(parse("@input given . q(?x) :- given(?x) ."))
        .expect("the program loads");
    assert_eq!(
        engine.predicate("given").map(|info| info.role),
        Some(PredicateRole::Extensional)
    );
    engine
        .add_rows("given", [integers(&[2])])
        .expect("`given` is an input");
    for predicate in ["q", "unknown"] {
        let refusal = engine
            .add_rows(predicate, [integers(&[3])])
            .expect_err("only an input takes rows");
        assert_eq!(refusal.code(), codes::FACTS_WITHOUT_INPUT, "{refusal:?}");
    }
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["1"], ["2"]]);
}

/// A replacement keeps the rows given before the first program,
/// also when it rebuilds their predicate, which checks them against the new program.
/// A program that refuses them is refused, and the engine stays as it was.
#[test]
fn a_replacement_keeps_the_rows_given_before_the_load() {
    let mut engine = Engine::new();
    engine
        .add_rows("p", [integers(&[1])])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse("@input p . q(?x) :- p(?x) ."))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    engine
        .set_program(parse("@input p . q(?x) :- p(?x) . r(?x) :- p(?x) ."))
        .expect("the replacement loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "r"), [["1"]]);

    let refusal = one_error(
        engine
            .set_program(parse("@input p . @declare p(string) . q(?x) :- p(?x) ."))
            .expect_err("the given row is no string"),
    );
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "r"), [["1"]]);

    engine
        .set_program(parse("@input p . @declare p(int) . q(?x) :- p(?x) ."))
        .expect("the declaration admits the given row");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["1"]]);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A row given before the load traces as an input fact.
#[test]
fn imported_rows_trace_as_input_facts() {
    let mut engine = Engine::new();
    engine
        .add_rows("edge", [vec![DataValue::iri("b"), DataValue::iri("c")]])
        .expect("the rows are kept for the load");
    engine
        .set_program(parse(
            "@input edge .
             edge(a, b) .
             reach(?x, ?y) :- edge(?x, ?y) .
             reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let fact = Fact::parse("reach(a, c) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    assert!(
        response
            .nodes
            .iter()
            .any(|node| node.fact == "edge(b, c)" && node.derivation.is_none()),
        "{response:?}"
    );
}

/// A rule with an existential variable that runs again after an update, because another rule
/// rebuilt one of its head tables, derives what a fresh run derives:
/// its other head table does not keep the nulls of the earlier run beside the new ones.
#[test]
fn an_existential_rule_that_runs_again_writes_each_head_once() {
    let source = "@input r .
q(1) .
a(?x, 5) :- q(?x), ~r(?x) .
a(?x, !n), b(?x, !n) :- q(?x) .";
    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "b"), 1);

    // The new row of `r` rebuilds `a`, which the existential rule also writes.
    engine
        .add_rows("r", [integers(&[2])])
        .expect("the rows are given");
    engine
        .reason()
        .expect("reasoning reaches the fixpoint again");
    assert_eq!(count(&mut engine, "b"), 1);
}

/// A given row that equals a fact of the program stays when a replacement drops the fact,
/// and a fact that equals a given row stays when the given rows are discarded.
#[test]
fn given_rows_and_equal_facts_outlast_each_other() {
    let program = |facts: &str| parse(&format!("@input p . {facts} q(?x) :- p(?x) ."));
    let mut engine = Engine::new();
    engine
        .set_program(program("p(1) . p(2) ."))
        .expect("the program is set");
    engine
        .add_rows("p", [integers(&[1]), integers(&[3])])
        .expect("`p` is an input");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["1"], ["2"], ["3"]]);

    // `p` loses the fact `p(1)`, and keeps the given row 1.
    engine
        .set_program(program("p(2) ."))
        .expect("the given rows fit");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["1"], ["2"], ["3"]]);

    // `p` gains the fact `p(3)`, which it holds as a given row, and keeps it without them.
    engine
        .set_program(program("p(2) . p(3) ."))
        .expect("the given rows fit");
    assert!(engine.discard_added_rows("p").expect("not suspended"));
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(cells(&mut engine, "q"), [["2"], ["3"]]);
}

/// A check finds the problems of the rows given through `add_rows` that `set_program` finds,
/// both for the rows that wait for a program and for those that the engine's program holds.
#[test]
fn a_check_takes_in_the_given_rows() {
    let found = |engine: &mut Engine, source: &str| -> Vec<Code> {
        let report = engine.check_program(parse(source));
        report.diagnostics().iter().map(Diagnostic::code).collect()
    };
    let mut engine = Engine::new();
    engine
        .add_rows("p", [integers(&[1])])
        .expect("the rows are kept for the program");
    assert!(found(&mut engine, "q(?x) :- p(?x) .").contains(&codes::FACTS_WITHOUT_INPUT));
    assert_eq!(
        found(
            &mut engine,
            "@input p . @declare p(string) . q(?x) :- p(?x) ."
        ),
        [codes::FACT_OUTSIDE_DECLARATION]
    );

    engine
        .set_program(parse("@input p . q(?x) :- p(?x) ."))
        .expect("the program takes the rows");
    assert_eq!(
        found(
            &mut engine,
            "@input p . @declare p(string) . q(?x) :- p(?x) ."
        ),
        [codes::FACT_OUTSIDE_DECLARATION]
    );
    assert!(found(&mut engine, "@input p . @declare p(int) . q(?x) :- p(?x) .").is_empty());
}

/// The rows given through `add_rows` belong to the program,
/// and are no problem of a block that no `@use` reaches.
#[test]
fn the_given_rows_are_no_problem_of_a_block() {
    let mut engine = Engine::new();
    engine
        .add_rows("p", [integers(&[1])])
        .expect("the rows are kept for the program");
    let report = engine.check_program(parse(
        "@input p .
         q(?x) :- p(?x) .
         @output q .
         @module m {
             @output r .
             r(1) .
         }",
    ));
    assert!(
        report.diagnostics().is_empty(),
        "{:?}",
        report.diagnostics()
    );
}
