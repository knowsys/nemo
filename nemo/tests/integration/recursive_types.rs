//! Types that contain themselves, which the analysis infers for rules that build structures
//! around values of their own recursion.

use nemo::engine::Engine;

use crate::common::{count, one_error, run};

/// Returns the column types of a predicate as the engine writes them.
fn types_of(engine: &Engine, predicate: &str) -> Vec<String> {
    engine
        .argument_types(predicate)
        .expect("registered")
        .iter()
        .map(|datatype| engine.type_text(datatype))
        .collect()
}

/// A rule that wraps a value of its own predicate gives the type of a list, at any length,
/// and reasoning stores lists longer than the written-out depth of a type.
#[test]
fn a_list_built_by_recursion_has_a_type_that_contains_itself() {
    let mut engine = run("
        countdown(6, nil()) .
        countdown(?n - 1, cons(?n, ?rest)) :- countdown(?n, ?rest), ?n > 0 .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(
        types_of(&engine, "countdown"),
        ["int", "T where T = nil() | cons(int, T)"]
    );
    assert_eq!(count(&mut engine, "countdown"), 7);
}

/// A column that copies a list has the list's type, written with the same equation.
#[test]
fn a_copied_list_has_the_same_type() {
    let engine = run("
        countdown(3, nil()) .
        countdown(?n - 1, cons(?n, ?rest)) :- countdown(?n, ?rest), ?n > 0 .
        full(?list) :- countdown(0, ?list) .
        wrapped(box(?list)) :- full(?list) .
    ");
    assert_eq!(
        types_of(&engine, "full"),
        ["T where T = nil() | cons(int, T)"]
    );
    assert_eq!(
        types_of(&engine, "wrapped"),
        ["box(T) where T = nil() | cons(int, T)"]
    );
}

/// A pattern reads a list apart, and what it reads keeps the list's type:
/// the tail of a list is a list, and a rule can wrap it again.
#[test]
fn reading_a_list_apart_keeps_its_type() {
    let mut engine = run("
        countdown(4, nil()) .
        countdown(?n - 1, cons(?n, ?rest)) :- countdown(?n, ?rest), ?n > 0 .
        suffix(?list) :- countdown(0, ?list) .
        suffix(?tail) :- suffix(cons(?head, ?tail)) .
        shifted(cons(?head + 10, ?tail)) :- suffix(cons(?head, ?tail)) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(
        types_of(&engine, "suffix"),
        ["T where T = nil() | cons(int, T)"]
    );
    assert_eq!(
        types_of(&engine, "shifted"),
        ["cons(int, T) where T = nil() | cons(int, T)"]
    );
    assert_eq!(count(&mut engine, "suffix"), 5);
}

/// A tree, two predicates that build through each other, and lists of lists each get one
/// equation per type that contains itself.
#[test]
fn nested_and_mutual_recursion_give_one_equation_each() {
    let engine = run("
        tree(leaf(), 0) .
        tree(node(?left, ?depth, ?right), ?depth + 1) :-
            tree(?left, ?depth), tree(?right, ?depth), ?depth < 3 .
    ");
    assert_eq!(
        types_of(&engine, "tree"),
        ["T where T = leaf() | node(T, int, T)", "int"]
    );

    let engine = run("
        even(zero(), 0) .
        odd(s(?n), ?size + 1) :- even(?n, ?size), ?size < 6 .
        even(s(?n), ?size + 1) :- odd(?n, ?size), ?size < 6 .
    ");
    assert_eq!(
        types_of(&engine, "even"),
        ["T where T = zero() | s(U) and U = s(T)", "int"]
    );

    let engine = run("
        item(1) . item(2) .
        list(nil(), 0) .
        list(cons(?x, ?rest), ?n + 1) :- item(?x), list(?rest, ?n), ?n < 2 .
        rows(nil(), 0) .
        rows(cons(?row, ?rest), ?n + 1) :- list(?row, 2), rows(?rest, ?n), ?n < 2 .
    ");
    assert_eq!(
        types_of(&engine, "rows"),
        [
            "T where T = nil() | cons(U, T) and U = nil() | cons(int, U)",
            "int"
        ]
    );
}

/// A list that is built from two lists refers to both,
/// and the display leaves out the one that the other contains.
#[test]
fn appending_two_lists_gives_one_list_type() {
    let mut engine = run("
        left(cons(1, cons(2, nil()))) .
        right(cons(3, nil())) .
        suffix(?list) :- left(?list) .
        suffix(?tail) :- suffix(cons(?head, ?tail)) .
        append(nil(), ?list, ?list) :- right(?list) .
        append(cons(?head, ?tail), ?list, cons(?head, ?joined)) :-
            suffix(cons(?head, ?tail)), append(?tail, ?list, ?joined) .
        result(?joined) :- left(?list), append(?list, ?other, ?joined) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(count(&mut engine, "result"), 1);
    let types = types_of(&engine, "append");
    assert_eq!(
        types[2], "cons(int, T) where T = nil() | cons(int, T)",
        "{types:?}"
    );
}

/// Lists of integers and strings, and lists of integers, each built by one rule.
const TWO_LISTS: &str = "
    item(1) . item(\"a\") .
    mixed(0, nil()) .
    mixed(?n + 1, cons(?i, ?l)) :- item(?i), mixed(?n, ?l), ?n < 2 .
    nums(0, nil()) .
    nums(?n + 1, cons(1, ?l)) :- nums(?n, ?l), ?n < 2 .
";

/// Returns the engine with a program set, which is not reasoned over.
fn set(source: &str) -> Engine {
    let (program, diagnostics) = nemo::model::Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut engine = Engine::new();
    engine
        .set_program(program)
        .expect("the program is accepted");
    engine
}

/// A join keeps the structures of one column that can be structures of the other,
/// and structures that are built apart stay apart: no pair mixes their fields.
/// A join of columns that share no structure can never fire.
#[test]
fn a_join_keeps_the_structures_that_both_columns_can_hold() {
    let engine = set("
        p(pair(1, \"a\")) . p(pair(\"b\", 2)) . q(pair(3, \"c\")) .
        r(?x) :- p(?x), q(?x) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(
        types_of(&engine, "p"),
        ["pair(string, int) | pair(int, string)"]
    );
    assert_eq!(types_of(&engine, "r"), ["pair(int, string)"]);

    let engine = set("
        words(cons(\"a\", nil())) . nums(cons(1, nil())) .
        both(?x) :- words(?x), nums(?x) .
    ");
    let codes: Vec<_> = engine
        .reports()
        .iter()
        .map(|report| report.code())
        .collect();
    assert_eq!(codes, [nemo::codes::NEVER_FIRES]);
}

/// A join of two columns of structures that rules build is not narrowed inside:
/// the structures are those of the column of the first atom that can be ones of the other.
#[test]
fn a_join_of_built_structures_keeps_those_of_its_first_atom() {
    let engine = set(&format!(
        "{TWO_LISTS} both(?x) :- mixed(?n, ?x), nums(?m, ?x) ."
    ));
    assert_eq!(
        types_of(&engine, "both"),
        ["T where T = nil() | cons(string | int, T)"]
    );

    let engine = set(&format!(
        "{TWO_LISTS} both(?x) :- nums(?m, ?x), mixed(?n, ?x) ."
    ));
    assert_eq!(
        types_of(&engine, "both"),
        ["T where T = nil() | cons(int, T)"]
    );
}

/// A value that a rule passes on keeps the type of where it was built,
/// whatever a condition says of its parts. A value that a rule builds has its own.
#[test]
fn a_value_that_is_passed_on_keeps_its_type() {
    let engine = set(&format!(
        "{TWO_LISTS}
        copied(?x) :- mixed(?n, ?x), isType(?x[0], int) .
        rebuilt(cons(?i, ?l)) :- mixed(?n, cons(?i, ?l)), isType(?i, int) ."
    ));
    assert_eq!(
        types_of(&engine, "copied"),
        ["T where T = nil() | cons(string | int, T)"]
    );
    assert_eq!(
        types_of(&engine, "rebuilt"),
        ["cons(int, T) where T = nil() | cons(string | int, T)"]
    );
}

/// A test against a written type narrows a structure at every level,
/// so that a rule with the test is shown to write into a declaration of that type.
#[test]
fn a_test_against_a_written_type_narrows_at_every_level() {
    let declared = "@type intlist = nil() | cons(int, intlist) . @declare out(intlist) .";
    let (program, _) = nemo::model::Program::parse(&format!(
        "{declared} {TWO_LISTS} out(?x) :- mixed(?n, ?x) ."
    ));
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a list with a string may be written"),
    );
    assert_eq!(problem.code(), nemo::codes::RULE_MAY_WRITE_OUTSIDE);

    let engine = set(&format!(
        "{declared} {TWO_LISTS} out(?x) :- mixed(?n, ?x), isType(?x, intlist) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "out"), ["intlist"]);
}
