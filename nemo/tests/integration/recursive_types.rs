//! Types that contain themselves, which the analysis infers for rules that build structures
//! around values of their own recursion.

use nemo::engine::Engine;

use crate::common::{count, run};

/// Returns the column types of a predicate as the engine writes them.
fn types_of(engine: &Engine, predicate: &str) -> Vec<String> {
    engine
        .column_types(predicate)
        .expect("registered")
        .iter()
        .map(|datatype| engine.type_syntax(datatype).to_string())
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
    assert_eq!(types[2], "T where T = cons(int, nil() | T)", "{types:?}");
}
