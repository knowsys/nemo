//! Rows given through [add_rows](Engine::add_rows) before the first load,
//! which are kept apart from the program's statements.

use super::*;

/// One row of integers.
fn integers(values: &[i64]) -> Vec<DataValue> {
    values
        .iter()
        .map(|&value| DataValue::integer(value))
        .collect()
}

/// Rows given before the load add no statement to the program, and count as loaded facts.
#[test]
fn imported_rows_add_no_statements() {
    let mut engine = Engine::new();
    engine
        .add_rows("p", (0..100).map(|value| integers(&[value])))
        .expect("the rows are kept for the load");
    engine
        .set_program(parse("@input p . q(?x) :- p(?x) ."))
        .expect("the program loads");
    let pipeline = engine.pipeline();
    for revision in [pipeline.written(), pipeline.latest()] {
        assert_eq!(
            pipeline.statements(revision).count(),
            2,
            "the `@input` and the rule are the only statements"
        );
    }

    assert_eq!(engine.input_fact_count(), 100);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("q is derived"), 100);
}
