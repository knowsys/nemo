//! Tracing and the engine's private state: what a trace leaves as it was.

use super::*;

/// Tracing a fact that is not stored leaves the dictionary as it was,
/// so no value of the fact becomes known to the engine.
#[test]
fn tracing_a_fact_that_is_not_stored_encodes_none_of_its_values() {
    let mut engine = run("p(\"a\") . q(?x) :- p(?x) . @output q .");
    let fact = Fact::parse("q(\"never stored\") .").expect("the fact parses");
    engine.trace(&[fact]).expect("tracing answers");

    let value = DataValue::string("never stored");
    assert_eq!(engine.stores.dictionary.probe(value.as_ref()), None);
}
