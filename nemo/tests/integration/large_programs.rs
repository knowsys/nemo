//! Programs with thousands of rules, which load and run within a bound of time.

use std::time::{Duration, Instant};

use crate::common::{count, run};

/// The time within which a chain of rules loads and runs.
const CHAIN_BOUND: Duration = Duration::from_secs(20);

/// Returns the rules of a chain of `n` rules: rule `i` derives `p{i+1}` from `p{i}`.
fn chain_rules(n: usize) -> Vec<String> {
    (0..n)
        .map(|i| format!("p{}(?x) :- p{i}(?x) .\n", i + 1))
        .collect()
}

/// Each rule is written before the rule that reads what it derives.
#[test]
fn a_chain_of_rules_does_not_take_quadratic_time() {
    let n = 8000;
    let rules = chain_rules(n).concat();

    let started = Instant::now();
    let mut engine = run(&format!("p0(1) .\n{rules}@output p{n} ."));
    let taken = started.elapsed();

    assert!(taken < CHAIN_BOUND, "{n} rules took {taken:?}");
    assert_eq!(count(&mut engine, &format!("p{n}")), 1);
}

/// Each rule is written after the rule that reads what it derives.
#[test]
fn a_chain_of_rules_written_backwards_does_not_take_quadratic_time() {
    let n = 8000;
    let mut rules = chain_rules(n);
    rules.reverse();
    let rules = rules.concat();

    let started = Instant::now();
    let mut engine = run(&format!("p0(1) .\n{rules}@output p{n} ."));
    let taken = started.elapsed();

    assert!(taken < CHAIN_BOUND, "{n} rules took {taken:?}");
    assert_eq!(count(&mut engine, &format!("p{n}")), 1);
}

/// Each of the rules is a stratum of its own, and the engine consolidates after every stratum.
#[test]
fn independent_rules_do_not_make_consolidation_quadratic() {
    let n = 10000;
    let rules: String = (0..n).map(|i| format!("q{i}(?x) :- p(?x) .\n")).collect();
    let mut engine = run(&format!("p(1) .\n{rules}"));

    let consolidating = Duration::from_nanos(engine.statistics().consolidate);
    assert!(
        consolidating < Duration::from_secs(2),
        "{n} rules consolidated for {consolidating:?}"
    );
    assert_eq!(count(&mut engine, &format!("q{}", n - 1)), 1);
}
