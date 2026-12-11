//! Consolidation's write amplification, bounded.
//!
//! The engine reports how many rows its consolidation merges rewrote.
//! On the two-level schedule that stays within O(n·√n) of the rows a table holds.
//! A schedule that rewrites a table once per iteration is quadratic instead,
//! for example if a seed fact's block walls off a derived segment whose fold can never settle
//! the table's merge debt.

use crate::common::run;

/// A chain of `n` iterations deriving one row each into a predicate that
/// also holds a seed fact.
fn chain(n: usize) -> String {
    format!("p(0) . p(?x + 1) :- p(?x), ?x < {} .", n - 1)
}

#[test]
fn a_seed_fact_does_not_make_consolidation_quadratic() {
    let n = 4096;
    let engine = run(&chain(n));
    assert_eq!(engine.derived_fact_count(), n - 1);

    let rewritten = engine.statistics().consolidated_rows;

    // The quadratic schedule rewrites about n²/2 rows (8.4 M here); the
    // two-level one measures just under n·√n (243 k).
    let ceiling = (4 * n * n.isqrt()) as u64;
    assert!(
        rewritten <= ceiling,
        "consolidation rewrote {rewritten} rows for {n} derived, above {ceiling}"
    );
}

/// A recursion of `n` rounds: an existential rule derives one null,
/// and two other rules derive a row each from it before the existential rule fires again.
fn rounds(n: usize) -> String {
    format!(
        "node(0, a) .
         seen(?n) :- node(?i, ?n) .
         done(?n) :- seen(?n) .
         step(?n, !m), node(?j, !m) :- node(?i, ?n), done(?n), ?i < {}, ?j = ?i + 1 .",
        n - 1
    )
}

/// An existential rule is not applied in the iterations in which the other rules of its
/// stratum derive rows, and its next application reads only the rows since its last.
/// Reading again from an earlier block boundary in each round would collect many times as
/// many result rows.
#[test]
fn an_existential_rule_that_waited_reads_no_earlier_rows_again() {
    let n = 2048;
    let engine = run(&rounds(n));
    assert_eq!(engine.derived_fact_count(), 4 * n - 2);

    // Reading only the new rows collects about 5 rows per round (10 k here);
    // reading from an earlier block boundary measures 262 k.
    let collected = engine.statistics().counts.rows;
    let ceiling = (16 * n) as u64;
    assert!(
        collected <= ceiling,
        "the joins collected {collected} rows for {n} rounds, above {ceiling}"
    );
}
