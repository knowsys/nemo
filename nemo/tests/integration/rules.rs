//! Rules: refused programs, how tables and plans are laid out,
//! nondeterministic functions, and counted evaluation errors.

use nemo::{
    codes,
    engine::Engine,
    model::{Fact, Program},
};
use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::common::{cells, check, count, extend, one_error, parse, run};

/// A builtin's name in predicate position is refused with a label that says it is a builtin,
/// and the same name in another case is the name of a predicate.
#[test]
fn a_builtin_call_in_predicate_position_says_so() {
    let (_, diagnostics) = Program::parse("LOG(?x) :- n(?x) .");
    let problem = diagnostics.first().expect("the statement is refused");
    assert!(
        problem.labels()[0].message.contains("`LOG` is a builtin"),
        "{problem:?}"
    );

    let mut engine = run("n(1) . n(2) . log(?x) :- n(?x) .");
    assert_eq!(count(&mut engine, "log"), 2);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A predicate with more columns than a 16-bit number can count loads.
#[test]
fn a_predicate_wider_than_16_bits_of_columns_loads() {
    let wide = format!("p({}) .", vec!["1"; 70_000].join(", "));
    let program = parse(&wide);
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "p"), 1);
}

/// A second `@base` with another IRI is an error for a load and for a check,
/// labeled at both directives.
#[test]
fn a_second_base_iri_is_an_error() {
    let source = "
        @base <https://example.org/> .
        @base <https://example.com/> .
        p(1) .
    ";
    let problem = one_error(
        Engine::new()
            .set_program(parse(source))
            .expect_err("a file declares one base IRI"),
    );
    assert_eq!(problem.code(), codes::CONFLICTING_BASE, "{problem:?}");

    // The second `@base`, and the first it conflicts with.
    assert_eq!(problem.labels().len(), 2, "{problem:?}");

    let problems = check(source);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(problems[0].code(), codes::CONFLICTING_BASE, "{problems:?}");
}

/// A second `@prefix` for a prefix with another IRI is an error for a load and for a check,
/// labeled at both directives, wherever the names that use the prefix are written.
#[test]
fn a_second_iri_for_a_prefix_is_an_error() {
    let source = "
        @prefix ex: <https://example.org/> .
        p(ex:k) .
        @prefix ex: <https://example.com/> .
    ";
    let problem = one_error(
        Engine::new()
            .set_program(parse(source))
            .expect_err("a prefix has one IRI"),
    );
    assert_eq!(problem.code(), codes::CONFLICTING_PREFIX, "{problem:?}");

    // The second `@prefix`, and the first it conflicts with.
    assert_eq!(problem.labels().len(), 2, "{problem:?}");

    let problems = check(source);
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        problems[0].code(),
        codes::CONFLICTING_PREFIX,
        "{problems:?}"
    );
}

/// A check reports every `@base` and `@prefix` whose IRI differs from the first declared.
#[test]
fn a_check_reports_every_conflicting_base_and_prefix() {
    let problems = check(
        "
        @prefix a: <https://example.org/a/> .
        @base <https://example.org/> .
        @prefix a: <https://example.com/a/> .
        @base <https://example.com/> .
        @prefix a: <https://example.net/a/> .
        p(1) .
    ",
    );
    let found: Vec<_> = problems.iter().map(|problem| problem.code()).collect();
    assert_eq!(
        found,
        [
            codes::CONFLICTING_PREFIX,
            codes::CONFLICTING_BASE,
            codes::CONFLICTING_PREFIX
        ],
        "{problems:?}"
    );
}

/// A check reports every recursion through negation, each with a label at every rule of it
/// that negates what depends on the rule.
#[test]
fn a_check_reports_every_recursion_through_negation() {
    let problems = check(
        "
        e(1) .
        p(?x) :- e(?x), ~q(?x) .
        q(?x) :- e(?x), ~p(?x) .
        r(?x) :- e(?x), ~s(?x) .
        s(?x) :- e(?x), ~r(?x) .
    ",
    );
    let recursions: Vec<_> = problems
        .iter()
        .filter(|problem| problem.code() == codes::UNSTRATIFIED)
        .collect();
    let labels: Vec<usize> = recursions
        .iter()
        .map(|problem| problem.labels().len())
        .collect();
    assert_eq!(labels, [2, 2], "{problems:?}");
}

/// Declaring a prefix again with the same IRI is no conflict.
#[test]
fn the_same_prefix_again_is_no_conflict() {
    let mut engine = run("
        @prefix ex: <https://example.org/> .
        @prefix ex: <https://example.org/> .
        p(ex:k) .
    ");
    assert_eq!(count(&mut engine, "p"), 1);
}

/// Declaring the same `@base` again, in the program or in an extension, is no conflict.
#[test]
fn the_same_base_again_is_no_conflict() {
    let mut engine = run("
        @base <https://example.org/> .
        @base <https://example.org/> .
        p(1) .
    ");
    extend(&mut engine, "@base <https://example.org/> . q(1) .")
        .expect("the loaded base again extends");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "https://example.org/q"), 1);
}

/// A rule with an unbound head variable fails the load,
/// and so does a module-qualified name in a program that is not linked.
#[test]
fn unsafe_and_unsupported_rules_are_diagnosed() {
    let (program, _) = Program::parse("p(?x) :- q(?y) .");
    let mut engine = Engine::new();
    assert!(engine.set_program(program).is_err());

    let (program, _) = Program::parse("p(?x) :- m::q(?x) .");
    let mut engine = Engine::new();
    assert!(engine.set_program(program).is_err());
}

/// A fact that a rule derives from a nullary fact traces through it,
/// and the nullary fact traces to the rule that derived it.
#[test]
fn a_derived_nullary_fact_traces_like_any_other() {
    let mut engine = run("
        p(1) .
        found() :- p(_) .
        answer(yes) :- found() .
    ");
    let fact = Fact::parse("answer(yes) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let answer = response.proof(0).expect("the fact holds");
    let premises: Vec<_> = answer.premises().collect();
    let facts: Vec<&str> = premises.iter().map(|premise| premise.fact()).collect();
    assert_eq!(facts, ["found()"], "{response:?}");
    let found = premises[0];
    assert!(found.rule().is_some(), "a derived fact: {response:?}");
    let facts: Vec<&str> = found.premises().map(|premise| premise.fact()).collect();
    assert_eq!(facts, ["p(1)"], "{response:?}");
}

/// A rule without positive body atoms fires once, adds no predicate to the listing,
/// derives facts that trace to the rule alone, and fires once added by an extension.
#[test]
fn a_rule_without_positive_atoms_fires_once_and_hides_what_it_reads() {
    let mut engine = run("
        q(1) .
        p(?y) :- ?x = 2, ?y = ?x + 1 .
    ");
    assert_eq!(cells(&mut engine, "p"), vec![vec!["3".to_string()]]);
    let listed: Vec<String> = engine
        .predicates()
        .into_iter()
        .map(|info| info.name)
        .collect();
    assert_eq!(
        listed,
        ["p", "q"],
        "the row the body reads is not a predicate"
    );

    // Its facts trace to the rule alone.
    let fact = Fact::parse("p(3) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    assert!(proof.rule().is_some(), "a derived fact: {response:?}");
    assert_eq!(proof.premises().count(), 0, "{response:?}");

    // A rule added later fires at the next run.
    extend(&mut engine, "r(?x) :- ?x = 7 .").expect("the rule joins the program");
    engine.reason().expect("reasoning continues");
    assert_eq!(cells(&mut engine, "r"), vec![vec!["7".to_string()]]);
}

/// A rule without positive body atoms must still bind every variable.
#[test]
fn a_rule_without_positive_atoms_still_binds_every_variable() {
    let problem = one_error(
        Engine::new()
            .set_program(parse("p(?x) :- ?x > 1 ."))
            .expect_err("the variable is unbound"),
    );
    assert_eq!(problem.code(), codes::UNSAFE_VARIABLE, "{problem:?}");
}

/// A nondeterministic function is called once per row,
/// both in an assignment and in a ground condition.
#[test]
fn nondeterministic_assignments_draw_per_row() {
    let mut engine = run("
        data(1) . data(2) . data(3) .
        drawn(?x, ?v) :- data(?x), ?v = STRUUID() .
        passed(?x) :- data(?x), RAND() >= 0.0d .
    ");

    // Every row gets its own value, and the ground condition is evaluated per
    // row instead of being folded when the rule is compiled.
    let rows = cells(&mut engine, "drawn");
    assert_eq!(rows.len(), 3);
    let mut draws: Vec<&String> = rows.iter().map(|row| &row[1]).collect();
    draws.sort();
    draws.dedup();
    assert_eq!(draws.len(), 3);
    assert_eq!(count(&mut engine, "passed"), 3);
}

/// A nondeterministic function at a column of a body atom is called once per row,
/// as in an assignment.
/// A negated atom and the head of a rule with existential variables take no expressions,
/// so a call there is refused, and an assignment in the body calls it per row instead.
#[test]
fn nondeterministic_columns_draw_per_row() {
    // A value drawn once would match all 64 rows or none.
    let facts: String = (0..64).map(|row| format!("q({row}, 0) . ")).collect();
    let mut engine = run(&format!(
        "{facts}hit(?x) :- q(?x, INT(FLOOR(RAND() * 2))) ."
    ));
    let hits = count(&mut engine, "hit");
    assert!(0 < hits && hits < 64, "{hits} of 64 rows");

    for rule in [
        "miss(?x) :- q(?x, ?y), ~q(?x, INT(FLOOR(RAND() * 2))) .",
        "ex(?x, !v, STRUUID()) :- q(?x, ?y) .",
        "ex(?x, !v), plain(?x, STRUUID()) :- q(?x, ?y) .",
    ] {
        let problems = check(&format!("{facts}{rule}"));
        assert!(
            problems
                .iter()
                .any(|problem| problem.code() == codes::UNSUPPORTED),
            "{rule}: {problems:?}"
        );
    }
}

/// A recursive rule that calls a nondeterministic function stores one row per input row.
#[test]
fn recursive_draws_happen_once_per_row() {
    // The rule calling `STRUUID()` sits in a recursive component, so its
    // predicate grows across iterations. A delta window that starts at a
    // block boundary before the rule's last application would read some
    // rows again, and every second read would call the function again,
    // storing a second row the head deduplication cannot remove. So such a
    // rule reads exact windows, which gives one value per row.
    let mut engine = run("
        seed(1) .
        data(?x) :- seed(?x) .
        data(?y) :- drawn(?x, ?v), ?y = ?x + 1, ?y < 6 .
        drawn(?x, ?v) :- data(?x), ?v = STRUUID() .
        data(?y) :- drawn(?x, ?v), ?y = ?x + 2, ?y < 6 .
    ");
    assert_eq!(count(&mut engine, "data"), 5);
    assert_eq!(count(&mut engine, "drawn"), 5);
}

/// A fact that calls a nondeterministic function is refused with the error of its expression
/// whenever a call fails, at whichever point of the load the fact is evaluated.
#[test]
fn a_fact_whose_draw_fails_refuses_the_program() {
    // The division fails for every second draw.
    let source = "drawn(1 / INT(FLOOR(RAND() * 2))) .";
    for _ in 0..64 {
        if let Err(problem) = Engine::new().set_program(parse(source)).map_err(one_error) {
            assert_eq!(
                problem.code(),
                codes::CONSTANT_EXPRESSION_ERRORS,
                "{problem:?}"
            );
        }
    }
}

/// A predicate negated within its own recursion fails the load.
#[test]
fn a_predicate_negated_within_its_own_recursion_is_refused() {
    let (program, _) = Program::parse("q(1) . p(?x) :- q(?x), ~p(?x) .");
    let mut engine = Engine::new();
    assert!(engine.set_program(program).is_err());
}

/// A condition that fails to evaluate on a row drops the row and counts an evaluation error.
#[test]
fn evaluation_errors_are_counted_not_silent() {
    let mut engine = run("
        value(1, \"oops\") . value(2, 5) .
        big(?x) :- value(?x, ?v), ?v > 1 .
    ");
    assert_eq!(count(&mut engine, "big"), 1);
    let errors = engine.evaluation_error_counts();
    assert!(errors.total() > 0);
}

/// Returns the messages of an engine's warnings about dropped derivations,
/// and checks that they are warnings.
fn dropped_derivations(engine: &Engine) -> Vec<&str> {
    let reports: Vec<&Diagnostic> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::DROPPED_DERIVATIONS)
        .collect();
    assert!(
        reports
            .iter()
            .all(|report| report.severity() == Severity::Warning),
        "{reports:?}"
    );

    reports.into_iter().map(Diagnostic::message).collect()
}

/// Reasoning warns about the derivations that evaluation errors dropped,
/// once per predicate and kind of error, with the number of derivations.
#[test]
fn reasoning_warns_about_dropped_derivations() {
    let engine = run("
        p(1, 0) . p(2, 0) . p(4, 2) .
        q(?z) :- p(?x, ?y), ?z = ?x / ?y .
    ");
    assert_eq!(
        dropped_derivations(&engine),
        ["dropped 2 derivations of `q`: division by zero"]
    );
    let warning = engine
        .reports()
        .iter()
        .find(|report| report.code() == codes::DROPPED_DERIVATIONS)
        .expect("the run dropped derivations");
    assert_eq!(warning.field("predicate"), Some("q"));
    assert_eq!(warning.field("count"), Some("2"));
}

/// Reasoning without evaluation errors has no warning about dropped derivations.
#[test]
fn reasoning_without_evaluation_errors_warns_about_no_dropped_derivations() {
    let engine = run("
        p(1, 1) . p(4, 2) .
        q(?z) :- p(?x, ?y), ?z = ?x / ?y .
    ");
    assert_eq!(dropped_derivations(&engine), Vec::<&str>::new());
}

/// A match of the body that a condition rejects is not reported as a dropped derivation,
/// even if the head cannot be computed for it.
#[test]
fn a_match_that_a_condition_rejects_is_not_reported_as_dropped() {
    let mut engine = run("
        list(a, (x, y, z)) .
        stop(?l, 0, ?s[0]) :- list(?l, ?s) .
        stop(?l, ?next, ?s[?next]) :-
            stop(?l, ?p, _), list(?l, ?s), ?next = ?p + 1, ?next < LENGTH(?s) .
    ");
    assert_eq!(count(&mut engine, "stop"), 3);
    assert_eq!(dropped_derivations(&engine), Vec::<&str>::new());
}

/// A later run warns only about the derivations that it dropped itself.
#[test]
fn a_later_run_warns_only_about_its_own_dropped_derivations() {
    let mut engine = run("
        p(1, 0) . p(2, 0) . p(4, 2) .
        q(?z) :- p(?x, ?y), ?z = ?x / ?y .
    ");
    extend(&mut engine, "r(?z) :- p(?x, ?y), ?z = ?y / (?x - 1) .").expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        dropped_derivations(&engine),
        [
            "dropped 2 derivations of `q`: division by zero",
            "dropped 1 derivation of `r`: division by zero",
        ]
    );
}

/// The warning about dropped derivations stays while the facts of its rule do:
/// through a setting that leaves the rule as it is, and until a setting changes the rule.
#[test]
fn a_warning_about_dropped_derivations_stays_with_the_facts_of_its_rule() {
    let mut engine = run("
        @parameter $d: int = 0 .
        p(1) . p(2) . zero(0) .
        q(?z) :- p(?x), ?z = ?x / $d .
        r(?z) :- p(?x), zero(?y), ?z = ?x / ?y .
        @output q, r .
    ");
    let both = [
        "dropped 2 derivations of `q`: division by zero",
        "dropped 2 derivations of `r`: division by zero",
    ];
    assert_eq!(dropped_derivations(&engine), both);

    engine
        .keep_import_columns()
        .expect("the program stays as it is");
    assert_eq!(dropped_derivations(&engine), both);

    // Another divisor changes the rule of `q`, whose facts are derived anew.
    engine
        .set_parameter("d", 1)
        .expect("the program takes the value");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(dropped_derivations(&engine), &both[1..]);
    assert_eq!(engine.row_count("q").expect("an output"), 2);
}

/// One expression with more constants than an instruction addresses is
/// refused, not compiled with a wrapped operand.
#[test]
fn oversized_expressions_are_errors() {
    // Two structures of 35,000 non-ground pairs: each pair costs one
    // constant, and neither structure is too large on its own.
    let half = |from: usize| {
        (from..from + 35_000)
            .map(|index| format!("(?x, {index})"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let source = format!(
        "q(1) . p(?y) :- q(?x), ?y = (({}), ({})) .",
        half(0),
        half(35_000)
    );
    let program = parse(&source);
    let reports = Engine::new().check_program(program).into_diagnostics();
    assert!(
        reports
            .iter()
            .any(|report| report.code() == codes::EXPRESSION_TOO_LARGE),
        "{reports:?}"
    );
}
