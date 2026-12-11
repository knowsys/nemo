//! How the rules are grouped into strata, and how their tables and plans are laid out.

use super::*;

/// Returns the strata of a program after loading it, as lists of rule indices.
///
/// The rules are numbered in the order in which they are written.
fn strata(source: &str) -> Vec<Vec<usize>> {
    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program loads");

    engine
        .loaded
        .as_ref()
        .expect("the program is loaded")
        .compiled
        .strata
        .clone()
}

/// A rule that restrains an existential rule and does not depend on it is in an earlier
/// stratum, wherever it and the rules that it reads are written.
#[test]
fn a_restraining_rule_comes_before_the_existential_rule() {
    let written_later = "a(1) .\n\
                         r(?x, !z) :- a(?x) .\n\
                         r(?x, 5) :- a(?x) .";
    assert_eq!(strata(written_later), vec![vec![1], vec![0]]);

    let reading_a_later_rule = "a(1) .\n\
                               r(?x, 5) :- b(?x) .\n\
                               r(?x, !z) :- a(?x) .\n\
                               b(?x) :- a(?x) .";
    assert_eq!(
        strata(reading_a_later_rule),
        vec![vec![2], vec![0], vec![1]]
    );
}

/// A rule that restrains an existential rule and reads what that rule derives is in its
/// stratum, so that the existential rule is not applied to its fixpoint before the
/// restraining rule is applied.
#[test]
fn a_restraining_rule_that_reads_the_existential_rule_shares_its_stratum() {
    let source = "p(a) .\n\
                  q(?x, ?x) :- p(?x) .\n\
                  q(?x, !y), p(!y) :- p(?x) .";
    assert_eq!(strata(source), vec![vec![0, 1]]);
}

/// Beside a restrain edge that closes a cycle through a negation, the other restrain edges
/// order and join strata.
#[test]
fn restrain_edges_beside_a_negation_are_kept() {
    // The second rule restrains the first and negates what the first derives.
    // The last rule restrains the third, and nothing keeps it from coming first.
    let ordering = "a(1) . c(1) . d(1) .\n\
                    p(?x), h(?x, !n) :- a(?x) .\n\
                    h(?x, 1) :- c(?x), g(?x, ?y), ~p(?x) .\n\
                    g(?x, !m) :- d(?x) .\n\
                    g(?x, 2) :- p(?x) .";
    assert_eq!(strata(ordering), vec![vec![0], vec![3], vec![2], vec![1]]);

    // The first and the last rule restrain the second. The last one negates what it derives,
    // and the first one reads it.
    let joining = "p(a) . b(a) .\n\
                   q(?x, ?x) :- p(?x) .\n\
                   q(?x, !y), p(!y) :- p(?x) .\n\
                   q(?x, c) :- b(?x), ~p(?x) .";
    assert_eq!(strata(joining), vec![vec![0, 1], vec![2]]);
}

/// Restrain edges do not make a program unstratified:
/// one that would close a cycle through a negation is left out.
#[test]
fn restrain_edges_around_a_negation_are_left_out() {
    // The first rule restrains the second, which derives what the first negates.
    let restrained_by_the_negating_rule = "s(1) . t(2) .\n\
                                           q(?x) :- s(?x), ~p(?x) .\n\
                                           p(?x), q(!v) :- t(?x) .";
    assert_eq!(
        strata(restrained_by_the_negating_rule),
        vec![vec![1], vec![0]]
    );

    // The two existential rules restrain each other, and a negation lies between them.
    let restraining_each_other = "a(1) . b(2) .\n\
                                  r(?x, !y), s(?x) :- a(?x) .\n\
                                  m(?x) :- b(?x), ~s(?x) .\n\
                                  r(?x, !z) :- m(?x) .";
    assert_eq!(
        strata(restraining_each_other),
        vec![vec![0], vec![1], vec![2]]
    );
}

/// A table that a stratum leaves final is merged into one block before a later stratum
/// reads it.
#[test]
fn a_finished_table_merges_whole_before_later_strata_read_it() {
    // `path` grows over several iterations, and `reach` reads it in a later
    // stratum, which does not write `path`.
    let source = "e(1, 2) . e(2, 3) . e(3, 4) . e(4, 5) . e(5, 6) .\n\
                  path(?x, ?y) :- e(?x, ?y) .\n\
                  path(?x, ?z) :- path(?x, ?y), e(?y, ?z) .\n\
                  reach(?y) :- path(1, ?y) .";
    let program = parse(source);
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let &Registered { table: path, .. } = engine.stores.predicates.get("path").expect("registered");
    assert_eq!(engine.stores.manager.blocks(path).len(), 1);
    assert_eq!(count(&mut engine, "reach"), 5);
}

/// The plan layout runs a rule's operators inside its joins,
/// so each shape runs in as few units as the executor allows:
///
/// - One unit for a plain rule, and one for a negation over variables.
/// - A computed head column, a filter calling a nondeterministic function, or a
///   negation over a computed column ends a unit below it.
/// - Several heads read one shared result.
/// - An aggregate and an existential check read units of their own.
///
/// A shape that runs in more units than these lost a fusion.
#[test]
fn rule_shapes_run_in_few_units() {
    let facts = "e(1, 2) . e(2, 3) . e(3, 4) . f(3) . g(3, 3) .";
    let cases: &[(&str, &str)] = &[
        ("plain", "p(?x, ?y) :- e(?x, ?z), e(?z, ?y) ."),
        ("computed head", "p(?x, ?y + 1) :- e(?x, ?z), e(?z, ?y) ."),
        ("drawing filter", "p(?x) :- e(?x, ?y), RAND() < 2 ."),
        ("several heads", "p(?x), q(?y) :- e(?x, ?z), e(?z, ?y) ."),
        ("negation", "p(?x, ?y) :- e(?x, ?y), ~f(?y) ."),
        (
            "negation over a computed column",
            "p(?x, ?y) :- e(?x, ?y), ?z = ?y + 1, ~f(?z) .",
        ),
        (
            "negation with a constant",
            "p(?x, ?y) :- e(?x, ?y), ~g(?y, 3) .",
        ),
        ("aggregate", "c(?x, #count(?y)) :- e(?x, ?z), e(?z, ?y) ."),
        ("existential", "p(?x, !v) :- e(?x, ?y) ."),
    ];
    let expected = [1, 2, 2, 3, 1, 2, 2, 3, 3];
    for ((name, rule), steps) in cases.iter().zip(expected) {
        let engine = run(&format!(
            "{facts}
{rule}"
        ));
        assert_eq!(rule_steps(&engine), vec![steps], "{name}");
    }
}
