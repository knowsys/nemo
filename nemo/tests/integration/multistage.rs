//! Multi-stage reasoning: post-fixpoint rows, program extension, and replacement,
//! the verbs that continue a loaded engine.
//!
//! Rules without negation, aggregation or existential heads take new rows as free deltas.
//! Conclusions that depended on a grown predicate through negation, aggregation or the test of
//! an existential head drop and are computed again.
//! A replacement keeps what the change does not affect, so unchanged imports stay unread.

use nemo::{
    codes,
    engine::Engine,
    model::{Directive, Fact, Identifier, Statement},
};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::DataValue,
};

use crate::common::{TempDirectory, count, parse, rows, run};

/// One integer row.
fn row(values: &[i64]) -> Vec<DataValue> {
    values
        .iter()
        .map(|&value| DataValue::integer(value))
        .collect()
}

#[test]
fn positive_programs_take_rows_as_deltas() {
    let mut engine = run("
        @input edge .
        edge(1, 2) . edge(2, 3) .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    ");
    assert_eq!(engine.rows("reach").expect("reach").len(), 3);
    let derived_before = engine.derived_fact_count();

    engine
        .add_rows("edge", vec![row(&[3, 4])])
        .expect("rows import");
    engine.reason().expect("reasoning continues");

    // 1→2→3→4 closes into six pairs, three of them new.
    assert_eq!(engine.rows("reach").expect("reach").len(), 6);

    // Nothing was computed again, only the new conclusions were derived.
    assert_eq!(engine.derived_fact_count(), derived_before + 3);
}

#[test]
fn reasoning_again_without_changes_is_a_fixpoint() {
    let mut engine = run("edge(1, 2) . reach(?x, ?y) :- edge(?x, ?y) .");
    let applications = engine.rule_application_count();
    engine.reason().expect("an idle run succeeds");
    assert_eq!(
        engine.rule_application_count(),
        applications,
        "no rule re-applied"
    );
}

#[test]
fn negation_recovers_from_growth() {
    let mut engine = run("
        @input node . @input blocked .
        node(1) . node(2) . blocked(2) .
        free(?x) :- node(?x), ~blocked(?x) .
    ");
    assert_eq!(rows(&mut engine, "free"), vec!["1"]);

    // Growing the negated predicate invalidates an old conclusion.
    engine
        .add_rows("blocked", vec![row(&[1])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    assert!(rows(&mut engine, "free").is_empty());

    // Growing the positive side stays incremental.
    engine
        .add_rows("node", vec![row(&[3])])
        .expect("rows import");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "free"), vec!["3"]);
}

#[test]
fn guards_recover_from_growth() {
    // The emptiness guard flips once `stop` holds any row: the old
    // conclusions must go.
    let mut engine =
        run("@input stop . node(1) . go(?x) :- node(?x), ~stop(?y) . stop(9) :- never(9) .");
    assert_eq!(rows(&mut engine, "go"), vec!["1"]);
    engine
        .add_rows("stop", vec![row(&[7])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    assert!(rows(&mut engine, "go").is_empty());
}

#[test]
fn aggregates_recover_from_growth() {
    let mut engine = run("
        @input pay .
        pay(alice, 10) . pay(alice, 5) .
        total(?who, #sum(?amount per ?amount)) :- pay(?who, ?amount) .
    ");
    assert_eq!(rows(&mut engine, "total"), vec!["alice,15"]);

    engine
        .add_rows(
            "pay",
            vec![vec![DataValue::iri("alice"), DataValue::integer(7)]],
        )
        .expect("rows import");
    engine.reason().expect("recovery reasons");

    // The stale total dropped; only the new one stands.
    assert_eq!(rows(&mut engine, "total"), vec!["alice,22"]);
}

#[test]
fn recovery_cascades_through_dependents() {
    // The stale negation conclusion feeds a positive chain; dropping it
    // must take the chain along.
    let mut engine = run("
        @input blocked .
        node(1) . free(?x) :- node(?x), ~blocked(?x) .
        report(?x) :- free(?x) .
    ");
    assert_eq!(rows(&mut engine, "report"), vec!["1"]);
    engine
        .add_rows("blocked", vec![row(&[1])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    assert!(rows(&mut engine, "report").is_empty());
}

#[test]
fn recovery_follows_growth_through_derived_predicates() {
    // `blocked` and `paid` grow only once reasoning continues,
    // from the new rows of the predicates they are derived from.
    let mut engine = run("
        @input wall . @input pay .
        node(1) . node(2) . wall(1) .
        blocked(?x) :- wall(?x) .
        free(?x) :- node(?x), ~blocked(?x) .
        pay(10) .
        paid(?amount) :- pay(?amount) .
        total(#sum(?amount)) :- paid(?amount) .
    ");
    assert_eq!(rows(&mut engine, "free"), vec!["2"]);
    assert_eq!(rows(&mut engine, "total"), vec!["10"]);

    engine
        .add_rows("wall", vec![row(&[2])])
        .expect("rows import");
    engine
        .add_rows("pay", vec![row(&[5])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    assert!(rows(&mut engine, "free").is_empty());
    assert_eq!(rows(&mut engine, "total"), vec!["15"]);
}

/// A program whose existential rule gives `a` a null in `q`, and which counts the rows of `q`.
const COUNTED_NULL: &str = "p(a) . q(?x, !y) :- p(?x) . c(?x, #count(?y)) :- q(?x, ?y) .";

/// Reasons again, and asserts that `q` holds `row` alone and that `c` counts it once.
fn assert_null_replaced_by(engine: &mut Engine, row: &str) {
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(engine, "q"), vec![row]);
    assert_eq!(rows(engine, "c"), vec!["a,1"]);
}

/// A fact that a replacement adds to the head table of an existential rule satisfies the
/// frontier tuple that the rule gave a null, so the null goes, as a fresh run makes none.
#[test]
fn a_replacement_that_satisfies_an_existential_head_drops_its_null() {
    let mut engine = run(COUNTED_NULL);
    engine
        .set_program(parse(&format!("{COUNTED_NULL} q(a, b) .")))
        .expect("the replacement loads");
    assert_null_replaced_by(&mut engine, "a,b");
}

/// A fact that an extension adds to the head table of an existential rule satisfies the
/// frontier tuple that the rule gave a null, so the null goes, as a fresh run makes none.
#[test]
fn an_extension_that_satisfies_an_existential_head_drops_its_null() {
    let mut engine = run(COUNTED_NULL);
    engine
        .extend_program(parse("q(a, b) ."))
        .expect("the extension loads");
    assert_null_replaced_by(&mut engine, "a,b");
}

/// Rows that another rule derives into the head table of an existential rule from new input
/// rows satisfy the frontier tuple that the rule gave a null, so the null goes.
#[test]
fn rows_of_another_rule_that_satisfy_an_existential_head_drop_its_null() {
    let mut engine = run(&format!(
        "@input s . {COUNTED_NULL} q(?x, ?y) :- s(?x, ?y) ."
    ));
    engine
        .add_rows("s", vec![vec![DataValue::iri("a"), DataValue::iri("b")]])
        .expect("rows import");
    assert_null_replaced_by(&mut engine, "a,b");
}

/// A new rule whose rows satisfy the frontier tuple that an existential rule gave a null
/// drops the null, as a fresh run makes none.
#[test]
fn a_new_rule_that_satisfies_an_existential_head_drops_its_null() {
    let mut engine = run(COUNTED_NULL);
    engine
        .set_program(parse(&format!("{COUNTED_NULL} q(?x, ?x) :- p(?x) .")))
        .expect("the replacement loads");
    assert_null_replaced_by(&mut engine, "a,a");
}

/// An existential rule whose body gains rows gives nulls to the new matches alone,
/// and the nulls of the earlier matches stay.
#[test]
fn an_existential_rule_takes_new_matches_as_deltas() {
    let mut engine = run("@input p . p(a) . q(?x, !y) :- p(?x) .");
    let kept = rows(&mut engine, "q");
    let derived_before = engine.derived_fact_count();

    engine
        .add_rows("p", vec![vec![DataValue::iri("b")]])
        .expect("rows import");
    engine.reason().expect("reasoning continues");

    let grown = rows(&mut engine, "q");
    assert_eq!(grown.len(), 2);
    assert!(
        kept.iter().all(|row| grown.contains(row)),
        "{kept:?} in {grown:?}"
    );
    assert_eq!(engine.derived_fact_count(), derived_before + 1);
}

/// Two existential rules with one head table, one of which gains a match after a run,
/// hold the rows of a fresh run of the same program and rows.
#[test]
fn existential_rules_with_one_head_table_derive_what_a_fresh_run_derives() {
    let source = "@input p . s(a) . q(?x, !y) :- p(?x) . q(?x, !y), t(!y) :- s(?x) .";
    let added = || vec![vec![DataValue::iri("a")]];
    let mut kept = run(source);
    kept.add_rows("p", added()).expect("rows import");
    kept.reason().expect("reasoning continues");

    let mut fresh = Engine::new();
    fresh.set_program(parse(source)).expect("the program loads");
    fresh.add_rows("p", added()).expect("rows import");
    fresh.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(count(&mut kept, "q"), count(&mut fresh, "q"));
}

#[test]
fn imported_rows_pass_the_fact_gate() {
    let mut engine = run("@input p . @declare p(v: int) . p(1) . q(?x) :- p(?x) .");
    let refusal = engine
        .add_rows("p", vec![vec![DataValue::string("no")]])
        .expect_err("a declared type refuses the row");
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );
    assert_eq!(refusal.field("declared"), Some("int"));

    // A row has no source position, so the message names the column and a note the row.
    assert_eq!(refusal.field("column"), Some("1"));
    assert!(
        refusal
            .notes()
            .iter()
            .any(|note| note == "the fact given to the engine is `p(\"no\")`"),
        "{refusal:?}"
    );

    let refusal = engine
        .add_rows("p", vec![row(&[1, 2])])
        .expect_err("the arity is one predicate's");
    assert_eq!(refusal.code(), codes::ARITY_MISMATCH, "{refusal:?}");
    assert_eq!(refusal.field("arity"), Some("2"));
}

/// A column of an `@input` is inferred to hold any value that its declaration allows,
/// so rows of another type than the earlier ones leave the inferred types as they are.
#[test]
fn imported_rows_keep_the_inferred_types() {
    let mut engine = run("@input p . p(1) . q(?x) :- p(?x) .");
    let before = format!("{:?}", engine.column_types("p").expect("inferred"));
    engine
        .add_rows("p", vec![vec![DataValue::string("wide")]])
        .expect("an undeclared column takes any value");
    let after = format!("{:?}", engine.column_types("p").expect("inferred"));
    assert_eq!(before, after, "the inferred types hold");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.rows("q").expect("q").len(), 2);
}

#[test]
fn extension_adds_rules_over_stored_data() {
    let mut engine = run("edge(1, 2) . edge(2, 3) .");
    engine
        .extend_program(parse(
            "reach(?x, ?y) :- edge(?x, ?y) .
                       reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
        ))
        .expect("the extension compiles");
    engine.reason().expect("the new rules reason");
    assert_eq!(engine.rows("reach").expect("reach").len(), 3);
}

#[test]
fn extension_adds_facts_as_deltas() {
    let mut engine = run("edge(1, 2) . reach(?x, ?y) :- edge(?x, ?y) .");
    let derived_before = engine.derived_fact_count();
    engine
        .extend_program(parse("edge(2, 3) ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.rows("reach").expect("reach").len(), 2);
    assert_eq!(engine.derived_fact_count(), derived_before + 1);
}

/// After an extension, the revisions are those of the program as it is now:
/// the statements of the program that was set followed by the extension's, and what the
/// stages made of them.
#[test]
fn revisions_after_an_extension_are_of_the_extended_program() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("p(1) . q(?x) :- p(?x) ."))
        .expect("the program loads");
    engine
        .extend_program(parse("r(?x) :- q(?x) ."))
        .expect("the program extends");

    let revisions = engine.revisions();
    let written: Vec<&str> = revisions
        .iter()
        .filter(|revision| revision.stage == "written")
        .map(|revision| revision.text.as_str())
        .collect();
    assert_eq!(
        written,
        ["p(1) .
q(?x) :- p(?x) .
r(?x) :- q(?x) ."]
    );
}

/// The step at which the engine derived a fact, as its trace gives it.
fn derivation_step(engine: &mut Engine, fact: &str) -> u64 {
    let fact = Fact::parse(fact).expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    proof.derivation().expect("a rule derived the fact").step
}

/// An extension compiles the whole program again, and a loaded rule that comes out the same
/// keeps what it derived: its facts keep the steps at which they were derived.
#[test]
fn extension_keeps_the_derivations_of_the_loaded_rules() {
    let mut engine = run("edge(1, 2) . edge(2, 3) .
         reach(?x, ?y) :- edge(?x, ?y) .
         reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .");
    let step = derivation_step(&mut engine, "reach(1, 3) .");
    let derived_before = engine.derived_fact_count();

    engine
        .extend_program(parse("start(?x) :- edge(?x, _) ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");

    assert_eq!(derivation_step(&mut engine, "reach(1, 3) ."), step);
    assert_eq!(engine.derived_fact_count(), derived_before + 2);
}

/// An existential rule that an extension adds has made no null,
/// so the facts that another rule derived into its head table keep the steps at which they
/// were derived.
#[test]
fn extension_with_an_existential_rule_keeps_the_facts_of_its_head_table() {
    let mut engine = run("e(1) . f(2) . q(?x, ?x) :- e(?x) .");
    let step = derivation_step(&mut engine, "q(1, 1) .");

    engine
        .extend_program(parse("q(?x, !y) :- f(?x) ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");

    assert_eq!(derivation_step(&mut engine, "q(1, 1) ."), step);
    assert_eq!(count(&mut engine, "q"), 2);
}

/// A fact that an extension adds is stored once,
/// whether the predicate holds it as a fact or as a derived row.
/// The derived row goes with the next run, and the fact stays.
#[test]
fn an_extension_stores_a_fact_once() {
    let mut engine = run("p(1) . q(?x) :- p(?x) .");
    engine
        .extend_program(parse("p(1) ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "p"), vec!["1"]);

    let mut engine = run("r(1) . p(?x) :- r(?x) .");
    engine
        .extend_program(parse("p(1) ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "p"), vec!["1"]);
    let fact = Fact::parse("p(1) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let proof = response.proof(0).expect("the fact holds");
    assert!(proof.rule().is_none(), "the fact is an input fact");
}

/// Two extensions in a row, without reasoning in between, reason as one,
/// though each rebuilds the same import.
#[test]
fn two_extensions_without_reasoning_between_them() {
    let mut engine = Engine::new();
    engine
        .set_resource("p.csv", b"1,5\n2,7\n3,9\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@import p from csv { resource: \"p.csv\", format: (int, int) } .
             q(?a) :- p(?a, 5) .
             @output q .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
        .extend_program(parse("r(?a) :- p(?a, 7) . @output r ."))
        .expect("the first extension loads");
    engine
        .extend_program(parse("s(?a) :- p(?a, 9) . @output s ."))
        .expect("the second extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);
    assert_eq!(rows(&mut engine, "s"), vec!["3"]);
}

/// The load leaves out a rule that no output needs, and an extension that declares an output
/// that needs it makes the rule derive its facts.
#[test]
fn an_extension_needing_a_rule_that_the_load_left_out_applies_it() {
    let mut engine = run("p(1) . p(2) .
q(?x) :- p(?x) .
r(?x) :- p(?x), ?x > 1 .
@output q .");
    let refusal = engine.rows("r").expect_err("no output needs `r`");
    assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL);
    assert!(
        refusal.message().contains("no output needs its facts"),
        "{}",
        refusal.message()
    );

    engine
        .extend_program(parse("@output r ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), vec!["2"]);
    assert_eq!(rows(&mut engine, "q"), vec!["1", "2"]);
}

/// A failed extension takes back its warnings, as a discarded one does.
#[test]
fn a_failed_extension_takes_back_its_warnings() {
    let mut engine = run("p(1) .");
    let before = engine.reports().len();
    engine
        .extend_program(parse("@define f(?x) = ?x . p(1, 2) ."))
        .expect_err("`p` has one column");
    assert_eq!(engine.reports().len(), before, "{:?}", engine.reports());
}

/// Returns the codes of the engine's reports, in order.
fn reported(engine: &Engine) -> Vec<Code> {
    engine.reports().iter().map(Diagnostic::code).collect()
}

/// An extension reports the warnings about its own statements,
/// and not again those about the loaded statements, which the load reported.
#[test]
fn an_extension_does_not_repeat_the_warnings_of_the_loaded_program() {
    let mut engine = run("q(1) .
never(?x) :- q(?x), STRLEN(?x) > 2 .
@output q, never .");
    let warned = [codes::NEVER_FIRES, codes::DROPPED_DERIVATIONS];
    assert_eq!(reported(&engine), warned);

    engine
        .extend_program(parse("r(2) . @output r ."))
        .expect("the extension loads");
    assert_eq!(reported(&engine), warned);
    engine
        .extend_program(parse(
            "again(?x) :- r(?x), STRLEN(?x) > 2 . @output again .",
        ))
        .expect("the extension loads");
    assert_eq!(
        reported(&engine),
        [
            codes::NEVER_FIRES,
            codes::DROPPED_DERIVATIONS,
            codes::NEVER_FIRES
        ]
    );
}

/// The program of the tests of modules, which reads `p` of the module `lib::m`.
const USES_M: &str = "@use lib::m {} as m .\nq(?x) :- m::p(?x) .\n@output q .";

/// An extension links the engine's program again, so every `@use` of the extended program
/// reads its module as it is.
/// The warnings of linking are reported once.
#[test]
fn an_extension_links_the_program_again() {
    let mut engine = Engine::new();
    engine
        .set_module("lib::m", "@output p, ghost . p(1) .")
        .expect("the engine has no program");
    engine
        .set_program(parse(USES_M))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);

    // The module is as it was.
    engine
        .extend_program(parse("r(?x) :- q(?x) .\n@output r ."))
        .expect("the extension is added");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "r"), ["1"]);

    // The module has another text.
    engine
        .set_module("lib::m", "@output p, ghost . p(2) . p(3) .")
        .expect("the text is not linked");
    engine
        .extend_program(parse("s(?x) :- r(?x) .\n@output s ."))
        .expect("the program fits the text");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["2", "3"]);
    assert_eq!(rows(&mut engine, "s"), ["2", "3"]);
}

/// An extension is checked against the inputs of the modules as they are:
/// a module that declares another type for its input refuses the facts that the program binds
/// to it, though the statements that the module adds to the program stay the same.
#[test]
fn an_extension_checks_the_bindings_of_a_changed_module() {
    let module =
        |column: &str| format!("@input item({column}) .\n@output p .\np(?x) :- item(?x) .");
    let mut engine = Engine::new();
    engine
        .set_module("lib::m", module("string"))
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@use lib::m { item: e } as m .\ne(\"a\") .\nq(?x) :- m::p(?x) .\n@output q .",
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    engine
        .set_module("lib::m", module("int"))
        .expect("the text is not linked");
    let refused = engine
        .extend_program(parse("e(\"b\") ."))
        .expect_err("the input holds integers");
    assert_eq!(refused.code(), codes::BINDING_OUTSIDE_INPUT);
    assert_eq!(rows(&mut engine, "q"), ["\"a\""]);
}

/// While the modules of the engine's program are as they were, an extension appends to the
/// program, whose statements keep the sources that they point into.
#[test]
fn an_extension_keeps_the_sources_of_a_program_whose_modules_are_as_they_were() {
    let files =
        |engine: &Engine| -> Vec<_> { engine.sources().map(|source| source.file).collect() };
    let mut engine = Engine::new();
    engine
        .set_module("lib::m", "@output p . p(1) .")
        .expect("the engine has no program");
    engine
        .set_program(parse(USES_M))
        .expect("the program is set");
    let before = files(&engine);
    assert!(!before.is_empty(), "the module and its copy are sources");

    engine
        .extend_program(parse("r(?x) :- q(?x) ."))
        .expect("the extension is added");
    assert_eq!(files(&engine), before);
}

/// An extension fails if the engine's program does not fit a module as it is,
/// or if the extension does not fit the program, and leaves the engine as it was.
#[test]
fn a_failed_extension_after_a_module_changed_leaves_the_engine_as_it_was() {
    let mut engine = Engine::new();
    engine
        .set_module("lib::m", "@output p, ghost . p(1) .")
        .expect("the engine has no program");
    engine
        .set_program(parse(USES_M))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    engine
        .set_module("lib::m", "@output p, ghost . p(2) .")
        .expect("the text is not linked");
    engine
        .extend_program(parse("q(1, 2) ."))
        .expect_err("`q` has one argument");
    engine
        .set_module("lib::m", "@output other . other(2) .")
        .expect("the text is not linked");
    let refused = engine
        .extend_program(parse("r(1) ."))
        .expect_err("the module offers no `p`");
    assert_eq!(refused.code(), codes::NOT_OFFERED);

    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(reported(&engine), [codes::OFFERS_UNWRITTEN]);
    assert_eq!(rows(&mut engine, "q"), ["1"]);
    assert_eq!(engine.predicate("r"), None);
}

/// A replacement drops the reports about the program it replaces,
/// so it reports the warnings about its own program, also those that the replaced one had.
#[test]
fn a_replacement_reports_the_warnings_of_its_program_again() {
    let program = parse(
        "q(1) .
         never(?x) :- q(?x), STRLEN(?x) > 2 .
         @output q, never .",
    );
    let mut engine = Engine::new();
    engine
        .set_program(program.clone())
        .expect("the program loads");
    assert_eq!(reported(&engine), [codes::NEVER_FIRES]);

    engine
        .set_program(program)
        .expect("the program loads again");
    assert_eq!(reported(&engine), [codes::NEVER_FIRES]);
}

#[test]
fn extension_wakes_existing_negation() {
    // The new rule can populate `blocked` for the first time; the old
    // negation conclusion drops and recomputes.
    let mut engine = run("
        node(1) . node(2) . risky(2) .
        free(?x) :- node(?x), ~blocked(?x) .
    ");
    assert_eq!(rows(&mut engine, "free").len(), 2);
    engine
        .extend_program(parse("blocked(?x) :- risky(?x) ."))
        .expect("the extension compiles");
    engine.reason().expect("recovery reasons");
    assert_eq!(rows(&mut engine, "free"), vec!["1"]);
}

#[test]
fn extensions_keep_the_one_arity_rule() {
    let mut engine = run("p(1) .");
    let refusal = engine
        .extend_program(parse("p(1, 2) ."))
        .expect_err("one predicate, one arity");
    assert_eq!(refusal.code(), codes::ARITY_MISMATCH, "{refusal:?}");
    assert_eq!(refusal.field("arity"), Some("2"));

    // The failed extension left the engine standing.
    engine.reason().expect("the engine still reasons");
    assert_eq!(engine.rows("p").expect("p").len(), 1);
}

#[test]
fn extensions_cannot_change_loaded_meaning() {
    let mut engine = run("@prefix ex: <http://example.org/> . ex:p(1) .");
    let refusal = engine
        .extend_program(parse("@prefix ex: <http://other.org/> . ex:q(1) ."))
        .expect_err("rebinding a prefix is refused");
    assert_eq!(
        refusal.code(),
        codes::EXTENSION_REBINDS_PREFIX,
        "{refusal:?}"
    );

    let refusal = engine
        .extend_program(parse("@base <http://example.org/> ."))
        .expect_err("a late base is refused");
    assert_eq!(
        refusal.code(),
        codes::EXTENSION_DECLARES_BASE,
        "{refusal:?}"
    );

    // A new prefix, and the same binding again, are both fine.
    engine
        .extend_program(parse(
            "@prefix ex: <http://example.org/> . @prefix other: <http://other.org/> . other:q(1) .",
        ))
        .expect("consistent declarations extend");
}

#[test]
fn extensions_cannot_redefine_parameters() {
    let mut engine = run("@parameter $limit = 2 . big(?x) :- n(?x), ?x > $limit . n(1) . n(3) .");
    let refusal = engine
        .extend_program(parse("@parameter $limit = 0 ."))
        .expect_err("the loaded rules compiled with the value");
    assert_eq!(
        refusal.code(),
        codes::EXTENSION_REDEFINES_PARAMETER,
        "{refusal:?}"
    );
    assert_eq!(
        refusal.message(),
        "an extension cannot redefine parameter `$limit`"
    );
    engine
        .extend_program(parse(
            "@parameter $floor = 0 . low(?x) :- n(?x), ?x < $floor .",
        ))
        .expect("a new parameter extends");
}

/// A declaration that an extension adds is checked against the facts that the statements give,
/// and against the rows that only the store holds, those given through `add_rows`.
#[test]
fn late_declarations_check_the_store() {
    let mut engine = run("p(\"text\") .");
    let refusal = engine
        .extend_program(parse("@declare p(v: int) ."))
        .expect_err("the fact violates the declaration");
    assert_eq!(
        refusal.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );

    let mut engine = run("@input p .");
    engine
        .add_rows("p", [vec![DataValue::string("text")]])
        .expect("the row is taken");
    let refusal = engine
        .extend_program(parse("@declare p(v: int) ."))
        .expect_err("the store already violates the declaration");
    assert_eq!(
        refusal.code(),
        codes::EXISTING_VALUES_EXCLUDED,
        "{refusal:?}"
    );
    assert_eq!(refusal.field("stored"), Some("string"));
    engine
        .extend_program(parse("@declare q(v: int) . q(1) ."))
        .expect("a declaration over fresh data extends");
}

#[test]
fn replacement_retracts_rules() {
    let mut engine = run("
        node(1) . blocked(1) .
        free(?x) :- node(?x), ~blocked(?x) .
        blocked(?x) :- suspect(?x) .
        suspect(9) :- never(9) .
    ");
    assert!(rows(&mut engine, "free").is_empty());

    // Without the blocking fact, the conclusion returns.
    engine
        .set_program(parse(
            "
            node(1) .
            free(?x) :- node(?x), ~blocked(?x) .
            blocked(?x) :- suspect(?x) .
            suspect(9) :- never(9) .
        ",
        ))
        .expect("the replacement loads");
    engine.reason().expect("recomputation reasons");
    assert_eq!(rows(&mut engine, "free"), vec!["1"]);
}

#[test]
fn replacement_keeps_unchanged_imports_unread() {
    // The imported file is deleted after the first run reads it: a replacement that keeps
    // the predicate's data must succeed without it, and one that
    // rebuilds the predicate must fail trying to read it again.
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_multistage_replace.csv");
    std::fs::write(&path, "1\n2\n").expect("the temp file writes");
    let source = "@import p from csv{resource: \"nemo_multistage_replace.csv\", format: (int)} .
                  q(?x) :- p(?x) .";
    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.rows("q").expect("q").len(), 2);
    std::fs::remove_file(&path).expect("the temp file deletes");

    // Only a rule changes: the import stays unread, the data stands.
    let changed = "@import p from csv{resource: \"nemo_multistage_replace.csv\", format: (int)} .
                   q(?x) :- p(?x) . r(?x) :- p(?x) .";
    engine
        .set_program(parse(changed))
        .expect("unchanged imports stay unread");
    engine.reason().expect("recomputation reasons");
    assert_eq!(engine.rows("r").expect("r").len(), 2);

    // A new fact of `p` joins the rows of the import, which stays unread.
    let grown = "@import p from csv{resource: \"nemo_multistage_replace.csv\", format: (int)} .
                 p(3) . q(?x) :- p(?x) . r(?x) :- p(?x) .";
    engine
        .set_program(parse(grown))
        .expect("a new fact leaves the import unread");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), vec!["1", "2", "3"]);

    // Without the fact, `p` is rebuilt, which must read the import again.
    engine
        .set_program(parse(changed))
        .expect("the next run reads the import");
    engine
        .reason()
        .expect_err("the rebuilt predicate reads its import again");
}

#[test]
fn replacement_keeps_imported_rows_of_unchanged_predicates() {
    let mut engine = run("@input p . p(1) . q(?x) :- p(?x) .");
    engine.add_rows("p", vec![row(&[2])]).expect("rows import");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.rows("q").expect("q").len(), 2);

    // `p` is unchanged: the rows added to it through `add_rows` survive the replacement.
    engine
        .set_program(parse("@input p . p(1) . q(?x) :- p(?x) . r(?x) :- p(?x) ."))
        .expect("the replacement loads");
    engine.reason().expect("recomputation reasons");
    assert_eq!(engine.rows("r").expect("r").len(), 2);

    // `p` gains a fact: the rows added to it through `add_rows` stay beside it.
    engine
        .set_program(parse(
            "@input p . p(1) . p(5) . q(?x) :- p(?x) . r(?x) :- p(?x) .",
        ))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), vec!["1", "2", "5"]);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    // `p` loses a fact: it is rebuilt, and the rows added to it through `add_rows` stay.
    engine
        .set_program(parse("@input p . p(7) . q(?x) :- p(?x) ."))
        .expect("the replacement loads");
    engine.reason().expect("recomputation reasons");
    assert_eq!(rows(&mut engine, "q"), vec!["2", "7"]);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A replacement of the loaded program keeps what the rules derived, and applies no rule again:
/// a rule that is applied again would draw another random number.
#[test]
fn replacement_of_the_same_program_keeps_what_was_derived() {
    let source = "p(1) . q(?x, RAND()) :- p(?x) .";
    let mut engine = run(source);
    let derived = rows(&mut engine, "q");

    engine
        .set_program(parse(source))
        .expect("the replacement loads");
    assert_eq!(engine.derived_fact_count(), 1, "derived rows kept");
    assert!(engine.is_at_fixpoint(), "nothing is left to derive");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "q"), derived);
}

/// A replacement that adds or drops a prefix keeps what the rules of both programs derived,
/// and applies none of them again: no statement of both can use a prefix that one of them does
/// not declare.
#[test]
fn replacement_with_another_prefix_keeps_what_was_derived() {
    let source = "p(1) . q(?x, RAND()) :- p(?x) .";
    let prefix = "@prefix ex: <http://example.org/> .";
    let mut engine = run(source);
    let derived = rows(&mut engine, "q");

    engine
        .set_program(parse(&format!("{prefix} {source}")))
        .expect("the replacement loads");
    assert!(engine.is_at_fixpoint(), "nothing is left to derive");
    assert_eq!(rows(&mut engine, "q"), derived);

    // A new rule uses the prefix.
    engine
        .set_program(parse(&format!("{prefix} {source} ex:r(?x) :- p(?x) .")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "http://example.org/r"), ["1"]);
    assert_eq!(rows(&mut engine, "q"), derived);

    engine
        .set_program(parse(source))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert!(engine.predicate("http://example.org/r").is_none());
    assert_eq!(rows(&mut engine, "q"), derived);
}

/// A replacement that adds or drops a `@type` keeps what the rules of both programs derived:
/// no statement of both can name a type that one of them does not define.
/// One that defines a type name anew changes what the statements that name it mean.
#[test]
fn replacement_with_another_type_name_keeps_what_was_derived() {
    let source = "p(1) . p(\"a\") . q(?x, RAND()) :- p(?x) .";
    let mut engine = run(source);
    let derived = rows(&mut engine, "q");

    let typed = |definition: &str| {
        format!("@type t = {definition} . {source} r(?x) :- p(?x), isType(?x, t) .")
    };
    engine
        .set_program(parse(&typed("int")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), ["1"]);
    assert_eq!(rows(&mut engine, "q"), derived);

    // The rule of `r` is the same statement, and means another test.
    engine
        .set_program(parse(&typed("string")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), ["\"a\""]);
}

/// A type name is one name however a program states it, also under a base:
/// a replacement that defines it anew as an IRI changes what the statements that name it mean.
#[test]
fn replacement_that_defines_a_type_anew_under_another_writing_rebuilds() {
    let program = |definition: &str| {
        format!(
            "@base <http://b.example/> . @type t = {definition} . \
             p(1) . p(\"a\") . r(?x) :- p(?x), isType(?x, t) ."
        )
    };
    let mut engine = run(&program("int"));
    assert_eq!(rows(&mut engine, "http://b.example/r"), ["1"]);

    // The parser writes the name of a type as a bare name.
    let mut replacing = parse(&program("string"));
    for statement in &mut replacing.statements {
        if let Statement::Directive(Directive::Type(directive)) = statement {
            directive.name = Identifier::Iri(String::from("t"));
        }
    }
    engine
        .set_program(replacing)
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "http://b.example/r"), ["\"a\""]);
}

/// A replacement that adds a base gives every bare name another meaning,
/// so it keeps nothing that the loaded program stored.
#[test]
fn replacement_with_a_base_rebuilds_every_predicate() {
    let source = "p(1) . q(?x) :- p(?x) .";
    let mut engine = run(source);

    engine
        .set_program(parse(&format!("@base <http://b.example/> . {source}")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning starts over");
    assert_eq!(rows(&mut engine, "http://b.example/q"), ["1"]);
    assert!(engine.predicate("q").is_none());
}

/// A replacement that adds a directive without effect keeps what the rules derived.
#[test]
fn replacement_with_an_ignored_directive_keeps_what_was_derived() {
    let source = "p(1) . q(?x, RAND()) :- p(?x) .";
    let mut engine = run(source);
    let derived = rows(&mut engine, "q");

    engine
        .set_program(parse(&format!("@define f(?x) = ?x + 1 . {source}")))
        .expect("the replacement loads");
    assert!(engine.is_at_fixpoint(), "nothing is left to derive");
    assert_eq!(rows(&mut engine, "q"), derived);
}

/// A replacement that adds, changes or drops the declaration of a predicate keeps the facts of
/// the predicate while the declared columns have the same names:
/// the new program is checked against the declaration, which changes no fact.
#[test]
fn replacement_with_another_declaration_keeps_what_was_derived() {
    let source = "p(1) . q(?x, RAND()) :- p(?x) . r(?y) :- q(?x, ?y) .";
    let mut engine = run(source);
    let derived = rows(&mut engine, "q");

    for declaration in [
        "@declare q(int, double) .",
        "@declare q(any, any) .",
        "@declare q(first: any, second: any) .",
        "",
    ] {
        engine
            .set_program(parse(&format!("{declaration} {source}")))
            .expect("the replacement loads");
        assert!(engine.is_at_fixpoint(), "{declaration}");
        assert_eq!(rows(&mut engine, "q"), derived, "{declaration}");
    }
}

/// A declaration that a fact of both programs does not fit is refused as it is in a first
/// program, and the engine keeps its program.
#[test]
fn replacement_with_a_declaration_that_a_kept_fact_does_not_fit_is_refused() {
    let source = "q(\"a\") . r(?x) :- q(?x) .";
    let declared = format!("@declare q(int) . {source}");
    let first = Engine::new()
        .set_program(parse(&declared))
        .expect_err("the fact is a string");

    let mut engine = run(source);
    let refused = engine
        .set_program(parse(&declared))
        .expect_err("the fact is a string");
    assert_eq!(refused.code(), first.code());
    assert_eq!(refused.message(), first.message());
    assert!(engine.is_at_fixpoint(), "the engine keeps its program");
    assert_eq!(rows(&mut engine, "r"), ["\"a\""]);
}

/// A declaration that gives a predicate another number of arguments than its data showed
/// stores the predicate's facts anew: the import is read again, by the declared number.
#[test]
fn replacement_with_a_declared_arity_rebuilds_a_predicate_that_its_data_sized() {
    let import = "@import p from csv { resource: \"p.csv\" } . @output p .";
    let mut engine = Engine::new();
    engine
        .set_resource("p.csv", b"1,2\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(import))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["1,2"]);

    engine
        .set_program(parse(&format!("@declare p(any, any, any) . {import}")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(
        rows(&mut engine, "p").is_empty(),
        "a row of two values is no fact of `p`"
    );
}

/// Discarding the derived facts keeps the input facts, also those given from outside the
/// program, and the next run derives everything again.
#[test]
fn discarding_the_derived_facts_derives_them_again() {
    let refusal = Engine::new()
        .discard_derived_facts()
        .expect_err("no program is loaded");
    assert_eq!(refusal.code(), codes::NO_PROGRAM);

    let mut engine = run("@input p . p(1) . q(?x, RAND()) :- p(?x) . r(?x) :- q(?x, ?y) .");
    engine.add_rows("p", vec![row(&[2])]).expect("rows import");
    engine.reason().expect("reasoning continues");
    let (loaded, derived) = (engine.input_fact_count(), engine.derived_fact_count());
    let drawn = rows(&mut engine, "q");

    engine.discard_derived_facts().expect("a program is loaded");
    assert!(!engine.is_at_fixpoint());
    assert_eq!(
        (engine.input_fact_count(), engine.derived_fact_count()),
        (loaded, 0),
        "only the derived rows dropped"
    );

    engine.reason().expect("reasoning starts over");
    assert_eq!(engine.derived_fact_count(), derived);
    assert_eq!(rows(&mut engine, "r"), vec!["1", "2"]);
    assert_ne!(rows(&mut engine, "q"), drawn, "the rule drew new numbers");
}

/// A replacement without a fact drops what followed from the fact,
/// and keeps what the rules derived from the other predicates.
#[test]
fn replacement_retracts_facts() {
    let mut engine = run("
        p(1) . p(2) . s(5) .
        q(?x) :- p(?x) . r(?x) :- q(?x) .
        t(?x, RAND()) :- s(?x) .
    ");
    assert_eq!(rows(&mut engine, "r"), vec!["1", "2"]);
    let kept = rows(&mut engine, "t");

    engine
        .set_program(parse(
            "
            p(1) . s(5) .
            q(?x) :- p(?x) . r(?x) :- q(?x) .
            t(?x, RAND()) :- s(?x) .
        ",
        ))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);
    assert_eq!(rows(&mut engine, "r"), vec!["1"]);
    assert_eq!(rows(&mut engine, "t"), kept);
}

/// A replacement without a rule drops the facts that only this rule derived, with what followed
/// from them, and keeps what the other rules derived from other predicates.
#[test]
fn replacement_retracts_what_a_removed_rule_derived() {
    let mut engine = run("
        a(1) . b(2) .
        q(?x) :- a(?x) . q(?x) :- b(?x) . r(?x) :- q(?x) .
        t(?x, RAND()) :- a(?x) .
    ");
    assert_eq!(rows(&mut engine, "r"), vec!["1", "2"]);
    let kept = rows(&mut engine, "t");

    engine
        .set_program(parse(
            "
            a(1) . b(2) .
            q(?x) :- a(?x) . r(?x) :- q(?x) .
            t(?x, RAND()) :- a(?x) .
        ",
        ))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);
    assert_eq!(rows(&mut engine, "r"), vec!["1"]);
    assert_eq!(rows(&mut engine, "t"), kept);
}

/// A replacement that binds a prefix to another IRI gives the same statements other names,
/// so it keeps nothing that the loaded program stored.
#[test]
fn replacement_with_a_changed_prefix_rebuilds_every_predicate() {
    let mut engine = run("@prefix ex: <http://a.example/> . ex:p(1) . q(?x) :- ex:p(?x) .");
    assert_eq!(engine.row_count("http://a.example/p").expect("`ex:p`"), 1);

    engine
        .set_program(parse(
            "@prefix ex: <http://b.example/> . ex:p(1) . q(?x) :- ex:p(?x) .",
        ))
        .expect("the replacement loads");
    engine.reason().expect("reasoning starts over");
    assert_eq!(engine.row_count("http://b.example/p").expect("`ex:p`"), 1);
    assert!(engine.predicate("http://a.example/p").is_none());
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);
}

/// A replacement that changes the declaration of a predicate stores its facts anew:
/// the same fact means another row once the declared columns change places.
#[test]
fn replacement_with_a_changed_declaration_rebuilds_the_predicate() {
    let statements = "p(a: 1, b: 2) . q(?x) :- p(b: ?x) .";
    let mut engine = run(&format!("@declare p(a: int, b: int) . {statements}"));
    assert_eq!(rows(&mut engine, "p"), vec!["1,2"]);

    engine
        .set_program(parse(&format!("@declare p(b: int, a: int) . {statements}")))
        .expect("the replacement loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "p"), vec!["2,1"]);
    assert_eq!(rows(&mut engine, "q"), vec!["2"]);
}

/// A replacement registers the predicates of the new program alone,
/// so a derived predicate may come back with another number of columns.
#[test]
fn replacement_changes_the_arity_of_a_derived_predicate() {
    let mut engine = run("p(1) . q(?x) :- p(?x) .");
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);

    engine
        .set_program(parse("p(1) . q(?x, ?x) :- p(?x) ."))
        .expect("the new program uses `q` with one number of columns");
    engine.reason().expect("recomputation reasons");
    assert_eq!(rows(&mut engine, "q"), vec!["1,1"]);
}

/// A replacement forgets a predicate that the new program leaves out,
/// so a later extension may name it again, at any arity.
#[test]
fn replacement_forgets_the_predicates_that_the_new_program_leaves_out() {
    let mut engine = run("p(1) . q(?x) :- p(?x) . r(?x) :- q(?x) .");

    engine
        .set_program(parse("p(1) ."))
        .expect("the replacement loads");
    engine
        .extend_program(parse("q(?x, ?x) :- p(?x) . r(7, 8, 9) ."))
        .expect("`q` and `r` are free to have other numbers of columns");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "q"), vec!["1,1"]);
    assert_eq!(rows(&mut engine, "r"), vec!["7,8,9"]);
}

#[test]
fn open_cursors_notice_recovery() {
    let mut engine = run("@input blocked . node(1) . free(?x) :- node(?x), ~blocked(?x) .");
    let mut cursor = engine.cursor("free").expect("the cursor opens");
    engine
        .add_rows("blocked", vec![row(&[1])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    assert!(!engine.is_cursor_valid(&cursor));
    let refusal = engine
        .read_chunk(&mut cursor, 16)
        .expect_err("the world shifted under the cursor");
    assert_eq!(refusal.code(), codes::CURSOR_INVALIDATED);
}

#[test]
fn the_checks_tell_which_methods_fail() {
    let mut engine = Engine::new();
    assert!(!engine.has_program());
    let refusal = engine.reason().expect_err("there is nothing to reason");
    assert_eq!(refusal.code(), codes::NO_PROGRAM);

    engine
        .set_program(parse("@input p . p(1) . q(?x) :- p(?x) ."))
        .expect("the program loads");
    assert!(engine.has_program());
    let report = engine.check_program(parse("r(?x) :- s(?x, ?y) . s(1) ."));
    let found: Vec<Code> = report.diagnostics().iter().map(Diagnostic::code).collect();
    assert!(!found.is_empty(), "a check with a program finds problems");
    assert!(engine.has_program(), "a check leaves the program");

    assert!(!engine.is_at_fixpoint());
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(engine.is_at_fixpoint());
    engine.add_rows("p", vec![row(&[2])]).expect("rows import");
    assert!(!engine.is_at_fixpoint());

    let cursor = engine.cursor("q").expect("the cursor opens");
    assert!(engine.is_cursor_valid(&cursor));
}

#[test]
fn counters_track_the_store_through_recovery() {
    let mut engine = run("
        @input blocked .
        node(1) . node(2) .
        free(?x) :- node(?x), ~blocked(?x) .
    ");
    engine
        .add_rows("blocked", vec![row(&[1]), row(&[2])])
        .expect("rows import");
    engine.reason().expect("recovery reasons");
    let stored: usize = ["node", "blocked", "free"]
        .iter()
        .map(|predicate| engine.row_count(predicate).expect("the predicate exists"))
        .sum();
    assert_eq!(
        engine.input_fact_count() + engine.derived_fact_count(),
        stored
    );
}

/// A replacement whose rules read past what a pruning plan stored reads the import whole again,
/// and nothing is refused, with the passes on and with imports retained.
#[test]
fn replacements_reread_imports_the_new_rules_read_past() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_multistage_reread.csv");
    std::fs::write(&path, "1,5\n2,7\n").expect("the temp file writes");
    let first = "@import p from csv{resource: \"nemo_multistage_reread.csv\", format: (int,int)} .
q(?a) :- p(?a, 5) .
";
    let second = "@import p from csv{resource: \"nemo_multistage_reread.csv\", format: (int,int)} .
q(?a) :- p(?a, 5) .
s(?a, ?v) :- p(?a, ?v) .
";
    for retained in [false, true] {
        let mut engine = Engine::new();
        if retained {
            engine
                .keep_import_columns()
                .expect("the engine has no program");
        }

        engine
            .set_import_directory(directory)
            .expect("the engine has no program");
        engine.set_program(parse(first)).expect("the program loads");
        engine.reason().expect("reasoning reaches the fixpoint");
        assert_eq!(rows(&mut engine, "q"), vec!["1"]);
        engine
            .set_program(parse(second))
            .expect("the import is read again");
        engine.reason().expect("reasoning reaches the fixpoint");
        assert_eq!(rows(&mut engine, "s"), vec!["1,5", "2,7"]);
    }
}

/// A replacement whose rules read past what was stored of several imports reads each of them
/// again: one by another condition, the other by a column that was left out.
#[test]
fn replacements_reread_every_import_the_new_rules_read_past() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    std::fs::write(directory.join("nemo_multistage_first.csv"), "1,5\n2,7\n")
        .expect("the temp file writes");
    std::fs::write(directory.join("nemo_multistage_second.csv"), "1,8\n2,9\n")
        .expect("the temp file writes");
    let imports = "@import p from csv{resource: \"nemo_multistage_first.csv\", format: (int,int)} .
@import r from csv{resource: \"nemo_multistage_second.csv\", format: (int,int)} .
";
    let first = format!("{imports}q(?a) :- p(?a, 5), r(?a, ?v) .\n@output q .\n");
    let second = format!("{imports}s(?a, ?v, ?w) :- p(?a, ?v), r(?a, ?w) .\n");

    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(&first))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), vec!["1"]);
    engine
        .set_program(parse(&second))
        .expect("both imports are read again");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "s"), vec!["1,5,8", "2,7,9"]);
}

/// A failed extension leaves no registration behind: what it named can
/// be named again, at any arity.
#[test]
fn failed_extensions_leave_no_registrations_behind() {
    let mut engine = run("p(1) . q(?x) :- p(?x) .");
    let failing = parse("r(?x) :- n(?x, ?y) . n(1, 2, 3) .");
    engine
        .extend_program(failing)
        .expect_err("`n` is used with two numbers of columns");
    assert!(
        !engine
            .predicates()
            .iter()
            .any(|info| info.name == "n" || info.name == "r"),
        "{:?}",
        engine.predicates()
    );
    engine
        .extend_program(parse("r(?x) :- n(?x) . n(1) ."))
        .expect("n is free to be one column wide");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), vec!["1"]);
}
