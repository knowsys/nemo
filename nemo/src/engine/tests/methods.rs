//! What the program methods and runs leave in the engine: its registered predicates,
//! its program and its sources.

use super::*;

/// A program's outputs are the predicates it declares `@output` or exports.
///
/// A program that declares neither has as outputs the predicates that its rules and facts
/// give facts, so its imports are loaded partially as in any other program.
#[test]
fn outputs_are_declared_or_intensional() {
    let data = [("p.csv", "1,x\n2,y\n")];
    let declared = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, _) .\n\
         r(?a) :- q(?a) .\n@output r .\n@export q to csv {} .",
        &data,
    );
    assert_eq!(declared.outputs(), ["r", "q"]);
    assert_eq!(declared.declared_outputs(), ["r"]);

    let mut undeclared = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, _) .",
        &data,
    );
    assert_eq!(undeclared.outputs(), ["q"]);
    assert!(undeclared.declared_outputs().is_empty());
    assert_eq!(count(&mut undeclared, "q"), 2);

    // The import is not an output, so only the column that the rule reads is stored.
    assert_eq!(stored(&undeclared, "p"), (2, 1));
}

/// What an engine holds stays level over repeated checks, failed calls, changed settings and
/// replacements of programs of one size, each followed by a run: its statements, its sources,
/// its registered predicates and its log of rule applications.
#[test]
fn a_long_lived_engine_does_not_grow_with_its_calls() {
    let program = |value: usize| {
        format!(
            "@parameter $floor: int = 0 .\n@use lib::m {{}} as m .\n\
             r({value}) . q(?x) :- r(?x), ?x >= $floor .\ns(?x) :- m::p(?x) .\n"
        )
    };
    let size = |engine: &Engine| {
        (
            engine
                .loaded
                .as_ref()
                .map_or(0, |loaded| loaded.pipeline.statement_count()),
            engine.sources().count(),
            engine.stores.predicates.len(),
            engine.run.applications.len(),
        )
    };

    let mut engine = Engine::new();
    engine
        .register_module("lib::m", "@output p . p(0) .")
        .expect("the engine has no program");
    engine
        .set_program_text("main.rls", program(0))
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    engine.reason().expect("reasoning reaches the fixpoint");

    // The second round settles what the first call after the first program still holds.
    let mut settled = None;
    for round in 1..6 {
        engine
            .set_program_text("main.rls", program(round))
            .unwrap_or_else(|problems| panic!("{problems:?}"));
        engine.reason().expect("reasoning reaches the fixpoint");
        engine
            .set_program_text("main.rls", "r(1, 2) . q(?x) :- r(?x) .\n")
            .expect_err("`r` is used with two numbers of columns");
        engine
            .extend_program_text("more.rls", "r(1) . r(")
            .expect_err("the text does not parse");

        match settled {
            None if round == 2 => settled = Some(size(&engine)),
            None => {}
            Some(settled) => assert_eq!(size(&engine), settled, "round {round}"),
        }
    }

    assert_eq!(rows(&mut engine, "q"), [["5"]]);

    // A changed module, which the program reads when it is set again,
    // and changes of settings, which stage the program again, leave it level too.
    let mut settled = None;
    for round in 1..6 {
        engine
            .register_module("lib::m", format!("@output p . p({round}) ."))
            .expect("the name is a module name");
        engine
            .set_program_text("main.rls", program(5))
            .unwrap_or_else(|problems| panic!("{problems:?}"));
        engine
            .set_parameter("floor", if round % 2 == 0 { 0 } else { 1 })
            .expect("the program takes the value");
        engine
            .set_parameter("floor", "low")
            .expect_err("`$floor` is an integer");
        engine.reason().expect("reasoning reaches the fixpoint");

        match settled {
            None if round == 2 => settled = Some(size(&engine)),
            None => {}
            Some(settled) => assert_eq!(size(&engine), settled, "round {round}"),
        }
    }

    assert_eq!(rows(&mut engine, "s"), [["5"]]);

    // An engine without a program stays level over its checks.
    let mut engine = Engine::new();
    engine
        .register_module("lib::m", "@output p . p(0) .")
        .expect("the engine has no program");
    let mut settled = None;
    for round in 0..4 {
        let report = engine.check_program_text("main.rls", program(round));
        assert!(report.diagnostics().is_empty(), "{report:?}");
        let report = engine.check_program_text("main.rls", "q(?x, ?y) :- r(?x) .\n");
        assert!(!report.diagnostics().is_empty());

        match settled {
            None => settled = Some(size(&engine)),
            Some(settled) => assert_eq!(size(&engine), settled, "round {round}"),
        }
    }
}

/// A rule that derives one of its predicates anew keeps its logged applications,
/// which wrote the facts that its other predicate keeps.
#[test]
fn a_rule_with_a_kept_head_keeps_its_logged_applications() {
    let rule = "a(?x), b(?x) :- s(?x) .";
    let mut engine = Engine::new();
    engine
        .set_program_text(
            "main.rls",
            format!("s(1) . t(2) . {rule} a(?x) :- t(?x) .\n"),
        )
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    engine.reason().expect("reasoning reaches the fixpoint");
    let steps = |engine: &Engine| -> Vec<u64> {
        let applications = engine.run.applications.iter();
        applications.map(|logged| logged.step).collect()
    };
    let first = steps(&engine);
    assert_eq!(first.len(), 2, "each rule stored facts once");

    // `a` loses a rule, so its derived facts are dropped, and `b` keeps its own.
    engine
        .set_program_text("main.rls", format!("s(1) . t(2) . {rule}\n"))
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "a"), [["1"]]);
    assert_eq!(rows(&mut engine, "b"), [["1"]]);

    let steps = steps(&engine);
    assert_eq!(
        steps.len(),
        2,
        "the application that wrote `b`, and the new one"
    );
    assert!(first.contains(&steps[0]), "{first:?} {steps:?}");
    assert!(!first.contains(&steps[1]), "{first:?} {steps:?}");
}

/// A program that fails registers no predicate, so that a corrected program can be set,
/// even one that uses a predicate of the failed program with another number of columns.
#[test]
fn a_failed_program_registers_no_predicate() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("r(1, 2) . q(?x) :- r(?x) ."))
        .expect_err("`r` is used with two numbers of columns");
    let registered: Vec<&String> = engine.stores.predicates.keys().collect();
    assert!(registered.is_empty(), "{registered:?}");
    engine
        .set_program(parse("r(1) . q(?x) :- r(?x) ."))
        .expect("the corrected program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), [["1"]]);
}
