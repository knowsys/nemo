//! What the loading methods leave in the engine: its registered predicates, its program,
//! its sources, and the instant of the next run.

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

    let mut undeclared = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, _) .",
        &data,
    );
    assert_eq!(undeclared.outputs(), ["q"]);
    assert_eq!(count(&mut undeclared, "q"), 2);

    // The import is not an output, so only the column that the rule reads is stored.
    assert_eq!(stored(&undeclared, "p"), (2, 1));
}

/// A loading method that fails, or is suspended and discarded, leaves the choice of the
/// instant to the next one, while a failure after a successful load keeps the load's instant.
#[test]
fn only_a_successful_loading_call_chooses_the_instant() {
    let missing = || parse("@import p from csv { resource: \"no-such-file.csv\" } . @output p .");
    let mut engine = Engine::new();
    assert!(engine.load(missing()).is_err(), "the resource is missing");
    assert!(
        engine.run.next_context.is_none(),
        "a failed load chooses no instant"
    );

    let progress = engine
        .start_load(parse(
            "@import p from csv { resource: \"http://example.org/p.csv\" } . @output p .",
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(
        matches!(progress, Progress::Suspended(_)),
        "the import is suspended for its resource"
    );
    assert!(
        engine.run.next_context.is_some(),
        "a suspended load keeps its choice"
    );
    assert!(engine.cancel_suspended());
    assert!(
        engine.run.next_context.is_none(),
        "a discarded load chooses no instant"
    );

    engine
        .load(parse("p(1) ."))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let chosen = engine.run.next_context;
    assert!(chosen.is_some(), "a successful load chooses the instant");
    assert!(
        engine.extend_program(missing()).is_err(),
        "the resource is missing"
    );
    assert_eq!(
        engine.run.next_context, chosen,
        "a failed extension keeps the load's instant"
    );
}

/// A loading method that fails when it reads its data, or that is discarded while it is
/// suspended, leaves the engine with the program that it had, or with none.
#[test]
fn an_abandoned_loading_method_leaves_the_program_that_was_loaded() {
    let missing = "@import p from csv { resource: \"no-such-file.csv\" } . @output p .";
    let mut engine = Engine::new();
    engine
        .load(parse(missing))
        .expect_err("the resource is missing");
    assert!(!engine.has_program());

    let progress = engine
        .start_load(parse(
            "@import p from csv { resource: \"http://example.org/p.csv\" } . @output p .",
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(matches!(progress, Progress::Suspended(_)));
    assert!(engine.cancel_suspended());
    assert!(!engine.has_program());

    engine
        .load(parse("r(1) . q(?x) :- r(?x) ."))
        .expect("the program loads");
    let loaded = engine.revisions();
    engine
        .extend_program(parse(missing))
        .expect_err("the resource is missing");
    assert_eq!(engine.revisions(), loaded);
    engine
        .replace(parse(missing))
        .expect_err("the resource is missing");
    assert_eq!(engine.revisions(), loaded);

    // The loaded program is still the one that runs.
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), [["1"]]);
}

/// A check while a loading method is suspended keeps the sources of the suspended program,
/// which the method still points into when it is resumed.
#[test]
fn a_check_keeps_the_sources_of_a_suspended_method() {
    let mut engine = Engine::new();
    let file = engine
        .add_transient_source(
            "main.rls",
            "@import p from csv { resource: \"http://example.org/p.csv\" } . @output p .
",
        )
        .expect("the text is small");
    let (program, problems) = engine.parse_source(file);
    assert!(problems.is_empty(), "{problems:?}");
    let progress = engine
        .start_load(program)
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    assert!(matches!(progress, Progress::Suspended(_)));

    let report = engine.check_program_text(
        "other.rls",
        "q(1) .
",
    );
    assert!(report.diagnostics().is_empty(), "{report:?}");
    assert!(engine.source_text(file).is_some());
}

/// What an engine holds stays level over repeated checks, failed loads and replacements of
/// programs of one size, each followed by a run: its statements, its sources,
/// its registered predicates and its log of rule applications.
#[test]
fn a_long_lived_engine_does_not_grow_with_its_calls() {
    let program = |value: usize| format!("r({value}) . q(?x) :- r(?x) .\n");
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
        .load_source("main.rls", program(0))
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    engine.reason().expect("reasoning reaches the fixpoint");

    // The second round settles what the first call after a load still holds.
    let mut settled = None;
    for round in 1..6 {
        engine
            .replace_source("main.rls", program(round))
            .unwrap_or_else(|problems| panic!("{problems:?}"));
        engine.reason().expect("reasoning reaches the fixpoint");
        engine
            .replace_source("main.rls", "r(1, 2) . q(?x) :- r(?x) .\n")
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

    // An engine without a program stays level over its checks.
    let mut engine = Engine::new();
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
        .load_source(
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
        .replace_source("main.rls", format!("s(1) . t(2) . {rule}\n"))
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

/// A load that fails registers no predicate, so that a corrected program loads,
/// even one that uses a predicate of the failed program with another number of columns.
#[test]
fn a_failed_load_registers_no_predicate() {
    let mut engine = Engine::new();
    engine
        .load(parse("r(1, 2) . q(?x) :- r(?x) ."))
        .expect_err("`r` is used with two numbers of columns");
    let registered: Vec<&String> = engine.stores.predicates.keys().collect();
    assert!(registered.is_empty(), "{registered:?}");
    engine
        .load(parse("r(1) . q(?x) :- r(?x) ."))
        .expect("the corrected program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), [["1"]]);
}
