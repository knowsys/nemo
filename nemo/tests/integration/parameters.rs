//! The values that [set_parameter](Engine::set_parameter) gives the parameters of a program.

use nemo::{
    codes,
    engine::{Engine, PredicateSelection},
    model::{Fact, Term},
    trace::query::{QueryChildren, TableEntriesForTreeNodesQuery},
};
use nemo_physical::value::DataValue;

use crate::common::{Responder, count, extend, load_resources, one_error, parse, rows};

/// A program whose rule keeps the numbers below `$limit`, which is declared without a value.
const BELOW_LIMIT: &str = "@parameter $limit: int .
    n(1) . n(2) . n(3) .
    small(?x) :- n(?x), ?x < $limit .";

/// A set value fills a parameter that is declared without one,
/// and replaces the value that a declaration states.
#[test]
fn a_set_value_fills_a_declaration_and_replaces_its_own_value() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");

    // The name may be written with its `$`.
    engine
        .set_parameter("$unit", "points")
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@parameter $limit: int .
             @parameter $unit: string = \"none\" .
             n(1) . n(2) . n(3) .
             small(?x, $unit) :- n(?x), ?x < $limit .",
        ))
        .expect("every parameter has a value");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        engine.rows("small").expect("the program derives `small`"),
        vec![
            vec![DataValue::integer(1), DataValue::string("points")],
            vec![DataValue::integer(2), DataValue::string("points")],
        ]
    );
}

/// Returns the names of the parameters whose set values the engine reports as unused.
fn unused_values(engine: &Engine) -> Vec<String> {
    engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::UNUSED_PARAMETER_VALUE)
        .map(|report| {
            report
                .field("name")
                .expect("the warning names it")
                .to_owned()
        })
        .collect()
}

/// A value set for a parameter that the program does not declare is reported with a warning,
/// which names the parameters that the program declares, and the program is set without it.
/// The value waits for a program that declares the parameter.
/// A check of such a program reports the same warning.
#[test]
fn a_value_for_an_undeclared_parameter_waits_for_a_program_that_declares_it() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limt", 3)
        .expect("the engine has no program");

    let report = engine.check_program(parse("@parameter $limit: int = 1 .\np($limit) ."));
    let [warning] = report.diagnostics() else {
        panic!("the check warns about the value: {report:?}");
    };
    assert_eq!(warning.code(), codes::UNUSED_PARAMETER_VALUE);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    engine
        .set_program(parse("@parameter $limit: int = 1 .\np($limit) ."))
        .expect("the program is set without the value");
    assert_eq!(unused_values(&engine), ["limt"]);
    let warning = &engine.reports()[0];
    assert!(
        warning.notes().iter().any(|note| note.contains("`$limit`")),
        "{warning:?}"
    );
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["1"]);

    engine
        .set_program(parse("@parameter $limt: int = 1 .\np($limt) ."))
        .expect("the program declares `$limt`");
    assert!(unused_values(&engine).is_empty(), "{:?}", engine.reports());
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["3"]);
}

/// A value for a parameter that the engine's program does not declare is refused,
/// with the parameters that the program declares, and is not set.
/// So is a value that is set already, which waits for another program.
#[test]
fn a_value_for_a_parameter_that_the_engines_program_lacks_is_refused() {
    let mut engine = Engine::new();
    engine
        .set_parameter("floor", 0)
        .expect("the engine has no program");
    engine
        .set_program(parse("@parameter $limit: int = 1 .\np($limit) ."))
        .expect("the program is set");

    let problem = one_error(
        engine
            .set_parameter("limt", 3)
            .expect_err("the program has no `$limt`"),
    );
    assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");
    assert_eq!(problem.field("name"), Some("limt"));
    assert!(
        problem.notes().iter().any(|note| note.contains("`$limit`")),
        "{problem:?}"
    );
    assert_eq!(
        engine.unset_parameter("limt"),
        Ok(false),
        "the refused value is not set"
    );

    for value in [0, 1] {
        let problem = one_error(
            engine
                .set_parameter("floor", value)
                .expect_err("the program has no `$floor`"),
        );
        assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");
    }
    assert_eq!(engine.unset_parameter("floor"), Ok(true));
}

/// A value stays set when a program that does not declare its parameter replaces the
/// engine's: the replacement is set, later changes of other settings pass,
/// and the value can be removed.
#[test]
fn a_value_whose_parameter_a_replacement_lacks_refuses_no_change() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the parameter has a value");
    assert!(unused_values(&engine).is_empty(), "{:?}", engine.reports());

    engine
        .set_program(parse("p(1) . q(?x) :- p(?x) . @output q ."))
        .expect("the replacement is set while the value waits");
    engine
        .keep_predicates(PredicateSelection::Named(vec!["p".to_owned()]))
        .expect("the value refuses no other setting");
    assert_eq!(
        unused_values(&engine),
        ["limit"],
        "the warning is reported once for the engine's program"
    );

    assert_eq!(engine.unset_parameter("limit"), Ok(true));
    assert!(unused_values(&engine).is_empty(), "{:?}", engine.reports());
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// The warning about an unused value is about the engine's program as it is:
/// an extension that does not declare the parameter leaves one warning,
/// and one that declares it takes the value, so the warning goes.
#[test]
fn an_extension_that_declares_the_parameter_takes_the_waiting_value() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse("@parameter $floor: int = 0 .\nn(1) . n(5) ."))
        .expect("the program is set without the value");
    assert_eq!(unused_values(&engine), ["limit"]);

    // The warning names the declared parameters, which this extension changes.
    extend(&mut engine, "@parameter $step: int = 1 .")
        .expect("the extension is added without the value");
    assert_eq!(unused_values(&engine), ["limit"]);

    extend(
        &mut engine,
        "@parameter $limit: int .\nsmall(?x) :- n(?x), ?x < $limit .",
    )
    .expect("the waiting value fills the declaration");
    assert!(unused_values(&engine).is_empty(), "{:?}", engine.reports());
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "small"), ["1"]);
}

/// Removing a set value gives the parameter the value that its declaration states,
/// also after the value was set more than once.
#[test]
fn removing_a_set_value_restores_the_stated_value() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@parameter $limit: int = 2 .\nn(1) . n(2) . n(3) .\nsmall(?x) :- n(?x), ?x < $limit .",
        ))
        .expect("the declaration states a value");
    engine
        .set_parameter("limit", 4)
        .expect("the program declares `$limit`");
    engine
        .set_parameter("limit", 3)
        .expect("the program declares `$limit`");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "small"), ["1", "2"]);

    assert_eq!(engine.unset_parameter("limit"), Ok(true));
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "small"), ["1"]);
}

/// A parameter of a module instance takes no value from the engine:
/// its value comes from the `@use`.
#[test]
fn a_set_value_is_not_for_a_parameter_of_a_module_instance() {
    let mut engine = Engine::new();
    engine
        .register_module(
            "lib::m",
            "@parameter $limit: int = 1 .\n@output q .\nq($limit) .\n",
        )
        .expect("the name is a module name");

    // The linked program names the instance's parameter `m::limit`.
    engine
        .set_parameter("m::limit", 5)
        .expect("the engine has no program");
    engine
        .set_program_text("main.rls", "@use lib::m as m .\nr(?x) :- m::q(?x) .\n")
        .expect("the program is set without the value");
    assert_eq!(unused_values(&engine), ["m::limit"]);
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "r"), ["1"]);
}

/// An extension's own parameters take the values set for them,
/// once the extension declares them.
#[test]
fn an_extension_takes_the_values_of_its_own_parameters() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the parameter has a value");

    let problem = one_error(
        engine
            .set_parameter("floor", 1)
            .expect_err("the program does not declare `$floor` yet"),
    );
    assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");

    extend(
        &mut engine,
        "@parameter $floor: int = 0 .
             middle(?x) :- n(?x), ?x > $floor, ?x < $limit .",
    )
    .expect("the extension declares `$floor`, and the program `$limit`");
    engine
        .set_parameter("floor", 1)
        .expect("the extension declares `$floor`");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        engine
            .rows("middle")
            .expect("the extension derives `middle`"),
        vec![vec![DataValue::integer(2)]]
    );
}

/// A value set after the program takes effect at once, and gives the rows that it gives when
/// it is set before the program.
/// Removing it restores the declared value, and a value that the program refuses is not set.
#[test]
fn a_value_set_after_the_program_takes_effect_at_once() {
    let mut before = Engine::new();
    before
        .set_parameter("limit", 4)
        .expect("the engine has no program");
    before
        .set_program(parse(BELOW_LIMIT))
        .expect("the parameter has a value");
    before.reason().expect("reasoning reaches the fixpoint");

    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 2)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the parameter has a value");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "small"), 1);

    engine
        .set_parameter("limit", 4)
        .expect("the program takes the value");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "small"), rows(&mut before, "small"));

    let problem = one_error(
        engine
            .set_parameter("limit", "four")
            .expect_err("the value is no integer"),
    );
    assert_eq!(problem.code(), codes::PARAMETER_OUTSIDE_TYPE, "{problem:?}");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "small"), 3, "the value stays 4");

    let problem = one_error(
        engine
            .unset_parameter("limit")
            .expect_err("the declaration states no value"),
    );
    assert_eq!(
        problem.code(),
        codes::PARAMETER_WITHOUT_VALUE,
        "{problem:?}"
    );
    assert_eq!(count(&mut engine, "small"), 3, "the value stays 4");
}

/// A check reads a set value as a load does:
/// a value outside the declared type of its parameter is a problem of the check,
/// where a parameter without a value stands for any value of its type.
#[test]
fn a_check_reads_the_set_values() {
    let mut engine = Engine::new();
    assert!(
        engine
            .check_program(parse(BELOW_LIMIT))
            .diagnostics()
            .is_empty(),
        "without a value, the parameter stands for any integer"
    );

    engine
        .set_parameter("limit", "three")
        .expect("the engine has no program");
    let report = engine.check_program(parse(BELOW_LIMIT));
    let [problem] = report.diagnostics() else {
        panic!("the value is a string: {report:?}");
    };

    assert_eq!(problem.code(), codes::PARAMETER_OUTSIDE_TYPE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("limit"));
}

/// A value may read other parameters, as a declared value may.
#[test]
fn a_set_value_may_read_another_parameter() {
    let mut engine = Engine::new();
    let twice = Term::parse("$base * 2").expect("the text is a term");
    engine
        .set_parameter("limit", twice)
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@parameter $base: int = 2 .
             @parameter $limit: int .
             n(1) . n(2) . n(3) . n(4) .
             small(?x) :- n(?x), ?x < $limit .",
        ))
        .expect("`$limit` is twice `$base`");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "small"), 3);
}

/// The engine's parameter transformation puts each parameter's value in its place and removes the
/// declarations, so that no registered transformation and no translation sees a parameter.
#[test]
fn the_parameter_transformation_puts_values_in_place_of_parameters() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the program loads");

    let revisions = engine.program_revisions();
    let substituted = revisions
        .iter()
        .find(|revision| revision.transformation == "parameters")
        .unwrap_or_else(|| {
            panic!("the parameter transformation rewrote the program: {revisions:?}")
        });
    assert!(substituted.text.contains("?x < 3"), "{}", substituted.text);
    assert!(!substituted.text.contains('$'), "{}", substituted.text);
}

/// A trace names the rule as written, with its parameter,
/// although the compiled rule reads the parameter's value.
#[test]
fn a_trace_names_the_rule_with_its_parameter() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let fact = Fact::parse("small(1) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    let texts: Vec<&str> = response
        .rules
        .iter()
        .map(|rule| rule.text.as_str())
        .collect();
    assert_eq!(texts.len(), 1, "{texts:?}");
    assert!(texts[0].contains("$limit"), "{texts:?}");
}

/// A program that is set again with its parameters declared as they were keeps their values,
/// so a value such as `STRUUID()` is not evaluated again, and what was derived from it stays.
#[test]
fn an_extension_keeps_the_values_of_the_loaded_parameters() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@parameter $started = STRUUID() . started($started) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let before = engine
        .rows("started")
        .expect("the program stores `started`");

    extend(&mut engine, "seen(?t) :- started(?t) .").expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.rows("started").expect("still stored"), before);
    assert_eq!(engine.rows("seen").expect("derived"), before);
}

/// A parameter has the one value that its load gave it,
/// even if its declaration calls a function such as `STRUUID()`, whose calls disagree.
/// So a fact that is given with the parameter later is the fact that the program stores.
#[test]
fn a_parameter_is_evaluated_once_by_its_load() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("@parameter $run = STRUUID() . started($run) ."))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let fact = Fact::parse("started($run) .").expect("the fact parses");
    let response = engine.trace(&[fact]).expect("tracing answers");
    assert!(response.proof(0).is_some(), "{response:?}");
}

/// A node query shows a rule's derivations with the values that the load gave the parameters.
#[test]
fn a_node_query_reads_a_rule_with_a_parameter() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let response = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "small".into(),
            table_entries: None,
            // The rule, the fifth written statement.
            child_information: Some(QueryChildren {
                rule: 4,
                head_index: 0,
                children: Vec::new(),
            }),
        })
        .expect("the query answers");
    let root = response
        .iter()
        .find(|node| node.address_in_tree.is_empty())
        .expect("the response has the root");
    assert_eq!(root.table_entries.entries.len(), 2, "{response:?}");
}

/// The registered transformations see the values of the parameters, never the parameters:
/// the SPARQL rewrite puts a parameter's value into the query that it makes.
#[test]
fn the_registered_transformations_see_the_values_of_the_parameters() {
    let mut engine = Engine::new();
    let program = parse(
        r#"@parameter $kind = <urn:q1> .
@import t from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
event(?e) :- t(?e, <urn:p31>, $kind) .
@output event ."#,
    );
    Responder::endpoint(|_| String::from("?e\n"))
        .serve(&mut engine, |engine| {
            engine
                .set_program(program)
                .map_err(one_error)
                .and_then(|()| engine.reason())
        })
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let revisions = engine.program_revisions();
    let compiled = &revisions.last().expect("the program is loaded").text;
    assert!(
        compiled.contains("<urn:p31> <urn:q1>"),
        "the query has the value: {compiled}"
    );
}

/// An extension's parameter that reads a parameter of the loaded program reads the value
/// that the load gave it, which a `STRUUID()` would not give again.
#[test]
fn an_extension_parameter_reads_the_loaded_value() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@parameter $started = STRUUID() . started($started) .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    extend(&mut engine, "@parameter $copy = $started . copied($copy) .")
        .expect("the extension loads");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "copied"), rows(&mut engine, "started"));
}

/// A parameter in an import's `where` condition gets its value, as everywhere else.
#[test]
fn a_parameter_in_an_import_condition_has_its_value() {
    let mut engine = load_resources(
        "@parameter $min = 3 .\n\
         @import p(?a, ?b) from csv { resource: \"p.csv\", format: (int, int) } where ?b > $min .\n\
         q(?a) :- p(?a, ?b) .\n\
         @output q .",
        &[("p.csv", "1,5\n2,1\n")],
    );
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// A rule that a parameter switches off never fires, so the import that only it reads is not
/// read, and its resource is not needed.
#[test]
fn a_rule_that_a_parameter_switches_off_reads_no_import() {
    let source = "@parameter $enabled: bool .
        @import extra from csv { resource: \"nemo-missing-extra.csv\" } .
        n(1) .
        out(?x) :- n(?x) .
        out(?x) :- extra(?x), $enabled = true .
        @output out .";

    let mut engine = Engine::new();
    engine
        .set_parameter("enabled", false)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the switched-off rule reads no import");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "out"), ["1"]);

    let mut engine = Engine::new();
    engine
        .set_parameter("enabled", true)
        .expect("the engine has no program");
    let problem = engine
        .set_program(parse(source))
        .map_err(one_error)
        .and_then(|()| engine.reason())
        .expect_err("the import's resource is missing");
    assert!(
        problem
            .field("resource")
            .is_some_and(|resource| resource.contains("nemo-missing-extra.csv")),
        "{problem:?}"
    );
}
