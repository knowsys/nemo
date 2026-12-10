//! The values that [set_parameter](Engine::set_parameter) gives the parameters of a program.

use nemo::{
    codes,
    engine::Engine,
    model::{Fact, Term},
    trace::query::{QueryChildren, TableEntriesForTreeNodesQuery},
};
use nemo_physical::value::DataValue;

use crate::common::{Responder, count, load_resources, parse, rows};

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

/// A value set for a parameter that the program does not declare refuses the program,
/// naming the parameters that it declares, until the value is removed.
/// Set after the program, the value is refused, and is not set.
#[test]
fn a_value_for_an_undeclared_parameter_refuses_the_program() {
    let program = || parse("@parameter $limit: int = 1 .\np($limit) .");
    let mut engine = Engine::new();
    engine
        .set_parameter("limt", 3)
        .expect("the engine has no program");
    let problem = engine
        .set_program(program())
        .expect_err("the program has no `$limt`");
    assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");
    assert_eq!(problem.field("name"), Some("limt"));
    assert!(
        problem.notes().iter().any(|note| note.contains("`$limit`")),
        "{problem:?}"
    );

    assert_eq!(engine.unset_parameter("limt"), Ok(true));
    assert_eq!(
        engine.unset_parameter("limt"),
        Ok(false),
        "the value is removed once"
    );
    engine
        .set_program(program())
        .expect("no value is set any more");

    let problem = engine
        .set_parameter("limt", 3)
        .expect_err("the program has no `$limt`");
    assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");
    assert_eq!(
        engine.unset_parameter("limt"),
        Ok(false),
        "the refused value is not set"
    );
}

/// A parameter of a module instance takes no value from the engine:
/// its value comes from the `@use`.
#[test]
fn a_set_value_is_not_for_a_parameter_of_a_module_instance() {
    let mut engine = Engine::new();
    engine
        .set_module(
            "lib::m",
            "@parameter $limit: int = 1 .\n@output q .\nq($limit) .\n",
        )
        .expect("the name is a module name");

    // The linked program names the instance's parameter `m::limit`.
    engine
        .set_parameter("m::limit", 5)
        .expect("the engine has no program");
    let refused = engine
        .set_program_text("main.rls", "@use lib::m as m .\nr(?x) :- m::q(?x) .\n")
        .expect_err("the program itself declares no parameter");
    assert_eq!(refused[0].code(), codes::UNKNOWN_PARAMETER, "{refused:?}");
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

    let problem = engine
        .set_parameter("floor", 1)
        .expect_err("the program does not declare `$floor` yet");
    assert_eq!(problem.code(), codes::UNKNOWN_PARAMETER, "{problem:?}");

    engine
        .extend_program(parse(
            "@parameter $floor: int = 0 .
             middle(?x) :- n(?x), ?x > $floor, ?x < $limit .",
        ))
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

    let problem = engine
        .set_parameter("limit", "four")
        .expect_err("the value is no integer");
    assert_eq!(problem.code(), codes::PARAMETER_OUTSIDE_TYPE, "{problem:?}");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "small"), 3, "the value stays 4");

    let problem = engine
        .unset_parameter("limit")
        .expect_err("the declaration states no value");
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

/// The engine's parameter stage puts each parameter's value in its place and removes the
/// declarations, so that no registered stage and no translation sees a parameter.
#[test]
fn the_parameter_stage_puts_values_in_place_of_parameters() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 3)
        .expect("the engine has no program");
    engine
        .set_program(parse(BELOW_LIMIT))
        .expect("the program loads");

    let revisions = engine.revisions();
    let substituted = revisions
        .iter()
        .find(|revision| revision.stage == "parameters")
        .unwrap_or_else(|| panic!("the parameter stage rewrote the program: {revisions:?}"));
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

/// An extension that appends to the program keeps the values that the load gave the program's
/// parameters, so a value such as `STRUUID()` is not evaluated again,
/// and what was derived from it stays.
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

    engine
        .extend_program(parse("seen(?t) :- started(?t) ."))
        .expect("the extension loads");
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

/// A node query derives with the values that the load gave the parameters.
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

/// The registered stages see the values of the parameters, never the parameters:
/// the SPARQL rewrite puts a parameter's value into the query that it makes.
#[test]
fn the_registered_stages_see_the_values_of_the_parameters() {
    let mut engine = Engine::new();
    let program = parse(
        r#"@parameter $kind = <urn:q1> .
@import t from sparql { endpoint: <http://example.org/sparql>, query: "SELECT ?s ?p ?o WHERE { ?s ?p ?o }" } .
event(?e) :- t(?e, <urn:p31>, $kind) .
@output event ."#,
    );
    Responder::endpoint(|_| String::from("?e\n"))
        .serve(&mut engine, |engine| {
            engine.set_program(program).and_then(|()| engine.reason())
        })
        .unwrap_or_else(|problem| panic!("{problem:?}"));

    let revisions = engine.revisions();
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
    engine
        .extend_program(parse("@parameter $copy = $started . copied($copy) ."))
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
        .and_then(|()| engine.reason())
        .expect_err("the import's resource is missing");
    assert!(
        problem
            .field("resource")
            .is_some_and(|resource| resource.contains("nemo-missing-extra.csv")),
        "{problem:?}"
    );
}
