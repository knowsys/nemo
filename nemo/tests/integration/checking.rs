//! Checking a program without loading it, and the inputs of a module run
//! on its own.

use std::path::Path;

use nemo::{codes, engine::Engine, model::Program};
use nemo_physical::{
    diagnostics::{Code, Diagnostic},
    value::DataValue,
};

use crate::common::{check, count, one_error, parse};

/// A check reports every problem that it finds.
#[test]
fn checking_collects_every_problem() {
    // `broken` does not bind `?y`, and `cycle` negates itself.
    let problems = check(
        "
        tail(1) .
        head(?x) :- tail(?x) .
        broken(?y) :- head(?x) .
        cycle(?x) :- head(?x), ~cycle(?x) .
    ",
    );
    assert_eq!(problems.len(), 2, "{problems:?}");
}

/// A check validates an import's directive without reading its resource.
#[test]
fn checking_reads_no_import_data() {
    // The resource does not exist.
    let problems = check(
        "
        @import p from csv { resource: \"nowhere.csv\", format: (int, int) } .
        q(?x) :- p(?x, ?x) .
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A check reports an import directive with an unknown option.
#[test]
fn checking_still_reports_a_malformed_import() {
    let problems = check(
        "
        @import p from csv { nonsense: 1, resource: \"data.csv\" } .
    ",
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
}

/// A check of a module on its own does not report the rules over its inputs as never firing.
#[test]
fn a_modules_inputs_are_open_predicates() {
    // The input `edge` is given by whoever uses the module.
    let problems = check(
        "
        @input edge .
        closure(?x, ?y) :- edge(?x, ?y) .
        closure(?x, ?z) :- edge(?x, ?y), closure(?y, ?z) .
        @output closure .
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// The column types that an `@input` declares type the rules over it,
/// so that a check finds a rule that never fires, although the data comes from outside.
#[test]
fn a_typed_input_types_the_module_from_within() {
    // A name, which is a string, never compares with an age, which is an integer.
    let problems = check(
        "
        @input person(name: string, age: int) .
        odd(?x) :- person(?x, ?a), ?x > ?a .
        @output odd .
    ",
    );
    let [warning] = &problems[..] else {
        panic!("expected the one warning: {problems:?}");
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
}

/// A check reads a parameter without a value as any value of its declared type,
/// and accepts the program.
#[test]
fn a_parameter_without_a_value_reads_as_any_value_of_its_type() {
    // The values are given when the program is loaded.
    let problems = check(
        "
        @parameter $limit: int .
        @parameter $start .
        @parameter $twice = $limit * 2 .
        size(a, 3) .
        big(?x) :- size(?x, ?n), ?n > $twice .
        reach($start) .
        reach(?y) :- reach(?x), size(?x, ?y) .
        @output big .
        @output reach .
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// For a check, an import that reads a parameter without a value makes its predicate an
/// input, and the other imports into that predicate are left out.
#[test]
fn an_import_reading_a_parameter_without_a_value_makes_its_predicate_an_input() {
    // A run given `$dir` reads both resources into `data`. The check instead reads `data`
    // as an input that may contain any value, so the second import is not an import into
    // an input.
    let problems = check(
        r#"
        @parameter $dir: string .
        @import data from csv { resource: f"{$dir}/a.csv" } .
        @import data from csv { resource: "b.csv" } .
        seen(?x) :- data(?x) .
        @output seen .
    "#,
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A check accepts a parameter without a value as a group term and as an aggregated value.
#[test]
fn a_parameter_without_a_value_may_be_grouped_and_aggregated() {
    // A load given `$k` groups by that constant and sums it, which it accepts.
    let problems = check(
        "
        @parameter $k: int .
        p(1) .
        r($k, #sum($k)) :- p(?x) .
        @output r .
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A parameter's declared type types the rules that read it,
/// and a warning about such a rule shows no hidden name.
#[test]
fn a_parameters_declared_type_types_the_rules_reading_it() {
    // No string is a number, so the rule never fires, whatever value
    // the parameter is given.
    let problems = check(
        "
        @parameter $name: string .
        size(a, 3) .
        named(?x) :- size(?x, ?n), ?n = $name .
        @output named .
    ",
    );
    let [warning] = &problems[..] else {
        panic!("expected the one warning: {problems:?}");
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert!(
        !format!("{warning:?}").contains("\\0"),
        "the hidden names stay hidden: {warning:?}"
    );
}

/// A check accepts an import and an export whose resources read a parameter without a value.
#[test]
fn an_import_reading_a_parameter_without_a_value_holds_anything() {
    // What the import reads depends on the value, so the check reads
    // nothing, and leaves out the export that the value names.
    let problems = check(
        "
        @parameter $file: string .
        @import data from csv { resource: $file } .
        copy(?x) :- data(?x) .
        @export copy to csv { resource: f\"{$file}.copy\" } .
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A check reports the problem of a parameter once,
/// and reads the parameter as any value in the statements that read it.
#[test]
fn a_parameter_with_a_problem_is_reported_once_and_read_as_any_value() {
    let programs = [
        // The value is outside the declared type, and a rule reads the predicate of the
        // rule that reads the parameter.
        (
            "@parameter $limit: int = \"three\" .
             n(1) .
             small(?x) :- n(?x), ?x < $limit .
             big(?x) :- small(?x) .
             @output big .",
            codes::PARAMETER_OUTSIDE_TYPE,
        ),
        // The value of `$c` reads a parameter with a problem.
        (
            "@parameter $a: int = \"x\" .
             @parameter $c: int = $a + 1 .
             p($c) .",
            codes::PARAMETER_OUTSIDE_TYPE,
        ),
        // The value does not evaluate.
        (
            "@parameter $a = 1 / 0 .
             p($a) .
             q(?x) :- p(?x), ?x > $a .",
            codes::CONSTANT_EXPRESSION_ERRORS,
        ),
        // The value reads a parameter that is not declared.
        (
            "@parameter $a = $nope .
             p($a) .",
            codes::UNDEFINED_PARAMETER,
        ),
        // The parameters read each other.
        (
            "@parameter $a = $b .
             @parameter $b = $a .
             p($a) .",
            codes::PARAMETER_CYCLE,
        ),
        // The parameter is declared twice.
        (
            "@parameter $a = 1 .
             @parameter $a = 2 .
             p($a) .",
            codes::DUPLICATE_PARAMETER,
        ),
    ];
    let reported = programs.map(|(source, _)| {
        let problems = check(source);
        problems.iter().map(Diagnostic::code).collect::<Vec<_>>()
    });
    assert_eq!(reported, programs.map(|(_, code)| vec![code]));
}

/// A check reports the problem of every parameter that has one,
/// and the other parameters have their values.
#[test]
fn a_parameter_with_a_problem_leaves_the_others_as_they_are() {
    // `$b` has its value, although the value of `$a`, which is declared before it, is refused.
    let problems = check(
        "@parameter $a: int = \"x\" .
         @parameter $b: int = 1 .
         p($b) .",
    );
    let named: Vec<_> = problems
        .iter()
        .map(|problem| problem.field("name"))
        .collect();
    assert_eq!(named, [Some("a")], "{problems:?}");

    // Both values are outside their declared types.
    let problems = check(
        "@parameter $a: int = \"x\" .
         @parameter $b: string = 1 .
         p($a, $b) .",
    );
    let reported: Vec<_> = problems
        .iter()
        .map(|problem| (problem.code(), problem.field("name")))
        .collect();
    assert_eq!(
        reported,
        [
            (codes::PARAMETER_OUTSIDE_TYPE, Some("a")),
            (codes::PARAMETER_OUTSIDE_TYPE, Some("b"))
        ],
        "{problems:?}"
    );
}

/// A check reports a parameter's declared type that it refuses once,
/// and reads the parameter as any value.
#[test]
fn a_refused_type_of_a_parameter_is_reported_once() {
    // No `@type` defines `nosuch`.
    let problems = check(
        "@parameter $a: nosuch = 1 .
         p($a) .",
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
}

/// Loading a program with a parameter without a value is an error.
#[test]
fn a_run_needs_a_value_for_every_parameter() {
    let (program, _) = Program::parse("@parameter $limit: int .\np(1) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the parameter has no value"),
    );
    assert_eq!(
        problem.code(),
        codes::PARAMETER_WITHOUT_VALUE,
        "{problem:?}"
    );
}

/// A predicate declared `@input` cannot also be imported.
#[test]
fn an_input_cannot_also_be_imported() {
    let (program, _) =
        Program::parse("@input p .\n@import p from csv { resource: \"data.csv\" } .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("an input is supplied from outside"),
    );
    assert_eq!(problem.code(), codes::IMPORT_INTO_INPUT, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some("p"));
}

/// A check loads no program, so the engine still has nothing to reason over.
#[test]
fn a_checked_engine_holds_no_program() {
    let (program, _) = Program::parse("p(1) .");
    let mut engine = Engine::new();
    assert!(engine.check_program(program).diagnostics().is_empty());
    assert!(
        engine.reason().is_err(),
        "a check loads nothing to reason over"
    );
}

/// A check leaves no registered predicate behind,
/// and the engine loads a program afterwards,
/// even one that uses a checked predicate at another arity.
#[test]
fn a_check_leaves_no_registrations_behind() {
    let mut engine = Engine::new();
    let reports = engine.check_program(parse("p(1) . q(?x) :- p(?x) ."));
    assert!(reports.diagnostics().is_empty(), "{reports:?}");
    assert!(
        engine.predicates().is_empty(),
        "the check registered nothing"
    );
    engine
        .set_program(parse("p(1, 2) . q(?x, ?y) :- p(?x, ?y) ."))
        .expect("the program loads after a check");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "q"), 1);
}

/// A check returns its diagnostics in its report, and adds none to the engine's reports.
#[test]
fn a_check_leaves_no_reports_behind() {
    let mut engine = Engine::new();

    // The head of the rule has a variable that its body does not bind.
    let report = engine.check_program_text("test.rls", "q(?x, ?y) :- p(?x) .\n");
    assert!(!report.diagnostics().is_empty());
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    let report = engine.check_program(parse("q(?x, ?y) :- p(?x) ."));
    assert!(!report.diagnostics().is_empty());
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A blank node in an import's `where` condition is checked as a blank node elsewhere is.
#[test]
fn a_blank_node_in_an_import_condition_checks() {
    let problems = check(
        "@import p(?a, ?b) from csv { resource: \"p.csv\" } where ?b = _:n .
         q(?a) :- p(?a, ?b) .",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A condition of an import reads the columns that the import names,
/// so a check finds a condition on an import that names none,
/// though only the data would fix its number of columns.
#[test]
fn a_condition_on_an_import_without_column_names_is_checked() {
    let problems = check("@import p from csv { resource: \"p.csv\" } where ?x > 3 .");
    assert!(
        problems
            .iter()
            .any(|problem| problem.code() == codes::BINDING_VARIABLE_UNKNOWN),
        "{problems:?}"
    );
}

/// Returns the codes of the problems that a check of a program finds.
fn found(source: &str) -> Vec<Code> {
    check(source).iter().map(Diagnostic::code).collect()
}

/// The check of a text with a statement that does not parse does not report what the
/// program lacks without that statement, which the check of the same statements as a
/// complete program reports.
/// A problem that no statement could mend is still reported.
#[test]
fn a_check_does_not_report_what_an_incomplete_program_lacks() {
    // The module `lib::m` is a registered text, which is complete whatever the program lacks.
    let checked = |program: Program| -> Vec<Code> {
        let mut engine = Engine::new();
        engine
            .register_module(
                "lib::m",
                "@input e .\n@declare e(n: int) .\n@output p .\np(?x) :- e(?x) .\n",
            )
            .expect("the name is a module name");
        let report = engine.check_program(program);
        report.diagnostics().iter().map(Diagnostic::code).collect()
    };

    // In each text, one statement is cut short and does not parse.
    for (text, lacked) in [
        (
            "@prefix ex: <http://example.org/>\nq(ex:a) .",
            codes::UNDECLARED_PREFIX,
        ),
        (
            "@parameter $limit =\nq(?x) :- p(?x), ?x < $limit .\np(1) .",
            codes::UNDEFINED_PARAMETER,
        ),
        (
            "@parameter $b =\n@parameter $a = $b .\np($a) .",
            codes::UNDEFINED_PARAMETER,
        ),
        ("p(1\nq(?x) :- p(?x) .", codes::NEVER_FIRES),
        (
            "@type city = iri\np(a) .\nq(?x) :- p(?x), isType(?x, city) .",
            codes::UNKNOWN_TYPE,
        ),
        (
            "@type city = iri .\np(a) .\nq(?x) :- p(?x), isType(?x, city) .\np(1",
            codes::CONDITION_ALWAYS_TRUE,
        ),
        (
            "@declare p(n: int\np(1) .\nq(?x) :- p(n: ?x) .",
            codes::NAMED_ARGUMENTS_UNDECLARED,
        ),
        ("@module m\n@use m as a .", codes::NO_SUCH_MODULE),
        (
            "@module m { @output r . r(1) . }\n@use m as a\n@use m as b .\nq(?x) :- a::r(?x) .",
            codes::UNKNOWN_MODULE,
        ),
        (
            "@use m as a\nq(?x) :- a::r(?x) .",
            codes::QUALIFIED_WITHOUT_MODULES,
        ),
        (
            "@use lib::m as a\n@use lib::m { e: a::p } as b .\nq(?x) :- b::p(?x) .",
            codes::UNKNOWN_MODULE,
        ),
        (
            "@module m {\n    @output r\n    r(1) .\n}\n@use m as a .\nq(?x) :- a::r(?x) .",
            codes::NOT_OFFERED,
        ),
        (
            "@module m {\n    @output r .\n    r(1\n}\n@use m as a .",
            codes::OFFERS_UNWRITTEN,
        ),
        (
            "@module m {\n    @input e\n    @output r .\n    r(1) .\n}\ne(1) .\n@use m { e: e } as a .",
            codes::NO_SUCH_INPUT,
        ),
        (
            "@module m {\n    @parameter $k\n    @output r .\n    r(1) .\n}\n@use m { $k: 1 } as a .",
            codes::NO_SUCH_PARAMETER,
        ),
        (
            "@input q .\n@declare q(n: int\n@declare p(n: int) .\np(?x) :- q(?x) .",
            codes::RULE_MAY_WRITE_OUTSIDE,
        ),
        (
            "@type city = string .\n@input q .\n@declare q(n: string\np(asType(?x, city)) :- q(?x) .",
            codes::CAST_NOT_SHOWN,
        ),
        (
            "@input s .\n@declare s(n: int\n@use lib::m { e: s } as b .\nq(?x) :- b::p(?x) .",
            codes::BINDING_OUTSIDE_INPUT,
        ),
        // A block that no `@use` of the program names is checked on its own.
        (
            "@module m {\n    @prefix ex: <http://example.org/>\n    q(ex:a) .\n}",
            codes::UNDECLARED_PREFIX,
        ),
        (
            "@module a {\n    @output r\n    r(1) .\n}\n\
             @module b {\n    @use a as x .\n    q(?y) :- x::r(?y) .\n}",
            codes::NOT_OFFERED,
        ),
    ] {
        let (program, problems) = Program::parse(text);
        assert_eq!(problems.len(), 1, "{text}: {problems:?}");
        assert!(program.incomplete, "{text}");
        assert_eq!(checked(program.clone()), [], "{text}");

        let whole = Program {
            incomplete: false,
            ..program
        };
        assert!(checked(whole).contains(&lacked), "{text}");
    }

    // The head variable `?y` is not bound, whatever the program lacks.
    let (program, _) = Program::parse("p(1\nq(?x, ?y) :- p(?x) .");
    assert_eq!(checked(program), [codes::UNSAFE_VARIABLE]);
}

/// Returns the codes of the problems that an engine's check of a program finds.
fn found_by(engine: &mut Engine, source: &str) -> Vec<Code> {
    let report = engine.check_program(parse(source));
    report.diagnostics().iter().map(Diagnostic::code).collect()
}

/// Returns the codes of the problems that an engine's check finds in a text with one
/// statement that does not parse, without the error of that statement.
fn found_beside_one_broken_statement(engine: &mut Engine, text: &str) -> Vec<Code> {
    let (program, problems) = Program::parse(text);
    assert_eq!(problems.len(), 1, "{text}: {problems:?}");
    let report = engine.check_program(program);
    report.diagnostics().iter().map(Diagnostic::code).collect()
}

/// The check of a text with a statement that does not parse reports what no statement
/// could mend: what follows from the statements that the program has,
/// and what a module outside the text offers and takes.
#[test]
fn a_check_of_an_incomplete_program_reports_what_no_statement_mends() {
    // In each text, the last statement lacks its `)` and does not parse.
    // The condition fails whichever facts `q` has.
    assert_eq!(
        found_beside_one_broken_statement(
            &mut Engine::new(),
            "q(1) .\np(?x) :- q(?x), 1/0 > 0 .\nr(1"
        ),
        [codes::NEVER_FIRES]
    );

    // The rule writes a string into an argument that is declared as an integer.
    assert_eq!(
        found_beside_one_broken_statement(
            &mut Engine::new(),
            "@declare p(n: int) .\nq(\"a\") .\np(?x) :- q(?x) .\nr(1"
        ),
        [codes::RULE_WRITES_OUTSIDE]
    );

    // The module is a registered text, which offers no `q`.
    let mut engine = Engine::new();
    engine
        .register_module(
            "lib::m",
            "@input e .\n@declare e(n: int) .\n@output p .\np(?x) :- e(?x) .\n",
        )
        .expect("the name is a module name");
    assert_eq!(
        found_beside_one_broken_statement(
            &mut engine,
            "@use lib::m { e: f } as m .\nf(1) .\nr(?x) :- m::q(?x) .\ns(1"
        ),
        [codes::NOT_OFFERED]
    );

    // The module's input holds integers, and `f` holds a string, whatever else it holds.
    assert_eq!(
        found_beside_one_broken_statement(
            &mut engine,
            "@use lib::m { e: f } as m .\nf(\"a\") .\nr(?x) :- m::p(?x) .\ns(1"
        ),
        [codes::BINDING_OUTSIDE_INPUT]
    );
}

/// The check of a text with a statement that does not parse does not report that the
/// program has no parameter for a value that is set, or no input for rows that are given:
/// the statement may declare it.
#[test]
fn a_check_of_an_incomplete_program_accepts_what_the_engine_was_given() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 5)
        .expect("the engine has no program");
    assert_eq!(
        found_beside_one_broken_statement(&mut engine, "@parameter $limit: int = 1\np(1) ."),
        []
    );
    assert_eq!(
        found_by(&mut engine, "p(1) ."),
        [codes::UNUSED_PARAMETER_VALUE]
    );

    let mut engine = Engine::new();
    engine
        .add_rows("q", [vec![DataValue::integer(1)]])
        .expect("the rows are kept for a program");
    assert_eq!(
        found_beside_one_broken_statement(&mut engine, "@input q\np(?x) :- q(?x) ."),
        []
    );
    assert!(found_by(&mut engine, "p(?x) :- q(?x) .").contains(&codes::FACTS_WITHOUT_INPUT));
}

/// Setting an incomplete program sets the statements that it has,
/// so what they lack is an error, as in any program,
/// and the engine's program is not incomplete.
#[test]
fn setting_an_incomplete_program_reports_what_it_lacks() {
    // The `@output` of the block lacks its ` .` and does not parse.
    let (program, problems) = Program::parse(
        "@module m {\n    @output r\n    r(1) .\n}\n@use m as a .\nq(?x) :- a::r(?x) .",
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert!(program.incomplete);

    let errors = Engine::new()
        .set_program(program)
        .expect_err("the block offers no `r`");
    let found: Vec<Code> = errors.iter().map(Diagnostic::code).collect();
    assert!(found.contains(&codes::NOT_OFFERED), "{errors:?}");

    // The second fact lacks its `)`, and the first is the program that is set.
    let (program, _) = Program::parse("p(1) .\nq(1");
    let mut engine = Engine::new();
    engine.set_program(program).expect("the fact is a program");
    let held = engine.program().expect("the engine has a program");
    assert!(!held.incomplete);
}

/// A check finds the problems of each `@module` block, once:
/// of a block that no `@use` reaches in a check of the block,
/// and of a used block in its copy.
#[test]
fn a_check_finds_the_problems_of_every_block_once() {
    let block = "@module m { @output q . q(?x) :- r(?x) . }";
    assert_eq!(found(block), [codes::NEVER_FIRES]);
    assert_eq!(
        found(&format!("{block} @use m . @output m::q .")),
        [codes::NEVER_FIRES]
    );
    // The first block is used only by the second, which no `@use` reaches.
    assert_eq!(
        found(&format!("{block} @module user {{ @use m . }}")),
        [codes::NEVER_FIRES]
    );
    assert_eq!(
        found("@module a { @use b . } @module b { @use a . }"),
        [codes::USED_IN_CYCLE]
    );
}

/// A block that the program uses is checked on its own if the program does not link,
/// as a block that no `@use` reaches is.
#[test]
fn a_block_that_a_program_that_does_not_link_uses_is_checked() {
    let problems = found("@module m { @output q . q(?x) :- r(?x) . } @use m . @use absent .");
    assert!(problems.contains(&codes::NO_SUCH_MODULE), "{problems:?}");
    assert!(problems.contains(&codes::NEVER_FIRES), "{problems:?}");
}

/// A block that only a block that does not link uses is checked on its own.
#[test]
fn a_block_that_a_block_that_does_not_link_uses_is_checked() {
    let problems =
        found("@module m { @output q . q(?x) :- r(?x) . } @module user { @use m . @use absent . }");
    assert!(problems.contains(&codes::NO_SUCH_MODULE), "{problems:?}");
    assert!(problems.contains(&codes::NEVER_FIRES), "{problems:?}");
}

/// A check reports every `@use` that does not link, and goes on with the rest of the program.
/// What such a `@use` would offer may have any facts,
/// so a rule that reads it is checked, and causes no problem of its own.
#[test]
fn a_check_reports_every_use_that_does_not_link() {
    let problems = found(
        "@use absent {} as a .\n\
         @use missing {} as m .\n\
         r(?x) :- a::p(?x), m::q(?x) .\n\
         t(?x) :- r(?x) .\n\
         @output t .\n\
         s(1) .\n\
         s(1, 2) .\n",
    );
    assert_eq!(
        problems,
        [
            codes::NO_SUCH_MODULE,
            codes::NO_SUCH_MODULE,
            codes::ARITY_MISMATCH
        ]
    );
}

/// An alias that two `@use`s take stands for the first of them, also if the second is refused,
/// and an alias of a `@use` that does not link stands for a later `@use` that takes it.
#[test]
fn an_alias_stands_for_the_use_that_links() {
    let twice = found(
        "@module one { @output p . @declare p(int) . p(1) . }\n\
         @module two { @output q . q(2) . }\n\
         @use one {} as a .\n\
         @use two {} as a .\n\
         r(?x) :- a::p(?x) .\n\
         @output r .\n",
    );
    assert_eq!(twice, [codes::DUPLICATE_ALIAS]);

    let later = found(
        "@module one { @output p . @declare p(int) . p(1) . }\n\
         @use absent {} as a .\n\
         @use one {} as a .\n\
         r(?x) :- a::p(?x) .\n\
         r(?x) :- a::missing(?x) .\n\
         @output r .\n",
    );
    assert_eq!(later, [codes::NO_SUCH_MODULE, codes::NOT_OFFERED]);
}

/// A check reports every block whose name another block beside it has,
/// links the first block of each name, and checks the blocks.
#[test]
fn a_check_reports_every_block_of_a_name_that_is_taken() {
    let problems = found(
        "@module m { @output p . p(1) . }\n\
         @module m { @output p . p(2) . }\n\
         @module m { @output p . p(3) . }\n\
         @module other { @output q . q(?x) :- r(?x) . }\n\
         @use m {} as m .\n\
         @output t .\n\
         t(?x) :- m::p(?x) .\n",
    );
    let duplicates = problems
        .iter()
        .filter(|code| **code == codes::DUPLICATE_MODULE)
        .count();
    assert_eq!(duplicates, 2, "{problems:?}");
    assert!(problems.contains(&codes::NEVER_FIRES), "{problems:?}");
}

/// A block that no `@use` reaches is checked in its own scope:
/// with its own declarations and none of the file around it,
/// with its `@use`s finding modules from the block outwards,
/// and with its inputs and its parameters without a value open, as in a module's check.
#[test]
fn a_block_is_checked_in_its_own_scope() {
    let problems = check(
        "
        @prefix ex: <http://example.org/> .
        @base <http://example.org/outer/> .
        @module outer {
            @module inner {
                @output p .
                p(1) .
            }
            @module user {
                @prefix ex: <http://example.org/> .
                @base <http://example.org/user/> .
                @input e .
                @parameter $n: int .
                @use inner .
                @output ex:r .
                ex:r(?x) :- e(?x), inner::p(?x), ?x > $n .
            }
        }
    ",
    );
    assert!(problems.is_empty(), "{problems:?}");

    // A prefix declared around the block only is undeclared in it,
    // and the problem shows that declaration.
    let problems = check(
        "@prefix ex: <http://example.org/> .\n\
         @module user { @input e . @output r . r(?x) :- e(?x), ex:q(?x) . }",
    );
    let [problem] = problems.as_slice() else {
        panic!("one problem: {problems:?}");
    };
    assert_eq!(problem.code(), codes::UNDECLARED_PREFIX, "{problem:?}");
    assert_eq!(problem.labels().len(), 2, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note.contains("reads no `@prefix`")),
        "{problem:?}"
    );
}

/// A value set for a parameter of the program is no problem of a block that no `@use`
/// reaches, which has parameters of its own.
#[test]
fn a_parameter_of_the_program_is_no_problem_of_its_blocks() {
    let mut engine = Engine::new();
    engine
        .set_parameter("limit", 5)
        .expect("the engine has no program");
    let report = engine.check_program(parse(
        "@parameter $limit: int = 1 .
         p($limit) .
         @output p .
         @module m {
             @output q .
             q(1) .
         }",
    ));
    assert!(
        report.diagnostics().is_empty(),
        "{:?}",
        report.diagnostics()
    );
}

/// A problem in a block of a checked text has its place in the text,
/// also in a text that holds only blocks.
#[test]
fn a_problem_in_a_block_of_a_checked_text_has_its_location() {
    let mut engine = Engine::new();
    let report = engine.check_program_text(
        "lib.rls",
        "@module m {\n    @output q .\n    q(?x) :- r(?x) .\n}\n",
    );
    let warning = report
        .diagnostics()
        .iter()
        .find(|problem| problem.code() == codes::NEVER_FIRES)
        .unwrap_or_else(|| panic!("the rule never fires: {:?}", report.diagnostics()));
    let location = warning
        .location()
        .unwrap_or_else(|| panic!("the warning has a location: {warning:?}"));
    assert_eq!(location.source.as_deref(), Some("lib.rls"));
    assert_eq!(location.line, 3);
}

/// A check says where it looked for module files:
/// at the files that it read, the files that it did not find,
/// and the directories that it looked for, with every file inside them.
/// A file at any other place does not change what the check finds.
#[test]
fn a_check_says_where_it_looked_for_module_files() {
    let module = b"@use inner {} as i .\n@output p . p(?x) :- i::p(?x) .".to_vec();
    let mut engine = Engine::new();
    engine
        .forbid_file_access()
        .expect("no reasoning is suspended");
    engine
        .register_resource("app/lib/m.rls", module)
        .expect("the engine has no program");
    engine
        .register_resource("app/lib/inner.rls", b"@output p . p(1) .".to_vec())
        .expect("the engine has no program");

    let source = "@use lib::m {} as m .\n@use gone::m {} as g .\nq(?x) :- m::p(?x) .";
    let file = engine
        .register_source("app/main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let report = engine.check_program(program);
    let lookups = report.module_lookups();

    // The module that the program uses, and the module that this one uses.
    assert!(lookups.depend_on(Path::new("app/lib/m.rls")));
    assert!(lookups.depend_on(Path::new("./app/lib/inner.rls")));
    // A file that would be found in place of the directory `lib`.
    assert!(lookups.depend_on(Path::new("app/lib.rls")));
    // The module that is not found, and a file that would make a directory of its name.
    assert!(lookups.depend_on(Path::new("app/gone.rls")));
    assert!(lookups.depend_on(Path::new("app/gone/m.rls")));
    assert!(lookups.depend_on(Path::new("app/gone/m/deeper.rls")));

    // No `@use` looked for these.
    assert!(!lookups.depend_on(Path::new("app/gone/other.rls")));
    assert!(!lookups.depend_on(Path::new("app/lib/other.rls")));
    assert!(!lookups.depend_on(Path::new("app/main.rls")));
    assert!(!lookups.depend_on(Path::new("lib/m.rls")));
}
