//! Refused programs: the kind each problem is reported as, and what its report names.

use nemo::{
    codes,
    engine::{
        CheckReport, Engine,
        remote::{Client, Failure, Progress, Request, Response},
    },
    fact,
    model::{
        Directive, DirectiveOption, Fact, Identifier, ImportDirective, Literal, ParameterDirective,
        Program, Rule, Statement, Term, Variable,
    },
    rule,
};
use nemo_io::file_format::FileFormat;
use nemo_physical::diagnostics::{Code, Diagnostic, Location};

use crate::common::{one_error, parse};

/// Returns the problem that loading a source fails with, and panics unless it is the only
/// one.
fn refusal(source: &str) -> Diagnostic {
    one_error(
        Engine::new()
            .set_program(parse(source))
            .expect_err("the program is refused"),
    )
}

/// Returns the warning of the given code that loading a source reports.
fn warning(source: &str, code: Code) -> Diagnostic {
    let mut engine = Engine::new();
    engine
        .set_program(parse(source))
        .expect("the program loads");

    engine
        .reports()
        .iter()
        .find(|report| report.code() == code)
        .cloned()
        .expect("the warning is reported")
}

/// The warning for an ignored directive names its keyword and labels the directive.
#[test]
fn an_ignored_directive_names_its_keyword_at_its_place() {
    let report = warning(
        "@define f(?x) = ?x + 1 . q(1) . p(?x) :- q(?x) .",
        codes::IGNORED_DIRECTIVE,
    );
    assert_eq!(report.field("directive"), Some("@define"), "{report:?}");
    assert_eq!(report.labels().len(), 1, "{report:?}");
}

/// A program that declares an input twice is refused with the error a module gets for it.
#[test]
fn a_program_declaring_an_input_twice_is_refused_as_a_module_is() {
    for source in [
        "@input edge . @input edge .",
        "@input edge(from: any, to: any) . @input edge(from: any, to: any) .",
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::DUPLICATE_INPUT,
            "{source}: {problem:?}"
        );
        assert_eq!(problem.field("predicate"), Some("edge"), "{problem:?}");
    }
}

/// The anonymous variable `_` is refused wherever a value is needed:
/// in a head, an expression, an aggregate, or a comparison.
#[test]
fn the_anonymous_variable_cannot_provide_a_value() {
    for source in [
        "q(1) . r(_) :- q(?x) .",
        "q(1) . p(_ + 1) :- q(?x) .",
        "q(1) . p((_, ?x)) :- q(?x) .",
        "q(1) . p(?x, !y), r(?x, _) :- q(?x) .",
        "q(1, 2) . p(_, #count(?y)) :- q(?x, ?y) .",
        "q(1, 2) . p(?x, #sum(_)) :- q(?x, ?y) .",
        "q(1) . p(?x) :- q(?x), ?x > _ .",
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::ANONYMOUS_AS_VALUE,
            "{source}: {problem:?}"
        );
    }
}

/// An aggregate in a fact or a rule body is refused as an aggregate outside a head.
#[test]
fn an_aggregate_outside_a_head_is_reported_as_such() {
    for source in [
        "p(#count()) .",
        "r(1, 1) . q(1) . p(?x) :- q(?x), r(?x, #count()) .",
        "r(1) . q(1) . p(?x) :- q(?x), ~r(#count()) .",
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::AGGREGATE_OUTSIDE_HEAD,
            "{source}: {problem:?}"
        );
    }
}

/// An aggregate inside the term of another aggregate is refused as a nested aggregate.
#[test]
fn an_aggregate_inside_an_aggregate_is_reported_as_nested() {
    for source in [
        "q(1, 2) . p(?x, #sum(#count(?y))) :- q(?x, ?y) .",
        "q(1, 2) . p(?x, #max(?y + #count()) * 2) :- q(?x, ?y) .",
        "q(1, 2) . p(#map(?x: #sum(?y))) :- q(?x, ?y) .",
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::NESTED_AGGREGATE,
            "{source}: {problem:?}"
        );
    }
}

/// An existential variable in an aggregate's scope is refused as a scope variable of the
/// wrong kind.
#[test]
fn an_existential_scope_variable_is_an_error_of_the_scope() {
    let problem = refusal("q(1, 2) . p(?x, #sum(?y per !z)) :- q(?x, ?y) .");
    assert_eq!(problem.code(), codes::SCOPE_VARIABLE_KIND, "{problem:?}");
}

/// The error for a head expression that combines an aggregate with an aggregated variable
/// names the variable.
#[test]
fn an_aggregated_group_column_names_its_variable() {
    let problem = refusal("q(1, 2) . p(#sum(?y) + ?y) :- q(?x, ?y) .");
    assert_eq!(
        problem.code(),
        codes::AGGREGATED_VARIABLE_OUTSIDE,
        "{problem:?}"
    );
    assert_eq!(problem.field("variable"), Some("y"), "{problem:?}");
}

/// The error for a parameter whose value reads an undeclared parameter names the undeclared
/// one.
#[test]
fn a_parameter_reading_an_undeclared_one_names_it() {
    let problem = refusal("@parameter $a = $c + 1 . q(1) . p($a) :- q(?x) .");
    assert_eq!(problem.code(), codes::UNDEFINED_PARAMETER, "{problem:?}");
    assert_eq!(problem.field("name"), Some("c"), "{problem:?}");
}

/// The error for a cycle of parameters names a parameter on the cycle,
/// not one that only depends on it.
#[test]
fn a_parameter_cycle_names_a_parameter_on_it() {
    // `$a` depends on the cycle of `$b` and `$c` without being on it.
    let problem = refusal(
        "@parameter $a = $b . @parameter $b = $c . @parameter $c = $b .
         q(1) . p($a) :- q(?x) .",
    );
    assert_eq!(problem.code(), codes::PARAMETER_CYCLE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("b"), "{problem:?}");
}

/// A map that names a constant key twice is refused, in a fact, in a rule head that builds it
/// per row, and in a declared type.
#[test]
fn a_map_naming_a_known_key_twice_is_refused_even_if_built_per_row() {
    for source in [
        "bad({a: 1, a: 2}) .",
        "n(1) . bad({a: ?x, a: 2}) :- n(?x) .",
        "@declare bad(x: {a: int, a: string}) .",
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::DUPLICATE_MAP_KEY,
            "{source}: {problem:?}"
        );
        assert_eq!(problem.field("key"), Some("a"), "{source}: {problem:?}");
    }
}

/// The error for a predicate used at two arities names the predicate as written,
/// not as it resolves.
#[test]
fn an_arity_conflict_names_the_predicate_as_written() {
    for (source, written) in [
        ("@base <http://example.org/> . q(1) . q(1, 2) .", "q"),
        (
            "@prefix ex: <http://example.org/> . ex:q(1) . ex:q(1, 2) .",
            "ex:q",
        ),
    ] {
        let problem = refusal(source);
        assert_eq!(
            problem.code(),
            codes::ARITY_MISMATCH,
            "{source}: {problem:?}"
        );
        assert_eq!(
            problem.field("name"),
            Some(written),
            "{source}: {problem:?}"
        );
    }
}

/// A constant expression that fails to evaluate, in a fact or in a condition,
/// is reported with the reason.
#[test]
fn a_failing_constant_expression_says_why() {
    let problem = refusal("p(1/0) .");
    assert_eq!(
        problem.code(),
        codes::CONSTANT_EXPRESSION_ERRORS,
        "{problem:?}"
    );
    assert_eq!(
        problem.labels()[0].message,
        "division by zero",
        "{problem:?}"
    );

    let report = warning("q(1) . p(?x) :- q(?x), 1/0 > 0 .", codes::NEVER_FIRES);
    assert_eq!(
        report.labels()[0].message,
        "this condition is never true: division by zero",
        "{report:?}"
    );
}

/// An import directive with a missing option or an unknown format is refused with an error
/// for that problem.
#[test]
fn import_directives_written_wrongly_are_reported_by_what_is_wrong() {
    let problem = refusal("@import p from csv {} .");
    assert_eq!(problem.code(), codes::OPTION_MISSING, "{problem:?}");
    assert_eq!(problem.field("option"), Some("resource"), "{problem:?}");

    let problem = refusal("@import p from <http://example.org/csv> { resource: \"p.csv\" } .");
    assert_eq!(problem.code(), codes::UNKNOWN_FORMAT, "{problem:?}");
}

/// The errors for a named argument and a prefixed name that are easily confused
/// each hint at the other spelling.
#[test]
fn a_named_argument_and_a_prefixed_name_point_to_each_other() {
    // A space after a declared prefix's `:` makes a named argument,
    // and the problem says how to write the prefixed name.
    let hint = "write `wd:42` without spaces for the prefixed name";
    for (source, code) in [
        (
            "@prefix wd: <http://www.wikidata.org/entity/> . in(wd: 42) .",
            codes::NAMED_ARGUMENTS_UNDECLARED,
        ),
        (
            "@prefix wd: <http://www.wikidata.org/entity/> .
             @declare in(item: any) . in(wd: 42) .",
            codes::UNKNOWN_ARGUMENT,
        ),
    ] {
        let problem = refusal(source);
        assert_eq!(problem.code(), code, "{problem:?}");
        assert!(
            problem.hints().iter().any(|given| given == hint),
            "{problem:?}"
        );
    }

    let problem = refusal("in(item: 42) .");
    assert_eq!(
        problem.hints().len(),
        1,
        "a label that is not a prefix: {problem:?}"
    );

    // The prefixed name keeps the local name as written in the source, not the number's value.
    let mut engine = Engine::new();
    let file = engine
        .register_source(
            "program",
            "@prefix wd: <http://www.wikidata.org/entity/> . in(wd: 007) .",
        )
        .expect("the source registers");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let problem = one_error(
        engine
            .set_program(program)
            .expect_err("the program is refused"),
    );
    assert!(
        problem
            .hints()
            .iter()
            .any(|given| given.contains("`wd:007`")),
        "{problem:?}"
    );

    // Without the space, a named argument is parsed as a prefixed name,
    // and the hint of the undeclared prefix mentions the space.
    let problem = refusal("@declare person(age: int) . person(age:30) .");
    assert_eq!(problem.code(), codes::UNDECLARED_PREFIX, "{problem:?}");
    assert!(
        problem.hints()[0].contains("space after the `:`"),
        "{problem:?}"
    );
}

/// Returns the location at a line and column of the source with the given name.
fn at(source: &str, line: u32, column: u32) -> Location {
    Location {
        source: Some(source.into()),
        line,
        column,
    }
}

/// A program whose second line is a rule with the head variable `?y`, in column 7,
/// which its body does not bind.
const UNSAFE: &str = "p(1) .\nq(?x, ?y) :- p(?x) .\n";

/// A program whose second line imports a resource from the network.
const REMOTE: &str =
    "p(1) .\n@import q from csv { resource: \"http://example.org/q.csv\" } .\n@output q .\n";

/// A loading method, in the form that [Engine::with_program_text] calls.
type Method = fn(&mut Engine, Program) -> Result<(), Vec<Diagnostic>>;

/// A client that fails every request.
struct Unreachable;

impl Client for Unreachable {
    fn fetch_all(&self, requests: &[Request], _: &dyn Fn() -> bool) -> Option<Vec<Response>> {
        let failed = |_| Err(Failure::transport("the host is unreachable"));
        Some(requests.iter().map(failed).collect())
    }
}

/// Returns the location of the problem that each method fails with for the program `text`,
/// with the method's name.
///
/// A method marked `true` is called on an engine that has a program,
/// and every engine has a client that fails every request.
fn refused_at(
    text: &str,
    methods: &[(&'static str, bool, Method)],
) -> Vec<(&'static str, Option<Location>)> {
    methods
        .iter()
        .map(|&(name, after_load, method)| {
            let mut engine = Engine::new();
            engine.set_remote_client(Some(Box::new(Unreachable)));
            if after_load {
                engine
                    .set_program_text("base.rls", "p(1) .\n")
                    .expect("the program loads");
            }

            let refused = engine
                .with_program_text("test.rls", text, method)
                .expect_err("the program is refused");
            (name, one_error(refused).location().cloned())
        })
        .collect()
}

/// A problem in a module has its location in the module's text, under the module's name,
/// and the engine renders it with the line of that text.
#[test]
fn a_problem_in_a_module_is_located_and_rendered_in_the_modules_text() {
    let mut engine = Engine::new();

    // The head of the module's rule has a variable that its body does not bind.
    engine
        .register_module(
            "lib::broken",
            "@input p .\n@output q .\nq(?x, ?y) :- p(?x) .\n",
        )
        .expect("the name is a module name");
    let refused = engine
        .set_program_text(
            "main.rls",
            "base(1) .\n@use lib::broken { p: base } as b .\n",
        )
        .expect_err("the module's rule is unsafe");
    let [problem] = refused.as_slice() else {
        panic!("the module's rule is the only problem: {refused:?}");
    };

    assert_eq!(problem.location(), Some(&at("lib/broken.rls", 3, 7)));
    assert!(
        problem.labels().iter().all(|label| label
            .location
            .as_ref()
            .is_some_and(|location| { location.source.as_deref() == Some("lib/broken.rls") })),
        "every label is in the module's text: {problem:?}"
    );
    let rendered = engine.render_diagnostic(problem);
    assert!(rendered.contains("q(?x, ?y) :- p(?x) ."), "{rendered}");
}

/// The diagnostics of parsing a registered source have their locations under its name.
#[test]
fn a_parse_of_a_registered_source_locates_its_diagnostics() {
    let mut engine = Engine::new();

    // The atom `p(?x` on line 2 is not closed.
    let file = engine
        .register_source("test.rls", "p(1) .\nq(?x) :- p(?x .\n")
        .expect("the text is small");
    let (_, diagnostics) = engine.parse_source(file);
    let [problem] = diagnostics.as_slice() else {
        panic!("one statement does not parse: {diagnostics:?}");
    };

    assert_eq!(problem.location(), Some(&at("test.rls", 2, 15)));
}

/// A program whose modules do not link is refused with the location of the problem's label.
#[test]
fn a_problem_of_linking_is_located() {
    let mut engine = Engine::new();

    // The module registered as `lib::m` has no output `q`, which line 2 reads.
    engine
        .register_module("lib::m", "@output p .\np(1) .\n")
        .expect("the name is a module name");
    let file = engine
        .register_source("main.rls", "@use lib::m as m .\nr(?x) :- m::q(?x) .\n")
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let problem = one_error(engine.set_program(program).expect_err("`m` offers no `q`"));
    assert_eq!(problem.location(), Some(&at("main.rls", 2, 10)));
}

/// A program method returns the problem of a program with the location of the problem's
/// label.
#[test]
fn a_program_method_locates_the_problem_it_returns() {
    let methods: [(&str, bool, Method); 2] = [
        ("set", false, Engine::set_program),
        ("replace", true, Engine::set_program),
    ];
    let expected = methods.map(|(name, _, _)| (name, Some(at("test.rls", 2, 7))));
    assert_eq!(refused_at(UNSAFE, &methods), expected);
}

/// A run that fails when the responses to its requests arrive returns its problem
/// with the location of the problem's label,
/// whether the engine's client sent the requests or `resume` was given the responses.
#[test]
fn a_run_locates_a_problem_of_its_responses() {
    let resumed: Method = |engine, program| {
        engine.set_program(program)?;
        let Progress::Suspended(pending) =
            engine.start_reason().map_err(|problem| vec![problem])?
        else {
            panic!("the import needs its resource");
        };

        let failure = Failure::transport("the host is unreachable");
        engine
            .resume([(pending[0].id, Err(failure))])
            .map(drop)
            .map_err(|problem| vec![problem])
    };
    let methods: [(&str, bool, Method); 3] = [
        ("set", false, |engine, program| {
            engine.set_program(program)?;
            engine.reason().map_err(|problem| vec![problem])
        }),
        ("replace", true, |engine, program| {
            engine.set_program(program)?;
            engine.reason().map_err(|problem| vec![problem])
        }),
        ("resume", false, resumed),
    ];
    let expected = methods.map(|(name, _, _)| (name, Some(at("test.rls", 2, 1))));
    assert_eq!(refused_at(REMOTE, &methods), expected);
}

/// A check returns its diagnostics with their locations:
/// those of parsing, those of the check, and the problem that ends a check early.
#[test]
fn a_check_locates_its_diagnostics() {
    let locations = |report: &CheckReport| -> Vec<Option<Location>> {
        report
            .diagnostics()
            .iter()
            .map(|diagnostic| diagnostic.location().cloned())
            .collect()
    };
    let mut engine = Engine::new();

    // The first line does not parse, and the head variable `?y` of the second is not bound.
    let whole = engine.check_program_text("test.rls", "p(1 .\nq(?x, ?y) :- p(?x) .\n");

    // A module that cannot be found ends the check early, with a label at its `@use`.
    let file = engine
        .register_source("main.rls", "base(1) .\n@use lib::m { p: base } as m .\n")
        .expect("the text is small");
    let (program, diagnostics) = engine.parse_source(file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let ended = engine.check_program(program);

    assert_eq!(
        (locations(&whole), locations(&ended)),
        (
            vec![Some(at("test.rls", 1, 5)), Some(at("test.rls", 2, 7))],
            vec![Some(at("main.rls", 2, 1))]
        ),
        "{whole:?}\n{ended:?}"
    );
}

/// A report has the location of its label,
/// and a report about a statement of a module instance also has the location of the `@use`
/// that made the instance.
#[test]
fn a_report_has_the_locations_of_its_labels() {
    let mut engine = Engine::new();

    // Line 3 of the module and line 3 of the program are `@define` directives,
    // and each is ignored with a warning.
    engine
        .register_module(
            "lib::noisy",
            "@output q .\nq(1) .\n@define f(?x) = ?x + 1 .\n",
        )
        .expect("the name is a module name");
    engine
        .set_program_text(
            "main.rls",
            "p(1) .\n@use lib::noisy as n .\n@define g(?x) = ?x + 2 .\n",
        )
        .expect("the program loads");
    let located: Vec<Vec<Option<Location>>> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::IGNORED_DIRECTIVE)
        .map(|report| {
            let labels = report.labels().iter();
            labels.map(|label| label.location.clone()).collect()
        })
        .collect();
    assert!(
        located.contains(&vec![Some(at("main.rls", 3, 1))]),
        "the program's directive: {located:?}"
    );
    assert!(
        located.contains(&vec![
            Some(at("lib/noisy.rls", 3, 1)),
            Some(at("main.rls", 2, 1))
        ]),
        "the module's directive: {located:?}"
    );
}

/// A label of a program whose text is not registered has no location,
/// since the engine has no text to count the lines of.
#[test]
fn a_label_of_an_unregistered_text_has_no_location() {
    let problem = refusal(UNSAFE);
    assert_eq!(problem.labels().len(), 1, "{problem:?}");
    assert_eq!(problem.location(), None);
}

/// A problem with a program built in code has no place in a text to point at,
/// so it quotes the statement that it is about.
#[test]
fn a_problem_with_a_statement_built_in_code_quotes_the_statement() {
    // A statement of each kind that the validation refuses: a rule with an unbound head
    // variable, a fact with another number of columns, and an import with an unknown option.
    let unbound = Program::new(vec![
        Statement::Fact(fact!(q(1))),
        Statement::Rule(rule!(p(?x, ?y) :- q(?x))),
    ]);
    let columns = Program::new(vec![
        Statement::Fact(fact!(p(1))),
        Statement::Fact(fact!(p(1, 2))),
    ]);
    let option = Program::new(vec![Statement::Directive(Directive::Import(
        ImportDirective::new(
            "p",
            "csv",
            vec![
                DirectiveOption::term("resource", Term::string("p.csv")),
                DirectiveOption::term("bogus", Term::integer(1)),
            ],
        ),
    ))]);
    let cases = [
        (unbound, "in `p(?x, ?y) :- q(?x) .`"),
        (columns, "in `p(1, 2) .`"),
        (
            option,
            "in `@import p from csv { resource: \"p.csv\", bogus: 1 } .`",
        ),
    ];
    for (program, quote) in cases {
        // The same program read from its text has a label instead of the quote.
        let labelled = refusal(&program.to_string());
        assert_eq!(labelled.labels().len(), 1, "{labelled:?}");
        assert!(!labelled.notes().iter().any(|note| note == quote));

        let refused = one_error(
            Engine::new()
                .set_program(program)
                .expect_err("the program is refused"),
        );
        assert!(refused.labels().is_empty(), "{refused:?}");
        assert_eq!(refused.notes().last().map(String::as_str), Some(quote));
    }
}

/// A warning about a rule built in code quotes the rule, in a load and in a check.
#[test]
fn a_warning_about_a_rule_built_in_code_quotes_the_rule() {
    // `?x` joins a string column with an integer column, so the rule can never fire.
    let program = || {
        Program::new(vec![
            Statement::Fact(fact!(word("a"))),
            Statement::Fact(fact!(value(1))),
            Statement::Rule(rule!(dead(?x) :- word(?x), value(?x))),
        ])
    };
    let quote = "in `dead(?x) :- word(?x), value(?x) .`";

    let mut engine = Engine::new();
    engine.set_program(program()).expect("the program loads");
    let [warning] = engine.reports() else {
        panic!("expected one warning: {:?}", engine.reports());
    };
    assert_eq!(warning.code(), codes::NEVER_FIRES);
    assert_eq!(warning.notes().last().map(String::as_str), Some(quote));

    let checked = Engine::new().check_program(program());
    let [warning] = checked.diagnostics() else {
        panic!("expected one warning: {:?}", checked.diagnostics());
    };
    assert_eq!(warning.notes().last().map(String::as_str), Some(quote));
}

/// A check treats a parameter without a value as holding any value.
/// A rule built in code that reads such a parameter is still quoted as it was built,
/// by a problem of the rule and by a warning of the type analysis.
#[test]
fn a_check_quotes_a_built_rule_that_reads_a_parameter_without_a_value() {
    let checked = |rule: Rule| {
        Engine::new().check_program(Program::new(vec![
            Statement::Directive(Directive::Parameter(ParameterDirective {
                variable: Variable::global("limit"),
                datatype: None,
                value: None,
                span: None,
            })),
            Statement::Fact(fact!(word("a"))),
            Statement::Fact(fact!(value(1))),
            Statement::Rule(rule),
        ]))
    };

    // `?y` is not bound.
    let unbound = checked(rule!(p(?x, ?y) :- value(?x), ?x < { Term::global("limit") }));
    let [problem] = unbound.diagnostics() else {
        panic!("expected one problem: {:?}", unbound.diagnostics());
    };
    assert_eq!(
        problem.notes().last().map(String::as_str),
        Some("in `p(?x, ?y) :- value(?x), ?x < $limit .`")
    );

    // `?x` joins a string column with an integer column, so the rule can never fire.
    let dead = checked(rule!(dead(?x) :- word(?x), value(?x), ?x < { Term::global("limit") }));
    let [warning] = dead.diagnostics() else {
        panic!("expected one warning: {:?}", dead.diagnostics());
    };
    assert_eq!(warning.code(), codes::NEVER_FIRES);
    assert_eq!(
        warning.notes().last().map(String::as_str),
        Some("in `dead(?x) :- word(?x), value(?x), ?x < $limit .`")
    );
}

/// A problem that the planning of imports finds in a statement built in code quotes the
/// statement, as the problems of the statements' translation do.
#[test]
fn a_planning_problem_quotes_a_statement_built_in_code() {
    let fact = Fact::new(
        Identifier::Prefixed {
            prefix: "ex".into(),
            name: "p".into(),
        },
        vec![Term::integer(1)],
    );
    let refused = one_error(
        Engine::new()
            .set_program(Program::new(vec![Statement::Fact(fact)]))
            .expect_err("the prefix is not declared"),
    );
    assert!(
        refused.notes().iter().any(|note| note.starts_with("in `")),
        "{refused:?}"
    );
}

/// A fact or an atom built in code that names some of its arguments and not others is refused,
/// as the parser refuses such an atom, rather than losing the arguments without a name.
#[test]
fn arguments_built_in_code_are_all_named_or_none_is() {
    let mut fact = Fact::new(
        Identifier::bare("p"),
        vec![Term::integer(1), Term::integer(2)],
    );
    fact.labels = Some(vec![String::from("a")]);
    let mut rule = Rule::parse("r(?x) :- p(a: ?x, b: ?y) .").expect("the rule parses");
    if let Some(Literal::Positive(atom)) = rule.body.first_mut() {
        atom.labels = Some(vec![String::from("a")]);
    }

    for statement in [Statement::Fact(fact), Statement::Rule(rule)] {
        let mut program = parse("@declare p(a: int, b: int) . p(1, 2) .");
        program.statements.push(statement);
        let refused = one_error(
            Engine::new()
                .set_program(program)
                .expect_err("one argument has no name"),
        );
        assert_eq!(refused.code(), codes::MIXED_ARGUMENTS, "{refused:?}");
    }
}

/// Returns the text of a source that a label of a problem covers.
fn labelled<'s>(source: &'s str, problem: &Diagnostic, label: usize) -> &'s str {
    let span = problem.labels()[label].span;
    &source[span.start as usize..span.end as usize]
}

/// An expression or a structure with variables is refused in a negated atom and in the head of
/// a rule with existential variables.
///
/// If the body binds its variables, a hint says how to assign it in the body, which loads.
#[test]
fn a_term_with_variables_is_unsupported_where_only_constants_are_computed() {
    let hint = |term: &str| {
        vec![format!(
            "assign it to a variable in the body, as in `?v = {term}`, and write `?v` in its place"
        )]
    };
    let negated = "in a negated atom";
    let existential = "in the head of a rule with existential variables";
    for (source, what, hints) in [
        (
            "a(1) . r(2) . q(?x) :- a(?x), ~r(?x + 1) .",
            format!("an expression with variables {negated}"),
            hint("?x + 1"),
        ),
        (
            "a(1) . e((1, 2)) . q(?x) :- a(?x), ~e((?x, 2)) .",
            format!("a tuple or map with variables {negated}"),
            hint("(?x, 2)"),
        ),
        (
            "a(1) . r(?x + 1, !z) :- a(?x) .",
            format!("an expression with variables {existential}"),
            hint("?x + 1"),
        ),
        (
            "a(1) . h((?x, ?x), !z) :- a(?x) .",
            format!("a tuple or map with variables {existential}"),
            hint("(?x, ?x)"),
        ),
        // The body does not bind `?y`, so assigning the term would not help.
        (
            "a(1) . e((1, 2)) . q(?x) :- a(?x), ~e((?x, ?y)) .",
            format!("a tuple or map with variables {negated}"),
            Vec::new(),
        ),
        (
            "a(1) . e((1, 2)) . q(?x) :- a(?x), ~e((?x, _)) .",
            format!("a tuple or map with variables {negated}"),
            Vec::new(),
        ),
    ] {
        let problem = refusal(source);
        assert_eq!(problem.code(), codes::UNSUPPORTED, "{source}: {problem:?}");
        assert_eq!(problem.field("what"), Some(what.as_str()), "{source}");
        assert_eq!(problem.hints(), hints, "{source}");
        assert_eq!(problem.labels().len(), 1, "{source}: {problem:?}");
    }

    for source in [
        "a(1) . r(2) . q(?x) :- a(?x), ?v = ?x + 1, ~r(?v) .",
        "a(1) . e((1, 2)) . q(?x) :- a(?x), ?v = (?x, 2), ~e(?v) .",
        "a(1) . r(?v, !z) :- a(?x), ?v = ?x + 1 .",
        // A constant is computed once, with or without an expression.
        "a(1) . r(2) . q(?x) :- a(?x), ~r(1 + 1) .",
        "a(1) . r(1 + 1, ?x, !z) :- a(?x) .",
    ] {
        Engine::new()
            .set_program(parse(source))
            .unwrap_or_else(|problem| panic!("{source}: {problem:?}"));
    }
}

/// The error about an unbound variable names the variable that nothing binds, where a
/// condition reads it.
#[test]
fn an_unbound_variable_is_named_where_a_condition_reads_it() {
    let source = "a(1) . e(1, 2) . r(?x, ?z) :- a(?x), ~e(?x, ?y), ?z = ?y + 1 .";
    let problem = refusal(source);
    assert_eq!(problem.code(), codes::UNSAFE_VARIABLE, "{problem:?}");
    assert_eq!(
        problem.message(),
        "variable `?y` is not bound in the rule body"
    );
    assert_eq!(labelled(source, &problem, 0), "?y");
    assert!(
        problem.labels()[0].span.start as usize > source.find('=').expect("an assignment"),
        "the label is in the condition: {problem:?}"
    );
}

/// The error about an unbound variable has a note if a negated atom of the rule has the
/// variable, wherever the rule needs the variable bound.
#[test]
fn an_unbound_variable_of_a_negated_atom_gets_a_note() {
    let note = ["`?y` occurs in a negated atom, which does not bind it"];
    for (source, message) in [
        (
            "a(1) . e(1, 2) . r(?x, ?y) :- a(?x), ~e(?x, ?y) .",
            "head variable `?y` is not bound in the rule body",
        ),
        (
            "a(1) . e(1, 2) . r(?x) :- a(?x), ~e(?x, ?y), ?y > 3 .",
            "variable `?y` is not bound in the rule body",
        ),
        (
            "a(1) . e(1, 2) . r(?x, #sum(?y)) :- a(?x), ~e(?x, ?y) .",
            "aggregated variable `?y` is not bound in the rule body",
        ),
    ] {
        let problem = refusal(source);
        assert_eq!(problem.message(), message, "{source}: {problem:?}");
        assert_eq!(problem.notes(), note, "{source}: {problem:?}");
    }

    // A variable that no atom has gets no note.
    let problem = refusal("a(1) . e(1, 2) . r(?x, ?y) :- a(?x), ~e(?x, _) .");
    assert_eq!(problem.code(), codes::UNSAFE_VARIABLE, "{problem:?}");
    assert!(problem.notes().is_empty(), "{problem:?}");
}

/// An unbound variable after `per` is named as a `per` variable.
#[test]
fn an_unbound_variable_after_per_is_named_as_one() {
    let problem = refusal("v(g, 1) . r(?g, #sum(?x per ?y)) :- v(?g, ?x) .");
    assert_eq!(problem.code(), codes::UNSAFE_VARIABLE, "{problem:?}");
    assert_eq!(
        problem.message(),
        "`per` variable `?y` is not bound in the rule body"
    );
}

/// A parameter that is declared twice is reported at its second declaration,
/// and the first one is shown too.
#[test]
fn a_parameter_declared_twice_shows_both_declarations() {
    let source = "@parameter $p = 1 .\n@parameter $p = 2 .\nq($p) .";
    let problem = refusal(source);
    assert_eq!(problem.code(), codes::DUPLICATE_PARAMETER, "{problem:?}");
    assert_eq!(problem.labels().len(), 2, "{problem:?}");
    assert_eq!(labelled(source, &problem, 0), "@parameter $p = 2 .");
    assert_eq!(labelled(source, &problem, 1), "@parameter $p = 1 .");
    assert_eq!(problem.labels()[1].message, "first declared here");
}

/// The type of a value that a declaration excludes is printed through every level,
/// so that the message shows where the value differs.
#[test]
fn the_type_of_an_excluded_value_is_printed_whole() {
    let problem =
        refusal("@declare p((int, (int, (int, {k: iri})))) .\np((1, (2, (3, {k: \"z\"})))) .");
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
    assert_eq!(
        problem.field("value"),
        Some("(int, (int, (int, {k: string})))"),
        "{problem:?}"
    );

    let problem = refusal(
        "@parameter $p: (int, (int, (int, {k: iri}))) = (1, (2, (3, {k: \"z\"}))) .\nq($p) .",
    );
    assert_eq!(problem.code(), codes::PARAMETER_OUTSIDE_TYPE, "{problem:?}");
    assert_eq!(
        problem.field("supplied"),
        Some("(int, (int, (int, {k: string})))"),
        "{problem:?}"
    );
}

/// The hint for an unknown format lists every format, in the order of the formats.
#[test]
fn the_hint_for_an_unknown_format_lists_every_format() {
    let problem = refusal("@import p from xls { resource: \"a.csv\" } .");
    assert_eq!(problem.code(), codes::UNKNOWN_FORMAT, "{problem:?}");
    let [hint] = problem.hints() else {
        panic!("one hint: {problem:?}");
    };
    let listed: Vec<&str> = hint
        .strip_prefix("name one of the formats ")
        .expect("the hint lists the formats")
        .split(", ")
        .map(|name| name.trim_start_matches("or "))
        .collect();
    assert_eq!(listed, FileFormat::ALL.map(FileFormat::name));
}
