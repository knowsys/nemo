//! Type names: `@type name = …` gives a name to a set of values,
//! and the analysis reports a value that a rule uses under two type names.

use nemo::{codes, engine::Engine, model::Program};
use nemo_physical::diagnostics::{Diagnostic, Label};

use crate::common::{check, count, one_error, parse, run};

/// Returns the column types of a predicate as the engine writes them.
fn types_of(engine: &Engine, predicate: &str) -> Vec<String> {
    engine
        .argument_types(predicate)
        .expect("registered")
        .iter()
        .map(|datatype| engine.type_text(datatype))
        .collect()
}

/// Returns the error with which a program is refused, and panics unless it is the only one.
fn refused(source: &str) -> Diagnostic {
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the program is refused"),
    )
}

/// Two predicates declared with different type names over the same base type.
const PEOPLE: &str = "
    @type person = iri .
    @type city = iri .
    @declare livesIn(person, city) .
    @declare mayor(city, person) .
    livesIn(alice, dresden) . livesIn(bob, leipzig) .
    mayor(dresden, alice) .
";

/// A value without a type name enters a declared column and has the type name there,
/// and a join of two columns with the same type name is accepted.
#[test]
fn a_declared_column_gives_its_type_name() {
    let mut engine = run(&format!(
        "{PEOPLE}
        governed(?who, ?by) :- livesIn(?who, ?where), mayor(?where, ?by) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "livesIn"), ["person", "city"]);
    assert_eq!(types_of(&engine, "governed"), ["person", "person"]);
    assert_eq!(count(&mut engine, "governed"), 1);
}

/// A join of a `person` column with a `city` column is an error that names both,
/// also where an undeclared predicate carries one of them.
#[test]
fn a_value_under_two_type_names_is_an_error() {
    let problem = refused(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?where), mayor(?x, ?who) ."
    ));
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
    assert_eq!(problem.field("left"), Some("person"));
    assert_eq!(problem.field("right"), Some("city"));
    assert_eq!(
        problem.notes(),
        [
            "`?x` is argument 1 of `livesIn`, which has values of type person",
            "`?x` is argument 1 of `mayor`, which has values of type city"
        ]
    );
    assert_eq!(
        problem.hints(),
        [
            "if `?x` is meant to be both, write `asType(?x, city)` where the rule uses it as \
          a `city`"
        ]
    );

    // The type name travels through a predicate without a declaration.
    let problem = refused(&format!(
        "{PEOPLE}
        resident(?who) :- livesIn(?who, ?where) .
        odd(?x) :- resident(?x), mayor(?x, ?who) ."
    ));
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");

    // The hint's rule is accepted.
    let engine = run(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?where), mayor(asType(?x, city), ?who) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A comparison of a `person` with a `city` is one error, which names the other variable,
/// and so is a variable that one atom has in a `person` and in a `city` argument.
#[test]
fn a_comparison_of_two_type_names_is_reported_once() {
    let problems = check(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?where), mayor(?y, ?who), ?x = ?y ."
    ));
    let [problem] = &problems[..] else {
        panic!("{problems:?}");
    };
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
    assert_eq!(problem.field("variable"), Some("`?x`"));
    assert_eq!(
        problem.notes(),
        [
            "`?x` is argument 1 of `livesIn`, which has values of type person",
            "`?x` is compared with `?y`, which has values of type city"
        ]
    );

    let problems = check(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?x) ."
    ));
    let [problem] = &problems[..] else {
        panic!("{problems:?}");
    };
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
    assert_eq!(
        problem.notes(),
        [
            "`?x` is argument 1 of `livesIn`, which has values of type person",
            "`?x` is argument 2 of `livesIn`, which has values of type city"
        ]
    );
}

/// A value under one type name is refused in a column declared with another, in each column
/// that the rule writes it to.
#[test]
fn a_write_under_another_type_name_is_refused() {
    let errors = Engine::new()
        .set_program(parse(&format!(
            "{PEOPLE}
        livesIn(?where, ?who) :- mayor(?where, ?who) ."
        )))
        .expect_err("the rule swaps a city and a person");
    let written: Vec<_> = errors
        .iter()
        .map(|problem| {
            (
                problem.code(),
                problem.field("written"),
                problem.field("declared"),
            )
        })
        .collect();
    assert_eq!(
        written,
        [
            (codes::RULE_WRITES_OUTSIDE, Some("city"), Some("person")),
            (codes::RULE_WRITES_OUTSIDE, Some("person"), Some("city")),
        ],
        "{errors:?}"
    );
}

/// The type names that are alternatives of a definition fit its type name, and not the
/// reverse.
#[test]
fn the_alternatives_of_a_definition_fit_its_type_name() {
    let places = "
        @type city = iri .
        @type village = iri .
        @type place = city | village .
        @declare cities(city) .
        @declare villages(village) .
        @declare places(place) .
        cities(dresden) . villages(moritzburg) .
    ";

    // A city is a place, and a place that is joined with a city is a city.
    let mut engine = run(&format!(
        "{places}
        places(?x) :- cities(?x) .
        places(?x) :- villages(?x) .
        large(?x) :- places(?x), cities(?x) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "places"), ["place"]);
    assert_eq!(types_of(&engine, "large"), ["city"]);
    assert_eq!(count(&mut engine, "places"), 2);

    // A place is not shown to be a city.
    let problem = refused(&format!(
        "{places}
        places(?x) :- villages(?x) .
        cities(?x) :- places(?x) ."
    ));
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");

    // Nothing is both a city and a village.
    let problem = refused(&format!(
        "{places}
        both(?x) :- cities(?x), villages(?x) ."
    ));
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
}

/// A declaration without a type name keeps the type names of what is written into the
/// column.
#[test]
fn a_plain_declaration_keeps_the_type_names_written_into_it() {
    let angles = "
        @type angle = decimal .
        @type degree = decimal .
        @type radian = decimal .
        @declare angles(angle) .
        @declare degrees(degree) .
        @declare radians(radian) .
        @declare a(decimal) .
        angles(1) . degrees(90) . radians(3) .
        a(?x) :- angles(?x) .
        a(?x) :- degrees(?x) .
    ";
    let mut engine = run(&format!(
        "{angles}
        fine(?x) :- a(?x), degrees(?x) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "a"), ["angle | degree"]);
    assert_eq!(types_of(&engine, "fine"), ["degree"]);
    assert_eq!(count(&mut engine, "fine"), 1);

    let problem = refused(&format!(
        "{angles}
        odd(?x) :- a(?x), radians(?x) ."
    ));
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
    assert_eq!(problem.field("left"), Some("angle | degree"));
    assert_eq!(problem.field("right"), Some("radian"));

    // Some values of `a` are degrees, so the column is not shown to hold angles,
    // and no condition on the values tells the two apart.
    let problem = refused(&format!(
        "{angles}
        angles(?x) :- a(?x) ."
    ));
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.field("written"), Some("angle | degree"));
    let [hint] = problem.hints() else {
        panic!("expected one hint: {problem:?}");
    };
    assert!(hint.contains("asType"), "{hint}");
}

/// A definition can contain itself as a component, and a list that rules build fits it
/// at any length without a declaration of the predicate that builds it.
#[test]
fn a_recursive_definition_accepts_an_inferred_list() {
    let mut engine = run("
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        countdown(6, nil()) .
        countdown(?n - 1, cons(?n, ?rest)) :- countdown(?n, ?rest), ?n > 0 .
        out(?list) :- countdown(0, ?list) .
        out(cons(1, cons(2, cons(3, cons(4, nil()))))) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "out"), ["list"]);
    assert_eq!(count(&mut engine, "out"), 2);

    // A list of strings is no list of integers.
    let problem = refused(
        "
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        word(\"a\") .
        words(nil()) .
        words(cons(?w, ?rest)) :- word(?w), words(?rest) .
        out(?list) :- words(?list) .
    ",
    );
    // Both types contain `nil()`, so the write is not ruled out, only not shown to fit.
    // What does not fit is a cell with a string.
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(
        problem.field("written"),
        Some("cons(string, T) where T = nil() | cons(string, T)")
    );
    assert_eq!(problem.field("declared"), Some("list"));

    // A fact is checked through every level, however deep the value is.
    let problem = refused(
        "
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        out(cons(1, cons(2, cons(3, cons(4, cons(\"five\", nil())))))) .
    ",
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
}

/// A list under a type name that is built on in a predicate without a declaration is
/// refused in a column of another type name: the lists that came under the first name
/// cannot enter it.
#[test]
fn a_named_list_does_not_enter_another_type_name() {
    let problem = refused(
        "
        @type list = nil() | cons(int, list) .
        @type stack = nil() | cons(int, stack) .
        @declare lists(list) .
        @declare stacks(stack) .
        lists(cons(1, nil())) .
        longer(?l) :- lists(?l) .
        longer(cons(0, ?l)) :- longer(?l) .
        stacks(?l) :- longer(?l) .
    ",
    );
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");
    assert_eq!(
        problem.field("written"),
        Some("T where T = list | cons(int, T)")
    );
    assert_eq!(problem.field("declared"), Some("stack"));
}

/// A definition that names itself as an alternative, directly or through another
/// definition, is an error, as is every other definition on such a cycle, the name of a base
/// type and a second definition.
#[test]
fn a_definition_must_be_well_formed() {
    let problem = refused("@type a = a | int .");
    assert_eq!(problem.code(), codes::TYPE_CONTAINS_ITSELF, "{problem:?}");

    let errors = Engine::new()
        .set_program(parse("@type a = b | int . @type b = a ."))
        .expect_err("`a` and `b` contain each other");
    let found: Vec<_> = errors.iter().map(Diagnostic::code).collect();
    assert_eq!(found, [codes::TYPE_CONTAINS_ITSELF; 2], "{errors:?}");

    for base in ["int", "langstring"] {
        let problem = refused(&format!("@type {base} = string ."));
        assert_eq!(problem.code(), codes::TYPE_NAME_IS_BASE_TYPE, "{problem:?}");
        assert_eq!(problem.field("name"), Some(base));
    }

    let problem = refused("@type a = int . @type a = string .");
    assert_eq!(problem.code(), codes::DUPLICATE_TYPE, "{problem:?}");

    // The same definition twice is one definition.
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@type a = int . @type a = int . @declare p(a) . p(1) .",
        ))
        .expect("the program loads");
}

/// A type directive is written back as it was read.
#[test]
fn a_definition_is_written_as_it_is_read() {
    let source = "@type list = nil() | cons(int, list) .";
    assert_eq!(parse(source).to_string().trim(), source);
}

/// A value of a column without a declaration enters a declared column once `isType` has
/// tested it, and is refused without the test, with a hint that names the test.
#[test]
fn a_test_admits_a_value_into_a_declared_column() {
    let lists = "
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        raw(nil()) . raw(cons(1, cons(2, nil()))) .
        raw(cons(\"a\", nil())) . raw(7) .
    ";
    let problem = refused(&format!(
        "{lists}
        out(?l) :- raw(?l) ."
    ));
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(
        problem.hints(),
        ["add a condition such as `isType(?l, list)`"]
    );

    let mut engine = run(&format!(
        "{lists}
        out(?l) :- raw(?l), isType(?l, list) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "out"), ["list"]);
    assert_eq!(count(&mut engine, "out"), 2);

    // A column whose lists are known only down to some depth is tested the same way.
    let mut engine = run("
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        raw(cons(1, cons(2, cons(3, cons(4, nil()))))) .
        raw(cons(1, cons(2, cons(\"three\", cons(4, nil()))))) .
        raw(cons(1, 2)) .
        out(?l) :- raw(?l), isType(?l, list) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "out"), ["list"]);
    assert_eq!(count(&mut engine, "out"), 1);
}

/// The test reads a value through every level, however deep the value is.
#[test]
fn a_test_reads_a_value_at_every_level() {
    let mut engine = run("
        @type list = nil() | cons(int, list) .
        raw(cons(1, cons(2, cons(3, cons(4, cons(5, cons(6, nil()))))))) .
        raw(cons(1, cons(2, cons(3, cons(4, cons(5, cons(\"six\", nil()))))))) .
        raw(cons(1, cons(2, cons(3, cons(4, cons(5, 6)))))) .
        good(?l) :- raw(?l), isType(?l, list) .
        bad(?l) :- raw(?l), NOT(isType(?l, list)) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(count(&mut engine, "good"), 1);
    assert_eq!(count(&mut engine, "bad"), 2);
}

/// The test takes any type expression, and narrows the variable like the tests of the
/// base types.
#[test]
fn a_test_takes_any_type_expression() {
    let mut engine = run("
        raw(1) . raw(\"a\") . raw((1, \"a\")) . raw((1, 2)) . raw(pair(1, 2)) .
        numbers(?x) :- raw(?x), isType(?x, int | double) .
        pairs(?x) :- raw(?x), ISTYPE(?x, (int, string)) .
        labeled(?x) :- raw(?x), isType(?x, pair(int, int)) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "numbers"), ["int"]);
    assert_eq!(types_of(&engine, "pairs"), ["(int, string)"]);
    assert_eq!(types_of(&engine, "labeled"), ["pair(int, int)"]);
    assert_eq!(count(&mut engine, "numbers"), 1);
    assert_eq!(count(&mut engine, "pairs"), 1);
    assert_eq!(count(&mut engine, "labeled"), 1);
}

/// A test gives its type name to a value that has none. A value that has a type name keeps
/// it, since the test does not read type names: only `asType` replaces one.
#[test]
fn a_test_does_not_replace_a_type_name() {
    // A `person` stays a `person` after a test against `city`, which every IRI passes.
    let engine = run(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?where), isType(?x, city) ."
    ));
    let [report] = engine.reports() else {
        panic!("{:?}", engine.reports());
    };
    assert_eq!(report.code(), codes::CONDITION_ALWAYS_TRUE, "{report:?}");
    assert_eq!(types_of(&engine, "odd"), ["person"]);

    // A `village` among the places does not become a `city`, also where the test drops
    // other values and so is no condition that is always true.
    let problem = refused(&format!(
        "{PLACES}
        @declare located(place | string) .
        located(moritzburg) . located(\"unknown\") .
        cities(?x) :- located(?x), isType(?x, city) ."
    ));
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.field("written"), Some("place"), "{problem:?}");
    let [hint] = problem.hints() else {
        panic!("{problem:?}");
    };
    assert!(hint.contains("`asType(?x, city)`"), "{hint}");

    // Without a type name, the values that pass are cities from then on.
    let mut engine = run(&format!(
        "{PLACES}
        cities(?x) :- mixed(?x), isType(?x, city) .
        named(?x) :- mixed(?x), isType(?x, city) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "named"), ["city"]);
    assert_eq!(count(&mut engine, "cities"), 2);
}

/// A variable in two atoms with different type names is an error, and a test of it is not
/// reported beside it.
#[test]
fn a_test_of_a_variable_with_two_type_names_is_not_reported() {
    let problems = check(&format!(
        "{PEOPLE}
        odd(?x) :- livesIn(?x, ?where), mayor(?x, ?who), isType(?x, city) ."
    ));
    let [problem] = &problems[..] else {
        panic!("{problems:?}");
    };
    assert_eq!(problem.code(), codes::TYPE_NAME_CLASH, "{problem:?}");
}

/// Type names over one base type: a `place` is a `city` or a `village`.
const PLACES: &str = "
    @type city = iri .
    @type village = iri .
    @type place = city | village .
    @declare places(place) .
    @declare cities(city) .
    places(dresden) . places(moritzburg) . cities(dresden) .
    raw(leipzig) . raw(pirna) . mixed(leipzig) . mixed(42) .
";

/// Returns the part of a source that a label points at.
fn text_at<'a>(source: &'a str, label: &Label) -> &'a str {
    &source[label.span.start as usize..label.span.end as usize]
}

/// A value does not contain its type name, so a test against a type name keeps a `village`
/// among the places, and every IRI without a type name.
/// The condition is reported as always true, with what to write instead.
#[test]
fn a_test_that_only_a_type_name_could_fail_is_a_warning() {
    for (atom, origins, tested) in [("places(?x)", 1, "place"), ("raw(?x)", 0, "city")] {
        let source = format!("{PLACES} out(?x) :- {atom}, isType(?x, city) .");
        let mut engine = run(&source);
        let [report] = engine.reports() else {
            panic!("{:?}", engine.reports());
        };
        assert_eq!(report.code(), codes::CONDITION_ALWAYS_TRUE, "{report:?}");
        let [label] = report.labels() else {
            panic!("{report:?}");
        };
        assert_eq!(text_at(&source, label), "isType(?x, city)");
        assert_eq!(
            label.message,
            "every value of `?x` has type iri, which is all that `isType` checks here"
        );
        // The argument that the variable is read from is told only if it has another type.
        assert_eq!(report.notes().len(), origins + 1, "{report:?}");
        assert_eq!(
            report.notes()[origins],
            "a type name is not part of a value, so `isType` cannot tell a `city` from \
             another value of type iri"
        );
        assert_eq!(report.hints().len(), 2, "{report:?}");
        assert!(
            report.hints()[1].contains("`asType(?x, city)`"),
            "{report:?}"
        );

        assert_eq!(types_of(&engine, "out"), [tested]);
        assert_eq!(count(&mut engine, "out"), 2);
    }

    // A variable that has the type name already, or one that fits it, passes as well.
    let engine = run(&format!(
        "{PLACES} out(?x) :- cities(?x), isType(?x, place) ."
    ));
    let [report] = engine.reports() else {
        panic!("{:?}", engine.reports());
    };
    assert_eq!(report.code(), codes::CONDITION_ALWAYS_TRUE, "{report:?}");
    assert_eq!(
        report.labels()[0].message,
        "every value of `?x` has type city"
    );
    assert!(report.notes().is_empty(), "{report:?}");
    assert!(report.hints().is_empty(), "{report:?}");

    // The label names the variable that the test reads, and none for a value that the
    // condition builds.
    for (body, values) in [
        (
            "mixed(?x), places(?y), OR(isInteger(?x), isType(?y, city))",
            "every value of `?y` has type iri",
        ),
        (
            "places(?x), isType(asType(?x, village), city)",
            "every tested value has type iri",
        ),
    ] {
        let engine = run(&format!("{PLACES} out(?x) :- {body} ."));
        let [report] = engine.reports() else {
            panic!("{body}: {:?}", engine.reports());
        };
        assert_eq!(report.code(), codes::CONDITION_ALWAYS_TRUE, "{report:?}");
        let message = &report.labels()[0].message;
        assert!(message.starts_with(values), "{body}: {message}");
    }
}

/// A test that a value can fail is a condition like any other,
/// and so is a test against a type without a type name.
#[test]
fn a_test_that_a_value_can_fail_is_not_reported() {
    for (body, kept) in [
        ("mixed(?x), isType(?x, city)", 1),
        ("places(?x), isType(?x, iri)", 2),
        (
            "places(?x), mixed(?y), AND(isType(?x, city), isInteger(?y))",
            2,
        ),
    ] {
        let mut engine = run(&format!("{PLACES} out(?x) :- {body} ."));
        assert!(
            engine.reports().is_empty(),
            "{body}: {:?}",
            engine.reports()
        );
        assert_eq!(count(&mut engine, "out"), kept, "{body}");
    }
}

/// The negation of a test against a type name holds for no value where the test keeps
/// every value, and the rule is reported with the reason.
#[test]
fn a_negated_test_that_only_a_type_name_could_pass_never_holds() {
    let source = format!("{PLACES} out(?x) :- places(?x), NOT(isType(?x, city)) .");
    let mut engine = run(&source);
    let [report] = engine.reports() else {
        panic!("{:?}", engine.reports());
    };
    assert_eq!(report.code(), codes::NEVER_FIRES, "{report:?}");
    let [label] = report.labels() else {
        panic!("{report:?}");
    };
    assert_eq!(text_at(&source, label), "NOT(isType(?x, city))");
    assert_eq!(label.message, "this condition is always false");
    assert_eq!(
        report.notes(),
        [
            "a type name is not part of a value, so `isType` cannot tell a `city` from another \
          value of type iri"
        ]
    );
    assert_eq!(count(&mut engine, "out"), 0);

    // Values that have the type name need no such reason.
    let engine = run(&format!(
        "{PLACES} out(?x) :- cities(?x), NOT(isType(?x, city)) ."
    ));
    let [report] = engine.reports() else {
        panic!("{:?}", engine.reports());
    };
    assert_eq!(report.code(), codes::NEVER_FIRES, "{report:?}");
    assert!(report.notes().is_empty(), "{report:?}");
}

/// `asType` gives a value another type name, so that a `person` and a `city` can be compared
/// as IRIs, and a value can enter a column that is declared with another type name.
#[test]
fn a_cast_replaces_the_type_name() {
    let mut engine = run(&format!(
        "{PEOPLE}
        livesIn(dresden, leipzig) .
        namesake(?x) :- livesIn(?x, ?where), mayor(?y, ?who), asType(?x, iri) = asType(?y, iri) .
        @declare founder(person) .
        founder(asType(?city, person)) :- mayor(?city, ?who) .
        settled(?city) :- mayor(?city, ?who), livesIn(asType(?city, person), ?where) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "namesake"), ["person"]);
    assert_eq!(types_of(&engine, "founder"), ["person"]);
    assert_eq!(types_of(&engine, "settled"), ["city"]);
    assert_eq!(count(&mut engine, "namesake"), 1);
    assert_eq!(count(&mut engine, "founder"), 1);
    assert_eq!(count(&mut engine, "settled"), 1);
}

/// `asType` replaces the type names inside a value too: a list under one type name is taken
/// as a list under another, and a pair as a pair of other type names.
/// The values themselves must still be shown to lie in the type.
#[test]
fn a_cast_replaces_the_type_names_inside_a_value() {
    let mut engine = run("
        @type stack = nil() | cons(int, stack) .
        @type list = nil() | cons(int, list) .
        @declare stacks(stack) .
        @declare lists(list) .
        stacks(cons(1, cons(2, nil()))) .
        lists(asType(?s, list)) :- stacks(?s) .

        @type person = iri .
        @type city = iri .
        @declare mayor(city, person) .
        @declare pairs((person, city)) .
        mayor(dresden, alice) .
        pairs(asType((?city, ?who), (person, city))) :- mayor(?city, ?who) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "lists"), ["list"]);
    assert_eq!(types_of(&engine, "pairs"), ["(person, city)"]);
    assert_eq!(count(&mut engine, "lists"), 1);
    assert_eq!(count(&mut engine, "pairs"), 1);

    let problem = refused(
        "
        @type words = nil() | cons(string, words) .
        @type list = nil() | cons(int, list) .
        @declare texts(words) .
        texts(cons(\"a\", nil())) .
        lists(asType(?w, list)) :- texts(?w) .
    ",
    );
    assert_eq!(problem.code(), codes::CAST_NOT_SHOWN, "{problem:?}");
}

/// A list that rules build from the lists of a declared column has the type name of that
/// column at every level. `asType` takes it as a list of another type name all the same.
#[test]
fn a_cast_replaces_the_type_names_inside_a_value_that_rules_built() {
    let mut engine = run("
        @type stack = nil() | cons(int, stack) .
        @type list = nil() | cons(int, list) .
        @declare stacks(stack) .
        @declare lists(list) .
        item(1) . item(2) .
        stacks(nil()) .
        stacks(cons(?x, nil())) :- item(?x) .
        stacks(cons(?x, cons(?y, ?rest))) :- item(?x), stacks(cons(?y, ?rest)), ?x < ?y .
        lists(asType(?s, list)) :- stacks(?s) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "lists"), ["list"]);
    assert_eq!(count(&mut engine, "lists"), 4);
}

/// A type without shapes says nothing about the inside of a tuple, so a tuple that is
/// taken as one stays what it is known to be, and only loses its type name.
#[test]
fn a_cast_to_a_type_without_shapes_keeps_what_is_known_of_a_structure() {
    let mut engine = run("
        @type list = nil() | cons(int, list) .
        @declare lists(list) .
        @declare heads(int) .
        lists(cons(1, nil())) .
        plain(asType(?l, tuple)) :- lists(?l) .
        heads(?head) :- plain(cons(?head, ?rest)) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "plain"), ["cons(int, nil())"]);
    assert_eq!(count(&mut engine, "heads"), 1);
}

/// `asType` tests nothing, so a value that is not shown to lie in the type is refused,
/// in a rule and in a fact.
#[test]
fn a_cast_of_a_value_not_shown_to_fit_is_refused() {
    let lists = "
        @type list = nil() | cons(int, list) .
        @declare out(list) .
        raw(nil()) . raw(7) .
    ";
    let problem = refused(&format!(
        "{lists}
        out(asType(?l, list)) :- raw(?l) ."
    ));
    assert_eq!(problem.code(), codes::CAST_NOT_SHOWN, "{problem:?}");
    assert_eq!(problem.field("value"), Some("int | nil()"));
    assert_eq!(problem.field("target"), Some("list"));
    let [hint] = problem.hints() else {
        panic!("expected one hint: {problem:?}");
    };
    assert!(hint.contains("isType(…, list)"), "{hint}");

    // A value that lies outside the type altogether is refused the same way,
    // and the rule is not reported as one that never fires.
    let problem = refused(
        "
        @type angle = decimal .
        word(\"a\") .
        angles(asType(?w, angle)) :- word(?w) .
    ",
    );
    assert_eq!(problem.code(), codes::CAST_NOT_SHOWN, "{problem:?}");

    let problem = refused("@type angle = decimal . angles(asType(\"a\", angle)) .");
    assert_eq!(problem.code(), codes::CAST_NOT_SHOWN, "{problem:?}");

    // The same holds where a structure has the value itself beside its cast.
    let problem = refused(
        "
        @type angle = decimal .
        word(\"a\") .
        pairs(pair(asType(?w, angle), ?w)) :- word(?w) .
    ",
    );
    assert_eq!(problem.code(), codes::CAST_NOT_SHOWN, "{problem:?}");

    // A value that a condition shows to lie in the type is accepted.
    let mut engine = run(&format!(
        "{lists}
        out(asType(?l, list)) :- raw(?l), isType(?l, nil()) .
        @type angle = decimal .
        angles(asType(90, angle)) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "out"), ["list"]);
    assert_eq!(count(&mut engine, "out"), 1);
    assert_eq!(count(&mut engine, "angles"), 1);
}

/// A type stands only as the second argument of `isType` and `asType`,
/// and both are written back as they were read.
#[test]
fn a_type_in_a_term_is_written_as_it_is_read() {
    let source = "p(?x) :- q(?x), isType(?x, nil() | cons(int, list)), ?y = asType(?x, list) .";
    assert_eq!(parse(source).to_string().trim(), source);

    let (_, diagnostics) = Program::parse("p(?x) :- q(?x), isType(?x) .");
    assert!(!diagnostics.is_empty());
    let (_, diagnostics) = Program::parse("p(?x) :- q(?x), isType(?x, 5) .");
    assert!(!diagnostics.is_empty());
}

/// A module that builds lists under its own type name, used twice below.
const LISTS: &str = "
    @module lists {
        @type list = nil() | cons(int, list) .
        @input item(int) .
        @declare built(list) .
        built(nil()) .
        built(cons(?x, nil())) :- item(?x) .
        @output built .
    }
    @use lists { item: small } as a .
    @use lists { item: large } as b .
    small(1) . large(2) .
";

/// A type name belongs to its module: all instances of the module share it,
/// and the program writes it as `alias::name`.
#[test]
fn the_instances_of_a_module_share_its_type_names() {
    let mut engine = run(&format!(
        "{LISTS}
        both(?l) :- a::built(?l), b::built(?l) .
        @declare kept(a::list) .
        kept(?l) :- b::built(?l) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(types_of(&engine, "both"), ["lists::list"]);
    assert_eq!(types_of(&engine, "kept"), ["lists::list"]);
    assert_eq!(count(&mut engine, "both"), 1);
    assert_eq!(count(&mut engine, "kept"), 2);
}

/// A type name of the program that is spelled like one of a module is another type name,
/// and a name that the module does not define is not found.
#[test]
fn a_type_name_of_a_module_is_no_type_name_of_the_program() {
    let problem = refused(&format!(
        "{LISTS}
        @type list = nil() | cons(int, list) .
        @declare mine(list) .
        mine(?l) :- a::built(?l) ."
    ));
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");
    assert_eq!(problem.field("written"), Some("lists::list"));
    assert_eq!(problem.field("declared"), Some("list"));

    let problem = refused(&format!(
        "{LISTS}
        @declare kept(a::stack) ."
    ));
    assert_eq!(problem.code(), codes::UNKNOWN_TYPE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("a::stack"));
    assert_eq!(problem.notes(), ["`a` defines: list"]);
}

/// A module sees the type names that it defines, and none of the program around it.
#[test]
fn a_module_does_not_see_the_type_names_of_the_program() {
    let problem = refused(
        "
        @type list = nil() | cons(int, list) .
        @module m {
            @declare built(list) .
            built(nil()) .
            @output built .
        }
        @use m as a .
    ",
    );
    assert_eq!(problem.code(), codes::UNKNOWN_TYPE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("list"));
}
