//! Types: the analysis, declarations, `@type`, and named arguments.

use nemo::{codes, engine::Engine, model::Program, values::TypeSyntax};
use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, Type, ValueDomain},
};

use crate::common::{count, extend, one_error, parse, run};

/// Returns an engine's reports without the warnings about dropped derivations,
/// which reasoning adds for a rule whose expressions fail to evaluate on some values.
fn analysis_reports(engine: &Engine) -> Vec<&Diagnostic> {
    engine
        .reports()
        .iter()
        .filter(|report| report.code() != codes::DROPPED_DERIVATIONS)
        .collect()
}

/// A type conflict over a constructor whose name is close to a builtin's hints at the builtin,
/// while the name alone, without a conflict, gets no hint.
#[test]
fn a_type_conflict_hints_at_a_near_builtin() {
    // `loh(?x)` builds a tuple, so writing it into a declared double
    // column is probably a misspelled `LOG`.
    let (program, _) = Program::parse("@declare out(v: double) . n(1) . out(loh(?x)) :- n(?x) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a tuple is not a double"),
    );
    assert!(
        problem.hints().iter().any(|hint| hint.contains("LOG")),
        "{problem:?}"
    );

    // A dead condition over the mistyped value hints too.
    let engine = run("
        n(1) .
        q(?y) :- n(?x), ?y = loh(?x), ?y > 1 .
    ");
    let [warning] = analysis_reports(&engine)[..] else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert!(
        warning.hints().iter().any(|hint| hint.contains("LOG")),
        "{warning:?}"
    );

    // Without type information, a near-builtin name is just a name.
    let engine = run("
        n(\"a\") .
        p(strlem(?x)) :- n(?x) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// `not(p(?x))` reads a predicate `not`, which is probably meant to negate `p(?x)`,
/// so where the predicate is always empty, the warning hints at the negation
/// rather than at the builtin `NOT`.
#[test]
fn an_empty_predicate_not_hints_at_negation() {
    let engine = run("
        n(1) .
        q(?x) :- n(?x), not(p(?x)) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };
    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert_eq!(
        warning.hints(),
        [
            "write `not p(…)` without parentheses to negate an atom, since `not(…)` reads a predicate"
        ]
    );
}

/// A label or a predicate whose name differs from a builtin's only in case hints at the
/// builtin, by the name that it is printed with, where a problem is reported anyway.
/// A predicate with such a name that has facts gets no hint.
#[test]
fn a_name_in_another_case_than_a_builtin_hints_at_it() {
    // `strlen(?x)` builds a tuple, which is not an integer.
    let (program, _) =
        Program::parse("@declare out(v: int) . n(\"abc\") . out(strlen(?x)) :- n(?x) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a tuple is not an integer"),
    );
    assert!(
        problem
            .hints()
            .iter()
            .any(|hint| hint.contains("write `STRLEN(…)` to call the builtin")),
        "{problem:?}"
    );

    // `isinteger(?x)` reads a predicate that is always empty.
    let engine = run("
        n(1) .
        q(?x) :- n(?x), isinteger(?x) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };
    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert_eq!(
        warning.hints(),
        ["write `isInteger(…)` to call the builtin, since `isinteger` is read as a predicate"]
    );

    // An empty predicate with another name gets no hint.
    let engine = run("
        n(1) .
        q(?x) :- n(?x), frobnicate(?x) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };
    assert!(warning.hints().is_empty(), "{warning:?}");

    // A predicate named like a builtin in another case is a predicate like any other.
    let mut engine = run("
        log(1) .
        q(?x) :- log(?x) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(count(&mut engine, "q"), 1);

    // In the `where` clause of an import other than SPARQL, it is an atom, which is refused.
    let (program, _) = Program::parse(
        "@import age(?who, ?years) from csv { resource: \"a.csv\" } where isinteger(?years) .",
    );
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a csv import has no atoms in its `where` clause"),
    );
    assert_eq!(problem.code(), codes::BINDINGS_ON_FORMAT, "{problem:?}");
    assert_eq!(
        problem.hints(),
        ["write `isInteger(…)` to call the builtin, since `isinteger` is read as a predicate"]
    );
}

/// `iri` and `langstring` can be declared like any base type,
/// and the inferred types are written back under these names.
#[test]
fn iri_and_langstring_declare_like_any_base_type() {
    // Every inferred kind can be declared, and a fact
    // provably outside the declared kind is an error.
    let program = parse(
        "@declare said(who: iri, what: langstring) .
         said(alice, \"hi\"@en) .
         said(bob, 5) .",
    );
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("5 is not a langstring"),
    );
    assert_eq!(problem.code(), codes::FACT_OUTSIDE_DECLARATION);
    assert_eq!(problem.field("declared"), Some("langstring"));

    // The declared types are written back as declared, since the display and the
    // declaration use the same names.
    let (program, _) =
        Program::parse("@declare said(who: iri, what: langstring) . said(alice, \"hi\"@en) .");
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    let types = engine.argument_types("said").expect("registered");
    let rendered: Vec<String> = types
        .iter()
        .map(|datatype| TypeSyntax::of(datatype).to_string())
        .collect();
    assert_eq!(rendered, ["iri", "langstring"]);
}

/// A declared union accepts the values of each of its members, and no other value.
#[test]
fn a_union_admits_the_values_of_its_members() {
    // `null` names the nulls an existential rule invents, and `number`
    // every number.
    let mut engine = run("
        @declare manager(iri, iri | null) .
        @declare measure(number | string) .
        employee(alice) .
        manager(?e, !m) :- employee(?e) .
        measure(1) . measure(1.5) . measure(1.5E0) . measure(\"none\") .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    assert_eq!(count(&mut engine, "manager"), 1);

    // A value outside every member is an error, and the message writes
    // the union as declared.
    let problem = one_error(
        Engine::new()
            .set_program(parse("@declare measure(number | string) . measure(true) ."))
            .expect_err("a boolean is neither a number nor a string"),
    );
    assert_eq!(problem.code(), codes::FACT_OUTSIDE_DECLARATION);
    assert_eq!(problem.field("declared"), Some("string | number"));

    // Shapes of one arity under different labels stay apart, so a third
    // label is outside their union.
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare drawn(point(int, int) | size(int, int)) .
             drawn(point(1, 2)) . drawn(size(3, 4)) . drawn(other(5, 6)) .",
            ))
            .expect_err("`other` is neither a point nor a size"),
    );
    assert_eq!(problem.code(), codes::FACT_OUTSIDE_DECLARATION);
    assert_eq!(
        problem.field("declared"),
        Some("point(int, int) | size(int, int)")
    );
}

/// A rule's conditions narrow the types of the columns it writes,
/// and conditions that no value meets at once make the rule never fire.
#[test]
fn conditions_narrow_what_a_rule_writes() {
    let rendered = |engine: &Engine, predicate: &str| -> Vec<String> {
        engine
            .argument_types(predicate)
            .expect("registered")
            .iter()
            .map(|datatype| engine.type_text(datatype))
            .collect()
    };

    // A type test, a comparison, and a label each narrow the column they read.
    let engine = run("
        p(1) . p(\"x\") . p(point(1, 2)) . p(size(3, 4)) .
        integers(?x) :- p(?x), ISINTEGER(?x) .
        numbers(?x) :- p(?x), ?x > 0 .
        points(?x) :- p(?x), LABEL(?x) = point .
        others(?x) :- p(?x), NOT(ISINTEGER(?x)) .
    ");
    assert!(
        analysis_reports(&engine).is_empty(),
        "{:?}",
        engine.reports()
    );
    assert_eq!(rendered(&engine, "integers"), ["int"]);
    assert_eq!(rendered(&engine, "numbers"), ["int"]);
    assert_eq!(rendered(&engine, "points"), ["point(int, int)"]);
    assert_eq!(
        rendered(&engine, "others"),
        ["string | point(int, int) | size(int, int)"]
    );

    // Conditions that no value meets at once prove the rule dead.
    let engine = run("
        p(1) . p(\"x\") .
        q(?x) :- p(?x), ISINTEGER(?x), ISSTRING(?x) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert!(
        format!("{warning:?}").contains("no value of `?x` satisfies the rule's conditions"),
        "{warning:?}"
    );
}

/// A join of columns whose types share no value is reported as never firing,
/// and the rule still runs.
#[test]
fn a_disjoint_join_is_warned_and_still_runs() {
    let mut engine = run("
        word(\"a\") . value(1) .
        dead(?x) :- word(?x), value(?x) .
    ");
    assert_eq!(count(&mut engine, "dead"), 0);
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES);
    assert!(
        warning.labels()[0].message.contains("would have to be"),
        "{warning:?}"
    );
}

/// A condition that always fails to evaluate on its column's type is reported.
#[test]
fn a_condition_that_cannot_hold_is_warned() {
    let engine = run("
        word(\"a\") .
        big(?x) :- word(?x), ?x > 1 .
    ");
    let [warning] = analysis_reports(&engine)[..] else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(
        warning.labels()[0].message,
        "this condition is never true",
        "{warning:?}"
    );
}

/// The analysis reports nothing for a condition that some value of its column's type can
/// meet.
#[test]
fn the_analysis_stays_silent_where_a_value_could_fit() {
    // `?x` can be an integer, so nothing is provable,
    // and the analysis reports only what it proves.
    let engine = run("
        p(1) . p(\"a\") .
        q(?x) :- p(?x), ?x > 0 .
    ");
    assert!(
        analysis_reports(&engine).is_empty(),
        "{:?}",
        engine.reports()
    );
}

/// A fact with a value outside its declared type is an error.
#[test]
fn a_fact_violating_its_declaration_is_an_error() {
    let (program, _) = Program::parse("@declare p(int) . p(\"a\") .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the value is outside the declared type"),
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
}

/// A declared tuple type checks the elements of a fact's tuple.
#[test]
fn a_declared_shape_checks_fact_elements() {
    // The declaration reaches inside the tuple: a string where an
    // integer element is declared is an error.
    let (program, _) = Program::parse(
        "@declare city(location: (int, int), name: string) .\n\
         city((\"x\", 13), \"Dresden\") .",
    );
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the value is outside the declared type at depth"),
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
    assert_eq!(problem.field("declared"), Some("(int, int)"));
}

/// A pattern whose arity differs from the declared tuple type never matches,
/// and its rule is reported as never firing.
#[test]
fn a_pattern_against_a_declared_shape_proves_dead() {
    // The declared arity is two, so a three-element pattern can never match.
    let mut engine = run("
        @declare city(location: (int, int), name: string) .
        city((51, 13), \"Dresden\") .
        q(?a, ?b, ?c) :- city((?a, ?b, ?c), ?n) .
    ");
    assert_eq!(count(&mut engine, "q"), 0);
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
    assert_eq!(
        warning.labels()[0].message,
        "this pattern never matches a value of type (int, int)",
        "{warning:?}"
    );
}

/// Without a declaration, the arity of the facts' tuples alone proves that a pattern of
/// another arity never matches.
#[test]
fn a_pattern_against_the_facts_shape_proves_dead() {
    let engine = run("
        p((1, 2)) . p((3, 4)) .
        q(?x, ?y, ?z) :- p((?x, ?y, ?z)) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
}

/// A pattern with another label than the column's tuples never matches,
/// and its rule is reported as never firing.
#[test]
fn a_label_mismatch_proves_dead() {
    let engine = run("
        p(point(1, 2)) .
        q(?x, ?y) :- p(pixel(?x, ?y)) .
    ");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
}

/// An accessor passes the declared element type on to the condition that reads it.
#[test]
fn element_types_flow_through_accessors() {
    // A string function over an element that is provably an integer
    // can never evaluate.
    let engine = run("
        @declare city(location: (int, int), name: string) .
        city((51, 13), \"Dresden\") .
        dead(?c) :- city(?c, _), STRLEN(?c[0]) = 1 .
    ");
    let [warning] = analysis_reports(&engine)[..] else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
}

/// A column with tuples of two arities widens to the bare tuple type,
/// and a pattern of either arity is not reported.
#[test]
fn mixed_shapes_widen_and_stay_quiet() {
    // The analysis reports only what it proves.
    let mut engine = run("
        p((1, 2)) . p((1, 2, 3)) .
        q(?x, ?y, ?z) :- p((?x, ?y, ?z)) .
    ");
    assert_eq!(count(&mut engine, "q"), 1);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// An unlabeled tuple type does not accept a labeled tuple.
#[test]
fn an_unlabeled_tuple_type_is_exactly_unlabeled() {
    // `(int, int)` and `point(int, int)` are different values, so
    // they are different types.
    let (program, _) = Program::parse("@declare p((int, int)) . p(point(1, 2)) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the label's value is outside its declared type"),
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
}

/// The bare types `tuple` and `map` accept any value of their kind and no other.
#[test]
fn bare_structure_types_declare_the_kind() {
    let (program, _) = Program::parse("@declare p(tuple) . p({a: 1}) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a map is not a tuple"),
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );

    let mut engine = run("
        @declare q(map) .
        q({a: 1}) .
    ");
    assert_eq!(count(&mut engine, "q"), 1);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A fact is checked against a type name where its column is declared with it,
/// anywhere in a value.
/// A value in a column without a declaration is not checked, whatever its label.
#[test]
fn a_type_name_checks_the_facts_of_a_declared_column() {
    let angles = "
        @type angle = angle(decimal) .
        @declare a(angle) .
        @declare nested((angle, int)) .
    ";

    // `angle(decimal)` accepts decimals, and integers, which are decimals too.
    let mut engine = run(&format!(
        "{angles}
        a(angle(1.5)) . a(angle(2)) .
        nested((angle(0.5), 1)) ."
    ));
    assert_eq!(count(&mut engine, "a"), 2);
    for bad in [
        "a(angle(\"x\")) .",
        "a(angle(1.5, 2.5)) .",
        "a(1.5) .",
        "nested((angle(\"x\"), 1)) .",
    ] {
        let problem = one_error(
            Engine::new()
                .set_program(parse(&format!("{angles} {bad}")))
                .expect_err("the value is outside the declared type"),
        );
        assert_eq!(
            problem.code(),
            codes::FACT_OUTSIDE_DECLARATION,
            "{bad}: {problem:?}"
        );
    }

    let mut engine = run(&format!("{angles} free(angle(\"x\")) ."));
    assert_eq!(count(&mut engine, "free"), 1);
}

/// A rule's construction is checked against a type name where the head's column is declared
/// with it: values that cannot fit and values that are not shown to fit are errors,
/// and a condition establishes the type.
#[test]
fn a_construction_written_into_a_type_name_must_be_shown_to_fit() {
    let angles = "@type angle = angle(decimal) . @declare q(angle) .";

    let problem = one_error(
        Engine::new()
            .set_program(parse(&format!(
                "{angles} p(\"x\") . q(angle(?v)) :- p(?v) ."
            )))
            .expect_err("the column excludes the built value"),
    );
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");

    let problem = one_error(
        Engine::new()
            .set_program(parse(&format!(
                "{angles} p(1.5) . p(\"x\") . q(angle(?v)) :- p(?v) ."
            )))
            .expect_err("the built value is not shown to fit"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note
                == "`?v` is argument 1 of `p`, which has values of type string | decimal"),
        "{problem:?}"
    );
    assert!(
        problem
            .hints()
            .iter()
            .any(|hint| hint == "add a condition such as `ISDECIMAL(?v)`"),
        "{problem:?}"
    );

    let mut engine = run(&format!(
        "{angles} p(1.5) . p(\"x\") . q(angle(?v)) :- p(?v), ISDECIMAL(?v) ."
    ));
    assert_eq!(count(&mut engine, "q"), 1);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
}

/// A definition can use the type names of other definitions,
/// and a value is checked through them.
#[test]
fn a_definition_uses_other_type_names() {
    let roads = "
        @type point = point(int, int) .
        @type segment = segment(point, point) .
        @declare road(span: segment, name: string) .
    ";
    let mut engine = run(&format!(
        "{roads} road(segment(point(1, 2), point(3, 4)), \"a\") ."
    ));
    assert_eq!(count(&mut engine, "road"), 1);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    let problem = one_error(
        Engine::new()
            .set_program(parse(&format!(
                "{roads} road(segment(point(\"a\", 1), point(1, 2)), \"a\") ."
            )))
            .expect_err("the first point contains a string"),
    );
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
}

/// A rule that may write a value outside its head's declaration is an error,
/// with a note on where the value comes from and a hint at the condition that would fix it.
#[test]
fn a_write_not_shown_to_fit_is_an_error() {
    // One value of `p` fits and one does not, so the write is not shown to fit.
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare q(int) . p(1) . p(\"x\") . q(?x) :- p(?x) .",
            ))
            .expect_err("`p` may hold a string"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.field("written"), Some("string"));
    assert_eq!(problem.field("declared"), Some("int"));
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "`?x` is argument 1 of `p`, which has values of type string | int"),
        "{problem:?}"
    );
    assert!(
        problem.hints().iter().any(
            |hint| hint == "add a condition such as `ISINTEGER(?x)`, or convert with `INT(?x)`"
        ),
        "{problem:?}"
    );

    // The condition the hint names establishes the type.
    let mut engine = run("
        @declare q(int) .
        p(1) . p(\"x\") .
        q(?x) :- p(?x), ISINTEGER(?x) .
    ");
    assert_eq!(count(&mut engine, "q"), 1);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    // Of the pairs that `v` may hold, those of an integer and a string are in neither
    // declared type, and the error names only them.
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare q((int, int) | (string, string)) .
             v((1, 2)) . v((\"a\", \"b\")) . v((1, \"b\")) .
             q(?x) :- v(?x) .",
            ))
            .expect_err("`v` may hold a pair of an integer and a string"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert_eq!(problem.field("written"), Some("(int, string)"));
}

/// The error for a computed head value that may not fit its declaration notes where the
/// computation's inputs come from.
#[test]
fn a_computed_value_not_shown_to_fit_says_where_its_inputs_come_from() {
    // A string cannot reach the sum, whose evaluation drops its row,
    // so only the decimals make the sum not shown to be an integer.
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare q(int) . p(1) . p(1.5) . p(\"x\") . q(?x + 1) :- p(?x) .",
            ))
            .expect_err("the sum may be a decimal"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note
                == "`?x` is argument 1 of `p`, which has values of type string | decimal"),
        "{problem:?}"
    );
    assert!(
        problem.hints().iter().any(
            |hint| hint == "add a condition such as `ISINTEGER(?x)`, or convert with `INT(?x)`"
        ),
        "{problem:?}"
    );
}

/// For a declared union, the hint suggests the type tests of its members, combined.
#[test]
fn a_union_is_established_by_tests_combined() {
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare q(iri | null) .
             p(a) . p(1) . s(1) .
             p(!n) :- s(?y) .
             q(?x) :- p(?x) .",
            ))
            .expect_err("`p` may hold an integer"),
    );
    assert!(
        problem
            .hints()
            .iter()
            .any(|hint| hint == "add a condition such as `OR(ISIRI(?x), ISNULL(?x))`"),
        "{problem:?}"
    );
}

/// A pattern is matched against the definition of a type name, also where the type name is a
/// part of another definition: one that fits extracts the declared element types,
/// and one of another arity never matches.
#[test]
fn a_pattern_reads_the_definition_of_a_type_name() {
    let roads = "
        @type point = point(int, int) .
        @type segment = segment(point, point) .
        @declare road(segment) .
        road(segment(point(1, 2), point(3, 4))) .
    ";
    let engine = run(&format!(
        "{roads} q(?x) :- road(segment(point(?x, ?y), ?end)) ."
    ));
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    let types = engine.argument_types("q").expect("registered");
    assert_eq!(TypeSyntax::of(&types[0]).to_string(), "int");

    let engine = run(&format!(
        "{roads} q(?x) :- road(segment(point(?x, ?y, ?z), ?end)) ."
    ));
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(warning.code(), codes::NEVER_FIRES, "{warning:?}");
}

/// Arithmetic and aggregates give results of the types their inputs determine:
/// integers add and sum to integers, but a quotient of integers may be a decimal.
#[test]
fn arithmetic_and_aggregates_keep_their_types() {
    // Integers add to integers, and sum to one.
    let engine = run("
        @declare next(int) .
        @declare total(int) .
        @declare mean(decimal) .
        n(1) . n(2) .
        next(?x + 1) :- n(?x) .
        total(#sum(?x)) :- n(?x) .
        mean(#avg(?x)) :- n(?x) .
    ");
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    // A quotient of integers is exact, but not an integer.
    let problem = one_error(
        Engine::new()
            .set_program(parse("@declare half(int) . n(1) . half(?x / 2) :- n(?x) ."))
            .expect_err("a quotient may be a decimal"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
}

/// The columns of an `@input` are analyzed as holding any value that its declaration allows,
/// so a declaration over what the rules derive from it needs the input's column types,
/// and the rows added through [add_rows](Engine::add_rows) after a load are checked
/// against these.
#[test]
fn rows_added_after_a_load_keep_the_declarations() {
    let problem = one_error(
        Engine::new()
            .set_program(parse("@input p . @declare q(int) . q(?x) :- p(?x) ."))
            .expect_err("`p` may hold anything"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");

    let mut engine = run("@input p(x: int) . @declare q(int) . p(1) . q(?x) :- p(?x) .");
    engine
        .add_rows("p", [vec![DataValue::integer(2)]])
        .expect("an integer fits");
    let problem = engine
        .add_rows("p", [vec![DataValue::string("x")]])
        .expect_err("`p` holds integers");
    assert_eq!(
        problem.code(),
        codes::FACT_OUTSIDE_DECLARATION,
        "{problem:?}"
    );
    engine.reason().expect("reasoning continues");
    assert_eq!(count(&mut engine, "q"), 2);
}

/// An extension that would break a declaration is refused, and the loaded program is kept.
#[test]
fn an_extension_that_breaks_a_declaration_is_refused() {
    let mut engine = run("@declare q(int) . p(1) . q(?x) :- p(?x) .");
    let problem = one_error(
        extend(&mut engine, "r(\"x\") . p(?x) :- r(?x) .")
            .expect_err("the extension adds a string to `p`"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert!(
        problem.notes().iter().any(|note| note
            == "`?x` is argument 1 of `p`, which has values of type string | int, and had \
                values of type int before this change"),
        "{problem:?}"
    );

    // The loaded program is unchanged and runs on.
    engine.reason().expect("reasoning continues");
    assert_eq!(count(&mut engine, "q"), 1);
}

/// A name in a declaration that is neither a base type nor a type name is an error.
#[test]
fn an_unknown_type_in_a_declaration_is_an_error() {
    let problem = one_error(
        Engine::new()
            .set_program(parse("@declare p(location: whatever) ."))
            .expect_err("no `@type` defines `whatever`"),
    );
    assert_eq!(problem.code(), codes::UNKNOWN_TYPE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("whatever"));
}

/// A rule that writes a tuple of the wrong arity into a declared column is an error.
#[test]
fn a_rule_writing_a_wrong_shape_is_an_error() {
    // The head builds a three-element tuple into a column declared
    // as a pair, which the check at depth catches.
    let (program, _) = Program::parse(
        "@declare city(location: (int, int), name: string) .\n\
         src(1) .\n\
         city((?x, ?x, ?x), \"n\") :- src(?x) .",
    );
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the value is outside the declared type at depth"),
    );
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");
}

/// A rule that provably writes a value outside its head's declaration is an error.
#[test]
fn a_rule_writing_outside_a_declaration_is_an_error() {
    let (program, _) = Program::parse("@declare out(int) . src(\"a\") . out(?x) :- src(?x) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("the head provably writes a string"),
    );
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");
}

/// A fact with another number of columns than its predicate's declaration is an error.
#[test]
fn a_declaration_fixes_the_arity() {
    let (program, _) = Program::parse("@declare p(int, int) . p(1) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("one column is not two"),
    );
    assert_eq!(problem.code(), codes::DECLARED_ARITY, "{problem:?}");
}

/// The error for a declaration with fewer columns than an import names the import's columns,
/// also those that no rule reads.
#[test]
fn a_declared_arity_counts_the_columns_that_no_rule_reads() {
    let program = parse(
        "@declare p(int, int) .
@import p from csv { resource: \"p.csv\", format: (int, int, int) } .
q(?x, ?y) :- p(?x, ?y, _) .",
    );
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"1,2,3\n".to_vec())
        .expect("the engine has no program");
    let problem = one_error(
        engine
            .set_program(program)
            .expect_err("the declaration has two columns"),
    );
    assert_eq!(problem.code(), codes::DECLARED_ARITY, "{problem:?}");
    assert_eq!(problem.field("arity"), Some("3"), "{problem:?}");
}

/// A predicate used with two numbers of columns is an error at the second use.
#[test]
fn a_predicate_has_one_arity() {
    let program = parse("p(1) . p(1, 2) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("one predicate, two widths"),
    );
    assert_eq!(problem.code(), codes::ARITY_MISMATCH, "{problem:?}");
    assert_eq!(problem.field("arity"), Some("2"));
    assert_eq!(problem.field("registered"), Some("1"));
}

/// A predicate used with two numbers of arguments is an error,
/// also where the load leaves out a column that no rule reads,
/// and the error counts the arguments, not the stored columns.
#[test]
fn an_arity_mismatch_counts_the_arguments_of_a_pruned_predicate() {
    // The rule's atom has two arguments, of which the load stores one.
    for (formats, arity) in [("(int, int, int)", "3"), ("(int)", "1")] {
        let program = parse(&format!(
            "@import p from csv {{ resource: \"p.csv\", format: {formats} }} .
q(?x) :- p(?x, _) ."
        ));
        let mut engine = Engine::new();
        engine
            .register_resource("p.csv", b"1\n".to_vec())
            .expect("the engine has no program");
        let problem = one_error(
            engine
                .set_program(program)
                .expect_err("the import and the rule's atom have different arities"),
        );
        assert_eq!(problem.code(), codes::ARITY_MISMATCH, "{problem:?}");
        assert_eq!(problem.field("arity"), Some(arity), "{problem:?}");
        assert_eq!(problem.field("registered"), Some("2"), "{problem:?}");
    }
}

/// Named arguments fail the load where they cannot be resolved to columns:
/// without a declaration, for an unknown column, for a fact that leaves a column out,
/// and for a column given twice.
#[test]
fn named_arguments_are_errors_where_they_cannot_resolve() {
    for (source, gap) in [
        ("p(name: 1) .", "no declaration"),
        (
            "@declare p(name: string) . p(other: \"a\") .",
            "unknown column",
        ),
        (
            "@declare p(name: string, age: int) . p(name: \"a\") .",
            "a fact leaves no column out",
        ),
        (
            "@declare p(name: string, age: int) . q(?x) :- p(name: ?x, name: ?x) .",
            "a column given twice",
        ),
    ] {
        let program = parse(source);
        assert!(
            Engine::new().set_program(program).is_err(),
            "{gap} went unrefused"
        );
    }
}

/// The inferred column types of a predicate can be read after a load,
/// and a structured column's type is written with its shape.
#[test]
fn inferred_types_are_readable() {
    let engine = run("
        edge(1, 2) . name(\"a\") .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?y) :- edge(?x, ?z), reach(?z, ?y) .
        located(point(?x, ?y)) :- edge(?x, ?y) .
    ");
    let types = engine
        .argument_types("reach")
        .expect("the predicate is known");
    assert_eq!(
        types,
        [
            Type::of(ValueDomain::Integer),
            Type::of(ValueDomain::Integer)
        ]
    );

    // A structured column's type is written with its shape.
    let [located] = engine
        .argument_types("located")
        .expect("the predicate is known")
    else {
        panic!("one column");
    };

    assert_eq!(engine.type_text(located), "point(int, int)");
}

/// A typed parameter with a value outside its type is an error.
#[test]
fn a_typed_parameter_rejects_a_value_outside_its_type() {
    let (program, _) = Program::parse("@parameter $limit: int = \"ten\" .\np(1) .");
    let problem = one_error(
        Engine::new()
            .set_program(program)
            .expect_err("a string is not an int"),
    );
    assert_eq!(problem.code(), codes::PARAMETER_OUTSIDE_TYPE, "{problem:?}");
}

/// The note on where a write's values come from names the column as written,
/// even where the import leaves out columns before it.
#[test]
fn origin_notes_name_the_written_column_of_a_pruned_import() {
    let mut engine = Engine::new();
    engine
        .register_resource("c.csv", "a,1,b\n".as_bytes().to_vec())
        .expect("the engine has no program");
    let problem = one_error(
        engine
            .set_program(parse(
                "@declare q(v: int) .\n@import c from csv { resource: \"c.csv\" } .\n\
             q(?z) :- c(_, _, ?z) .",
            ))
            .expect_err("the third column may hold anything"),
    );
    assert_eq!(problem.code(), codes::RULE_MAY_WRITE_OUTSIDE, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "`?z` is argument 3 of `c`, which has values of type any"),
        "{problem:?}"
    );
}

/// The error for a rule that writes values that cannot fit a declaration notes where they
/// come from, and gives no hint, since no condition makes them fit.
#[test]
fn a_write_that_cannot_fit_names_its_origin_without_a_hint() {
    let problem = one_error(
        Engine::new()
            .set_program(parse(
                "@declare q(point(int, int)) .\np(\"a\") .\nq(point(?x, 1)) :- p(?x) .",
            ))
            .expect_err("a string never fits an int field"),
    );
    assert_eq!(problem.code(), codes::RULE_WRITES_OUTSIDE, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note == "`?x` is argument 1 of `p`, which has values of type string"),
        "{problem:?}"
    );
    assert!(problem.hints().is_empty(), "{problem:?}");
}

/// The label of a rule that never fires names what rules out every row,
/// at the part of the rule that causes it.
#[test]
fn never_firing_rules_are_labeled_at_their_cause() {
    // Rows dropped at run time are reported too, so the warning is looked up by its code.
    let label = |source: &str| -> String {
        let engine = run(source);
        let warning = engine
            .reports()
            .iter()
            .find(|report| report.code() == codes::NEVER_FIRES)
            .unwrap_or_else(|| panic!("no warning: {:?}", engine.reports()));
        warning.labels()[0].message.clone()
    };
    assert_eq!(
        label("p(1, 2) .\nr(?x) :- p(?x, \"a\") ."),
        "argument 2 of `p` has values of type int, never this constant"
    );
    assert_eq!(
        label("p(1, \"a\") .\nr(?x) :- p(?x, ?x) ."),
        "`?x` would have to be int and string at once"
    );
    assert_eq!(
        label("p(1) .\nr(?y) :- p(?x), ?y = STRLEN(?x) ."),
        "`?y` is always undefined"
    );
    assert_eq!(
        label("p(1) .\nr(?x + \"a\") :- p(?x) ."),
        "an expression in the head is always undefined"
    );
    assert_eq!(
        label("p(1) . q(\"b\") .\nr(?x) :- p(?x), q(STRLEN(?x)) ."),
        "this argument is always undefined"
    );
    assert_eq!(
        label("p(1) .\nr(?x) :- p(?x), q(_) ."),
        "`q` never has facts"
    );

    // The values a dead pattern would extract are not reported again.
    let engine = run("p(1) .\nr(?a) :- p((?a, _)) .");
    let [warning] = engine.reports() else {
        panic!("expected the one warning: {:?}", engine.reports());
    };

    assert_eq!(
        warning.labels()[0].message,
        "this pattern never matches a value of type int"
    );
    assert!(warning.notes().is_empty(), "{warning:?}");
}

/// A replacement that gives facts to a predicate that the engine's program left open,
/// an `@input` or an import that no run read, types the predicate by its facts.
#[test]
fn a_replaced_open_predicate_is_typed_by_its_facts() {
    for first in [
        "@input p . @output p .",
        "@import p from csv { resource: \"p.csv\" } . @output p .",
    ] {
        let mut engine = Engine::new();
        engine
            .set_program(parse(first))
            .expect("the program is set");
        engine
            .set_program(parse("p(1) . @output p ."))
            .expect("the replacement is set");
        let types: Vec<String> = engine
            .argument_types("p")
            .expect("the facts register `p`")
            .iter()
            .map(|datatype| TypeSyntax::of(datatype).to_string())
            .collect();
        assert_eq!(types, ["int"], "{first}");
    }
}
