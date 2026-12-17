//! Tests of the parser: the syntax it accepts, how operators bind,
//! how it recovers from errors, and what its diagnostics say.

use super::{
    cursor::{MAX_BLOCK_NESTING, MAX_NESTING},
    *,
};

use nemo_physical::value::{DataValue, Number, ValueDomain};

use crate::{
    codes,
    model::{Directive, Identifier, Literal, Operator, OptionValue, Statement, TermKind},
};

/// Statements written in their canonical form,
/// so that each one is displayed exactly as written after it is parsed.
const ROUND_TRIPS: &[&str] = &[
    "edge(1, 2) .",
    "reach(?x, ?y) :- edge(?x, ?y) .",
    "reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
    "adult(?p) :- person(?p, ?age), ~minor(?p), ?age >= 18 .",
    "big(?x) :- value(?x, ?v), ?v > 2 * ?y + 1 .",
    "p(?x) :- q(?x), CONTAINS(?x, \"a\") .",
    "q(strlen(?x), <STRLEN>(?x), sum(?x)) :- p(?x) .",
    "total(?g, #sum(?v per ?g)) :- data(?g, ?v) .",
    "share(?g, #sum(?v) / 100) :- data(?g, ?v) .",
    "kinds(#count(), #count(?v)) :- data(?g, ?v) .",
    "pairs(?g, #count(per ?x, ?y)) :- data(?g, ?x, ?y) .",
    "roster(?t, #tuple(?p)) :- member(?t, ?p) .",
    "config(?s, #map(?k: ?v)) :- setting(?s, ?k, ?v) .",
    "listing(?t, STRJOIN(#tuple(?p), \", \")) :- member(?t, ?p) .",
    "nothing(()) .",
    "labels(\"hallo\"@de, \"P1Y\"^^xsd:duration) .",
    "structured((1, 2), {a: 1}) .",
    "constants(alice, foaf:Person, <https://example.org/a>, geo::area) .",
    "numbers(5, -5, 1.5, -1.5, true) .",
    "exists(?x) :- q(?x, !v) .",
    "#[name(\"adults\")]\nadult(?p) :- person(?p) .",
    "@base <https://example.org/> .",
    "@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .",
    "@import edge from csv { resource: \"edge.csv\" } .",
    "@import q(?x, ?y) from sparql { endpoint: <https://e/sparql>, query: \"SELECT ?x ?y WHERE { ?x ?p ?y }\" } where b(?x), c(?y, 5) .",
    "@import q(?x) from sparql { endpoint: <https://e/sparql> }, ?g = 1 where b(?x, _) .",
    "@import age(?who, ?years) from csv { resource: \"a.csv\" } where isInteger(?years), ?years >= 0 .",
    "@import q(?x, ?y) from sparql { endpoint: <https://e/sparql> } where b(?x), ?y > 3 .",
    "@export reach to csv { resource: \"reach.csv\" } .",
    "@import age from csv { resource: \"a.csv\", format: (iri, int?, skip) } .",
    "casts(int, iri, <true>) .",
    "@export age to csv { resource: \"a.csv\", format: string? } .",
    "@import p from csv { resource: \"https://e/p.csv\", on_error: warn, http_headers: {\"Accept\": \"text/csv\"} } .",
    "@import p from csv { resource: \"p.csv\", format: (int, \"x\") } .",
    "@output reach .",
    "person(name: \"alice\", age: 34) .",
    "adult(?p) :- person(name: ?p, age: ?a), ?a >= 18 .",
    "in(wd:42, ex:, ex: * 2) .",
    "in(ex:v1.2, wd:4.2, _:b.1, :42, :a.b) .",
    "straße(café, ex:größe, _:ü, \"€\") .",
    "groß(?größe) :- maß(?größe, $höhe) .",
    "root(?x) :- p(?x), ?x = ex:, ex: != ?x + ex: .",
    "@declare city(name: string, location: point(double, double)) .",
    "@declare config(settings: { host: string, port: int }) .",
    "@parameter $threshold = 5 .",
    "@parameter $limit: int = 10 .",
    "@input edge .",
    "@input person(name: string, age: int) .",
    "@use tc { edge: link } as t .",
    "@use tc { ex:in: mine, $limit: 3 } as t .",
    "@use super::super::lib::tc { edge: link, $limit: 3 } as u .",
    "@use lib::tc { edge: link } .",
    "@use super::util::pairs .",
    "@module tc {}",
    "@module tc {
    @input edge .
    @output reach .
    reach(?x, ?y) :- edge(?x, ?y) .
}",
    "@module graph {
    @module tc {
        p(1) .
    }
    @use tc .
}",
    "@module named {
    #[name(\"copy\")]
    p(?x) :- q(?x) .
}",
    "@define is_adult(?p) = ?p >= 18 .",
    "@extern geodistance(any, any) -> double .",
    "q(?x) :- p(?t), ?x = ?t[1][0] .",
    "q(?x) :- p(?t), ?x = ?t[host], LENGTH(?t) = 2 .",
    "q(?x) :- p((1, ?x)) .",
    "q(?h) :- p({host: ?h}) .",
    "q(?x) :- p(?x, {(ex:): 1, (\"5\"^^meters): b, (?x + a): b, c: (?x < 2), d: -1}) .",
    "@declare p(_(int, int), kinds: tuple, opts: map) .",
    "@declare q(point{ x: int }, _{ y: int }) .",
    "@type point = point(double, double) .",
    "@type config = config{ host: string, port: int } .",
    "@declare city(location: point, name: string) .",
    "@declare owner(iri | null, number, int | (int, int) | point) .",
    "@type tree = leaf() | node(int, tree, tree) .",
    "m(config{port: 80}) .",
    "q(?v) :- p(config{port: ?v}) .",
];

/// Block comments are skipped, and blank nodes are terms that are displayed as written.
#[test]
fn block_comments_are_trivia_and_blank_nodes_are_terms() {
    let (program, diagnostics) =
        Program::parse("p(_:a, /* inline */ 1) . /* between\nstatements */ q(?x) :- p(_:a, ?x) .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(program.statements.len(), 2);
    let rendered = program.statements[0].to_string();
    assert_eq!(rendered, "p(_:a, 1) .");
    let (again, diagnostics) = Program::parse(&rendered);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(again.statements[0], program.statements[0]);

    // A lone `_` is an anonymous variable, and `_x` is a name.
    let (program, diagnostics) = Program::parse("r(?y) :- s(_, ?y, _x) .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert!(program.statements[0].to_string().contains("s(_, ?y, _x)"));
}

/// A block comment that is not closed is reported at its `/*`,
/// and the statements before it are kept.
#[test]
fn an_unterminated_block_comment_is_reported_where_it_begins() {
    let source = "p(1) .\n/* a note\nq(2) .\nr(?x) :- p(?x) .\n";
    let (program, diagnostics) = Program::parse(source);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::UNTERMINATED_COMMENT);
    let span = diagnostics[0].labels()[0].span;
    assert_eq!(&source[span.start as usize..span.end as usize], "/*");
    assert_eq!(program.to_string(), "p(1) .");
}

/// Every IRI written in term syntax is parsed back as the same IRI.
#[test]
fn iris_in_term_syntax_read_back_as_themselves() {
    // Term syntax writes an IRI that is a bare name without brackets.
    for iri in [
        "alice",
        "Q42",
        "_x",
        "item-1",
        "a%20b",
        "_",
        "true",
        "false",
        "1a",
        "a-",
        "urn:a",
        "http://e.org/a#b",
        "café",
        "straße-1",
        "a b",
        "x>y",
        r"C:\data\u1",
        "tab	here",
    ] {
        let source = format!("p({}) .", DataValue::iri(iri));
        let (program, diagnostics) = Program::parse(&source);
        assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
        let Statement::Fact(fact) = &program.statements[0] else {
            panic!("{source} is a fact");
        };

        let read = match &fact.terms[0].kind {
            TermKind::Constant(Identifier::Bare(name) | Identifier::Iri(name)) => name.as_str(),
            other => panic!("{source} reads as {other:?}"),
        };
        assert_eq!(read, iri, "{source}");
    }
}

/// Each statement of [ROUND_TRIPS] parses without diagnostics
/// and is displayed exactly as written.
#[test]
fn statements_round_trip_through_display() {
    for source in ROUND_TRIPS {
        let (program, diagnostics) = Program::parse(source);
        assert!(
            diagnostics.is_empty(),
            "{source:?}: {:?}",
            diagnostics.first().map(|d| d.message().to_owned())
        );
        assert_eq!(program.statements.len(), 1, "{source:?}");
        assert_eq!(program.to_string(), *source);
    }
}

/// A string in triple quotes, such as a SPARQL query, keeps its inner quotes and line breaks,
/// and may be empty.
#[test]
fn triple_quoted_strings_span_lines() {
    // `\r\n` is read as `\n`.
    let term = Term::parse("\"\"\"SELECT ?s\r\nWHERE { \"x\" }\"\"\"").expect("parses");
    assert_eq!(
        term.kind,
        TermKind::String(String::from("SELECT ?s\nWHERE { \"x\" }"))
    );
    let empty = Term::parse("\"\"\"\"\"\"").expect("parses");
    assert_eq!(empty.kind, TermKind::String(String::new()));
}

/// A line break in a literal between three quotes is `\n` in its text,
/// whatever line endings the file uses.
#[test]
fn line_breaks_in_literals_normalize_in_every_form() {
    let term = Term::parse("\"\"\"a\r\nb\"\"\"").expect("parses");
    assert_eq!(term.kind, TermKind::String(String::from("a\nb")));

    let term = Term::parse("f\"\"\"a\r\nb\"\"\"").expect("parses");
    let TermKind::Operation(concat) = term.kind else {
        panic!("a format string is a concatenation");
    };
    assert_eq!(
        concat.arguments[0].kind,
        TermKind::String(String::from("a\nb"))
    );
}

/// An import requires `from` and an export requires `to` before the format.
#[test]
fn imports_and_exports_take_only_their_own_connective() {
    // The rule arrow connects neither direction.
    for (source, connective) in [
        ("@import edge :- csv { resource: \"e.csv\" } .", "from"),
        ("@export reach :- csv { resource: \"r.csv\" } .", "to"),
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert!(program.statements.is_empty(), "{source:?}");
        assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
        assert_eq!(
            diagnostics[0].code(),
            codes::EXPECTED,
            "{:?}",
            diagnostics[0]
        );
        assert_eq!(
            diagnostics[0].field("expected"),
            Some(format!("`{connective}` before the format").as_str())
        );
        assert_eq!(diagnostics[0].field("found"), Some("`:-`"));
        assert!(
            diagnostics[0].hints()[0].starts_with(&format!("write `{connective}` instead of `:-`")),
            "{:?}",
            diagnostics[0]
        );
    }

    // An import with `to` is an error too.
    let (_, diagnostics) = Program::parse("@import edge to csv { resource: \"e.csv\" } .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].code(),
        codes::EXPECTED_CONNECTIVE,
        "{:?}",
        diagnostics[0]
    );
    assert_eq!(diagnostics[0].field("connective"), Some("from"));
}

/// A hyphen inside a bare, prefixed or qualified name is part of the name.
#[test]
fn a_hyphen_joins_the_parts_of_a_name_without_a_marker() {
    let name = |source: &str| match Term::parse(source).expect(source).kind {
        TermKind::Constant(identifier) => Some(identifier),
        _ => None,
    };
    assert_eq!(name("my-lib"), Some(Identifier::bare("my-lib")));
    assert_eq!(name("item-1"), Some(Identifier::bare("item-1")));
    assert_eq!(
        name("ex:spare-part"),
        Some(Identifier::Prefixed {
            prefix: String::from("ex"),
            name: String::from("spare-part"),
        })
    );
    assert_eq!(
        name("my-lib::reach"),
        Some(Identifier::Qualified {
            module: String::from("my-lib"),
            name: String::from("reach"),
        })
    );

    // A `-` is a minus after a variable or a number, next to a space,
    // or before a character that cannot continue a name.
    for source in ["?x-1", "?x-y", "$limit-1", "a - b", "a-?x", "a -b", "3-a"] {
        assert_eq!(name(source), None, "{source:?}");
    }

    let fact = Fact::parse("stock-item(_:b-1, a-1) .").expect("parses");
    assert_eq!(fact.predicate, Identifier::bare("stock-item"));
    assert_eq!(fact.to_string(), "stock-item(_:b-1, a-1) .");
}

/// A module name is any number of `super`, followed by one or more names.
#[test]
fn a_module_name_is_super_steps_then_names() {
    let name = ModuleName::parse("super::super::util::pairs").expect("it is a module name");
    assert_eq!(name.parents, 2);
    assert_eq!(name.segments, ["util", "pairs"]);
    assert_eq!(name.to_string(), "super::super::util::pairs");

    // `super` cannot follow a name, since it would leave a directory that the name entered.
    let problem = ModuleName::parse("util::super::pairs").expect_err("`super` follows a name");
    assert_eq!(
        problem.code(),
        codes::SUPER_INSIDE_MODULE_NAME,
        "{problem:?}"
    );

    // Only `super`, a trailing `::` or nothing at all is not a module name.
    for source in ["super", "super::", "lib::", ""] {
        let problem = ModuleName::parse(source).expect_err(source);
        assert_eq!(problem.code(), codes::EXPECTED, "{source:?}: {problem:?}");
    }
}

/// A `@use` with a path in place of a module name is an error
/// that shows how to write the module name.
#[test]
fn a_use_names_its_module_rather_than_a_path() {
    let (_, diagnostics) = Program::parse("@use \"lib/tc.rls\" as t .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::EXPECTED);
    assert_eq!(
        diagnostics[0].field("expected"),
        Some("the module's name, as `lib::tc` for `lib/tc.rls`")
    );
}

/// A `@type` gives a name to a type expression, and a type expression alone is an error.
#[test]
fn a_type_directive_names_its_type() {
    let (_, diagnostics) = Program::parse("@type point(int, int) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::EXPECTED);
    assert_eq!(
        diagnostics[0].field("expected"),
        Some("`=` after the type name")
    );

    let (_, diagnostics) = Program::parse("@type (int, int) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].field("expected"), Some("a type name"));
}

/// A byte order mark at the start of a source text is skipped.
#[test]
fn a_leading_byte_order_mark_is_not_content() {
    let (program, diagnostics) = Program::parse("\u{feff}p(1) .\n");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(program.statements.len(), 1);

    // Anywhere else, the mark is a zero-width character, which is reported.
    let (_, diagnostics) = Program::parse("p(1\u{feff}) .\n");
    assert!(!diagnostics.is_empty(), "a stray mark is still reported");
}

/// Multiplication binds more tightly than addition, and addition more than a comparison.
#[test]
fn precedence_binds_arithmetic_over_comparisons() {
    let term = Term::parse("?x + 2 * ?y = ?z").expect("the term parses");
    let TermKind::Operation(equality) = &term.kind else {
        panic!("expected an operation");
    };

    assert_eq!(equality.operator, Operator::Equal);
    let TermKind::Operation(sum) = &equality.arguments[0].kind else {
        panic!("expected the sum on the left");
    };

    assert_eq!(sum.operator, Operator::Add);
    let TermKind::Operation(product) = &sum.arguments[1].kind else {
        panic!("expected the product to bind tighter");
    };

    assert_eq!(product.operator, Operator::Multiply);

    // Parentheses group terms, and the display writes the parentheses that grouping needs.
    let grouped = Term::parse("(?x + 1) * ?y").expect("the term parses");
    assert_eq!(grouped.to_string(), "(?x + 1) * ?y");
}

/// Component access binds more tightly than every infix operator,
/// and `GET(?t, 0)` is displayed as `?t[0]`.
#[test]
fn component_access_binds_tightest_and_writes_the_sugar() {
    // `?t[0] + 1` indexes before it adds.
    let term = Term::parse("?t[0] + 1").expect("the term parses");
    let TermKind::Operation(sum) = &term.kind else {
        panic!("expected the sum on top");
    };

    assert_eq!(sum.operator, Operator::Add);
    let TermKind::Operation(access) = &sum.arguments[0].kind else {
        panic!("expected the access below");
    };

    assert_eq!(access.operator, Operator::Get);

    // `GET` is the same operation, and is displayed in the short form.
    // An operation with an infix operator before the brackets is put in parentheses.
    let named = Term::parse("GET(?t, 0)").expect("the term parses");
    assert_eq!(named.to_string(), "?t[0]");
    let based = Term::parse("(?x + ?y)[0]").expect("the term parses");
    assert_eq!(based.to_string(), "(?x + ?y)[0]");
}

/// The form of a number literal decides its domain.
#[test]
fn numbers_classify_by_form() {
    /// Returns the domain of the number a source parses to.
    fn domain(source: &str) -> ValueDomain {
        match Term::parse(source).expect("parses").kind {
            TermKind::Number(number) => number.domain(),
            kind => panic!("`{source}` parses to {kind:?}, not a number"),
        }
    }

    assert_eq!(Term::parse("5").expect("parses"), Term::integer(5));

    // A decimal with an integral value is the same term as the integer,
    // as it is in the value layer.
    assert_eq!(Term::parse("2500.0").expect("parses"), Term::integer(2500));
    assert_eq!(domain("1.5"), ValueDomain::Decimal);
    assert_eq!(domain("2.5e3"), ValueDomain::Double);
    assert_eq!(domain("99999999999999999999"), ValueDomain::Integer);
    assert_eq!(domain("-99999999999999999999.5"), ValueDomain::Decimal);

    // A suffix makes the number a float or a double, with or without an exponent,
    // and the display of a float is parsed back as the same term.
    for (source, double) in [
        ("2.5d", 2.5),
        ("9D", 9.0),
        ("1e3d", 1000.0),
        ("-4.25d", -4.25),
    ] {
        let term = Term::parse(source).expect("parses");
        let TermKind::Number(Number::Double(value)) = term.kind else {
            panic!("`{source}` must be a double");
        };

        assert_eq!(value.get(), double);
    }

    for (source, float) in [("2.5f", 2.5f32), ("9F", 9.0), ("1e3f", 1000.0)] {
        let term = Term::parse(source).expect("parses");
        let TermKind::Number(Number::Float(value)) = term.kind else {
            panic!("`{source}` must be a float");
        };

        assert_eq!(value.get(), float);
        assert_eq!(Term::parse(&term.to_string()).expect("re-parses"), term);
    }
}

/// A prefix `+` is allowed only before a number literal.
#[test]
fn a_plus_signs_only_numbers() {
    assert_eq!(Term::parse("+7").expect("parses"), Term::integer(7));
    assert_eq!(Term::parse("+ 0x1F").expect("parses"), Term::integer(31));
    assert!(matches!(
        Term::parse("+2.5f").expect("parses").kind,
        TermKind::Number(Number::Float(_))
    ));

    // The sign binds to the literal, before any infix operator.
    let Term {
        kind: TermKind::Operation(sum),
        ..
    } = Term::parse("+1 + 2").expect("parses")
    else {
        panic!("expected the sum");
    };

    assert_eq!(sum.operator, Operator::Add);
    assert_eq!(sum.arguments[0], Term::integer(1));

    assert!(Term::parse("+?x").is_err());
    assert!(Term::parse("+(1)").is_err());
}

/// Terms nested more deeply than [MAX_NESTING] are an error.
#[test]
fn nesting_deeper_than_the_limit_returns_an_error() {
    // Deep enough nesting would overflow the stack of the recursive descent,
    // so it is reported as an error.
    let deep = format!(
        "p({}1{}) .",
        "(".repeat(MAX_NESTING + 8),
        ")".repeat(MAX_NESTING + 8)
    );
    let (_, diagnostics) = Program::parse(&deep);
    let problem = diagnostics.first().expect("parsing returns an error");
    assert_eq!(problem.code(), codes::TOO_DEEP, "{problem:?}");
}

/// Format strings nested in format strings count toward the nesting limit.
#[test]
fn nesting_through_format_strings_counts_too() {
    // An embedded expression is parsed as a term one level deeper,
    // so nested format strings meet the same limit.
    let deep = format!(
        "p({}1{}) .",
        "f\"{".repeat(MAX_NESTING + 8),
        "}\"".repeat(MAX_NESTING + 8)
    );
    let (_, diagnostics) = Program::parse(&deep);
    let problem = diagnostics.first().expect("parsing returns an error");
    assert_eq!(problem.code(), codes::TOO_DEEP, "{problem:?}");
}

/// Tuple types nested deeper than [MAX_NESTING] are an error, as nested terms are.
#[test]
fn types_nested_deeper_than_the_limit_return_an_error() {
    let deep = format!(
        "@declare p({}int{}) .",
        "(".repeat(MAX_NESTING + 8),
        ")".repeat(MAX_NESTING + 8)
    );
    let (_, diagnostics) = Program::parse(&deep);
    let problem = diagnostics.first().expect("parsing returns an error");
    assert_eq!(problem.code(), codes::TOO_DEEP, "{problem:?}");
}

/// Format strings nested far deeper than [MAX_NESTING] are an error of the lexer,
/// which finds their embedded expressions before any term is parsed.
#[test]
fn format_strings_nested_far_deeper_than_the_limit_return_an_error() {
    let deep = format!("p({}1{}) .", "f\"{".repeat(100_000), "}\"".repeat(100_000));
    let (_, diagnostics) = Program::parse(&deep);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::TOO_DEEP, "{diagnostics:?}");
}

/// Terms nested less deeply than [MAX_NESTING] parse.
#[test]
fn nesting_within_the_limit_is_accepted() {
    let deep = format!(
        "p({}1{}) .",
        "(".repeat(MAX_NESTING - 8),
        ")".repeat(MAX_NESTING - 8)
    );
    let (_, diagnostics) = Program::parse(&deep);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

/// `<` directly after a term compares it, even when a `>` follows before any whitespace,
/// while `<…>` where a term starts is an IRI.
#[test]
fn unspaced_less_than_is_not_an_iri() {
    for source in [
        "p(?x) :- q(?x, ?y), ?x<?y .",
        "p(?x) :- q(?x,?y),?x<?y,?y>0 .",
        "p(?x) :- q(?x,?y),2<?y,?y>0 .",
        "p(?x) :- q(?x,?y),(?x)<?y,?y>0 .",
    ] {
        let rule = Rule::parse(source).unwrap_or_else(|problem| panic!("{source}: {problem:?}"));
        let Literal::Operation(operation) = &rule.body[1] else {
            panic!("{source}: expected the comparison literal");
        };

        assert_eq!(operation.operator, Operator::Less, "{source}");
    }

    let iri = Term::parse("<https://example.org/a>").expect("the IRI parses");
    assert!(matches!(iri.kind, TermKind::Constant(_)));
}

/// A list of terms is written as the arguments of an atom, without labels,
/// and an empty text has no terms.
#[test]
fn term_lists_are_written_as_arguments_without_labels() {
    let terms = Term::parse_list("a, \"b\", (1, 2)").expect("the list parses");
    let written: Vec<String> = terms.iter().map(ToString::to_string).collect();
    assert_eq!(written, ["a", "\"b\"", "(1, 2)"]);
    assert!(Term::parse_list("  ").expect("no terms").is_empty());
    assert!(Term::parse_list("name: a").is_err());
    assert!(Term::parse_list("a,").is_err());
}

/// The literals of a body are atoms, negated atoms or operations.
#[test]
fn body_literals_classify_without_reparsing() {
    let rule =
        Rule::parse("p(?x) :- q(?x), ~r(?x), STRLEN(?s) > 2, s(?s) .").expect("the rule parses");
    assert!(matches!(rule.body[0], Literal::Positive(_)));
    assert!(matches!(rule.body[1], Literal::Negative(_)));
    assert!(matches!(rule.body[2], Literal::Operation(_)));
    assert!(matches!(rule.body[3], Literal::Positive(_)));
}

/// `not` and `NOT` negate the atom after them, as `~` does, where a term follows the word.
/// Before a `(` or a `:` that touches it, or before an operator, the word keeps its other
/// meanings.
#[test]
fn not_negates_where_a_term_follows_it() {
    let literal = |source: &str| {
        let rule = Rule::parse(&format!("h(?x) :- q(?x), {source} .")).expect(source);
        rule.body[1].clone()
    };

    for (source, negated) in [
        ("not p(?x)", "~p(?x)"),
        ("NOT p(?x)", "~p(?x)"),
        ("not ex:p(?x)", "~ex:p(?x)"),
        ("not :p(?x)", "~:p(?x)"),
        ("not <http://e.org/p>(?x)", "~<http://e.org/p>(?x)"),
        ("not m::p(?x)", "~m::p(?x)"),
    ] {
        let literal = literal(source);
        assert!(matches!(literal, Literal::Negative(_)), "{source}");
        assert_eq!(literal.to_string(), negated, "{source}");
    }

    for (source, written) in [
        ("not(?x)", "not(?x)"),
        ("NOT(?x)", "NOT(?x)"),
        ("not = ?x", "not = ?x"),
        ("not:p(?x)", "not:p(?x)"),
    ] {
        let literal = literal(source);
        assert!(!matches!(literal, Literal::Negative(_)), "{source}");
        assert_eq!(literal.to_string(), written, "{source}");
    }
}

/// `~`, `not` and `NOT` before a term that is not an atom negate it with the builtin `NOT`.
#[test]
fn a_negated_condition_is_a_call_of_not() {
    for (source, negated) in [
        ("not ?x > 3", "NOT(?x > 3)"),
        ("NOT ?x = ?y", "NOT(?x = ?y)"),
        ("not (?x = ?y)", "NOT(?x = ?y)"),
        ("not (?x)", "NOT(?x)"),
        ("~(?x = ?y)", "NOT(?x = ?y)"),
        ("~isInteger(?x)", "NOT(isInteger(?x))"),
    ] {
        let rule = Rule::parse(&format!("h(?x) :- q(?x), {source} .")).expect(source);
        let Literal::Operation(operation) = &rule.body[1] else {
            panic!("`{source}` is not an operation: {:?}", rule.body[1]);
        };
        assert_eq!(operation.operator, Operator::Not, "{source}");
        assert_eq!(rule.body[1].to_string(), negated, "{source}");
    }

    let rule = Rule::parse("h(?x) :- q(?x), not (p(?x)) .").expect("the rule parses");
    assert_eq!(rule.body[1].to_string(), "~p(?x)");
}

/// A negated head, a negated bare name, and `not` in another case are refused with hints.
#[test]
fn a_misplaced_negation_is_refused_with_a_hint() {
    for (source, hint) in [
        (
            "h(?x) :- q(?x), Not p(?x) .",
            "write `not` or `NOT` to negate",
        ),
        (
            "h(?x) :- q(?x), not p .",
            "write `p()` for an atom without terms",
        ),
        (
            "not h(?x) :- q(?x) .",
            "only a rule's body can negate an atom",
        ),
        ("~h(?x) :- q(?x) .", "only a rule's body can negate an atom"),
    ] {
        let (_, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(diagnostics[0].hints(), [hint], "{source}");
    }
}

/// A statement that does not parse becomes one diagnostic,
/// and the statements around it still parse.
#[test]
fn recovery_keeps_the_healthy_statements() {
    let source = "good(1) .\nbroken( .\ngood(2) .";
    let (program, diagnostics) = Program::parse(source);
    assert_eq!(program.statements.len(), 2);
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(program.to_string(), "good(1) .\ngood(2) .");
}

/// A statement without its ` .` ends before the next directive, attribute or line that
/// begins a statement, so the statements after it still parse.
#[test]
fn a_statement_without_its_dot_ends_where_the_next_one_begins() {
    for (source, kept) in [
        // The broken statement fails at the first token of the next one.
        ("p(?x\nq(1) .\nr(2) .", "q(1) .\nr(2) ."),
        // It fails after it has read the start of the next statement as its own.
        ("p(?x,\nq(1) .\nr(2) .", "q(1) .\nr(2) ."),
        (
            "p(?x) :- q(?x),\nr(?y) :- s(?y) .\nt(1) .",
            "r(?y) :- s(?y) .\nt(1) .",
        ),
        // A directive and an attribute begin a statement in the middle of a line too.
        ("p(?x :- q(?x) @output p .", "@output p ."),
        (
            "p(1 #[name(\"r\")] q(?x) :- p(?x) .",
            "#[name(\"r\")] q(?x) :- p(?x) .",
        ),
        // The statements of a block are indented as the broken one is.
        (
            "@module m {\n    p(?x) :- q(?x\n    r(1) .\n}",
            "@module m {\n    r(1) .\n}",
        ),
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(
            program.to_string(),
            Program::parse(kept).0.to_string(),
            "{source}"
        );
    }
}

/// A line that is indented deeper than the broken statement continues it:
/// `r(?y) .` is not a fact.
#[test]
fn the_lines_of_a_broken_statement_are_not_statements() {
    let source = "p(?x) :-\n    q(?x ?y),\n    r(?y) .\ns(1) .";
    let (program, diagnostics) = Program::parse(source);
    assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
    assert_eq!(program.to_string(), "s(1) .", "{source}");
}

/// Returns the one problem of parsing a text, with what it expected, what it found,
/// and the text that its label covers together with the offset of the label.
fn one_problem(source: &str) -> (String, String, &str, usize) {
    let (_, diagnostics) = Program::parse(source);
    let [problem] = diagnostics.as_slice() else {
        panic!("{source}: {diagnostics:?}");
    };
    let span = problem.labels()[0].span;
    (
        problem.field("expected").unwrap_or_default().to_owned(),
        problem.field("found").unwrap_or_default().to_owned(),
        &source[span.start as usize..span.end as usize],
        span.start as usize,
    )
}

/// The problem of a statement that ends where the next one begins lies at the end of the
/// statement, and says what the statement lacks there.
#[test]
fn the_problem_of_a_statement_without_its_end_lies_at_its_end() {
    for (source, last, expected) in [
        // The statement fails at the first token of the next one.
        (
            "p(?x) :- q(?x)\nr(1) .",
            "q(?x)",
            "`.` at the end of the rule",
        ),
        // It fails after it has read the start of the next statement as its own,
        // where it expected the `.` of the rule too.
        ("p(?x) :- q(?x),\nr(?y) :- s(?y) .", "q(?x),", "a term"),
        ("p(?x,\nq(1) .\nr(2) .", "p(?x,", "a term"),
        // A directive begins a statement in the middle of a line.
        ("p(1) @output p .", "p(1)", "`.` at the end of the fact"),
    ] {
        let (was_expected, found, covered, offset) = one_problem(source);
        assert_eq!(was_expected, expected, "{source}");
        assert_eq!(found, "the next statement", "{source}");
        assert_eq!(covered, "", "{source}");
        let end = source.find(last).expect("the text is in the source") + last.len();
        assert_eq!(offset, end, "{source}");
    }

    // A statement that fails before the next one begins has its problem where it failed.
    let (_, found, covered, _) = one_problem("p(?x :- q(?x) @output p .");
    assert_eq!((found.as_str(), covered), ("`:-`", ":-"));

    // A token that the lexer rejected has the lexer's problem alone.
    let (_, diagnostics) = Program::parse("p(?x, ?) @output p .");
    let reported: Vec<_> = diagnostics.iter().map(Diagnostic::code).collect();
    assert_eq!(reported, [codes::MARKER_WITHOUT_NAME]);
}

/// Each of two statements that do not parse has its problem,
/// also if the first one fails at the token at which the second one fails.
#[test]
fn a_statement_after_a_broken_one_has_its_own_problem() {
    let source = "p(?x) :- q(?x),\nr(?x) s(?x) .\ns(1) .";
    let (program, diagnostics) = Program::parse(source);
    let found: Vec<_> = diagnostics
        .iter()
        .map(|problem| problem.field("found"))
        .collect();
    assert_eq!(
        found,
        [Some("the next statement"), Some("`s`")],
        "{diagnostics:?}"
    );
    assert_eq!(program.to_string(), "s(1) .");
}

/// A `@module` that does not parse is one problem and takes its block along,
/// so that the statements of the block are not read as those of the file around it.
#[test]
fn a_module_that_does_not_parse_takes_its_block_along() {
    for source in [
        "@module {\n    @output p .\n    p(1) .\n}\nq(2) .",
        "@module super {\n    p(1) .\n}\nq(2) .",
        "@module m n {\n    p(1) .\n}\nq(2) .",
        // The braces of a map and of a block inside the block are not those of the block.
        "@module {\n    p({a: 1}) .\n    @module n { p(1) . }\n}\nq(2) .",
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(program.to_string(), "q(2) .", "{source}");
    }

    // The block of a `@module` inside a block ends inside that block.
    let source = "@module outer {\n    @module {\n        p(1) .\n    }\n    q(2) .\n}";
    let (program, diagnostics) = Program::parse(source);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        program.to_string(),
        Program::parse("@module outer {\n    q(2) .\n}")
            .0
            .to_string()
    );

    // A `{` on a later line is not that of the `@module`.
    let (program, diagnostics) = Program::parse("@module m\nq({a: 1}) .\nr(2) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(program.to_string(), "q({a: 1}) .\nr(2) .");

    // A block without its `}` extends to the end of the input, as that of a `@module`
    // that parses does.
    let (program, diagnostics) = Program::parse("@module {\n    p(1) .\nq(2) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert!(program.statements.is_empty(), "{:?}", program.statements);
}

/// A `@module` block ends at its `}` without a `.`, and the statements after it still parse.
#[test]
fn a_module_block_holds_statements_and_ends_at_its_brace() {
    let source = "@module tc {
    reach(?x, ?y) :- edge(?x, ?y) .
}
p(1) .";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let [Statement::Module(block), Statement::Fact(_)] = program.statements.as_slice() else {
        panic!("{:?}", program.statements);
    };
    assert_eq!(block.name, "tc");
    assert_eq!(block.statements.len(), 1);
    let span = block.span.expect("parsed blocks have spans");
    assert!(source[span.start as usize..span.end as usize].ends_with('}'));
}

/// A `.` after a block's `}` is an error with a hint, and the block and what follows still
/// parse.
#[test]
fn a_dot_after_a_module_block_is_an_error() {
    let (program, diagnostics) = Program::parse(
        "@module m { p(1) . } .
q(2) .",
    );
    assert_eq!(program.statements.len(), 2, "{:?}", program.statements);
    let [problem] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}");
    };
    assert_eq!(problem.code(), codes::DOT_AFTER_BLOCK, "{problem:?}");
    assert_eq!(problem.hints(), ["remove the `.`"]);
}

/// A statement that does not parse inside a block is skipped up to its `.`,
/// or up to the `}` that closes the block, and the block's other statements still parse,
/// even when the broken statement leaves braces of its own open.
#[test]
fn recovery_inside_a_block_keeps_the_block() {
    for (source, inner) in [
        (
            "@module m {
    good(1) .
    broken( .
    good(2) .
}
after(1) .",
            2,
        ),
        (
            "@module m {
    good(1) .
    good(2) 
}
after(1) .",
            1,
        ),
        (
            "@module m {
    @import p from csv { resource: \"p.csv\" broken } .
    good(1) .
}
after(1) .",
            1,
        ),
        (
            "@module m {
    @import p from csv { resource: \"p.csv\" broken }
}
after(1) .",
            0,
        ),
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        let [Statement::Module(block), Statement::Fact(_)] = program.statements.as_slice() else {
            panic!("{source}: {:?}", program.statements);
        };
        assert_eq!(block.statements.len(), inner, "{source}");
    }
}

/// A block without its `}` is an error that points to where the block begins.
#[test]
fn a_module_block_without_its_brace_is_an_error() {
    let (program, diagnostics) = Program::parse(
        "p(0) .
@module m {
    p(1) .",
    );
    assert_eq!(program.statements.len(), 2, "{:?}", program.statements);
    let [problem] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}");
    };
    assert_eq!(problem.code(), codes::EXPECTED, "{problem:?}");
    assert!(
        problem
            .labels()
            .iter()
            .any(|label| label.message == "the module begins here"),
        "{problem:?}"
    );
}

/// Blocks nested more deeply than [MAX_BLOCK_NESTING] are an error.
#[test]
fn blocks_nested_deeper_than_the_limit_are_an_error() {
    let nested = |depth: usize| format!("{}{}", "@module m {".repeat(depth), "}".repeat(depth));
    let (_, diagnostics) = Program::parse(&nested(MAX_BLOCK_NESTING));
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let (_, diagnostics) = Program::parse(&nested(MAX_BLOCK_NESTING + 1));
    let [problem] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}");
    };
    assert_eq!(problem.code(), codes::BLOCKS_TOO_DEEP, "{problem:?}");

    // The block that is nested too deeply is left out with its statements.
    let filled = nested(MAX_BLOCK_NESTING + 1).replace("{}", "{ p(1) . }");
    let (_, diagnostics) = Program::parse(&filled);
    let [problem] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}");
    };
    assert_eq!(problem.code(), codes::BLOCKS_TOO_DEEP, "{problem:?}");
}

/// A string with line breaks inside a block reads back as itself:
/// the block indents its statements, but not the lines of a string.
#[test]
fn a_block_keeps_the_line_breaks_of_its_strings() {
    let source = "@module m {
    q(\"\"\"SELECT ?s
WHERE { ?s ?p ?o }\"\"\") .
}";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let (again, diagnostics) = Program::parse(&program.to_string());
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(again, program, "{program}");
}

/// The `parse` function of a component fails for input
/// that is not exactly one component of its kind.
#[test]
fn component_parsers_demand_complete_input() {
    assert!(Term::parse("?x + 1").is_ok());
    assert!(Term::parse("?x + 1 extra").is_err());
    assert!(Atom::parse("p(?x, 1)").is_ok());
    assert!(Atom::parse("?x + 1").is_err());
    assert!(Rule::parse("p(?x) :- q(?x) .").is_ok());
    assert!(Rule::parse("p(1) .").is_err());
    assert!(Fact::parse("p(1) .").is_ok());
}

/// The span of a parsed statement has the given source id and covers the statement's text.
#[test]
fn spans_point_into_the_source() {
    let source = "p(?x) :- q(?x) .";
    let (program, diagnostics) = Program::parse_with_file(source, SourceId::new(7));
    assert!(diagnostics.is_empty());
    let span = program.statements[0]
        .span()
        .expect("parsed statements have spans");
    assert_eq!(span.file, SourceId::new(7));
    assert_eq!(&source[span.start as usize..span.end as usize], source);
}

/// An attribute before a fact or a directive is an error.
#[test]
fn attributes_belong_to_rules_only() {
    let (_, diagnostics) = Program::parse("#[name(\"x\")]\nfact(1) .");
    assert!(!diagnostics.is_empty());
    let (_, diagnostics) = Program::parse("#[name(\"x\")]\n@output p .");
    assert!(!diagnostics.is_empty());
}

/// A prefix cannot be named `_`, which begins a blank node, and the statements after the
/// declaration still parse.
#[test]
fn the_prefix_of_blank_nodes_cannot_be_declared() {
    let (program, diagnostics) = Program::parse("@prefix _: <http://u/> .\np(_:a) .");
    assert_eq!(program.statements.len(), 1, "{:?}", program.statements);
    let [problem] = diagnostics.as_slice() else {
        panic!("{diagnostics:?}");
    };
    assert_eq!(problem.code(), codes::BLANK_NODE_PREFIX, "{problem:?}");
}

/// An unknown directive is an error that names it and has a hint.
#[test]
fn unknown_directives_are_diagnosed_with_hints() {
    let (program, diagnostics) = Program::parse("@baseerror <x> .");
    assert!(program.statements.is_empty());
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(
        diagnostics[0].code(),
        codes::UNKNOWN_DIRECTIVE,
        "{:?}",
        diagnostics[0]
    );
    assert_eq!(diagnostics[0].field("name"), Some("baseerror"));
    // The hint is written out by hand, and names the listed directives, no more and no fewer.
    let hint = diagnostics[0].hints().join("\n");
    let mut named: Vec<&str> = hint
        .split("`@")
        .skip(1)
        .filter_map(|rest| rest.split_once('`'))
        .map(|(name, _)| name)
        .collect();
    named.sort_unstable();
    let mut listed = DIRECTIVE_NAMES;
    listed.sort_unstable();
    assert_eq!(named, listed, "{hint}");
}

/// Every name in the list of directives is one that the parser knows.
#[test]
fn listed_directives_are_known() {
    for name in DIRECTIVE_NAMES {
        let (_, diagnostics) = Program::parse(&format!("@{name} ."));
        assert!(
            diagnostics
                .iter()
                .all(|diagnostic| diagnostic.code() != codes::UNKNOWN_DIRECTIVE),
            "`@{name}`: {diagnostics:?}"
        );
    }
}

/// A string literal decodes its escapes,
/// and a language tag with a subtag is converted to lowercase.
#[test]
fn strings_process_escapes_and_language_subtags() {
    let term = Term::parse("\"say \\\"hi\\\"\\n\"").expect("the string parses");
    let TermKind::String(value) = &term.kind else {
        panic!("expected a string");
    };

    assert_eq!(value, "say \"hi\"\n");

    // Character escapes are decoded as in Turtle.
    // Any other backslash is kept for a later reader of the text, such as a regular expression.
    for (written, value) in [
        (r#""\u0041\U0001F600""#, "A\u{1F600}"),
        (r#""\d+ \user""#, r"\d+ \user"),
        (r#""\u00G1""#, r"\u00G1"),
    ] {
        let term = Term::parse(written).expect("the string parses");
        let TermKind::String(parsed) = &term.kind else {
            panic!("expected a string");
        };

        assert_eq!(parsed, value, "{written}");
    }

    let tagged = Term::parse("\"hello\"@en-US").expect("the tagged string parses");
    let TermKind::LanguageString { language, .. } = &tagged.kind else {
        panic!("expected a language-tagged string");
    };

    assert_eq!(language, "en-us");
}

/// The `where` clause of an import contains binding atoms and conditions,
/// and a negated atom in it is an error.
#[test]
fn a_where_clause_holds_atoms_and_conditions_but_no_negation() {
    let (program, diagnostics) = Program::parse(
        "@import q(?x, ?y) from sparql { endpoint: <https://e/sparql> } where b(?x), ?y > 3 .",
    );
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let Some(Statement::Directive(Directive::Import(import))) = program.statements.first() else {
        panic!("an import: {:?}", program.statements);
    };

    assert_eq!(import.bindings.len(), 1);
    assert_eq!(import.conditions.len(), 1);

    let (_, diagnostics) =
        Program::parse("@import q(?x) from sparql { endpoint: <https://e/sparql> } where ~b(?x) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::NEGATION_IN_WHERE);
}

/// A fact with several atoms is an error.
#[test]
fn facts_reject_multiple_heads() {
    let (program, diagnostics) = Program::parse("p(1), q(2) .");
    assert!(program.statements.is_empty());
    assert!(!diagnostics.is_empty());
}

/// An error message about a misplaced token stays one short line.
#[test]
fn a_misplaced_token_is_quoted_only_as_far_as_a_message_shows() {
    // A string over several lines in place of a prefix is described by its kind.
    let (_, diagnostics) = Program::parse("@prefix \"\"\"a\nb\"\"\" .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    let message = diagnostics[0].message();
    assert!(message.contains("a string"), "{message}");
    assert!(!message.contains('\n'), "{message}");

    // Any other token is cut to an excerpt.
    let long = format!("@prefix <{}> .", "x".repeat(1000));
    let (_, diagnostics) = Program::parse(&long);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    let message = diagnostics[0].message();
    assert!(message.len() < 100, "{message}");
    assert!(message.ends_with("…`"), "{message}");
}

/// A lexical problem is reported once, and not again by the parser.
#[test]
fn a_lexical_problem_is_reported_once() {
    let (program, diagnostics) = Program::parse("p(a) & q(b) .\ngood(1) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::UNEXPECTED_CHARACTER);
    assert_eq!(program.to_string(), "good(1) .");
}

/// A stray `}` in a format string is reported at its position.
#[test]
fn a_stray_brace_is_reported_where_it_stands() {
    // The format string still extends to its closing quote, so the rest of the text parses.
    let source = "p(f\"a}b\") .\ngood(1) .";
    let (program, diagnostics) = Program::parse(source);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::STRAY_BRACE);
    let span = diagnostics[0].labels()[0].span;
    assert_eq!(&source[span.start as usize..span.end as usize], "}");
    assert_eq!(program.to_string(), "good(1) .");
}

/// An error at the end of an embedded expression names the end of the expression,
/// not the end of the input.
#[test]
fn the_end_of_an_embedded_expression_is_not_the_end_of_the_input() {
    let (_, diagnostics) = Program::parse("p(f\"a{1 +}b\") .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(
        diagnostics[0].field("found"),
        Some("the end of the embedded expression")
    );
}

/// A `%` in an embedded expression does not start a comment,
/// which would hide the rest of the expression.
#[test]
fn a_percent_sign_in_an_embedded_expression_is_not_a_comment() {
    let source = "r(f\"{1 % 2}\") .";
    let (_, diagnostics) = Program::parse(source);
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::UNEXPECTED_CHARACTER);
    let span = diagnostics[0].labels()[0].span;
    assert_eq!(&source[span.start as usize..span.end as usize], "%");
}

/// The error for a builtin's name in place of an atom says that it is a call,
/// and the error for an expression in place of an atom has no hint to rename it.
/// A name that differs from a builtin's only in case names a predicate.
#[test]
fn only_a_builtin_name_in_place_of_an_atom_is_called_a_call() {
    for name in ["STRLEN", "isInteger", "ISINTEGER"] {
        let (_, diagnostics) = Program::parse(&format!("{name}(?x) :- p(?x) ."));
        assert_eq!(diagnostics.len(), 1, "{name}: {diagnostics:?}");
        assert_eq!(diagnostics[0].code(), codes::EXPECTED_ATOM);
        let label = &diagnostics[0].labels()[0].message;
        assert!(label.contains(&format!("`{name}` is a builtin")), "{label}");
    }

    for name in ["strlen", "isinteger", "IsInteger"] {
        let (program, diagnostics) = Program::parse(&format!("{name}(?x) :- p(?x) ."));
        assert!(diagnostics.is_empty(), "{name}: {diagnostics:?}");
        let Statement::Rule(rule) = &program.statements[0] else {
            panic!("`{name}(?x) :- …` is a rule");
        };
        assert_eq!(rule.head[0].predicate, Identifier::Bare(name.to_owned()));
    }

    // An expression names no predicate to rename.
    let (_, diagnostics) = Program::parse("q(?x), ?x > 3 :- p(?x) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::EXPECTED_ATOM);
    assert!(diagnostics[0].hints().is_empty(), "{:?}", diagnostics[0]);
}

/// An aggregate is named in lower case, and its name in another case is unknown,
/// with a hint at the lower-case name.
#[test]
fn an_aggregate_in_another_case_is_unknown_with_a_hint() {
    let (_, diagnostics) = Program::parse("total(#SUM(?v)) :- data(?v) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::UNKNOWN_AGGREGATE);
    assert_eq!(
        diagnostics[0].hints(),
        ["write `#sum`, since aggregate names are in lower case"]
    );

    let (_, diagnostics) = Program::parse("total(#median(?v)) :- data(?v) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert!(diagnostics[0].hints().is_empty(), "{diagnostics:?}");
}

/// Both names of a builtin with a name in camel case call it, and it is printed by that name.
#[test]
fn a_builtin_is_printed_by_its_name_in_camel_case() {
    let (program, diagnostics) = Program::parse("q(?x) :- p(?x), ISINTEGER(?x), isInteger(?x) .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        program.to_string(),
        "q(?x) :- p(?x), isInteger(?x), isInteger(?x) ."
    );
}

/// Parsing a rule as a fact is an error that quotes the rule as written.
#[test]
fn a_statement_of_another_kind_is_quoted_as_written() {
    let problem = Fact::parse_loose("q(a) :- p(a)").expect_err("a rule is not a fact");
    assert_eq!(problem.code(), codes::EXPECTED, "{problem:?}");
    assert_eq!(problem.field("found"), Some("`q(a) :- p(a)`"));
}

/// A hexadecimal literal that needs more than 128 bits is out of range.
#[test]
fn a_radix_literal_beyond_128_bits_is_out_of_range() {
    let source = format!("0x1{}", "0".repeat(32));
    let problem = Term::parse(&source).expect_err("the value needs 129 bits");
    assert_eq!(problem.code(), codes::MALFORMED_NUMBER, "{problem:?}");
    assert_eq!(problem.message(), "number is too large");
}

/// A lone `^` gets a hint about datatypes after a string, and about powers elsewhere.
#[test]
fn a_lone_caret_is_explained_by_what_precedes_it() {
    let hint = |source: &str| {
        let (_, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source:?}: {diagnostics:?}");
        assert_eq!(diagnostics[0].code(), codes::LONE_CARET);
        diagnostics[0].hints().join("\n")
    };
    assert!(hint("p(\"1\"^xsd:int) .").contains("`^^`"));
    assert!(hint("p(?y) :- q(?x), ?y = ?x ^ 2 .").contains("`POW(base, exponent)`"));
}

/// Spacing around the `:` distinguishes a prefixed name from a named argument.
#[test]
fn spacing_tells_a_prefixed_name_from_a_named_argument() {
    let prefixed = |prefix: &str, name: &str| {
        TermKind::Constant(Identifier::Prefixed {
            prefix: prefix.to_owned(),
            name: name.to_owned(),
        })
    };
    let kinds = |fact: &Fact| -> Vec<TermKind> {
        fact.terms.iter().map(|term| term.kind.clone()).collect()
    };

    // A name, a `:` and a local name without spaces between them are a prefixed name.
    // The local name may start with a digit, and it is empty if the `:` ends the term.
    let fact = Fact::parse("in(wd:42, wd:4-2a, age:30, ex:, ex:) .").expect("the fact parses");
    assert_eq!(fact.labels, None);
    assert_eq!(
        kinds(&fact),
        [
            prefixed("wd", "42"),
            prefixed("wd", "4-2a"),
            prefixed("age", "30"),
            prefixed("ex", ""),
            prefixed("ex", ""),
        ]
    );
    assert_eq!(fact.to_string(), "in(wd:42, wd:4-2a, age:30, ex:, ex:) .");

    // A space after the `:` makes a named argument.
    let fact = Fact::parse("in(wd: 42, ex: Q1) .").expect("the fact parses");
    assert_eq!(fact.labels, Some(vec!["wd".to_owned(), "ex".to_owned()]));
    assert_eq!(fact.to_string(), "in(wd: 42, ex: Q1) .");

    // Among named arguments, a prefixed name gets a hint that it lacks its space.
    let (_, diagnostics) = Program::parse("person(name: \"Ann\", age:30) .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(diagnostics[0].code(), codes::MIXED_ARGUMENTS);
    assert_eq!(
        diagnostics[0].hints(),
        ["write `age: 30` with a space for a named argument"]
    );

    // A prefixed name with an empty local name may also end an embedded expression.
    let (_, diagnostics) = Program::parse("p(f\"{ex:}x\") .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

/// A dot belongs to a local name only if a character of the name follows it,
/// and otherwise ends the statement.
#[test]
fn a_dot_joins_a_local_name_only_inside_it() {
    let source = "p(?x) :- q(?x), ?x = ex:a.\nr(ex:v1.2).% the end\n";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        program.to_string(),
        "p(?x) :- q(?x), ?x = ex:a .\nr(ex:v1.2) ."
    );

    // After a name and a space, a `:` separates the label of a named argument from its value.
    let fact = Fact::parse("in(name :42) .").expect("the fact parses");
    assert_eq!(fact.labels, Some(vec!["name".to_owned()]));
    assert!(matches!(fact.terms[0].kind, TermKind::Number(_)));
}

/// A `:` after a key that is no bare name separates the key from its value,
/// with or without spaces.
#[test]
fn a_pair_reads_the_same_without_spaces() {
    for (tight, spaced) in [
        ("{\"a\":1}", "{\"a\": 1}"),
        ("{1:2}", "{1: 2}"),
        ("{?k:1}", "{?k: 1}"),
        ("{ex:a:1}", "{ex:a: 1}"),
        ("{m::a:1}", "{m::a: 1}"),
        ("{f(1):2}", "{f(1): 2}"),
        ("{?t[0]:1}", "{?t[0]: 1}"),
        ("{(?x + 1):2}", "{(?x + 1): 2}"),
        ("{a :1}", "{a: 1}"),
    ] {
        assert_eq!(Term::parse(tight), Term::parse(spaced), "{tight}");
    }

    let tight = Program::parse("@use m { $limit:3, ex:in:mine } as m .");
    let spaced = Program::parse("@use m { $limit: 3, ex:in: mine } as m .");
    assert!(tight.1.is_empty(), "{:?}", tight.1);
    assert_eq!(tight.0.to_string(), spaced.0.to_string());
}

/// A key or a label leaves a prefixed name after it whole, and a `:` where a term starts is the
/// empty prefix.
#[test]
fn a_pair_or_a_label_takes_a_prefixed_name_as_its_value() {
    let prefixed = |prefix: &str, name: &str| {
        TermKind::Constant(Identifier::Prefixed {
            prefix: prefix.to_owned(),
            name: name.to_owned(),
        })
    };

    let fact = Fact::parse("in(id :wd:42, kind: :b) .").expect("the fact parses");
    assert_eq!(fact.labels, Some(vec!["id".to_owned(), "kind".to_owned()]));
    assert_eq!(fact.terms[0].kind, prefixed("wd", "42"));
    assert_eq!(fact.terms[1].kind, prefixed("", "b"));

    let TermKind::Map { pairs, .. } = Term::parse("{a: :b, ex:c: wd:42}").expect("a map").kind
    else {
        panic!("a map");
    };
    let kinds: Vec<_> = pairs
        .iter()
        .map(|(key, value)| (key.kind.clone(), value.kind.clone()))
        .collect();
    assert_eq!(
        kinds,
        [
            (
                TermKind::Constant(Identifier::Bare("a".to_owned())),
                prefixed("", "b")
            ),
            (prefixed("ex", "c"), prefixed("wd", "42")),
        ]
    );

    // A key spelled like a boolean is the boolean.
    assert_eq!(Term::parse("{true: 1}"), Term::parse("{(true): 1}"));
}

/// A bare name, a `:` and a name without spaces between them are a prefixed name,
/// so a key written so lacks its value, with a hint at the space.
#[test]
fn a_key_without_a_space_before_its_value_is_a_prefixed_name() {
    for (source, written) in [
        ("p({a:1}) .", "a: 1"),
        (
            "@import p from csv { resource: \"p.csv\", limit:10 } .",
            "limit: 10",
        ),
        ("@import p from csv { format:int } .", "format: int"),
        ("@use m { edge:link } as m .", "edge: link"),
    ] {
        let (_, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(diagnostics[0].code(), codes::EXPECTED, "{source}");

        let tight = written.replace(": ", ":");
        assert_eq!(
            diagnostics[0].hints(),
            [format!(
                "write `{written}` with a space, since `{tight}` is a prefixed name"
            )],
            "{source}"
        );
    }
}

/// A pair written with a `=` is an error at the `=`, with a hint at the `:`.
#[test]
fn a_pair_with_an_equals_sign_is_refused_with_a_hint() {
    for source in [
        "p({a = 1}) .",
        "p(?x) :- q(?x, {\"a\" = 1}) .",
        "@import p from csv { resource = \"p.csv\" } .",
        "@import p from csv { http_headers: { Accept = \"text/csv\" } } .",
        "@use m { edge = link } as m .",
        "@use m { $limit = 3 } as m .",
        "q(#map(?k = ?v)) :- p(?k, ?v) .",
    ] {
        let (_, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(diagnostics[0].code(), codes::EXPECTED, "{source}");
        assert_eq!(
            diagnostics[0].hints(),
            ["write `:` instead of `=` between a key and its value"],
            "{source}"
        );

        let span = diagnostics[0].labels()[0].span;
        assert_eq!(
            &source[span.start as usize..span.end as usize],
            "=",
            "{source}"
        );
    }
}

/// Escapes in strings are decoded as in Turtle, except `\b`, which is kept as written,
/// and escapes in IRIs are decoded too.
#[test]
fn escapes_decode_as_turtle_reads_them_except_a_word_boundary() {
    let text = |source: &str| match Term::parse(source).expect(source).kind {
        TermKind::String(text) => text,
        other => panic!("{source} reads as {other:?}"),
    };
    assert_eq!(text(r#""a\fb\'c""#), "a\u{C}b'c");
    assert_eq!(text(r#""\bcat\b""#), r"\bcat\b");
    assert_eq!(text(r#""\d+""#), r"\d+");

    let iri = Term::parse(r"<http://e.org/caf\u00E9>").expect("the IRI parses");
    assert_eq!(
        iri.kind,
        TermKind::Constant(Identifier::Iri("http://e.org/café".to_owned()))
    );
    assert_eq!(iri.to_string(), "<http://e.org/café>");
}

/// An IRI that contains U+0000, written directly or as an escape, is an error.
#[test]
fn an_iri_cannot_spell_the_character_u0000() {
    for source in [
        "<\\u0000unit>(5) .",
        "<a\\U00000000b>(5) .",
        "@prefix p: <\\u0000> .",
        "<a\u{0}b>(5) .",
    ] {
        let (_, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source:?}: {diagnostics:?}");
        assert_eq!(diagnostics[0].code(), codes::NUL_IN_IRI, "{source:?}");
    }

    // Other control characters are allowed,
    // so that every IRI that term syntax writes is parsed back.
    let (_, diagnostics) = Program::parse("<a\\u0009b\\u007Fc\u{85}d>(5) .");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

/// A diagnostic of parsing has the line and column of its label, without the name of a source,
/// for a program as for a single component.
#[test]
fn a_parse_diagnostic_has_its_line_and_column() {
    let line_column = |diagnostic: &Diagnostic| {
        let location = diagnostic.location().expect("the label has its location");
        assert_eq!(location.source, None);
        (location.line, location.column)
    };

    // The atom `p(?x` on line 2 is not closed.
    let (_, diagnostics) = Program::parse("p(1) .\nq(?x) :- p(?x .");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    assert_eq!(line_column(&diagnostics[0]), (2, 15));

    // The second argument, on line 2, is missing.
    let problem = Term::parse("f(1,\n  )").expect_err("an argument is missing");
    assert_eq!(line_column(&problem), (2, 3));
}

/// An option's name is a bare name, and any other key is refused where it stands,
/// with a hint to write it bare.
#[test]
fn an_option_name_is_a_bare_name() {
    for (source, key) in [
        (
            "@import p from csv { \"resource\": \"p.csv\" } .",
            "\"resource\"",
        ),
        (
            "@export p to csv { ex:resource: \"p.csv\" } .",
            "ex:resource",
        ),
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert!(program.statements.is_empty(), "{source}");
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");

        let problem = &diagnostics[0];
        assert_eq!(problem.code(), codes::EXPECTED, "{problem:?}");
        assert_eq!(
            problem.field("found"),
            Some(format!("`{key}`").as_str()),
            "{problem:?}"
        );
        assert_eq!(
            problem.hints(),
            ["write the option name bare, as `resource: …`"],
            "{problem:?}"
        );

        let span = problem.labels()[0].span;
        assert_eq!(&source[span.start as usize..span.end as usize], key);
    }
}

/// A bare name as a key of the map that `http_headers` gives is the header's name as written,
/// so it is read as a string, and the directive is written back with the string.
/// A bare key of any other map is a name.
#[test]
fn a_bare_header_name_is_read_as_a_string() {
    let source = "@import p from csv { resource: \"https://e/p.csv\", \
                  http_headers: { Accept: \"text/csv\", \"X-Id\": \"1\" }, \
                  limit: {Accept: 1}[Accept] } .";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    assert_eq!(
        program.to_string(),
        "@import p from csv { resource: \"https://e/p.csv\", \
         http_headers: {\"Accept\": \"text/csv\", \"X-Id\": \"1\"}, \
         limit: {Accept: 1}[Accept] } ."
    );
}

/// The value of `format` and of `on_error` is keywords where it is a keyword or keywords in
/// parentheses, and a term otherwise, as is the value of every other option.
#[test]
fn format_and_on_error_take_keywords_where_the_value_has_their_shape() {
    let value = |source: &str| {
        let source = format!("@import p from csv {{ {source} }} .");
        let (program, diagnostics) = Program::parse(&source);
        assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
        let Some(Statement::Directive(Directive::Import(import))) =
            program.statements.into_iter().next()
        else {
            panic!("{source}: the statement is an import");
        };

        let [option] = import.options.as_slice() else {
            panic!("{source}: the import has one option");
        };
        let span = option.value.span().expect("a parsed value has a span");
        let written = source[span.start as usize..span.end as usize].to_owned();
        (option.value.clone(), written)
    };

    for (source, keywords, written) in [
        ("format: int", vec!["int"], "int"),
        (
            "format: (int?, string)",
            vec!["int?", "string"],
            "(int?, string)",
        ),
        ("format: (int,)", vec!["int"], "(int,)"),
        ("format: ()", vec![], "()"),
        ("on_error: warn", vec!["warn"], "warn"),
    ] {
        let (value, span) = value(source);
        let OptionValue::Keywords { keywords: read, .. } = &value else {
            panic!("{source}: the value is keywords, not {value:?}");
        };

        let read: Vec<String> = read.iter().map(ToString::to_string).collect();
        assert_eq!(read, keywords, "{source}");
        assert_eq!(span, written, "{source}");
    }

    for source in [
        "format: \"int\"",
        "format: (int, \"x\")",
        "format: $formats",
        "format: true",
        "format: ex:int",
        "on_error: (warn, \"fail\")",
        "limit: int",
    ] {
        let (value, _) = value(source);
        assert!(matches!(value, OptionValue::Term(_)), "{source}: {value:?}");
    }

    // Only a column format carries the marker.
    let (_, diagnostics) = Program::parse("@import p from csv { on_error: warn? } .");
    assert_eq!(diagnostics[0].code(), codes::MARKER_WITHOUT_NAME);
}

/// The marker `?` after a name belongs to the column formats of a `format` option.
/// Anywhere else it is a variable without a name.
#[test]
fn the_marker_of_a_missing_value_belongs_to_column_formats() {
    for source in [
        "p(int?) .",
        "p(?x) :- q(?x, name?) .",
        "@import p from csv { resource: name? } .",
        "@import p from csv { format: (int ?) } .",
        "@import p from csv { format: (<int>?) } .",
    ] {
        let (_, diagnostics) = Program::parse(source);
        assert!(!diagnostics.is_empty(), "{source}");
    }

    let (_, diagnostics) = Program::parse("p(int?) .");
    assert_eq!(diagnostics[0].code(), codes::MARKER_WITHOUT_NAME);
}

/// A fact that is parsed with or without its ` .` may be followed by a comment.
#[test]
fn a_comment_may_follow_a_loose_fact() {
    for source in [
        "e(1, 2) % why",
        "e(1, 2) . % why",
        "e(1, 2) /* why */",
        "e(1, 2) .",
        "e(1, 2)",
    ] {
        let fact =
            Fact::parse_loose(source).unwrap_or_else(|problem| panic!("{source}: {problem:?}"));
        assert_eq!(fact.to_string(), "e(1, 2) .", "{source}");
    }

    // A text that ends before the fact does is an error about the end of the input.
    let problem = Fact::parse_loose("e(1, 2 % why").expect_err("the atom is not closed");
    assert_eq!(
        problem.field("found"),
        Some("the end of the input"),
        "{problem:?}"
    );
}

/// An IRI with whitespace in it, where a term starts, is one error over the whole of it,
/// and the statements around it still parse.
#[test]
fn whitespace_in_an_iri_is_one_error() {
    for source in [
        "p(<http://example.org/a b>) .\ngood(1) .",
        "p(1, <http://example.org/a\tb>) .\ngood(1) .",
        "<http://example.org/a b>(1) .\ngood(1) .",
        "@prefix ex: <http://exa mple.org/> .\ngood(1) .",
        "q(?x) :- p(?x), ?x = <http://example.org/a b> .\ngood(1) .",
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(
            diagnostics[0].code(),
            codes::WHITESPACE_IN_IRI,
            "{source}: {diagnostics:?}"
        );

        let span = diagnostics[0].labels()[0].span;
        let written = &source[span.start as usize..span.end as usize];
        assert!(
            written.starts_with("<http://exa") && written.ends_with('>'),
            "{source}: {written}"
        );
        assert_eq!(program.to_string(), "good(1) .", "{source}");
    }
}

/// A string or format string that opens with one quote ends on its line:
/// without its closing quote, it is one error up to the end of the line,
/// and a quote on a later line does not close it.
#[test]
fn a_literal_with_one_quote_ends_on_its_line() {
    for (line, code) in [
        ("p(\"abc) .", codes::UNTERMINATED_STRING),
        ("p(f\"abc) .", codes::UNTERMINATED_FORMAT_STRING),
        // An expression of the format string and the literals in it end on the line too.
        ("p(f\"abc {?x) .", codes::UNTERMINATED_FORMAT_STRING),
        ("p(f\"abc {\"x) .", codes::UNTERMINATED_FORMAT_STRING),
        ("p(f\"abc {f\"x {?y) .", codes::UNTERMINATED_FORMAT_STRING),
        ("p(f\"abc {\"\"\"x) .", codes::UNTERMINATED_FORMAT_STRING),
        // A literal with one quote in an expression of a literal with three ends on its line.
        ("p(f\"\"\"abc {\"x", codes::UNTERMINATED_FORMAT_STRING),
    ] {
        for line_break in ["\n", "\r\n"] {
            let source = format!("good(1) .{line_break}{line}{line_break}good(2) . % \"\"\"}}");
            let (program, diagnostics) = Program::parse(&source);
            let [problem] = diagnostics.as_slice() else {
                panic!("{source}: {diagnostics:?}");
            };
            assert_eq!(problem.code(), code, "{source}");
            assert_eq!(problem.hints().len(), 1, "{source}: {problem:?}");

            let span = problem.labels()[0].span;
            let literal = line.find(['"', 'f']).expect("the line has a literal");
            assert_eq!(
                &source[span.start as usize..span.end as usize],
                &line[literal..],
                "{source}"
            );
            assert_eq!(program.to_string(), "good(1) .\ngood(2) .", "{source}");
        }
    }

    // A literal that the end of the text ends is not one that should span lines.
    for source in ["p(\"abc", "p(f\"abc {?x", "p(\"\"\"abc\ndef"] {
        let (_, diagnostics) = Program::parse(source);
        let [problem] = diagnostics.as_slice() else {
            panic!("{source}: {diagnostics:?}");
        };
        assert!(problem.hints().is_empty(), "{source}: {problem:?}");
    }

    // Between three quotes, a literal spans lines, and so does a literal with one quote in
    // an expression of it, which ends on its own line.
    for source in [
        "p(\"\"\"a\nb\"\"\") .",
        "p(f\"\"\"a\n{?x}\nb\"\"\") :- q(?x) .",
        "p(f\"\"\"a\n{CONCAT(\"b\", ?x)}\nc\"\"\") :- q(?x) .",
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
        assert_eq!(program.statements.len(), 1, "{source}");
    }
}

/// A string is written so that it reads back as itself: between `\"\"\"` if it has a line
/// break, and with its quotes, backslashes and carriage returns escaped.
#[test]
fn a_string_with_a_line_break_is_written_between_three_quotes() {
    for value in [
        "plain",
        "a\nb",
        "a\r\nb",
        "a\rb",
        "\"a\"\n\"\"\"b\"\"\"",
        "a\\\nb\\",
        "ends with a quote\n\"",
    ] {
        let term = Term::string(value);
        let written = format!("p({term}) .");
        assert_eq!(
            written.contains("\"\"\""),
            value.contains('\n'),
            "{written}"
        );
        assert!(!written.contains('\r'), "{written:?}");

        let fact = Fact::parse(&written).unwrap_or_else(|problem| panic!("{written}: {problem:?}"));
        assert_eq!(fact.terms, [term], "{written}");
    }
}

/// An IRI without its `>`, where a term starts, is one error up to the next whitespace,
/// and the statements around it still parse.
#[test]
fn an_unterminated_iri_is_one_error() {
    for source in [
        "@prefix owl: <http://www.w3.org/2002/07/owl#\ngood(1) .",
        "@prefix owl: <http://www.w3.org/2002/07/owl# .\ngood(1) .",
        "@base <http://www.w3.org/\ngood(1) .",
        "p(?x) :- q(?x, <http://www.w3.org/a\ngood(1) .",
    ] {
        let (program, diagnostics) = Program::parse(source);
        assert_eq!(diagnostics.len(), 1, "{source}: {diagnostics:?}");
        assert_eq!(
            diagnostics[0].code(),
            codes::UNTERMINATED_IRI,
            "{source}: {diagnostics:?}"
        );

        let span = diagnostics[0].labels()[0].span;
        let written = &source[span.start as usize..span.end as usize];
        assert!(
            written.starts_with("<http://www.w3.org/") && !written.contains([' ', '\n']),
            "{source}: {written}"
        );
        assert_eq!(program.to_string(), "good(1) .", "{source}");
    }

    // A `<` that a space or a `=` follows is a comparison that lacks its left side.
    for source in ["p(?x) :- q(?x), < 3 .", "p(?x) :- q(?x), <=3 ."] {
        let (_, diagnostics) = Program::parse(source);
        let reported: Vec<_> = diagnostics.iter().map(Diagnostic::code).collect();
        assert_eq!(reported, [codes::EXPECTED], "{source}: {diagnostics:?}");
    }

    // After an operand or a name, a `<` compares.
    for source in ["p(?x) :- q(?x), ?x <3 .", "p(?x) :- q(?x), ?x = a <b ."] {
        let (_, diagnostics) = Program::parse(source);
        assert!(diagnostics.is_empty(), "{source}: {diagnostics:?}");
    }
}

/// A `<` after an operand or a name compares, also if a `>` follows later on its line.
#[test]
fn a_comparison_before_a_later_greater_than_is_no_iri() {
    for source in [
        "p(?x) :- q(?x, ?y), ?x < 3, 4 > ?y .",
        "p(?x) :- q(?x, ?y), a < b, c > d .",
        "p(?x) :- q(?x, ?y), (?x) < 3, 4 > ?y .",
        "p(?x) :- q(?x, ?y), \"a\" < ?x, ?y > 1 .",
    ] {
        Rule::parse(source).unwrap_or_else(|problem| panic!("{source}: {problem:?}"));
    }
}
