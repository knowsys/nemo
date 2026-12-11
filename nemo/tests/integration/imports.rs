//! Imports: pruned columns, pushed filters, column formats, and the checks
//! against declarations.

use std::collections::HashSet;

use nemo::{
    codes,
    engine::{Engine, PredicateSelection, remote::Progress},
    model::{Fact, Program},
    values::TypeSyntax,
};
use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, MapValue, TupleValue, ValueRef},
};

use crate::common::{
    TempDirectory, arities, check, count, extend, load_resources, one_error, parse, reported_count,
    rows,
};

/// An extension that reads rows the import left out reads the import again:
/// the transformations run over the extended program, and its import then selects these rows too.
///
/// If the engine is told to keep the predicate, the import is not read again.
#[test]
fn an_extension_relaxing_a_pushed_filter_reads_the_import_again() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_filter_extend.csv");
    std::fs::write(&path, "1,5\n2,7\n").expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_engine_filter_extend.csv\", format: (int,int)} .
q(?a) :- p(?a, 5) .
@output q .
";
    let extension = "r(?a) :- p(?a, 7) . @output r .";

    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "q"), 1);
    extend(&mut engine, extension).expect("the import is read again");
    engine.reason().expect("reasoning continues");
    assert_eq!(count(&mut engine, "q"), 1);
    assert_eq!(count(&mut engine, "r"), 1);

    let mut engine = Engine::new();
    engine
        .keep_predicates(PredicateSelection::Named(vec![String::from("p")]))
        .expect("no program is loaded");
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    extend(&mut engine, extension).expect("every row was stored");
    engine.reason().expect("reasoning continues");
    assert_eq!(count(&mut engine, "r"), 1);
}

/// An extension that changes a pushed condition and reads a column that the import left out
/// reads the import again, as a run after setting the whole program would.
#[test]
fn an_extension_that_rebuilds_an_import_may_read_its_pruned_column() {
    let mut engine = load_resources(
        "@import p from csv { resource: \"p.csv\", format: (int, int, int) } .\n\
         q(?a) :- p(?a, 5, _) .\n\
         @output q .",
        &[("p.csv", "1,5,10\n2,7,20\n")],
    );
    extend(&mut engine, "r(?c) :- p(?a, 7, ?c) . @output r .")
        .expect("the extension reads the import again");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), ["20"]);
}

/// An extension that reads a column that the import left out reads the import again,
/// and the rules that read the import continue with every row.
#[test]
fn an_extension_reading_a_left_out_column_reads_the_import_again() {
    let mut engine = load_resources(
        "@import p from csv { resource: \"p.csv\", format: (int, int) } .
         q(?a) :- p(?a, ?b) .
         @output q .",
        &[(
            "p.csv",
            "1,5
1,6
2,7
",
        )],
    );
    extend(&mut engine, "r(?a, ?b) :- p(?a, ?b) . @output r .")
        .expect("the extension reads the import again");
    engine.reason().expect("reasoning continues");
    assert_eq!(rows(&mut engine, "r"), ["1,5", "1,6", "2,7"]);
    assert_eq!(rows(&mut engine, "q"), ["1", "2"]);
}

/// An import read by more readers than one condition can test is loaded without the
/// condition, and the rules derive what they derive with it.
///
/// Each reader tests 29 columns against constants of its own,
/// so that the readers' constants are more than one expression can address.
#[test]
fn an_import_with_too_many_readers_is_loaded_whole() {
    let (readers, columns) = (2_300, 30);
    let mut source = format!(
        "@import p from csv {{ resource: \"p.csv\", format: ({}) }} .\n",
        vec!["int"; columns].join(", ")
    );
    for reader in 0..readers {
        let constants: Vec<String> = (1..columns)
            .map(|column| (reader * columns + column).to_string())
            .collect();
        source.push_str(&format!("q(?a) :- p(?a, {}) .\n", constants.join(", ")));
    }
    source.push_str("@output q .\n");
    let matching: Vec<String> = (1..columns)
        .map(|column| (7 * columns + column).to_string())
        .collect();
    let unmatched = vec!["0"; columns - 1].join(",");
    let data = format!("1,{}\n2,{unmatched}\n", matching.join(","));
    let mut engine = load_resources(&source, &[("p.csv", &data)]);
    assert_eq!(rows(&mut engine, "q"), ["1"]);
}

/// An option that a directive gives twice is refused, since it leaves open which value holds.
#[test]
fn an_option_given_twice_is_refused() {
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"1,5,6\n".to_vec())
        .expect("the engine has no program");
    let refusal = one_error(
        engine
            .set_program(parse(
                "@import p from csv { resource: \"p.csv\", format: (int, skip, int), \
             format: (int, int, skip) } .\n\
             q(?a) :- p(?a, 5) .\n\
             @output q .",
            ))
            .expect_err("two formats"),
    );
    assert_eq!(refusal.code(), codes::DUPLICATE_OPTION, "{refusal:?}");
    assert_eq!(refusal.field("option"), Some("format"));

    let problems = check("@export q to json { resource: \"a.json\", resource: \"b.json\" } .");
    assert!(
        problems
            .iter()
            .any(|problem| problem.code() == codes::DUPLICATE_OPTION),
        "{problems:?}"
    );
}

/// `limit` caps what an import reads and what an export writes,
/// and on RDF and SPARQL imports, `format` keeps or skips columns of terms.
#[test]
fn limits_and_term_column_formats_apply() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_limit.csv");
    std::fs::write(&path, "1\n2\n3\n4\n").expect("the temp file writes");
    let mut engine = Engine::new();
    engine
        .keep_import_columns()
        .expect("the engine has no program");
    // The resource stands in for a file in the import directory.
    engine
        .register_resource(
            directory
                .join("graph.nt")
                .to_str()
                .expect("the temp path is UTF-8"),
            "<http://x/a> <http://x/p> <http://x/1> .
<http://x/b> <http://x/p> <http://x/2> .
<http://x/c> <http://x/p> <http://x/3> .
"
            .as_bytes()
            .to_vec(),
        )
        .expect("the engine has no program");
    let source = r#"@import p from csv { resource: "nemo_engine_limit.csv", limit: 2 } .
@import g from ntriples { resource: "graph.nt", format: (any, skip, any), limit: 2 } .
@export p to csv { resource: "limited.csv", limit: 1 } .
@output g .
"#;
    let program = parse(source);
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "p"), 2, "the import stops at its limit");
    assert!(arities(&engine).contains(&(String::from("g"), 2)));
    assert_eq!(count(&mut engine, "g"), 2, "two columns, two statements");

    let out = directory.join("out");
    engine.export(&out).expect("the export writes");
    let written = std::fs::read_to_string(out.join("limited.csv")).expect("written");
    assert_eq!(written.lines().count(), 1, "the export stops at its limit");

    let bad = r#"@import g from ntriples { resource: "graph.nt", format: (int, any, any) } ."#;
    let (program, _) = Program::parse(bad);
    let mut engine = Engine::new();
    engine
        .register_resource("graph.nt", "".as_bytes().to_vec())
        .expect("the engine has no program");
    let refusal = one_error(
        engine
            .set_program(program)
            .expect_err("terms take any or skip"),
    );
    assert_eq!(refusal.code(), codes::TERM_COLUMN_FORMAT, "{refusal:?}");
}

/// An import stored without the columns no rule reads is listed at its
/// full width, and the methods returning its facts return an error for it,
/// naming what is left out.
#[test]
fn reading_an_import_stored_partially_names_what_is_left_out() {
    let data = [("p.csv", "1,x\n2,y\n")];
    let mut engine = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, _) .\n@output q .",
        &data,
    );
    assert!(arities(&engine).contains(&(String::from("p"), 2)));
    assert_eq!(engine.predicate("p").map(|info| info.arity), Some(2));
    let refusal = engine.rows("p").expect_err("p is stored partially");
    assert_eq!(refusal.code(), codes::NOT_KEPT_IN_FULL);
    assert_eq!(
        refusal.message(),
        "`p` is not kept in full: argument 2 is left out, since no rule uses it"
    );
    assert_eq!(
        refusal.hints(),
        ["declare it `@output`, or have the engine keep it and reason again"]
    );
    assert_eq!(
        engine.row_count("p").map_err(|refusal| refusal.code()),
        Err(codes::NOT_KEPT_IN_FULL)
    );
    assert_eq!(engine.argument_types("p"), None);
    let fact = Fact::parse("p(1, x) .").expect("the fact parses");
    assert_eq!(
        engine
            .trace(&[fact])
            .map(|_| ())
            .map_err(|refusal| refusal.code()),
        Err(codes::NOT_KEPT_IN_FULL)
    );

    // With a filter pushed into the import, the rows it rejects are left out too.
    let mut engine = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, ?b), ?b = \"x\" .\n@output q .",
        &data,
    );
    let refusal = engine.rows("p").expect_err("p is stored partially");
    assert_eq!(
        refusal.message(),
        "`p` is not kept in full: only the facts that the rules can use are kept"
    );

    // Declared `@output`, the import is kept in full.
    let mut engine = load_resources(
        "@import p from csv { resource: \"p.csv\" } .\nq(?a) :- p(?a, _) .\n@output p .",
        &data,
    );
    assert_eq!(count(&mut engine, "p"), 2);
}

/// A declaration chooses no format for an import.
/// Without formats the import reads terms, which a narrower declaration refuses.
/// With the formats stated, the declaration is proved,
/// and a cell that its format does not read makes its row malformed.
#[test]
fn a_declaration_chooses_no_format_for_its_import() {
    let source = |format: &str| {
        format!(
            "@declare p(n: int, b: bool) .
             @import p from csv {{ resource: \"data.csv\", quoting: false{format} }} .
             @output p ."
        )
    };

    let (program, _) = Program::parse(&source(""));
    let mut engine = Engine::new();
    engine
        .register_resource("data.csv", b"1,true\n".to_vec())
        .expect("the engine has no program");
    let refusal = one_error(
        engine
            .set_program(program)
            .expect_err("terms are not all integers"),
    );
    assert_eq!(
        refusal.code(),
        codes::IMPORT_OUTSIDE_DECLARATION,
        "{refusal:?}"
    );

    // Line 2 has no int in its first column, line 3 no bool in its second,
    // and line 4 has the wrong width.
    let mut engine = load_resources(
        &source(", format: (int, bool)"),
        &[("data.csv", "1,true\nx,true\n2,7\n3\n")],
    );
    assert_eq!(
        engine.rows("p").expect("registered"),
        vec![vec![DataValue::integer(1), DataValue::boolean(true)]]
    );
    assert_eq!(reported_count(&engine, codes::MALFORMED_ROWS), Some(3));

    // The formats give the stored column types.
    let types: Vec<String> = engine
        .argument_types("p")
        .expect("registered")
        .iter()
        .map(|datatype| TypeSyntax::of(datatype).to_string())
        .collect();
    assert_eq!(types, ["int", "bool"]);
}

/// The formats of an import apply to all of its columns, the ones no rule reads included:
/// a row whose cell its format rejects is malformed whether or not a rule reads the column,
/// so pruning a column never changes which rows load.
#[test]
fn formats_check_pruned_import_columns() {
    for rule in ["q(?x) :- p(?x, ?y) .", "q(?y) :- p(?x, ?y) ."] {
        // The second column is read as `bool`, which neither cell is.
        let mut engine = load_resources(
            &format!(
                "@declare p(x: int, y: bool) .
                 @import p from csv {{ resource: \"data.csv\", format: (int, bool) }} .
                 {rule}
                 @output q ."
            ),
            &[("data.csv", "1,x\n2,y\n")],
        );
        assert!(engine.rows("q").expect("registered").is_empty(), "{rule}");
        assert_eq!(
            reported_count(&engine, codes::MALFORMED_ROWS),
            Some(2),
            "{rule}"
        );
    }
}

/// With both a `format` and a declaration, the format reads and the declaration checks.
/// `any` reads values of every type, so a narrower declaration refuses it,
/// as it refuses a typed format that reads values outside it.
#[test]
fn a_format_must_lie_within_the_declaration() {
    for (declared, format) in [("string", "any"), ("int", "decimal")] {
        let (program, _) = Program::parse(&format!(
            "@declare n(x: {declared}) .
             @import n from csv {{ resource: \"n.csv\", format: ({format}) }} .
             @output n ."
        ));
        let mut engine = Engine::new();
        engine
            .register_resource("n.csv", b"1\n".to_vec())
            .expect("the engine has no program");
        let refusal = one_error(
            engine
                .set_program(program)
                .expect_err("the format reads values outside the declaration"),
        );
        assert_eq!(
            refusal.code(),
            codes::IMPORT_OUTSIDE_DECLARATION,
            "{format} into {declared}: {refusal:?}"
        );
    }

    // The `string` format reads `42` as a string, which the declaration admits.
    let mut engine = load_resources(
        "@declare s(x: string) .
         @import s from csv { resource: \"s.csv\", format: (string) } .
         @output s .",
        &[("s.csv", "42\nalice\n")],
    );
    let mut strings = engine.rows("s").expect("registered");
    strings.sort();
    assert_eq!(
        strings,
        vec![
            vec![DataValue::string("42")],
            vec![DataValue::string("alice")]
        ]
    );
}

/// A row with a missing value in a column that does not admit one is dropped,
/// with a warning of its own that says how to keep such rows.
/// With the marker the row is kept, and the column's type gains `null`.
#[test]
fn rows_with_a_missing_value_are_reported_apart() {
    let source = |format: &str| {
        format!(
            "@import p from csv {{ resource: \"data.csv\", format: (int, {format}) }} . \n             @output p ."
        )
    };
    let data = [("data.csv", "1,2\n3,\nx,4\n")];

    let mut engine = load_resources(&source("int"), &data);
    assert_eq!(engine.rows("p").expect("registered").len(), 1);
    assert_eq!(reported_count(&engine, codes::MALFORMED_ROWS), Some(1));
    assert_eq!(reported_count(&engine, codes::MISSING_VALUE_ROWS), Some(1));
    let warning = engine
        .reports()
        .iter()
        .find(|report| report.code() == codes::MISSING_VALUE_ROWS)
        .expect("the missing value is reported");
    assert_eq!(warning.notes(), ["the first one is on line 2"]);
    assert!(warning.hints().iter().any(|hint| hint.contains("int?")));

    let mut engine = load_resources(&source("int?"), &data);
    assert_eq!(engine.rows("p").expect("registered").len(), 2);
    assert_eq!(reported_count(&engine, codes::MISSING_VALUE_ROWS), None);
    let types: Vec<String> = engine
        .argument_types("p")
        .expect("registered")
        .iter()
        .map(|datatype| TypeSyntax::of(datatype).to_string())
        .collect();
    assert_eq!(types, ["int", "null | int"]);
}

/// The marker belongs to the formats that read cells:
/// a column that is not read has no values to miss,
/// and a source of terms, such as RDF, has no missing values.
#[test]
fn the_marker_is_refused_where_no_value_can_be_missing() {
    let problems = check("@import p from csv { resource: \"p.csv\", format: (int, skip?) } .");
    assert_eq!(
        problems[0].code(),
        codes::UNKNOWN_OPTION_VALUE,
        "{problems:?}"
    );

    let problems =
        check("@import g from ntriples { resource: \"g.nt\", format: (any?, any, any) } .");
    assert_eq!(
        problems[0].code(),
        codes::TERM_COLUMN_FORMAT,
        "{problems:?}"
    );
    assert_eq!(problems[0].field("format"), Some("any?"));
}

/// A format that reads values its declared type does not contain is refused
/// when the program is checked, before any file is opened.
#[test]
fn a_format_wider_than_the_declaration_is_an_error_at_check() {
    for (declared, format) in [
        ("string", "int"),
        ("iri", "double"),
        ("int", "number"),
        ("int | string", "any"),
    ] {
        let problems = check(&format!(
            "@declare p(x: {declared}) .
             @import p from csv {{ resource: \"nowhere.csv\", format: ({format}) }} ."
        ));
        let [problem] = &problems[..] else {
            panic!("expected the one refusal for {format} into {declared}: {problems:?}");
        };

        assert_eq!(
            problem.code(),
            codes::IMPORT_OUTSIDE_DECLARATION,
            "{problem:?}"
        );
    }

    // A column no rule reads is checked too, so what is refused does not depend on the rules.
    let problems = check(
        "@declare t(a: string, b: string) .
         @import t from csv { resource: \"nowhere.csv\", format: (string, int) } .
         q(?x) :- t(?x, _) .",
    );
    assert!(
        problems
            .iter()
            .any(|problem| problem.code() == codes::IMPORT_OUTSIDE_DECLARATION),
        "{problems:?}"
    );

    // A name outside the vocabulary says what the vocabulary is.
    let problems = check("@import p from csv { resource: \"nowhere.csv\", format: (integer) } .");
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        problems[0].code(),
        codes::UNKNOWN_OPTION_VALUE,
        "{:?}",
        problems[0]
    );
    assert_eq!(problems[0].field("value"), Some("integer"));
}

/// RDF statements come as the resource writes them: a subject is an IRI or a blank node,
/// a predicate an IRI, and an object any term, so a declaration must allow that.
#[test]
fn declared_rdf_imports_take_the_shape_of_statements() {
    const GRAPH: &str =
        "<http://x/a> <http://x/p> \"5\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://x/b> <http://x/p> \"text\" .
_:blank <http://x/p> \"6\"^^<http://www.w3.org/2001/XMLSchema#integer> .
";

    // A declaration of the statements' shape loads every one.
    let mut engine = load_resources(
        "@declare g(s: iri | null, p: iri, o: any) .
         @import g from ntriples { resource: \"graph.nt\" } .
         @output g .",
        &[("graph.nt", GRAPH)],
    );
    assert_eq!(count(&mut engine, "g"), 3);
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    // A narrower one is refused, before the graph is read.
    for declaration in [
        "@declare g(s: iri, p: iri, o: int) .",
        "@declare g(s: iri | null, o: int) .",
    ] {
        let format = if declaration.contains("p: iri") {
            ""
        } else {
            ", format: (any, skip, any)"
        };
        let problems = check(&format!(
            "{declaration} @import g from ntriples {{ resource: \"graph.nt\"{format} }} ."
        ));
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert_eq!(
            problems[0].code(),
            codes::IMPORT_OUTSIDE_DECLARATION,
            "{:?}",
            problems[0]
        );
    }

    // Format only: every statement loads.
    let mut engine = load_resources(
        "@import g from ntriples { resource: \"graph.nt\", format: (any, skip, any) } . \n         @output g .",
        &[("graph.nt", GRAPH)],
    );
    assert_eq!(count(&mut engine, "g"), 3);

    // `string` is a format for reading cells, and RDF columns contain terms.
    let (program, _) = Program::parse(
        "@import g from ntriples { resource: \"graph.nt\", format: (string, any, any) } . \n         @output g .",
    );
    let mut engine = Engine::new();
    engine
        .register_resource("graph.nt", GRAPH.as_bytes().to_vec())
        .expect("the engine has no program");
    let refusal = one_error(
        engine
            .set_program(program)
            .expect_err("terms take any or skip"),
    );
    assert_eq!(refusal.code(), codes::TERM_COLUMN_FORMAT, "{refusal:?}");
    assert_eq!(refusal.field("format"), Some("string"));
}

/// A JSON import without formats reads terms of any type, which a narrower declaration
/// refuses. With formats, its columns have the types of the formats,
/// and a cell that its format does not read makes its row malformed.
#[test]
fn json_imports_are_typed_by_their_formats() {
    let source = |options: &str| {
        format!(
            "@declare j(name: string, age: int) .
             @import j from json {{ resource: \"data.json\"{options} }} .
             @output j ."
        )
    };

    let problems = check(&source(""));
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(
        problems[0].code(),
        codes::IMPORT_OUTSIDE_DECLARATION,
        "{:?}",
        problems[0]
    );

    let mut engine = load_resources(
        &source(", columns: (\"name\", \"age\"), format: (string, int)"),
        &[(
            "data.json",
            r#"[{"name": "alice", "age": 42}, {"name": "bob", "age": "old"}]"#,
        )],
    );
    assert_eq!(
        engine.rows("j").expect("registered"),
        vec![vec![DataValue::string("alice"), DataValue::integer(42)]]
    );
    assert_eq!(reported_count(&engine, codes::MALFORMED_ROWS), Some(1));
}

/// A JSON import takes column formats as delimiter-separated values do, so a declaration that
/// an import without formats does not fit points to the `format` option.
#[test]
fn a_declaration_outside_a_json_import_points_to_the_format_option() {
    for format in ["json", "jsonl"] {
        let problems = check(&format!(
            "@declare p(int) . @import p from {format} {{ resource: \"p.{format}\" }} ."
        ));
        assert_eq!(problems.len(), 1, "{format}: {problems:?}");
        assert_eq!(
            problems[0].code(),
            codes::IMPORT_OUTSIDE_DECLARATION,
            "{format}: {problems:?}"
        );
        assert!(
            problems[0]
                .hints()
                .iter()
                .any(|hint| hint.contains("the format `int` with the `format` option")),
            "{format}: {problems:?}"
        );
    }
}

/// The conditions of an import's `where` clause keep the rows for which they hold,
/// and narrow the import's types, so a declaration can be proved against them
/// even for a format that reads any term.
#[test]
fn import_conditions_keep_rows_and_narrow_types() {
    const GRAPH: &str =
        "<http://x/a> <http://x/p> \"5\"^^<http://www.w3.org/2001/XMLSchema#integer> .
<http://x/b> <http://x/p> \"text\" .
_:blank <http://x/p> \"6\"^^<http://www.w3.org/2001/XMLSchema#integer> .
";
    let mut engine = load_resources(
        "@declare age(who: iri, years: int) .
         @import age(?who, ?p, ?years) from ntriples {
             resource: \"graph.nt\", format: (any, skip, any)
         } where ISIRI(?who), ISINTEGER(?years) .
         @output age .",
        &[("graph.nt", GRAPH)],
    );
    assert_eq!(
        engine.rows("age").expect("registered"),
        vec![vec![DataValue::iri("http://x/a"), DataValue::integer(5)]]
    );

    // The rows that fail a condition are left out silently.
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());
    let types: Vec<String> = engine
        .argument_types("age")
        .expect("registered")
        .iter()
        .map(|datatype| TypeSyntax::of(datatype).to_string())
        .collect();
    assert_eq!(types, ["iri", "int"]);

    // Without the conditions, the declaration is refused.
    let problems = check(
        "@declare age(who: iri, years: int) .
         @import age from ntriples { resource: \"graph.nt\", format: (any, skip, any) } .",
    );
    assert_eq!(problems.len(), 1, "{problems:?}");
    assert_eq!(problems[0].code(), codes::IMPORT_OUTSIDE_DECLARATION);

    // With them, a check proves it without reading anything.
    let problems = check(
        "@declare age(who: iri, years: int) .
         @import age(?who, ?p, ?years) from ntriples {
             resource: \"nowhere.nt\", format: (any, skip, any)
         } where ISIRI(?who), ISINTEGER(?years) .",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A `where` clause is checked against the import's columns.
#[test]
fn import_conditions_read_the_columns_the_import_names() {
    for (program, code) in [
        (
            "@import p(?a, ?b) from csv { resource: \"p.csv\" } where ?c > 1 .",
            codes::BINDING_VARIABLE_UNKNOWN,
        ),
        (
            "@import p(?a, ?b) from csv { resource: \"p.csv\", format: (any, skip) } \
             where ?b > 1 .",
            codes::CONDITION_ON_SKIPPED_COLUMN,
        ),
        (
            "@import p(?a) from csv { resource: \"p.csv\", format: (any, any) } \
             where ?a > 1 .",
            codes::IMPORT_COLUMN_COUNT,
        ),
        (
            "@import p(?a) from csv { resource: \"p.csv\" } where q(?a) .",
            codes::BINDINGS_ON_FORMAT,
        ),
        // The column variables are checked without a `where` clause too.
        (
            "@import p(?a) from csv { resource: \"p.csv\", format: (any, any) } .",
            codes::IMPORT_COLUMN_COUNT,
        ),
        (
            "@import p(?n, ?n) from csv { resource: \"p.csv\", format: (any, any) } \
             where ?n = alice .",
            codes::DUPLICATE_COLUMN_VARIABLE,
        ),
    ] {
        let problems = check(program);
        assert!(
            problems.iter().any(|problem| problem.code() == code),
            "{program}: {problems:?}"
        );
    }
}

/// An option is refused where it would be ignored, and a known option with a value of the
/// wrong kind is named as such.
#[test]
fn directive_options_are_refused_rather_than_ignored() {
    for (program, code) in [
        (
            "@import p from csv { resource: \"p.csv\", delimiter: \";\" } .",
            codes::UNKNOWN_OPTION,
        ),
        (
            "@export p to tsv { resource: \"p.tsv\", delimiter: \";\" } . p(1) .",
            codes::UNKNOWN_OPTION,
        ),
        (
            "@import p from csv { resource: \"p.csv\", ignore_headers: \"true\" } .",
            codes::OPTION_VALUE_TYPE,
        ),
        (
            "@import p from csv { resource: \"p.csv\", quoting: 1 } .",
            codes::OPTION_VALUE_TYPE,
        ),
        (
            "@import p from csv { resource: \"p.csv\", compression: gzip } .",
            codes::OPTION_VALUE_TYPE,
        ),
        // For a format that accepts a base, a base of the wrong type is named as such.
        (
            "@import p from turtle { resource: \"p.ttl\", base: 3 } .",
            codes::OPTION_VALUE_TYPE,
        ),
        // The generic RDF format has no resource name to pick a serialization by.
        (
            "@export p to rdf { } . p(<a>, <b>, <c>) .",
            codes::OPTION_MISSING,
        ),
        // The column formats of an export are counted before any row is written,
        // also for a predicate that holds none.
        (
            "@export p to csv { format: (int) } . p(?x, ?y) :- q(?x, ?y) .",
            codes::EXPORT_FORMAT_ARITY,
        ),
        // A column format is a keyword, never a value.
        (
            "@import p from csv { resource: \"p.csv\", format: \"int\" } .",
            codes::COLUMN_FORMAT_NOT_NAME,
        ),
        (
            "@import p from csv { resource: \"p.csv\", format: (int, \"int\") } .",
            codes::COLUMN_FORMAT_NOT_NAME,
        ),
        (
            "@import p from csv { resource: \"p.csv\", format: in } .",
            codes::UNKNOWN_OPTION_VALUE,
        ),
        // `on_error` takes one of its keywords.
        (
            "@import p from csv { resource: \"https://e/p.csv\", on_error: (warn, fail) } .",
            codes::UNKNOWN_OPTION_VALUE,
        ),
        (
            "@import p from csv { resource: \"https://e/p.csv\", on_error: \"warn\" } .",
            codes::UNKNOWN_OPTION_VALUE,
        ),
        // An RDF export takes no column formats.
        (
            "@export p to turtle { resource: \"p.ttl\", format: (iri, iri, iri) } . \
             p(<a>, <b>, <c>) .",
            codes::UNKNOWN_OPTION,
        ),
    ] {
        let problems = check(program);
        assert!(
            problems.iter().any(|problem| problem.code() == code),
            "{program}: {problems:?}"
        );
    }
}

/// An option that the format does not accept is refused as such, before its value is evaluated.
#[test]
fn an_option_that_the_format_does_not_accept_is_refused_before_its_value_is_evaluated() {
    for (program, code) in [
        (
            "@import p from dsv { resource: \"p.csv\", delimiter: 1/0 } .",
            codes::OPTION_UNEVALUABLE,
        ),
        (
            "@import p from csv { resource: \"p.csv\", delimiter: 1/0 } .",
            codes::UNKNOWN_OPTION,
        ),
        (
            "@import p from json { resource: \"p.json\", limit: 1/0 } .",
            codes::UNKNOWN_OPTION,
        ),
    ] {
        let codes: Vec<_> = check(program)
            .iter()
            .map(|problem| problem.code())
            .collect();
        assert_eq!(codes, [code], "{program}");
    }
}

/// A header name written as a bare name is sent as written, not resolved against the base,
/// and a header that HTTP cannot send is refused before any request is sent.
#[test]
fn request_headers_are_sent_as_written_or_refused() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@base <http://example.org/> .
@import p from csv {
    resource: \"http://example.org/p.csv\",
    http_headers: { Accept: \"text/csv\" }
} .
@output p .
",
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let Progress::Suspended(pending) = progress else {
        panic!("the run is suspended for the resource");
    };

    assert_eq!(engine.pending_requests(), pending);
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert!(
        pending[0]
            .request
            .headers
            .contains(&(String::from("Accept"), String::from("text/csv"))),
        "{pending:?}"
    );

    for (headers, code) in [
        ("{ \"Bad Name\": \"x\" }", codes::HEADER_NAME),
        ("{ 3: \"x\" }", codes::HEADER_NAME),
        ("{ Accept: \"caf\u{e9}\" }", codes::HEADER_VALUE),
        ("{ Accept: 1 }", codes::HEADER_VALUE),
    ] {
        let program = format!(
            "@import p from csv {{ resource: \"http://example.org/p.csv\", \
             http_headers: {headers} }} ."
        );
        let problems = check(&program);
        assert!(
            problems.iter().any(|problem| problem.code() == code),
            "{program}: {problems:?}"
        );
    }
}

/// A map of headers that a parameter gives has its bare keys sent as written too.
#[test]
fn request_headers_given_by_a_parameter_are_sent_as_written() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@parameter $headers = { Accept: \"text/csv\" } .
@import p from csv {
    resource: \"http://example.org/p.csv\",
    http_headers: $headers
} .
@output p .
",
        ))
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let progress = engine
        .start_reason()
        .unwrap_or_else(|problem| panic!("{problem:?}"));
    let Progress::Suspended(pending) = progress else {
        panic!("the run is suspended for the resource");
    };

    assert_eq!(pending.len(), 1, "{pending:?}");
    assert!(
        pending[0]
            .request
            .headers
            .contains(&(String::from("Accept"), String::from("text/csv"))),
        "{pending:?}"
    );
}

/// An import reads a resource registered with [register_resource](Engine::register_resource)
/// instead of the file of that name.
#[test]
fn registered_resources_shadow_the_filesystem() {
    // No `data.csv` exists on disk.
    let program = parse("@import p from csv { resource: \"data.csv\" } . q(?x) :- p(?x, ?y) .");
    let mut engine = Engine::new();
    engine
        .register_resource("data.csv", "a,1\nb,2\nc,3\n".as_bytes().to_vec())
        .expect("the engine has no program");
    engine
        .set_program(program)
        .expect("the import reads the bytes");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "q"), 3);
}

/// A diagnostic names only the rule's own variables,
/// since the columns that the normalization adds have no name a program could write.
#[test]
fn invented_columns_stay_out_of_diagnostics() {
    let program = parse("@declare p(x: string) . p(\"a\") . r(1) . q(?y) :- r(?y), p(?y + 1) .");
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    let reports: Vec<String> = engine
        .reports()
        .iter()
        .map(|report| format!("{report:?}"))
        .collect();
    assert!(
        reports.iter().any(|report| report.contains("never")),
        "{reports:?}"
    );
    assert!(
        reports.iter().all(|report| !report.contains('\u{0}')),
        "{reports:?}"
    );
}

/// The `columns` option names the header's columns, one name per format,
/// and the header that it reads is not skipped as well.
#[test]
fn the_columns_option_is_checked_against_the_other_options() {
    let import = |options: &str| {
        let problems = check(&format!(
            "@import p from csv {{ resource: \"p.csv\", {options} }} ."
        ));

        problems.first().map(Diagnostic::code)
    };

    assert_eq!(import("columns: (\"a\", \"b\")"), None);
    assert_eq!(
        import("columns: (\"a\", \"b\"), ignore_headers: true"),
        Some(codes::HEADER_OPTIONS)
    );
    assert_eq!(
        import("columns: (\"a\", \"b\"), format: (int)"),
        Some(codes::COLUMN_NAME_COUNT)
    );
    for names in ["(\"a\", \"a\")", "(\"a\", 1)", "true"] {
        assert_eq!(
            import(&format!("columns: {names}")),
            Some(codes::OPTION_VALUE_TYPE),
            "{names}"
        );
    }

    // An export without formats has one name per column of its predicate.
    let problems = check(
        "p(1, 2) .
         @export p to csv { resource: \"p.csv\", columns: (\"a\") } .",
    );
    assert_eq!(problems[0].code(), codes::COLUMN_NAME_COUNT, "{problems:?}");
}

/// An import whose header lacks a named column fails, and names the column and the resource.
#[test]
fn a_header_without_a_named_column_fails_the_import() {
    let (program, _) = Program::parse(
        "@import p from csv { resource: \"p.csv\", columns: (\"name\", \"age\") } . @output p .",
    );
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"name,years\nalice,30\n".to_vec())
        .expect("the engine has no program");
    let failure = engine
        .set_program(program)
        .map_err(one_error)
        .and_then(|()| engine.reason())
        .expect_err("the header has no `age`");

    assert_eq!(
        failure.code(),
        nemo_io::codes::HEADER_LACKS_COLUMN,
        "{failure:?}"
    );
    assert_eq!(failure.field("name"), Some("age"));
    assert_eq!(failure.field("resource"), Some("p.csv"));
}

/// A JSON import whose predicate has no known number of arguments takes that number from the
/// first record, so a first record that is not an array fails the import.
#[test]
fn a_json_import_of_unknown_arity_needs_an_array_as_its_first_record() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    std::fs::write(directory.join("person.json"), r#"[{"id": 1, "name": "a"}]"#)
        .expect("the temp file writes");

    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    let failure = engine
        .set_program(parse(
            "@import person from json { resource: \"person.json\" } . @output person .",
        ))
        .map_err(one_error)
        .and_then(|()| engine.reason())
        .expect_err("the first record is an object");

    assert_eq!(failure.code(), codes::RECORD_NOT_AN_ARRAY, "{failure:?}");
}

/// The `text` format only writes, so an import refuses it and points at `string`.
#[test]
fn the_text_format_is_refused_on_an_import() {
    let problems = check("@import p from csv { resource: \"p.csv\", format: (int, text) } .");
    assert_eq!(problems[0].code(), codes::WRITE_ONLY_FORMAT, "{problems:?}");
    assert!(
        problems[0]
            .hints()
            .iter()
            .any(|hint| hint.contains("`string`"))
    );

    let problems = check(
        "p(1, \"a\") .
         @export p to csv { resource: \"p.csv\", format: (int, text) } .",
    );
    assert!(problems.is_empty(), "{problems:?}");
}

/// A JSON directive takes `columns`, `format` and `path`, and checks them like any other:
/// one name per format, no format that only writes on an import,
/// and no `path` where the resource has one record per line.
#[test]
fn json_directives_check_their_options() {
    let import = |format: &str, options: &str| {
        let problems = check(&format!(
            "@import p from {format} {{ resource: \"p.{format}\", {options} }} ."
        ));

        problems.first().map(Diagnostic::code)
    };

    assert_eq!(
        import(
            "json",
            "path: \"/items\", columns: (\"a\", \"b\"), format: (int?, any)"
        ),
        None
    );
    assert_eq!(
        import("json", "columns: (\"a\", \"b\"), format: (int)"),
        Some(codes::COLUMN_NAME_COUNT)
    );
    assert_eq!(
        import("json", "format: (text)"),
        Some(codes::WRITE_ONLY_FORMAT)
    );
    assert_eq!(import("json", "path: 5"), Some(codes::OPTION_VALUE_TYPE));
    assert_eq!(import("jsonl", "limit: 2"), None);
    assert_eq!(
        import("jsonl", "path: \"/items\""),
        Some(codes::UNKNOWN_OPTION)
    );
}

/// A cell of delimiter-separated values is text, so `csv`, `tsv` and `dsv` refuse the `json`
/// format on imports and exports, with or without `?`, and point to `any`.
/// JSON takes `json` and `nemo` alike, and RDF statements take only `any` and `skip`.
#[test]
fn the_json_format_needs_json() {
    for directive in [
        "@import p from csv { resource: \"p.csv\", format: (int, json) } .",
        "@import p from tsv { resource: \"p.tsv\", format: (json?, int) } .",
        "@import p from dsv { resource: \"p.txt\", delimiter: \";\", format: json } .",
        "p(1, 2) . @export p to csv { resource: \"p.csv\", format: (int, json) } .",
    ] {
        let problems = check(directive);
        assert_eq!(
            problems.first().map(Diagnostic::code),
            Some(codes::JSON_ONLY_FORMAT),
            "{directive}: {problems:?}"
        );
        assert!(
            problems[0]
                .hints()
                .iter()
                .any(|hint| hint.contains("`any`")),
            "{directive}: {problems:?}"
        );
    }

    for directive in [
        "@import p from json { resource: \"p.json\", format: (json, nemo) } .",
        "@import p from jsonl { resource: \"p.jsonl\", format: (json?, nemo?) } .",
        "p(1, 2) . @export p to json { resource: \"p.json\", format: (json, nemo) } .",
    ] {
        let problems = check(directive);
        assert!(problems.is_empty(), "{directive}: {problems:?}");
    }

    let problems =
        check("@import g from ntriples { resource: \"g.nt\", format: (json, skip, any) } .");
    assert_eq!(
        problems.first().map(Diagnostic::code),
        Some(codes::TERM_COLUMN_FORMAT),
        "{problems:?}"
    );
}

/// Appends the ids of the nulls in a value, nested ones included, in order of occurrence.
fn null_ids(value: ValueRef<'_>, into: &mut Vec<u64>) {
    match value {
        ValueRef::Null(id) => into.push(id),
        ValueRef::Tuple(tuple) => tuple.elements().for_each(|element| null_ids(element, into)),
        ValueRef::Map(map) => {
            for (key, value) in map.pairs() {
                null_ids(key, into);
                null_ids(value, into);
            }
        }
        _ => {}
    }
}

/// Returns the ids of the nulls in some rows, nested ones included, in order of occurrence,
/// and checks that no null occurs twice.
fn distinct_nulls(rows: &[Vec<DataValue>]) -> Vec<u64> {
    let mut nulls = Vec::new();
    for value in rows.iter().flatten() {
        null_ids(value.as_ref(), &mut nulls);
    }
    let distinct: HashSet<u64> = nulls.iter().copied().collect();
    assert_eq!(distinct.len(), nulls.len(), "a null occurs twice: {rows:?}");

    nulls
}

/// The `json` format reads a JSON value as it is, also from a tool that knows nothing of Nemo:
/// an object is a map whatever its keys, an `@type` key included, and each `null` is a new
/// null at any depth, so every row is read and no two nulls are the same.
#[test]
fn the_json_format_reads_json_values_as_they_are() {
    let mut engine = load_resources(
        r#"@import person from json { resource: "people.json",
               columns: ("id", "data"), format: (int, json) } .
           @output person ."#,
        &[(
            "people.json",
            r#"[
                {"id": 1, "data": {"@type": "Person", "tags": ["a", null], "rating": 4.5}},
                {"id": 2, "data": {"@type": "Person", "address": {"city": null}}},
                {"id": 3, "data": null}
            ]"#,
        )],
    );
    assert!(engine.reports().is_empty(), "{:?}", engine.reports());

    let mut read = engine.rows("person").expect("registered");
    read.sort();
    let nulls = distinct_nulls(&read);
    assert_eq!(nulls.len(), 3, "{read:?}");

    // The pairs of a map are in the order of their keys, so the nulls are met in this order.
    let null = |index: usize| DataValue::null(nulls[index]);
    let map = |pairs: Vec<(&str, DataValue)>| {
        let pairs = pairs
            .into_iter()
            .map(|(key, value)| (DataValue::string(key), value));
        DataValue::map(MapValue::new(pairs).expect("the keys differ"))
    };
    let person = DataValue::string("Person");
    assert_eq!(
        read,
        vec![
            vec![
                DataValue::integer(1),
                map(vec![
                    ("@type", person.clone()),
                    ("rating", DataValue::double(4.5)),
                    (
                        "tags",
                        DataValue::tuple(TupleValue::new(vec![DataValue::string("a"), null(0)])),
                    ),
                ]),
            ],
            vec![
                DataValue::integer(2),
                map(vec![
                    ("@type", person),
                    ("address", map(vec![("city", null(1))])),
                ]),
            ],
            vec![DataValue::integer(3), null(2)],
        ]
    );
}

/// Under `any`, `null` and an absent key are new nulls, at any depth, so the import reads
/// every row. Under a format such as `string`, they are missing values that need a `?`,
/// and an array makes its row malformed.
#[test]
fn null_under_any_is_a_new_null() {
    let mut engine = load_resources(
        r#"@import loose from json { resource: "p.json",
               columns: ("id", "value"), format: (int, any) } .
           @import strict from json { resource: "p.json",
               columns: ("id", "value"), format: (int, string) } .
           @output loose, strict ."#,
        &[(
            "p.json",
            r#"[{"id": 1, "value": null}, {"id": 2}, {"id": 3, "value": [null]},
                {"id": 4, "value": "x"}]"#,
        )],
    );

    let loose = engine.rows("loose").expect("registered");
    assert_eq!(loose.len(), 4, "{loose:?}");
    assert_eq!(distinct_nulls(&loose).len(), 3, "{loose:?}");

    assert_eq!(rows(&mut engine, "strict"), ["4,\"x\""]);
    assert_eq!(reported_count(&engine, codes::MISSING_VALUE_ROWS), Some(2));
    assert_eq!(reported_count(&engine, codes::MALFORMED_ROWS), Some(1));
}

/// A column with a format other than `any` and `json` reads the text of its cell as it reads a
/// cell of a CSV file: the content of a JSON string, or the spelling of a number or a boolean.
/// So the first two records are one fact, and an array makes its row malformed.
#[test]
fn typed_json_columns_read_strings_and_numbers_alike() {
    let mut engine = load_resources(
        r#"@import offer from json { resource: "offers.json",
               format: (decimal, double, string, bool) } .
           @output offer ."#,
        &[(
            "offers.json",
            r#"[["19.99", "INF", 5, "true"],
                [19.99, "INF", "5", true],
                [[19, 99], "INF", "5", true]]"#,
        )],
    );
    assert_eq!(
        engine.rows("offer").expect("registered"),
        vec![vec![
            DataValue::decimal_from_lexical("19.99").expect("it is a decimal"),
            DataValue::double(f64::INFINITY),
            DataValue::string("5"),
            DataValue::boolean(true),
        ]]
    );
    assert_eq!(reported_count(&engine, codes::MALFORMED_ROWS), Some(1));
}

/// In JSON, the `nemo` format reads a string, a number or a boolean as one term in Nemo's
/// syntax, and writes each value as a string in that syntax,
/// so it reads and writes values that JSON lacks, such as IRIs and labeled tuples.
#[test]
fn the_nemo_format_reads_and_writes_terms_in_json() {
    let mut engine = load_resources(
        r#"@import p from json { resource: "p.json", format: (nemo, nemo) } .
           @export p to json { resource: "out.json", format: (nemo, nemo) } ."#,
        &[(
            "p.json",
            r#"[["<http://example.org/a>", "point(1, 2)"], ["\"hallo\"@de", 5]]"#,
        )],
    );
    assert_eq!(
        rows(&mut engine, "p"),
        ["\"hallo\"@de,5", "<http://example.org/a>,point(1, 2)"]
    );

    let spec = engine.export_specs()[0].clone();
    let written = String::from_utf8(engine.export_bytes(&spec).expect("the export writes"))
        .expect("JSON is text");
    for record in [
        r#"["<http://example.org/a>", "point(1, 2)"]"#,
        r#"["\"hallo\"@de", "5"]"#,
    ] {
        assert!(written.contains(record), "{record} in {written}");
    }
}

/// A `json` column holds the kinds of values that JSON has: strings, booleans, integers,
/// doubles, tuples, maps and nulls. A declaration that leaves out one of them is refused,
/// and one that allows them all is accepted.
#[test]
fn json_columns_are_typed_by_the_kinds_of_json_values() {
    let source = |declared: &str| {
        format!(
            "@declare j(id: int, data: {declared}) .
             @import j from json {{ resource: \"data.json\", format: (int, json) }} .
             @output j ."
        )
    };

    for narrower in ["map", "string | bool | int | double | tuple | map"] {
        let problems = check(&source(narrower));
        assert_eq!(problems.len(), 1, "{narrower}: {problems:?}");
        assert_eq!(
            problems[0].code(),
            codes::IMPORT_OUTSIDE_DECLARATION,
            "{narrower}: {problems:?}"
        );
    }

    let problems = check(&source("string | bool | int | double | tuple | map | null"));
    assert!(problems.is_empty(), "{problems:?}");
}

/// A program that names the column format `term` is pointed to `any`.
#[test]
fn the_column_format_term_is_pointed_to_any() {
    for (format, hint) in [("term", "write `any`"), ("term?", "write `any?`")] {
        let problems = check(&format!(
            "@import p from csv {{ resource: \"p.csv\", format: (int, {format}) }} ."
        ));
        assert_eq!(
            problems[0].code(),
            codes::UNKNOWN_OPTION_VALUE,
            "{problems:?}"
        );
        assert!(
            problems[0].hints()[0].starts_with(hint),
            "{format}: {problems:?}"
        );
    }
}

/// The imports of one document agree on its blank nodes, also when a failed run read only the
/// first of them.
#[test]
fn imports_of_one_document_agree_on_its_blank_nodes_across_a_failed_run() {
    const SOURCE: &str = r#"@import a from ntriples { resource: "g.nt" } .
@import x from ntriples { resource: "x.nt" } .
@import b from ntriples { resource: "g.nt" } .
same(?s) :- a(?s, ?p, ?o), b(?s, ?p, ?o) .
@output same, x ."#;
    const GRAPH: &[u8] = b"_:n <http://x/p> <http://x/o> .\n";

    let mut before = Engine::new();
    before
        .register_resource("g.nt", GRAPH.to_vec())
        .expect("the engine has no program");
    before
        .register_resource("x.nt", Vec::<u8>::new())
        .expect("the engine has no program");
    before
        .set_program(parse(SOURCE))
        .expect("the program is set");
    before.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut before, "same"), 1);

    let mut engine = Engine::new();
    engine
        .register_resource("g.nt", GRAPH.to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(SOURCE))
        .expect("the program is set");
    engine
        .reason()
        .expect_err("x.nt is neither registered nor a file");
    engine
        .register_resource("x.nt", Vec::<u8>::new())
        .expect("no run is suspended");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        count(&mut engine, "same"),
        count(&mut before, "same"),
        "`a` and `b` read the same blank node"
    );
}

/// An import of standard input that is read a second time warns that standard input was read
/// already, and gets no rows.
///
/// The test runs again as a child process, which reads the standard input that it is given.
#[test]
fn an_import_of_standard_input_read_again_warns() {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };

    const CHILD: &str = "NEMO_TEST_STANDARD_INPUT";
    const NAME: &str = "imports::an_import_of_standard_input_read_again_warns";
    if std::env::var_os(CHILD).is_none() {
        let mut child = Command::new(std::env::current_exe().expect("the test has its binary"))
            .args([NAME, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the test runs as a child");
        child
            .stdin
            .take()
            .expect("standard input is piped")
            .write_all(b"1\n2\n")
            .expect("the child takes its input");
        let output = child.wait_with_output().expect("the child ends");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
        return;
    }

    let mut engine = Engine::new();
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "" } . @output p ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "p"), 2);

    engine
        .set_program(parse(
            r#"@import p from csv { resource: "", limit: 1 } . @output p ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "p"), 0);
    let warnings = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::STDIN_READ_AGAIN)
        .count();
    assert_eq!(warnings, 1);
}

/// A row for which the condition of an import cannot be evaluated is left out,
/// with a warning that stays while the rows of the import do.
#[test]
fn an_import_warns_about_the_rows_that_its_condition_fails_for() {
    let warnings = |engine: &Engine| -> Vec<String> {
        engine
            .reports()
            .iter()
            .filter(|report| report.code() == codes::DROPPED_DERIVATIONS)
            .map(|report| report.message().to_owned())
            .collect()
    };
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"5\n\"\"\"abc\"\"\"\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@parameter $limit: int = 5 .
               @import p(?a) from csv { resource: "p.csv" } where STRLEN(?a) > 1 .
               limit($limit) .
               @output p, limit ."#,
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["\"abc\""]);
    assert_eq!(warnings(&engine).len(), 1, "{:?}", engine.reports());

    engine
        .set_parameter("limit", 0)
        .expect("the program takes the value");
    assert_eq!(warnings(&engine).len(), 1, "{:?}", engine.reports());
}

/// Bytes registered under the empty name are read in place of standard input,
/// which is left for the next import that reads it.
///
/// The test runs again as a child process, which reads the standard input that it is given.
#[test]
fn bytes_registered_for_standard_input_leave_it_unread() {
    use std::{
        io::Write,
        process::{Command, Stdio},
    };

    const CHILD: &str = "NEMO_TEST_REGISTERED_STANDARD_INPUT";
    const NAME: &str = "imports::bytes_registered_for_standard_input_leave_it_unread";
    const SOURCE: &str = r#"@import p from csv { resource: "", format: (int) } . @output p ."#;
    if std::env::var_os(CHILD).is_none() {
        let mut child = Command::new(std::env::current_exe().expect("the test has its binary"))
            .args([NAME, "--exact", "--nocapture"])
            .env(CHILD, "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("the test runs as a child");
        child
            .stdin
            .take()
            .expect("standard input is piped")
            .write_all(b"8\n9\n")
            .expect("the child takes its input");
        let output = child.wait_with_output().expect("the child ends");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}");
        assert!(stdout.contains("1 passed"), "{stdout}");
        return;
    }

    let mut registered = Engine::new();
    registered
        .register_resource("", b"1\n".to_vec())
        .expect("the engine has no program");
    registered
        .set_program(parse(SOURCE))
        .expect("the program is set");
    registered.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut registered, "p"), ["1"]);

    let mut engine = Engine::new();
    engine
        .set_program(parse(SOURCE))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(rows(&mut engine, "p"), ["8", "9"]);
}
