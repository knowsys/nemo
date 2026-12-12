//! Parquet through Arrow: the round trip through the engine, pruned and filtered imports, the
//! values an import's columns hold, and the compression the format refuses.

use nemo::{
    codes,
    engine::Engine,
    model::Program,
    trace::query::{QueryChildren, TableEntriesForTreeNodesQuery},
};
use nemo_physical::value::{DataValue, ValueDomain};

use crate::common::{TempDirectory, one_error, parse, set_and_reason};

use super::run;

/// Parquet exports write through Arrow and read back through the Parquet import,
/// the full engine cycle.
#[test]
fn parquet_round_trips_through_the_engine() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run(r#"p(1, "alpha") .
p(2, "beta") .
@export p to parquet .
"#);
    engine.export(directory).expect("the export writes");
    let file = directory.join("p.parquet");
    assert!(file.exists(), "the conventional name is predicate.parquet");

    let mut reader = Engine::new();
    let source = r#"@import q from parquet { resource: "p.parquet" } . @output q ."#;
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    set_and_reason(&mut reader, program).expect("the file reads back");
    reader.reason().expect("nothing to derive");
    let mut rows = reader.rows("q").expect("the predicate loaded");
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![DataValue::integer(1), DataValue::string("alpha")],
            vec![DataValue::integer(2), DataValue::string("beta")],
        ]
    );
}

/// A Parquet export reads back as the same values: an IRI and a string with the same text stay
/// apart, a column of several kinds keeps the kind of each value, and a null in two places is
/// read back as one null.
#[test]
fn parquet_exports_read_back_as_the_same_values() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run(r#"p(<http://example.org/a>, "http://example.org/a", 1) .
p(<http://example.org/b>, "b", "two") .
s(!n) :- p(?x, "b", ?k) .
u(?n, ?n) :- s(?n) .
@export p to parquet .
@export u to parquet .
"#);
    engine.export(directory).expect("the export writes");

    let mut reader = Engine::new();
    let program = parse(
        r#"@import q from parquet { resource: "p.parquet" } .
@import v from parquet { resource: "u.parquet" } .
@output q .
@output v ."#,
    );
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    set_and_reason(&mut reader, program).expect("the files read back");
    reader.reason().expect("nothing to derive");

    let mut rows = reader.rows("q").expect("the predicate loaded");
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![
                DataValue::iri("http://example.org/a"),
                DataValue::string("http://example.org/a"),
                DataValue::integer(1),
            ],
            vec![
                DataValue::iri("http://example.org/b"),
                DataValue::string("b"),
                DataValue::string("two"),
            ],
        ]
    );

    let nulls = reader.rows("v").expect("the predicate loaded");
    assert_eq!(nulls.len(), 1);
    assert_eq!(nulls[0][0].domain(), ValueDomain::Null);
    assert_eq!(nulls[0][0], nulls[0][1]);
}

/// A Parquet import delivers only the columns the rules read,
/// the dropped ones not even read from the file, and only the rows they can use.
#[test]
fn parquet_imports_prune_and_filter() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run(r#"p(1, "alpha", 10) .
p(2, "beta", 20) .
p(3, "gamma", 20) .
@export p to parquet .
"#);
    engine.export(directory).expect("the export writes");

    let mut reader = Engine::new();
    let program = parse(
        r#"@import q from parquet { resource: "p.parquet" } .
big(?n) :- q(?id, ?name, ?n), ?n > 15 .
@output big ."#,
    );
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    set_and_reason(&mut reader, program).expect("the file reads back");
    reader.reason().expect("the rule derives");
    assert!(
        crate::common::arities(&reader).contains(&(String::from("q"), 3)),
        "the predicate is listed at its written width"
    );

    // Only the number column is delivered, and only the rows above the
    // threshold.
    assert_eq!(
        reader
            .rows("q")
            .map_err(|refusal| refusal.message().to_owned()),
        Err(String::from(
            "`q` is not kept in full: arguments 1 and 2 are left out, and only the facts \
             that the rules can use are kept"
        ))
    );
    assert_eq!(
        reader.rows("big").expect("the rule derives"),
        vec![vec![DataValue::integer(20)]]
    );
}

/// A Parquet import's columns hold any value, since the file's schema is read only with
/// the file, so its columns can be declared only as `any`, or as what conditions establish.
#[test]
fn parquet_imports_hold_any_value() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run(r#"p(1, "alpha") .
p(2, "beta") .
@export p to parquet .
"#);
    engine.export(directory).expect("the export writes");

    let mut reader = Engine::new();
    let program = parse(
        r#"@declare q(n: int, s: string) .
@import q from parquet { resource: "p.parquet" } .
@output q ."#,
    );
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    let refusal = set_and_reason(&mut reader, program)
        .expect_err("the columns are not shown to be integers and strings");
    assert_eq!(refusal.code(), codes::IMPORT_OUTSIDE_DECLARATION);

    let mut reader = Engine::new();
    let program = parse(
        r#"@declare q(n: any, s: any) .
@import q from parquet { resource: "p.parquet" } .
@output q ."#,
    );
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    set_and_reason(&mut reader, program).expect("the file reads back");
    assert_eq!(reader.rows("q").expect("registered").len(), 2);
    assert!(reader.reports().is_empty(), "{:?}", reader.reports());

    // Conditions on the import narrow its columns to what is declared.
    let mut reader = Engine::new();
    let program = parse(
        r#"@declare q(n: int, s: string) .
@import q(?n, ?s) from parquet { resource: "p.parquet" } where ISINTEGER(?n), ISSTRING(?s) .
@output q ."#,
    );
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    set_and_reason(&mut reader, program).expect("the conditions establish the declared types");
    assert_eq!(reader.rows("q").expect("registered").len(), 2);
}

/// A gzip request on a Parquet export is an error, since the format compresses internally.
#[test]
fn parquet_rejects_stream_compression() {
    let source = "p(1) .\n@export p to parquet { compression: \"gzip\" } .\n";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut engine = Engine::new();
    let problem = one_error(
        engine
            .set_program(program)
            .expect_err("parquet compresses itself"),
    );
    assert_eq!(problem.code(), codes::UNKNOWN_OPTION, "{problem:?}");
    assert_eq!(problem.field("option"), Some("compression"));
    assert_eq!(problem.field("format"), Some("parquet"));
}

/// Column variables fix the predicate's number of columns, which the file must have.
#[test]
fn named_columns_are_counted_against_the_file() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run("p(1, \"alpha\") .\n@export p to parquet .\n");
    engine.export(directory).expect("the export writes");

    let mut reader = Engine::new();
    let program = parse(r#"@import q(?n) from parquet { resource: "p.parquet" } . @output q ."#);
    reader
        .set_import_directory(directory)
        .expect("the engine has no program");
    let problem = set_and_reason(&mut reader, program).expect_err("the file has two columns");
    assert_eq!(problem.code(), codes::PARQUET_ARITY, "{problem:?}");
    assert_eq!(
        (problem.field("columns"), problem.field("arity")),
        (Some("2"), Some("1"))
    );
}

/// A file with another number of columns than its predicate is refused with the same error,
/// whether the transformations name the import's columns or not.
#[test]
fn a_file_of_another_width_is_refused_alike_when_a_transformation_names_its_columns() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run("p(1, \"alpha\") .\n@export p to parquet .\n");
    engine.export(directory).expect("the export writes");

    for retained in [false, true] {
        let mut reader = Engine::new();
        if retained {
            reader
                .keep_import_columns()
                .expect("the engine has no program");
        }
        let program = parse(
            r#"@import q from parquet { resource: "p.parquet" } .
r(?a) :- q(?a, ?b, 5) .
@output r ."#,
        );
        reader
            .set_import_directory(directory)
            .expect("the engine has no program");
        let problem = set_and_reason(&mut reader, program).expect_err("the file has two columns");
        assert_eq!(problem.code(), codes::PARQUET_ARITY, "{problem:?}");
    }
}

/// A node query that reads an import again reports the import's problem under the predicate
/// as written, though the query derives the predicate again under a name of its own.
#[test]
fn a_node_query_names_the_written_predicate_of_an_import_it_reads_again() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut writer = run("p(1, \"alpha\") . p(2, \"beta\") .
@export p to parquet .
");
    writer.export(directory).expect("the export writes");

    // The rule's condition narrows the import, so a query reads it again.
    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@import q from parquet { resource: \"p.parquet\" } .
             r(?a) :- q(?a, \"alpha\") .
             @output r .",
        ))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let mut writer = run("p(1, \"alpha\", 3) .
@export p to parquet .
");
    writer.export(directory).expect("the export writes");
    let problem = engine
        .table_entries_for_tree_nodes(TableEntriesForTreeNodesQuery {
            predicate: "r".into(),
            table_entries: None,
            child_information: Some(QueryChildren {
                rule: 1,
                head_index: 0,
                children: Vec::new(),
            }),
        })
        .expect_err("the file has three columns now");
    assert_eq!(problem.code(), codes::PARQUET_ARITY, "{problem:?}");
    assert_eq!(problem.field("predicate"), Some("q"));
    assert_eq!(
        problem.message(),
        format!(
            "`{}` has 3 columns, but `q` has 2 arguments",
            directory.join("p.parquet").display()
        )
    );
}

/// Writes the Parquet file of two rows and returns its bytes.
fn parquet_bytes() -> Vec<u8> {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let mut engine = run("p(1, \"alpha\") .\np(2, \"beta\") .\n@export p to parquet .\n");
    engine.export(directory).expect("the export writes");
    std::fs::read(directory.join("p.parquet")).expect("the file was written")
}

/// A Parquet import reads the bytes registered under its resource,
/// whether they are registered before or after the program is set.
#[test]
fn a_parquet_import_reads_registered_bytes() {
    let bytes = parquet_bytes();
    let source = r#"@import q from parquet { resource: "q.parquet" } . @output q ."#;

    let mut before = Engine::new();
    before
        .register_resource("q.parquet", bytes.clone())
        .expect("the engine has no program");
    before
        .set_program(parse(source))
        .expect("the program is set");
    before.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(before.rows("q").expect("q is imported").len(), 2);

    let mut after = Engine::new();
    after
        .set_program(parse(source))
        .expect("the program is set");
    after
        .register_resource("q.parquet", bytes)
        .expect("no run is suspended");
    after.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(after.rows("q").expect("q is imported").len(), 2);
}

/// A Parquet import reads a remote resource, whose schema gives the number of columns.
#[cfg(feature = "http")]
#[test]
fn a_parquet_import_reads_a_remote_resource() {
    use std::{
        io::{Read, Write},
        net::TcpListener,
    };

    let bytes = parquet_bytes();
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port is free");
    let address = listener.local_addr().expect("the port is known");
    std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let mut request = Vec::new();
        let mut buffer = [0u8; 4096];
        while !request.windows(4).any(|window| window == b"\r\n\r\n") {
            match stream.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(count) => request.extend_from_slice(&buffer[..count]),
            }
        }
        let head = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            bytes.len()
        );
        stream.write_all(head.as_bytes()).ok();
        stream.write_all(&bytes).ok();
    });

    let mut engine = Engine::new();
    engine
        .set_program(parse(&format!(
            r#"@import q from parquet {{ resource: "http://{address}/q.parquet" }} . @output q ."#
        )))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        engine.rows("q").expect("q is imported"),
        vec![
            vec![DataValue::integer(1), DataValue::string("alpha")],
            vec![DataValue::integer(2), DataValue::string("beta")],
        ]
    );
}
