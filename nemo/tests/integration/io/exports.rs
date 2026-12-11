//! RDF exports: the column count the format takes, the rows without an RDF form,
//! and the export of a predicate that the program does not export.

use nemo::{
    codes,
    engine::Engine,
    model::Program,
    values::{FileFormat, RdfVariant},
};

use super::run;
use crate::common::one_error;

/// An RDF export of a predicate with the wrong arity is an error at
/// load, naming the number of columns the format takes.
#[test]
fn rdf_exports_check_the_column_count() {
    let source = "p(1, 2) .\n@export p to ntriples .\n";
    let (program, diagnostics) = Program::parse(source);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    let mut engine = Engine::new();
    let problem = one_error(
        engine
            .set_program(program)
            .expect_err("two columns are no triple"),
    );
    assert_eq!(problem.code(), codes::RDF_EXPORT_ARITY, "{problem:?}");
    assert_eq!(problem.field("columns"), Some("3"));
    assert_eq!(problem.field("arity"), Some("2"));
}

/// A row without an RDF form is dropped and counted, never silently.
#[test]
fn rdf_exports_count_dropped_rows() {
    let mut engine = run(r#"t(<http://example.org/a>, <http://example.org/p>, 1) .
t("no subject", <http://example.org/p>, 2) .
@export t to ntriples .
"#);
    let specs = engine.export_specs().to_vec();
    let bytes = engine.export_bytes(&specs[0]).expect("the export writes");
    let text = String::from_utf8(bytes).expect("text");
    assert_eq!(text.lines().count(), 1, "one row has an RDF form: {text}");
    assert!(
        engine
            .reports()
            .iter()
            .any(|report| report.code() == codes::EXPORT_DROPPED),
        "the dropped row is reported: {:?}",
        engine.reports()
    );
}

/// The export of a predicate in an RDF format abbreviates IRIs by the program's prefixes,
/// as an export that the program declares does,
/// and a format that cannot do without an option gives no export.
#[test]
fn a_predicate_exports_in_a_format_without_a_directive() {
    let mut engine =
        run("@prefix ex: <http://example.org/> .\nknows(ex:ann, ex:knows, ex:bob) .\n");
    let spec = engine
        .export_spec("knows", FileFormat::Rdf(Some(RdfVariant::Turtle)))
        .expect("Turtle needs no option");
    assert_eq!(spec.file_name(), "knows.ttl");
    let bytes = engine.export_bytes(&spec).expect("the export writes");
    let text = String::from_utf8(bytes).expect("text");
    assert!(text.contains("@prefix ex: <http://example.org/>"), "{text}");
    assert!(text.contains("ex:ann ex:knows ex:bob"), "{text}");

    for (format, code) in [
        (FileFormat::Dsv, codes::OPTION_MISSING),
        (FileFormat::Rdf(None), codes::OPTION_MISSING),
        (FileFormat::Sparql, codes::UNSUPPORTED),
    ] {
        let problem = engine
            .export_spec("knows", format)
            .expect_err("the format needs what no option gives");
        assert_eq!(problem.code(), code, "{format}: {problem:?}");
    }
}
