//! The programs that answer node queries.

use super::*;

use nemo_physical::diagnostics::Code;

use crate::engine::staging::QueryProgram;

/// A query program that its validation refuses is a bug of the program's writer.
/// The query returns it as an internal error, and the loaded program stays as it was.
#[test]
fn a_refused_query_program_is_an_internal_error() {
    let mut engine = run("p(1) . q(?x) :- p(?x) .");
    let program = QueryProgram {
        statements: parse("r(_) :- p(?x) .").statements,
        stored: vec![String::from("p")],
        inputs: Vec::new(),
    };

    let problem = engine
        .run_query_program(program, &[])
        .expect_err("the program is refused");
    assert_eq!(problem.code(), Code::INTERNAL, "{problem:?}");
    assert_eq!(count(&mut engine, "q"), 1);
}
