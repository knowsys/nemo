//! Changing a reasoned engine: new rows, new statements, and a replaced program.
//!
//! Usage: `cargo run -p nemo --example incremental`

use nemo::{engine::Engine, values::DataValue};

/// A task is ready unless it is blocked, and it is blocked while a task it needs is not done.
/// The tasks that are done are an `@input`, whose rows the example gives in code.
const PROGRAM: &str = "
    @input done .
    task(build) . task(test) . task(deploy) .
    needs(test, build) . needs(deploy, test) .
    blocked(?task) :- needs(?task, ?other), ~done(?other) .
    ready(?task) :- task(?task), ~blocked(?task) .
";

/// One more task, and a rule over what the program's rules derive.
const ADDITION: &str = "
    task(release) . needs(release, deploy) .
    awaited(?task) :- ready(?task), needs(?next, ?task) .
";

/// The program again, with a fact added and without the addition.
const REPLACEMENT: &str = "
    @input done .
    task(build) . task(test) . task(deploy) .
    needs(test, build) . needs(deploy, test) .
    blocked(deploy) .
    blocked(?task) :- needs(?task, ?other), ~done(?other) .
    ready(?task) :- task(?task), ~blocked(?task) .
";

/// Returns the first column of a predicate's rows in term syntax, sorted.
fn names(engine: &mut Engine, predicate: &str) -> String {
    let rows = engine
        .rows(predicate)
        .expect("the program has the predicate");
    let mut names: Vec<String> = rows.iter().map(|row| row[0].to_string()).collect();
    names.sort();
    names.join(", ")
}

fn main() {
    let mut engine = Engine::new();
    engine
        .set_program_text("tasks.rls", PROGRAM)
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    println!("ready at first: {}", names(&mut engine, "ready"));

    // Rows given through `add_rows` are new facts. `done` is read under a negation, so the next run
    // drops the conclusions that depended on it and derives them again:
    // `blocked(test)` goes, and `ready(test)` comes.
    engine
        .add_rows("done", [vec![DataValue::iri("build")]])
        .expect("the program reads `done`");
    println!(
        "at the fixpoint after the import: {}",
        engine.is_at_fixpoint()
    );
    engine.reason().expect("reasoning continues");
    println!("ready once build is done: {}", names(&mut engine, "ready"));

    // To add statements, a copy of the engine's program is set with them.
    // Everything stored is kept, and the next run continues from it.
    let mut program = engine.program().cloned().expect("the engine has a program");
    let (more, problems) = engine
        .parse_program_text("more.rls", ADDITION)
        .expect("the text is small");
    assert!(problems.is_empty(), "the text parses");
    program.statements.extend(more.statements);
    engine.set_program(program).expect("the program is set");
    engine.reason().expect("reasoning continues");
    println!("awaited: {}", names(&mut engine, "awaited"));

    // A program without some of the statements retracts them.
    // The engine keeps what the change does not affect: `task` and `needs` lose facts, so they are
    // stored anew, while `done` keeps the rows given to it.
    // The next run drops the derived facts that no longer hold, and derives what is missing.
    engine
        .set_program_text("tasks.rls", REPLACEMENT)
        .expect("the replacement is set");
    engine.reason().expect("reasoning continues");
    println!(
        "ready after the replacement: {}",
        names(&mut engine, "ready")
    );
    println!(
        "awaited is gone: {}, done is kept: {} row",
        engine.predicate("awaited").is_none(),
        engine.row_count("done").expect("the program reads `done`")
    );
    println!(
        "{} input and {} derived facts, and {} warnings along the way",
        engine.input_fact_count(),
        engine.derived_fact_count(),
        engine.reports().len()
    );
}
