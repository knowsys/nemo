//! What the engine leaves of an import's table: pruned columns and pushed filters.

use super::*;

/// An import column that no rule reads is not stored, unless the engine retains imports,
/// which still leaves out the rows that no rule can use.
#[test]
fn unread_import_columns_prune_unless_retained() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_prune.csv");
    std::fs::write(
        &path,
        "1,x,10
2,y,20
2,z,20
3,w,1
",
    )
    .expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_engine_prune.csv\", format: (int,string,int)} .
q(?a) :- p(?a, _, ?b), ?b > 5 .
@output q .
";

    // No rule reads the string column, so the stored table leaves it
    // out, and the two rows that differ only there become one.
    let program = parse(source);
    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), (2, 2));
    assert_eq!(count(&mut engine, "q"), 2);

    // With imports retained, the same program keeps the written width,
    // and the row that no rule can use is still left out.
    let (program, _) = Program::parse(source);
    let mut engine = Engine::new();
    engine
        .keep_import_columns()
        .expect("the engine has no program");
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), (3, 3));
    assert_eq!(
        engine.rows("p").map_err(|refusal| refusal.hints().to_vec()),
        Err(vec![String::from(
            "declare it `@output`, or have the engine keep it and reason again"
        )])
    );
}

/// Keeping every column of the imports after the program is set stores what it stores when
/// it is called before, once the next run has read the import again,
/// and an extension keeps the columns too.
#[test]
fn retaining_import_columns_takes_effect_at_once() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    std::fs::write(
        directory.join("nemo_engine_retain.csv"),
        "1,x,10
2,y,20
2,z,20
",
    )
    .expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_engine_retain.csv\", format: (int,string,int)} .
q(?a) :- p(?a, _, ?b) .
@output q .
";

    let mut before = Engine::new();
    before
        .keep_import_columns()
        .expect("the engine has no program");
    before
        .set_import_directory(directory)
        .expect("the engine has no program");
    before
        .set_program(parse(source))
        .expect("the program is set");
    before.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&before, "p"), (3, 3));

    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine
        .set_program(parse(source))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), (2, 1));

    engine
        .keep_import_columns()
        .expect("the program keeps every column");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), stored(&before, "p"));
    assert_eq!(count(&mut engine, "q"), count(&mut before, "q"));

    engine
        .extend_program(parse("r(?b) :- p(_, _, ?b) . @output r ."))
        .expect("the program extends");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), (3, 3));
}

/// An import that the engine is told to keep is kept in full, though its rules read only
/// part of it, and stays whole when an extension adds a rule that reads less.
#[test]
fn kept_imports_are_stored_whole() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_kept.csv");
    std::fs::write(&path, "1,x,10\n2,y,20\n2,z,20\n3,w,1\n").expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_engine_kept.csv\", format: (int,string,int)} .
q(?a) :- p(?a, _, ?b), ?b > 5 .
@output q .
";
    let load = |selection: PredicateSelection| {
        let mut engine = Engine::new();
        engine
            .keep_predicates(selection)
            .expect("no program is loaded");
        engine
            .set_import_directory(directory)
            .expect("the engine has no program");
        engine
            .set_program(parse(source))
            .expect("the program loads");
        engine.reason().expect("reasoning reaches the fixpoint");
        engine
    };

    let mut engine = load(PredicateSelection::Named(vec![String::from("p")]));
    assert_eq!(count(&mut engine, "p"), 4);
    assert_eq!(count(&mut engine, "q"), 2);
    engine
        .extend_program(parse("r(?a) :- p(?a, _, 20) . @output r ."))
        .expect("the extension loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(count(&mut engine, "p"), 4, "the extension keeps p whole");
    assert_eq!(count(&mut engine, "r"), 1);

    let mut engine = load(PredicateSelection::Extensional);
    assert_eq!(count(&mut engine, "p"), 4);

    // Only the intensional predicates are kept, so the import is still pruned and filtered.
    let engine = load(PredicateSelection::Intensional);
    assert_eq!(stored(&engine, "p"), (2, 2));
}

/// A universal variable that the rule uses nowhere else reads nothing, like `_`,
/// so its column is not stored.
#[test]
fn named_unused_variables_prune_like_anonymous_ones() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_prune_named.csv");
    std::fs::write(&path, "1,x,10\n2,y,20\n2,z,20\n").expect("the temp file writes");
    let source =
        "@import p from csv{resource: \"nemo_engine_prune_named.csv\", format: (int,string,int)} .
q(?a) :- p(?a, ?label, ?b), ?b > 5 .
@output q .
";
    let program = parse(source);
    let mut engine = Engine::new();
    engine
        .set_import_directory(directory)
        .expect("the engine has no program");
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(stored(&engine, "p"), (2, 2), "the label column is gone");
    assert_eq!(count(&mut engine, "q"), 2);
    assert!(
        arities(&engine).contains(&(String::from("p"), 3)),
        "the listed arity is the written one"
    );
    assert_eq!(
        engine
            .rows("p")
            .map_err(|refusal| refusal.message().to_owned()),
        Err(String::from(
            "`p` is not kept in full: argument 2 is left out, and only the facts that the \
             rules can use are kept"
        ))
    );
}

/// If every rule that reads an imported predicate constrains it,
/// by a constant in the atom or by comparisons on its variables,
/// the import stores only the rows that some rule can use.
///
/// One rule that reads the predicate without a constraint keeps every row.
#[test]
fn constrained_readers_push_their_filter_into_the_import() {
    let temporary = TempDirectory::new();
    let directory = temporary.path();
    let path = directory.join("nemo_engine_filter.csv");
    std::fs::write(&path, "1,5\n2,7\n3,20\n4,5\n5,1\n").expect("the temp file writes");
    let load = |source: &str| {
        let program = parse(source);
        let mut engine = Engine::new();
        engine
            .set_import_directory(directory)
            .expect("the engine has no program");
        engine.set_program(program).expect("the program loads");
        engine.reason().expect("reasoning reaches the fixpoint");
        engine
    };
    let import = "@import p from csv{resource: \"nemo_engine_filter.csv\", format: (int,int)} .";

    let mut engine = load(&format!(
        "{import}
q(?a) :- p(?a, 5) .
r(?a) :- p(?a, ?v), ?v > 10, ?v < 100 .
@output q, r ."
    ));
    assert_eq!(
        stored(&engine, "p").0,
        3,
        "rows with 5, or between 10 and 100"
    );
    assert_eq!(count(&mut engine, "q"), 2);
    assert_eq!(count(&mut engine, "r"), 1);

    let mut engine = load(&format!(
        "{import}
q(?a) :- p(?a, 5) .
s(?a, ?v) :- p(?a, ?v) .
@output q, s ."
    ));
    assert_eq!(
        count(&mut engine, "p"),
        5,
        "an unconstrained reader keeps every row"
    );

    // A comparison constrains its column wherever else the variable
    // occurs, since no match escapes a body condition.
    let mut engine = load(&format!(
        "{import}
t(?v) :- p(?a, ?v), ?v > 10, ?a > 2 .
@output t ."
    ));
    assert_eq!(stored(&engine, "p").0, 1, "both columns constrain");
    assert_eq!(rows(&mut engine, "t"), vec![vec![String::from("20")]]);

    // The rule draws once per row, and a copy of the comparison in the import would draw
    // again.
    let mut engine = load(&format!(
        "{import}
u(?a) :- p(?a, ?v), ?v < RAND() .
@output u ."
    ));
    assert_eq!(
        stored(&engine, "p").0,
        5,
        "a nondeterministic comparison stays in the rule"
    );
    assert_eq!(count(&mut engine, "u"), 0);
}

/// RDF and JSON imports, too, store only the columns and rows that the rules read.
#[test]
fn rdf_and_json_imports_prune_and_filter_too() {
    let mut engine = Engine::new();
    engine
        .register_resource(
            "graph.nt",
            "<http://x/a> <http://x/p> <http://x/1> .
<http://x/a> <http://x/p> <http://x/2> .
<http://x/b> <http://x/q> <http://x/3> .
"
            .as_bytes()
            .to_vec(),
        )
        .expect("the engine has no program");
    engine
        .register_resource(
            "doc.json",
            r#"[[1, "kind", "a"], [2, "kind", "b"], [3, "other", "c"], [4, "kind", "a"]]"#
                .as_bytes()
                .to_vec(),
        )
        .expect("the engine has no program");
    let source = r#"@import g from ntriples { resource: "graph.nt" } .
@import j from json { resource: "doc.json" } .
subject(?s) :- g(?s, <http://x/p>, ?o) .
kind(?t) :- j(?id, "kind", ?t) .
@output subject, kind .
"#;
    let program = parse(source);
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // No rule reads the object, and the predicate column is a constant,
    // so the graph stores two columns and only the `p` statements,
    // whose two rows become one.
    assert!(arities(&engine).contains(&(String::from("g"), 3)));
    assert_eq!(stored(&engine, "g"), (1, 2));
    assert_eq!(count(&mut engine, "subject"), 1);

    // No rule reads the first element of the records, and the second is a constant,
    // so the table stores two columns of the `kind` records, whose three rows become two.
    assert!(arities(&engine).contains(&(String::from("j"), 3)));
    assert_eq!(stored(&engine, "j"), (2, 2));
    assert_eq!(count(&mut engine, "kind"), 2);
}

/// The columns that an import's conditions test are kept like the columns that rules read,
/// and the others are left out as usual.
#[test]
fn import_conditions_keep_the_columns_they_test() {
    let mut engine = load_resources(
        "@import p(?a, ?b, ?c) from csv { resource: \"p.csv\" } where ?b > 1 .
         q(?a) :- p(?a, _, _) .
         @output q .",
        &[(
            "p.csv",
            "x,2,u
y,1,v
z,3,w
",
        )],
    );
    assert_eq!(stored(&engine, "p"), (2, 2));
    let mut derived = engine.rows("q").expect("derived");
    derived.sort();
    assert_eq!(
        derived,
        vec![vec![DataValue::iri("x")], vec![DataValue::iri("z")]]
    );
}
