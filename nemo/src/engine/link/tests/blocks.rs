//! Tests of `@module` blocks: finding them, copying them, and what they see.

use super::*;

use nemo_physical::value::DataValue;

/// A transitive-closure module as a block named `tc`.
const CLOSURE_BLOCK: &str = "
    @module tc {
        @input edge .
        @output reach .
        reach(?x, ?y) :- edge(?x, ?y) .
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .
    }
";

/// A program uses a block of its own, and a block of another file,
/// which in turn uses a block beside it.
#[test]
fn blocks_are_used_in_their_file_and_from_other_files() {
    let program = format!(
        "{CLOSURE_BLOCK}
        link(1, 2) . link(2, 3) . link(3, 1) .
        @use tc {{ edge: link }} .
        @use graph::scc {{ edge: link }} .
        reached(?x, ?y) :- tc::reach(?x, ?y) .
        same(?x, ?y) :- scc::same(?x, ?y) .
        "
    );
    let graph = format!(
        "{CLOSURE_BLOCK}
        @module scc {{
            @input edge .
            @output same .
            @use tc {{ edge: edge }} .
            same(?x, ?y) :- tc::reach(?x, ?y), tc::reach(?y, ?x) .
        }}
        "
    );
    let engine = run(&program, &[("graph", &graph)]).expect("the blocks are found");
    assert_eq!(count(&engine, "reached"), 9);
    assert_eq!(count(&engine, "same"), 9);
}

/// A block in scope wins over a file of the same name beside the program,
/// and a block inside a block wins over one of the file.
#[test]
fn the_innermost_module_of_a_name_wins() {
    let offering = |value: u8| format!("@output p . p({value}) .");
    let program = format!(
        "
        @module util {{ {} }}
        @module outer {{
            @module util {{ {} }}
            @output p .
            @use util .
            p(?x) :- util::p(?x) .
        }}
        @use util .
        @use outer .
        top(?x) :- util::p(?x) .
        inner(?x) :- outer::p(?x) .
        ",
        offering(1),
        offering(2)
    );
    let mut engine = run(&program, &[("util", &offering(3))]).expect("the program links");
    let one = |value| vec![vec![DataValue::integer(value)]];
    assert_eq!(engine.rows("top").expect("`top` is kept"), one(1));
    assert_eq!(engine.rows("inner").expect("`inner` is kept"), one(2));
}

/// A name that a block of a file and the directory beside the file both define is
/// ambiguous, while the file and the directory may hold different names.
#[test]
fn a_block_and_a_file_of_one_name_are_ambiguous() {
    let modules = [
        ("graph", "@module tc { @output p . p(1) . }"),
        ("graph::tc", "@output p . p(2) ."),
        ("graph::other", "@output p . p(3) ."),
    ];
    let problem = run("@use graph::tc .", &modules).expect_err("`graph::tc` is defined twice");
    assert_eq!(problem.code(), codes::AMBIGUOUS_MODULE, "{problem:?}");
    assert_eq!(problem.field("module"), Some("graph::tc"));
    assert_eq!(problem.field("file"), Some("graph.rls"));
    assert_eq!(problem.field("other"), Some("graph/tc.rls"));

    let engine = run("@use graph::other .\nq(?x) :- other::p(?x) .", &modules)
        .expect("only the directory defines `other`");
    assert_eq!(count(&engine, "q"), 1);
}

/// Two blocks of one name are an error, even if nothing uses them.
#[test]
fn a_name_defines_one_block() {
    let problem = run("@module m {} @module n { @module x {} @module x {} }", &[])
        .expect_err("`x` is defined twice");
    assert_eq!(problem.code(), codes::DUPLICATE_MODULE, "{problem:?}");
    assert_eq!(problem.field("name"), Some("x"));
}

/// A block sees no predicate of the program around it: the `link` it reads is its own.
#[test]
fn a_block_sees_nothing_of_the_program_around_it() {
    let engine = run(
        "
        link(1, 2) .
        @module peek { @output seen . seen(?x) :- link(?x, ?y) . }
        @use peek .
        seen(?x) :- peek::seen(?x) .
        ",
        &[],
    )
    .expect("the program links");
    assert_eq!(count(&engine, "seen"), 0);
}

/// A block resolves names with its own `@prefix` and `@base` declarations,
/// and with none of the file around it.
#[test]
fn a_block_reads_no_prefix_and_no_base_around_it() {
    let mut engine = run(
        "
        @prefix my: <https://example.org/outer#> .
        @base <https://example.org/outer/> .
        @module m {
            @prefix my: <https://example.org/inner#> .
            @output p, q .
            p(k) .
            q(my:b) .
        }
        @use m .
        <https://example.org/p>(?x) :- m::p(?x) .
        <https://example.org/q>(?x) :- m::q(?x) .
        ",
        &[],
    )
    .expect("the block declares the prefix that it uses");
    let iri = |text: &str| vec![vec![DataValue::iri(text)]];
    assert_eq!(
        engine.rows("https://example.org/p").expect("`p` is kept"),
        iri("k")
    );
    assert_eq!(
        engine.rows("https://example.org/q").expect("`q` is kept"),
        iri("https://example.org/inner#b")
    );

    let problem = run(
        "
        @prefix ex: <https://example.org/> .
        @module m { @output p . p(ex:a) . }
        @use m .
        r(?x) :- m::p(?x) .
        ",
        &[],
    )
    .expect_err("`ex:` is declared around the block only");
    assert_eq!(problem.code(), codes::UNDECLARED_PREFIX, "{problem:?}");

    // The problem shows the declaration around the block, and says that the block does not
    // read it.
    assert_eq!(problem.labels().len(), 2, "{problem:?}");
    assert!(
        problem
            .notes()
            .iter()
            .any(|note| note.contains("reads no `@prefix`")),
        "{problem:?}"
    );
}

/// A block that uses another block of its file is no cycle,
/// and a block that uses itself is one.
#[test]
fn a_cycle_is_a_block_used_inside_its_own_copy() {
    let modules = [(
        "lib",
        "
        @module base { @output p . p(1) . }
        @module above { @output p . @use base . p(?x) :- base::p(?x) . }
        @module loop { @use loop . }
        ",
    )];
    let engine = run("@use lib::above .\nq(?x) :- above::p(?x) .", &modules)
        .expect("`above` uses a block beside it");
    assert_eq!(count(&engine, "q"), 1);

    let problem = run("@use lib::loop .", &modules).expect_err("`loop` uses itself");
    assert_eq!(problem.code(), codes::USED_IN_CYCLE, "{problem:?}");
}

/// A program with blocks and no `@use` links to a program without the blocks.
#[test]
fn linking_removes_the_blocks() {
    let source = "p(1) .\n@module m { q(2) . }";
    let mut engine = Engine::new();
    let file = engine
        .register_source("main.rls", source)
        .expect("the text is small");
    let (program, diagnostics) = Program::parse_with_file(source, file);
    assert!(diagnostics.is_empty(), "{diagnostics:?}");

    let linked = engine
        .link_program(program, &mut ModuleFiles::default())
        .expect("the program links");
    assert_eq!(linked.program.to_string(), "p(1) .");
}

/// A warning about a block of the program used twice names each copy,
/// so each copy has spans of its own.
#[test]
fn a_warning_in_a_block_used_twice_names_each_copy() {
    let engine = load(
        "
        word(\"a\") . value(1) .
        @module dead {
            @input w . @input v . @output dead .
            dead(?x) :- w(?x), v(?x) .
        }
        @use dead { w: word, v: value } as one .
        @use dead { w: word, v: value } as two .
        ",
        &[],
    )
    .expect("the program loads");
    let copies: Vec<&str> = engine
        .reports()
        .iter()
        .filter(|report| report.code() == codes::NEVER_FIRES)
        .filter_map(|report| report.labels().last())
        .map(|label| label.message.as_str())
        .collect();
    assert_eq!(copies, ["in module `one`", "in module `two`"]);
}

/// A name that begins with a module root is ambiguous if a block in scope has the root's
/// name.
#[test]
fn a_block_named_like_a_root_is_ambiguous() {
    let mut engine = Engine::new();
    engine
        .register_module_root("shared", "nowhere")
        .expect("`shared` names a root");
    engine
        .register_module("shared::tc", "@output p . p(1) .")
        .expect("the name is a module name");
    let problem = run_in(
        engine,
        "@module shared { @module tc {} }\n@use shared::tc .",
    )
    .expect_err("`shared` is a root and a block");
    assert_eq!(problem.code(), codes::AMBIGUOUS_ROOT, "{problem:?}");
    assert_eq!(problem.field("root"), Some("shared"));
}

/// A `@use` of a file that holds only the block of its own name gets a note that names the
/// block, whether it binds an input or reads an output.
#[test]
fn a_file_holding_its_own_block_is_hinted_at() {
    let modules = [("tc", CLOSURE_BLOCK)];
    let names_block = |problem: &Diagnostic| {
        problem
            .notes()
            .iter()
            .any(|note| note.contains("as `tc::tc`"))
    };

    let problem = run(
        "link(1, 2) .
@use tc { edge: link } .",
        &modules,
    )
    .expect_err("the file `tc` has no input");
    assert_eq!(problem.code(), codes::NO_SUCH_INPUT, "{problem:?}");
    assert!(names_block(&problem), "{problem:?}");

    let problem = run(
        "@use tc .
r(?x, ?y) :- tc::reach(?x, ?y) .",
        &modules,
    )
    .expect_err("the file `tc` offers nothing");
    assert_eq!(problem.code(), codes::NOT_OFFERED, "{problem:?}");
    assert!(names_block(&problem), "{problem:?}");
}

/// A `@use` in a block of a program made of several files finds its module beside the block's
/// file, whichever file comes first.
#[test]
fn a_use_in_a_block_is_resolved_beside_the_blocks_file() {
    let temporary = directory_with(&[
        (
            "main.rls",
            "@module blk { @output p . @use m {} as inner . p(?x) :- inner::p(?x) . }\n",
        ),
        ("m.rls", "@output p .\np(beside_main) .\n"),
        (
            "sub/user.rls",
            "@use blk {} as b .\nr(?x) :- b::p(?x) .\n@output r .\n",
        ),
        ("sub/m.rls", "@output p .\np(beside_user) .\n"),
    ]);
    let files = [
        temporary.path().join("main.rls"),
        temporary.path().join("sub/user.rls"),
    ];

    for order in [[0, 1], [1, 0]] {
        let mut engine = Engine::new();
        let mut statements = Vec::new();
        for index in order {
            let file = engine
                .register_source_file(&files[index])
                .expect("the file is readable");
            let (parsed, diagnostics) = engine.parse_source(file);
            assert!(diagnostics.is_empty(), "{diagnostics:?}");
            statements.extend(parsed.statements);
        }

        let linked = engine
            .link_program(Program::new(statements), &mut ModuleFiles::default())
            .expect("the program links")
            .program
            .to_string();
        assert!(linked.contains("beside_main"), "{order:?}: {linked}");
        assert!(!linked.contains("beside_user"), "{order:?}: {linked}");
    }
}
