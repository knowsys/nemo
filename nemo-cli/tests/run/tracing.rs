//! Tracing: trees for named facts, inferences for all derived facts, trace input files,
//! and the explanation view's queries.

use std::fs;

use crate::common::{REACH, run, run_on_one_stream, workspace, write};

#[test]
fn a_fact_named_and_derived_prints_once_under_trace_all() {
    let directory = workspace("trace-all-named");
    write(&directory, "program.rls", REACH);

    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-all",
            "--trace",
            "reach(1, 3)",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let roots = outcome
        .stdout
        .lines()
        .filter(|line| line.starts_with("reach(1, 3) :- "))
        .count();
    assert_eq!(roots, 1, "{}", outcome.stdout);
}

/// A program that declares an output has only that one traced, with the facts it rests on.
#[test]
fn trace_all_traces_the_declared_outputs() {
    let directory = workspace("trace-all-outputs");
    write(
        &directory,
        "program.rls",
        &format!("{REACH}@output reach .\n"),
    );

    let outcome = run(&directory, &["program.rls", "-e", "none", "--trace-all"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let mut lines: Vec<&str> = outcome
        .stdout
        .lines()
        .map(|line| line.split(" :- ").next().expect("a rule instance"))
        .collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "edge(1, 2) .",
            "edge(2, 3) .",
            "reach(1, 2)",
            "reach(1, 3)",
            "reach(2, 3)",
        ],
        "{}",
        outcome.stdout
    );
}

/// A fact of a predicate that no output needs is traced, as a fact of an output is.
#[test]
fn a_fact_that_no_output_needs_is_traced() {
    let directory = workspace("trace-unneeded");
    write(
        &directory,
        "program.rls",
        &format!("{REACH}@output reach .\n"),
    );

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace", "both(1)"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome.stdout.contains("both(1) :- edge(1, 2)"),
        "{}",
        outcome.stdout
    );
}

#[test]
fn tracing_every_derived_fact_streams_one_inference_per_fact() {
    let directory = workspace("trace-all");
    write(&directory, "program.rls", REACH);

    let outcome = run(&directory, &["program.rls", "-e", "none", "--trace-all"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    // One line per fact: a derived fact as its rule instance, after the lines of its premises,
    // and a given row, of the derived `both` or of the `edge` the rules read, as a fact statement.
    let position = |line: &str| outcome.stdout.lines().position(|printed| printed == line);
    assert!(position("edge(1, 2) .") < position("reach(1, 2) :- edge(1, 2) ."));
    let mut lines: Vec<&str> = outcome
        .stdout
        .lines()
        .map(|line| line.split(" :- ").next().expect("a rule instance"))
        .collect();
    lines.sort_unstable();
    assert_eq!(
        lines,
        [
            "both(0) .",
            "both(1)",
            "both(2)",
            "edge(1, 2) .",
            "edge(2, 3) .",
            "reach(1, 2)",
            "reach(1, 3)",
            "reach(2, 3)",
        ],
        "{}",
        outcome.stdout
    );

    // With `--trace-output`, one trace response goes into the file.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-all",
            "--trace-output",
            "trace.json",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let written = fs::read_to_string(directory.join("trace.json")).expect("the trace was written");
    let response: serde_json::Value = serde_json::from_str(&written).expect("one JSON document");
    let nodes = response["nodes"].as_array().expect("nodes");
    for (id, node) in nodes.iter().enumerate() {
        let premises = node["premises"].as_array().into_iter().flatten();
        assert!(
            premises
                .into_iter()
                .all(|premise| premise.as_u64() < Some(id as u64)),
            "premises come first: {written}"
        );
    }
    let mut facts: Vec<&str> = nodes
        .iter()
        .map(|node| node["fact"].as_str().expect("a fact"))
        .collect();
    facts.sort_unstable();
    // Every derived fact once, and the given premises as nodes no rule derives.
    assert_eq!(
        facts,
        [
            "both(0)",
            "both(1)",
            "both(2)",
            "edge(1, 2)",
            "edge(2, 3)",
            "reach(1, 2)",
            "reach(1, 3)",
            "reach(2, 3)",
        ]
    );
}

#[test]
fn a_trace_that_fails_leaves_no_trace_file() {
    let directory = workspace("trace-all-failed");
    write(&directory, "program.rls", REACH);

    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-all",
            "--trace",
            "unknown(1)",
            "--trace-output",
            "trace.json",
        ],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert!(
        !directory.join("trace.json").exists(),
        "no unfinished response is left behind"
    );
}

#[test]
fn trace_input_files_add_up() {
    let directory = workspace("trace-inputs");
    write(&directory, "program.rls", REACH);
    write(&directory, "first.txt", "reach(1, 2)");
    write(&directory, "second.txt", "reach(1, 3); both(1)");

    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-input",
            "first.txt",
            "--trace-input-file",
            "second.txt",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    for fact in ["reach(1, 2)", "reach(1, 3)", "both(1)"] {
        assert!(outcome.stdout.contains(fact), "{fact}: {}", outcome.stdout);
    }
}

#[test]
fn a_text_that_is_not_a_fact_says_how_to_separate_facts() {
    let directory = workspace("not-a-fact");
    write(&directory, "program.rls", REACH);
    write(&directory, "lines.txt", "reach(1, 2)\nreach(1, 3)\n");

    // Facts on lines of their own, without `;`, read as one text.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace-input", "lines.txt"],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert!(
        outcome.stderr.contains("[N9006] Error"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("separate several facts with `;`"),
        "{}",
        outcome.stderr
    );

    // The terminator a fact may leave out is not what the parser found.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace", "reach(1, "],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert!(
        outcome.stderr.contains("found the end of the input"),
        "{}",
        outcome.stderr
    );
}

#[test]
fn a_text_that_is_not_a_fact_fails_the_run_before_it_starts() {
    let directory = workspace("not-a-fact-early");
    write(&directory, "program.rls", REACH);
    write(&directory, "lines.txt", "reach(1, 2)\nreach(1, 3)\n");

    // Neither a fact of `--trace` nor one of a `--trace-input` file is left for after the
    // run, whose exports would then be written before the error is found.
    for traced in [["--trace", "reach(1, "], ["--trace-input", "lines.txt"]] {
        let mut arguments = vec!["program.rls", "-e", "idb"];
        arguments.extend(traced);
        let outcome = run(&directory, &arguments);
        assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
        assert!(
            outcome.stderr.contains("[N9006] Error"),
            "{}",
            outcome.stderr
        );
        assert!(
            !directory.join("results").exists(),
            "{traced:?}: nothing is exported"
        );
    }
}

#[test]
fn a_fact_that_does_not_fit_the_program_fails_the_run_before_reasoning() {
    let directory = workspace("unfit-fact");
    write(&directory, "program.rls", REACH);

    // The predicates are known once the program is loaded,
    // so neither fact is left for after the run, whose exports would then be written.
    for (fact, code) in [
        ("nowhere(1)", "[N6201] Error"),
        ("reach(1)", "[N7003] Error"),
    ] {
        let outcome = run(
            &directory,
            &["program.rls", "-e", "idb", "--log", "warn", "--trace", fact],
        );
        assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
        assert!(outcome.stderr.starts_with(code), "{}", outcome.stderr);
        assert!(
            !directory.join("results").exists(),
            "{fact}: nothing is exported"
        );
    }
}

#[test]
fn a_query_that_cannot_be_read_fails_the_run_before_it_starts() {
    let directory = workspace("unread-query");
    write(&directory, "program.rls", REACH);

    for option in ["--trace-tree", "--trace-node"] {
        let outcome = run(&directory, &["program.rls", "-e", "idb", option, "[1]"]);
        assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
        assert!(
            !directory.join("results").exists(),
            "{option}: nothing is exported"
        );
    }
}

#[test]
fn a_trace_file_is_written_like_an_export() {
    let directory = workspace("trace-file");
    write(&directory, "program.rls", REACH);
    let traced = |extra: &[&str]| {
        let mut arguments = vec!["program.rls", "-e", "none", "--trace", "reach(1, 3)"];
        arguments.extend(extra);
        run(&directory, &arguments)
    };

    // Its directory is created, as the export directory is.
    let outcome = traced(&["--trace-output", "traces/first/trace.json"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let file = directory.join("traces").join("first").join("trace.json");
    let first = fs::read_to_string(&file).expect("the trace was written");

    // An existing file fails the run before it starts, unless `--overwrite` is given.
    let again = traced(&["--trace-output", "traces/first/trace.json"]);
    assert_eq!(again.status, Some(1), "{}", again.stderr);
    assert!(
        again.stderr.starts_with("[N9102] Error"),
        "{}",
        again.stderr
    );
    assert!(again.stderr.contains("--overwrite"), "{}", again.stderr);
    assert_eq!(fs::read_to_string(&file).expect("the file is kept"), first);

    let forced = traced(&["--trace-output", "traces/first/trace.json", "-o"]);
    assert_eq!(forced.status, Some(0), "{}", forced.stderr);
}

#[test]
fn a_trace_file_needs_something_to_trace() {
    let directory = workspace("trace-file-alone");
    write(&directory, "program.rls", REACH);

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace-output", "trace.json"],
    );
    assert_eq!(outcome.status, Some(2), "{}", outcome.stderr);
    assert!(outcome.stderr.contains("--trace-all"), "{}", outcome.stderr);
    assert!(!directory.join("trace.json").exists());
}

#[test]
fn a_trace_is_the_last_thing_a_run_shows() {
    let directory = workspace("trace-last");
    write(&directory, "program.rls", REACH);

    // The summary describes the run before the trace, and the tree stands below it.
    let shown = run_on_one_stream(
        &directory,
        &["program.rls", "-P=idb", "--trace", "reach(1, 3)"],
    );
    let position = |text: &str| {
        shown
            .find(text)
            .unwrap_or_else(|| panic!("`{text}` is shown: {shown}"))
    };
    assert!(
        position("reach(1, 3) .") < position("Finished in"),
        "{shown}"
    );
    assert!(position("Finished in") < position("reach "), "{shown}");
    assert!(position("reach ") < position("reach(1, 3) :- "), "{shown}");
    assert!(shown.ends_with("\n└─ edge(2, 3) .\n"), "{shown}");

    // The note of a trace file follows the summary.
    let shown = run_on_one_stream(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-all",
            "--trace-output",
            "trace.json",
        ],
    );
    assert!(shown.contains("Finished in"), "{shown}");
    assert!(shown.ends_with("trace: trace.json\n"), "{shown}");
}

/// A query that starts at an import can select every fact of it by entry id,
/// though the rules can use only some of them.
#[test]
fn a_trace_query_selects_any_fact_of_the_import_it_starts_at() {
    let directory = workspace("trace-query-import");
    write(&directory, "data.csv", "1,10\n2,20\n3,1\n");
    write(
        &directory,
        "program.rls",
        "@import p from csv { resource: \"data.csv\", format: (int, int) } .\n\
         q(?a) :- p(?a, ?b), ?b > 5 .\n\
         @output q .\n",
    );

    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-tree",
            r#"{"predicate": "p", "tableEntries": {"queries": [0, 1, 2]}}"#,
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let response: serde_json::Value =
        serde_json::from_str(outcome.stdout.trim()).expect("the response is JSON");
    let entries = response["tableEntries"]["entries"]
        .as_array()
        .expect("a list of entries");
    assert_eq!(entries.len(), 3, "{response}");
}

#[test]
fn trace_queries_follow_the_explanation_views_protocol() {
    let directory = workspace("trace-query");
    write(&directory, "program.rls", REACH);
    write(
        &directory,
        "query.json",
        r#"{"predicate": "reach", "tableEntries": {"queries": ["1, 3"]}}"#,
    );

    // A tree query: the root's facts, expanded by the server.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace-tree", "query.json"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let response: serde_json::Value =
        serde_json::from_str(outcome.stdout.trim()).expect("the response is JSON");
    assert_eq!(response["predicate"], "reach", "{response}");
    assert_eq!(
        response["tableEntries"]["entries"][0]["termTuple"],
        serde_json::json!(["1", "3"]),
        "{response}"
    );
    assert!(
        response["childInformation"]["rule"]["id"].is_number(),
        "{response}"
    );

    // A node query: the shape given, the facts of every node, parents first.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-node",
            r#"{"predicate": "reach", "childInformation": {"rule": 2, "headIndex": 0,
                "children": [{"tableEntries": {"queries": ["1, 2"]}}]}}"#,
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let response: serde_json::Value =
        serde_json::from_str(outcome.stdout.trim()).expect("the response is JSON");
    let nodes = response.as_array().expect("a list of nodes");
    assert_eq!(nodes.len(), 2, "{response}");
    assert_eq!(nodes[1]["addressInTree"], serde_json::json!([0]));
    assert_eq!(
        nodes[0]["tableEntries"]["entries"][0]["termTuple"],
        serde_json::json!(["1", "2"]),
        "{response}"
    );

    // A file that is not a query is an error.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace-tree", "program.rls"],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stdout);
    assert!(outcome.stderr.contains("[N9105]"), "{}", outcome.stderr);

    // Inline JSON is read as JSON, an array too, not as a file name.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace-tree", "[1]"],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stdout);
    assert!(outcome.stderr.contains("[N9105]"), "{}", outcome.stderr);
    assert!(!outcome.stderr.contains("os error"), "{}", outcome.stderr);

    // The query cannot be combined with another trace, since both
    // would write the one `--trace-output`.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace",
            "reach(1, 3)",
            "--trace-tree",
            "query.json",
            "--trace-output",
            "trace.json",
        ],
    );
    assert_eq!(outcome.status, Some(2), "{}", outcome.stderr);
    assert!(
        outcome.stderr.contains("cannot be used with"),
        "{}",
        outcome.stderr
    );
    assert!(!directory.join("trace.json").exists());
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-all",
            "--trace-node",
            "query.json",
        ],
    );
    assert_eq!(outcome.status, Some(2), "{}", outcome.stderr);
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace-tree",
            "query.json",
            "--trace-node",
            "query.json",
        ],
    );
    assert_eq!(outcome.status, Some(2), "{}", outcome.stderr);
}

/// An error about a traced fact quotes the fact, and no line of the program file.
#[test]
fn an_error_about_a_traced_fact_quotes_the_fact() {
    let directory = workspace("trace-fact-error");
    write(
        &directory,
        "program.rls",
        "% a comment line that a label would land on\n@declare p(name: int) .\np(1) .\n",
    );

    for (fact, message, note) in [
        (
            "p(?x)",
            "[N2104] Error: a variable cannot occur here",
            "Note: at `?x` in the fact `p(?x)`",
        ),
        (
            "p(nme: 1)",
            "[N3003] Error: `p` has no argument named `nme`",
            "Note: at `1` in the fact `p(nme: 1)`",
        ),
    ] {
        let outcome = run(&directory, &["program.rls", "-e", "none", "--trace", fact]);
        assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
        assert!(outcome.stderr.contains(message), "{}", outcome.stderr);
        assert!(outcome.stderr.contains(note), "{}", outcome.stderr);
        assert!(
            !outcome.stderr.contains("program.rls:"),
            "{}",
            outcome.stderr
        );
    }

    // A comment after the fact is no part of it.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace", "p(1) % why"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(outcome.stdout.contains("p(1)"), "{}", outcome.stdout);
}

/// A traced fact names a predicate of a module by its path, as the results print it,
/// whether the module offers the predicate or not, and the trace writes each such predicate
/// as its path.
#[test]
fn a_predicate_of_a_module_is_traced_by_its_path() {
    let directory = workspace("trace-path");
    write(
        &directory,
        "program.rls",
        "@module tc {\n    @input edge .\n    @output reach .\n    \
         hop(?x, ?y) :- edge(?x, ?y) .\n    reach(?x, ?y) :- hop(?x, ?y) .\n}\n\
         e(1, 2) .\n@use tc { edge: e } as a .\n@output a::reach .\n",
    );

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace", "a::reach(1, 2)"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome
            .stdout
            .contains("a::reach(1, 2) :- a::hop(1, 2) .\n└─ a::hop(1, 2) :- e(1, 2) ."),
        "{}",
        outcome.stdout
    );

    // The path in angle brackets is the same name.
    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--trace", "<a::reach>(1, 2)"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome.stdout.contains("a::reach(1, 2) :- a::hop(1, 2) ."),
        "{}",
        outcome.stdout
    );

    // The run keeps every fact of a predicate that a traced fact names by its path,
    // also the rows of an import that no rule of the module can use.
    write(&directory, "p.csv", "1,7\n2,2\n");
    write(
        &directory,
        "import.rls",
        "@module m {\n    @output big .\n    \
         @import p from csv { resource: \"p.csv\", format: (int, int) } .\n    \
         big(?x) :- p(?x, ?n), ?n > 5 .\n}\n\
         @use m .\n@output m::big .\n",
    );
    let outcome = run(
        &directory,
        &["import.rls", "-e", "none", "--trace", "m::p(2, 2)"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome.stdout.contains("m::p(2, 2) ."),
        "{}",
        outcome.stdout
    );
}
