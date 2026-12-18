//! Errors, warnings, and exit codes: diagnostics name their source, codes explain themselves,
//! and warnings set the exit code unless silenced.

use std::fs;

use crate::common::{run, workspace, write};

#[test]
fn a_parse_error_points_at_its_source_and_fails() {
    let directory = workspace("parse");
    write(&directory, "broken.rls", "p(1, 2) .\nq(?x) :- p(?x, 3\n");

    let outcome = run(&directory, &["broken.rls", "-D", "out"]);
    assert_eq!(outcome.status, Some(1));
    assert!(
        outcome.stderr.contains("[N1001] Error"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("broken.rls:"),
        "the source is named: {}",
        outcome.stderr
    );
    assert!(
        !directory.join("out").exists(),
        "a program that does not parse writes nothing"
    );
}

#[test]
fn formats_drop_rows_that_do_not_fit() {
    let directory = workspace("declare");
    write(
        &directory,
        "program.rls",
        "@declare p(int) .\n\
         @import p from csv { resource: \"data.csv\", format: (int) } .\n\
         q(?x) :- p(?x) .\n\
         @export q to csv {} .\n",
    );
    write(&directory, "data.csv", "1\nabc\n2\n");

    let outcome = run(&directory, &["program.rls", "-D", "out"]);
    // The row that its column's format does not read is dropped and warned about,
    // never an error, and a warned run says so in its exit code.
    assert_eq!(outcome.status, Some(3), "{}", outcome.stderr);
    let written =
        fs::read_to_string(directory.join("out").join("q.csv")).expect("the export was written");
    let mut rows: Vec<&str> = written.lines().collect();
    rows.sort_unstable();
    assert_eq!(rows, ["1", "2"]);
    assert!(
        outcome.stderr.contains("malformed"),
        "the dropped row is reported: {}",
        outcome.stderr
    );
}

#[test]
fn codes_explain_themselves() {
    let directory = workspace("explain");

    let outcome = run(&directory, &["--explain", "N2101"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(outcome.stdout.contains("N2101"), "{}", outcome.stdout);
    assert!(
        outcome.stdout.contains("UnsafeVariable"),
        "{}",
        outcome.stdout
    );
    assert!(outcome.stdout.contains("not bound"), "{}", outcome.stdout);

    // The command line's own codes explain themselves as well.
    let outcome = run(&directory, &["--explain", "N9102"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome.stdout.contains("ExportExists"),
        "{}",
        outcome.stdout
    );
    assert!(
        outcome.stdout.contains("already exists"),
        "{}",
        outcome.stdout
    );

    // An unknown code is refused, and only a malformed one is told how
    // codes are written.
    let outcome = run(&directory, &["--explain", "N9999"]);
    assert_eq!(outcome.status, Some(1), "{}", outcome.stdout);
    assert!(outcome.stderr.contains("[N9004]"), "{}", outcome.stderr);
    assert!(!outcome.stderr.contains("Help:"), "{}", outcome.stderr);
    let outcome = run(&directory, &["--explain", "foo"]);
    assert_eq!(outcome.status, Some(1), "{}", outcome.stdout);
    assert!(
        outcome.stderr.contains("Help: write a code as `N`"),
        "{}",
        outcome.stderr
    );
}

#[test]
fn warnings_set_the_exit_code_unless_silenced() {
    let directory = workspace("warnings");
    write(
        &directory,
        "program.rls",
        "@declare p(int) .\n\
         @import p from csv { resource: \"data.csv\", format: (int) } .\n\
         q(?x) :- p(?x) .\n\
         @output q .\n",
    );
    write(&directory, "data.csv", "1\nabc\n2\n");

    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(3), "{}", outcome.stderr);
    assert!(outcome.stderr.contains("Warning"), "{}", outcome.stderr);
    // An empty line sets the summary apart from the warning before it.
    assert!(
        outcome.stderr.contains("\n\nFinished in"),
        "{}",
        outcome.stderr
    );

    // It does so too if results are printed in between, into which no empty line is written.
    let outcome = run(&directory, &["program.rls", "-P"]);
    assert_eq!(outcome.stdout, "q(1) .\nq(2) .\n");
    assert!(
        outcome.stderr.contains("\n\nFinished in"),
        "{}",
        outcome.stderr
    );

    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--no-warnings",
            "--log",
            "warn",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(!outcome.stderr.contains("Warning"), "{}", outcome.stderr);
    assert!(
        outcome.stderr.starts_with("Finished in"),
        "{}",
        outcome.stderr
    );
}

/// An input of the program that is run gets a warning, also if the program states facts for it.
#[test]
fn an_input_of_the_run_file_is_warned_about() {
    let directory = workspace("input");
    write(
        &directory,
        "reach.rls",
        "@input edge .\nedge(1, 2) .\nreach(?x, ?y) :- edge(?x, ?y) .\n@output reach .\n",
    );

    let outcome = run(&directory, &["reach.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(3), "{}", outcome.stderr);
    assert!(
        outcome.stderr.contains(
            "[N9203] Warning: input `edge` gets no facts from outside the program in this run"
        ),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("reach.rls:1:1"),
        "the warning points at the `@input`: {}",
        outcome.stderr
    );
}

#[test]
fn dropped_derivations_are_warned_about_once() {
    let directory = workspace("dropped-derivations");
    write(
        &directory,
        "program.rls",
        "p(1, 0) .\np(2, 0) .\np(4, 2) .\nq(?z) :- p(?x, ?y), ?z = ?x / ?y .\n@output q .\n",
    );

    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(3), "{}", outcome.stderr);
    let warning = "[N2503] Warning: dropped 2 derivations of `q`: division by zero\n";
    assert_eq!(
        outcome.stderr.matches("Warning").count(),
        1,
        "{}",
        outcome.stderr
    );
    assert!(outcome.stderr.contains(warning), "{}", outcome.stderr);
}

#[test]
fn an_error_after_the_summary_is_set_apart_from_it() {
    let directory = workspace("error-after-summary");
    write(&directory, "program.rls", "p(1) .\nq(?x) :- p(?x) .\n");

    // The trace file cannot be created below a file, which the run finds when it writes it.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--log",
            "warn",
            "--trace",
            "q(1)",
            "--trace-output",
            "program.rls/trace.json",
        ],
    );
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert!(
        outcome.stderr.starts_with("Finished in"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("\n\n[N9106] Error"),
        "{}",
        outcome.stderr
    );
}

/// The line of a diagnostic is the line that an editor shows,
/// also after a character that some tools take for a line break.
#[test]
fn a_line_number_counts_line_feeds_only() {
    let directory = workspace("line-numbers");
    for (name, text) in [
        ("ff.rls", "p(1) .\u{c}\nq(?x) :- .\n"),
        ("ls.rls", "p(\"a\u{2028}b\") .\nq(?x) :- .\n"),
        ("nel.rls", "% caf\u{85} note\nq(?x) :- .\n"),
    ] {
        write(&directory, name, text);
        let outcome = run(&directory, &[name, "-e", "none"]);
        assert_eq!(outcome.status, Some(1), "{name}: {}", outcome.stderr);
        assert!(
            outcome.stderr.contains(&format!("{name}:2:10")),
            "{name}: {}",
            outcome.stderr
        );
    }
}

/// An IRI with a space in it is one error, which names the IRI's problem.
#[test]
fn an_iri_with_a_space_is_one_error() {
    let directory = workspace("iri-space");
    write(&directory, "program.rls", "p(<http://example.org/a b>) .\n");

    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert!(
        outcome
            .stderr
            .contains("[N1108] Error: an IRI cannot contain whitespace"),
        "{}",
        outcome.stderr
    );
    assert_eq!(
        outcome.stderr.matches("] Error:").count(),
        1,
        "{}",
        outcome.stderr
    );
}

/// A program with two errors fails with both, each at its place.
#[test]
fn every_error_of_a_program_is_shown() {
    let directory = workspace("two-errors");
    write(
        &directory,
        "program.rls",
        "p(1) .\nq(?a) :- p(?y) .\nr(?b) :- p(?z) .\n@output q .\n",
    );

    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(1), "{}", outcome.stderr);
    assert_eq!(
        outcome.stderr.matches("[N2101] Error").count(),
        2,
        "{}",
        outcome.stderr
    );
    for place in ["program.rls:2:", "program.rls:3:"] {
        assert!(
            outcome.stderr.contains(place),
            "{place}: {}",
            outcome.stderr
        );
    }
}
