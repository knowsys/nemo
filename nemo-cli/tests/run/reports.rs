//! Reports: the summary of the declared outputs, the JSON and full reports, logging, and the
//! event log.

use std::fs;

use crate::common::{REACH, run, run_with_log_variable, workspace, write};

#[test]
fn the_summary_reports_the_declared_outputs() {
    let directory = workspace("summary");
    write(
        &directory,
        "program.rls",
        "edge(1, 2) . edge(2, 3) .\n\
         reach(?x, ?y) :- edge(?x, ?y) .\n\
         reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .\n\
         @output reach .\n",
    );

    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    // The headline counts what reasoning added: the three `reach`
    // facts, not the loaded `edge` rows.
    assert!(
        outcome.stderr.contains("derived 3 facts"),
        "{}",
        outcome.stderr
    );
    assert!(outcome.stderr.contains("reach "), "{}", outcome.stderr);
    assert!(
        !outcome.stderr.contains("edge "),
        "only the declared outputs are listed: {}",
        outcome.stderr
    );
}

#[test]
fn the_json_report_owns_the_standard_output() {
    let directory = workspace("print-json");
    write(
        &directory,
        "program.rls",
        "p(1) .\nq(?x) :- p(?x) .\n@output q .\n",
    );
    write(
        &directory,
        "piped.rls",
        "p(1) .\n@export p to csv { resource: \"\" } .\n",
    );

    // Nothing else may write there: not the printed results, not a
    // trace printed rather than written, not an export to the standard
    // output. The run says so before doing any work.
    let claims: [&[&str]; 5] = [
        &["program.rls", "--print", "--report", "json"],
        &["program.rls", "--trace", "q(1)", "--report", "json"],
        &["program.rls", "--trace-all", "--report", "json"],
        &[
            "program.rls",
            "--trace-tree",
            r#"{"predicate": "q"}"#,
            "--report",
            "json",
        ],
        &["piped.rls", "--report", "json"],
    ];
    for arguments in claims {
        let outcome = run(&directory, arguments);
        assert_eq!(outcome.status, Some(1), "{arguments:?}: {}", outcome.stdout);
        assert!(
            outcome.stderr.contains("[N9005]"),
            "{arguments:?}: {}",
            outcome.stderr
        );
        assert!(
            outcome.stdout.is_empty(),
            "{arguments:?}: {}",
            outcome.stdout
        );
    }

    // A trace written to its file leaves the document alone.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--trace",
            "q(1)",
            "--trace-output",
            "trace.json",
            "--report",
            "json",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let document: serde_json::Value =
        serde_json::from_str(&outcome.stdout).expect("one JSON document and nothing else");
    assert_eq!(document["run"]["derived"], 1, "{document}");
    // The document is written after the trace, whose time is one of its stages.
    assert!(document["run"]["stages"]["trace"].is_u64(), "{document}");

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--report", "json"],
    );
    let document: serde_json::Value =
        serde_json::from_str(&outcome.stdout).expect("one JSON document and nothing else");
    assert!(document["run"]["stages"]["total"].is_u64(), "{document}");
    assert!(document["run"]["stages"]["trace"].is_null(), "{document}");
}

#[test]
fn the_timing_report_adds_the_time_of_a_trace_after_it() {
    let directory = workspace("trace-time");
    write(&directory, "program.rls", REACH);
    let timed = |outcome: &crate::common::Outcome| {
        outcome
            .stderr
            .lines()
            .any(|line| line.starts_with("trace ") && line.ends_with(" ms"))
    };

    // The stage times end before the trace, so its time follows it, as the last line.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--report",
            "timing",
            "--trace",
            "reach(1, 3)",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let last = outcome.stderr.lines().last().expect("a report");
    assert!(
        last.starts_with("trace ") && last.ends_with(" ms"),
        "{last}"
    );

    // The summary reports no stage times, and a run without a trace has none to report.
    for arguments in [
        &["program.rls", "-e", "none", "--trace", "reach(1, 3)"][..],
        &["program.rls", "-e", "none", "--report", "timing"],
    ] {
        let outcome = run(&directory, arguments);
        assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
        assert!(!timed(&outcome), "{}", outcome.stderr);
    }
}

#[test]
fn verbosity_logs_the_run_to_the_error_stream() {
    let directory = workspace("verbose");
    write(
        &directory,
        "program.rls",
        "p(1) .\nq(?x) :- p(?x) .\n@output q .\n",
    );

    // The default level is the one of a run without the variable.
    let arguments = ["program.rls", "-e", "none"];
    let quiet = run_with_log_variable(&directory, &arguments, None);
    assert_eq!(quiet.status, Some(0), "{}", quiet.stderr);
    assert!(
        !quiet.stderr.contains("setting the program"),
        "the default level logs nothing: {}",
        quiet.stderr
    );

    // The variable sets the default, which a flag overrides.
    let set = run_with_log_variable(&directory, &arguments, Some("info"));
    assert_eq!(set.status, Some(0), "{}", set.stderr);
    assert!(set.stderr.contains("setting the program"), "{}", set.stderr);
    let silenced = run_with_log_variable(
        &directory,
        &["program.rls", "-e", "none", "-q"],
        Some("info"),
    );
    assert_eq!(silenced.status, Some(0), "{}", silenced.stderr);
    assert_eq!(silenced.stderr, "");

    let verbose = run(&directory, &["program.rls", "-e", "none", "-vv"]);
    assert_eq!(verbose.status, Some(0), "{}", verbose.stderr);
    assert!(
        verbose.stderr.contains("setting the program"),
        "{}",
        verbose.stderr
    );
    assert!(
        verbose.stderr.contains("stratum started"),
        "{}",
        verbose.stderr
    );

    // A filter selects by module: the engine's staging, nothing else.
    let filtered = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--log",
            "nemo::engine::staging=debug",
        ],
    );
    assert_eq!(filtered.status, Some(0), "{}", filtered.stderr);
    assert!(
        filtered.stderr.contains("program set"),
        "{}",
        filtered.stderr
    );
    assert!(
        !filtered.stderr.contains("stratum started"),
        "{}",
        filtered.stderr
    );

    let broken = run(
        &directory,
        &["program.rls", "-e", "none", "--log", "nemo::=[["],
    );
    assert_eq!(broken.status, Some(1), "{}", broken.stderr);
    assert!(broken.stderr.contains("[N9003] Error"), "{}", broken.stderr);
}

#[test]
fn the_event_log_holds_the_telemetry_stream_as_json_lines() {
    let directory = workspace("events");
    write(
        &directory,
        "program.rls",
        "p(1) .\nq(?x) :- p(?x) .\n@output q .\n",
    );

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--events", "events.jsonl"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let log = fs::read_to_string(directory.join("events.jsonl")).expect("the log was written");
    let kinds: Vec<String> = log
        .lines()
        .map(|line| {
            let event: serde_json::Value =
                serde_json::from_str(line).expect("one JSON object per line");
            event["kind"]
                .as_str()
                .expect("every event names its kind")
                .to_owned()
        })
        .collect();
    assert!(kinds.contains(&String::from("rule_applied")), "{kinds:?}");
    assert_eq!(
        kinds.last().map(String::as_str),
        Some("finished"),
        "{kinds:?}"
    );
}

#[test]
fn the_full_report_lists_rules_by_time() {
    let directory = workspace("timing");
    write(
        &directory,
        "program.rls",
        "p(1) .\nq(?x) :- p(?x) .\n@output q .\n",
    );

    let outcome = run(
        &directory,
        &["program.rls", "-e", "none", "--report", "all"],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(
        outcome.stderr.contains("derived   dropped  rule"),
        "{}",
        outcome.stderr
    );
    assert!(
        outcome.stderr.contains("q(?x) :- p(?x) ."),
        "{}",
        outcome.stderr
    );
}

#[test]
fn old_report_spellings_are_accepted() {
    let directory = workspace("report-spellings");
    write(&directory, "program.rls", REACH);

    for spelling in ["short", "auto"] {
        let outcome = run(
            &directory,
            &["program.rls", "-e", "none", "--report", spelling],
        );
        assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
        assert!(outcome.stderr.contains("Finished in"), "{}", outcome.stderr);
        assert!(
            !outcome.stderr.contains("parse "),
            "{spelling} is the summary: {}",
            outcome.stderr
        );
    }
    for spelling in ["time", "mem"] {
        let outcome = run(
            &directory,
            &["program.rls", "-e", "none", "--report", spelling],
        );
        assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
        assert!(
            outcome.stderr.contains("parse "),
            "{spelling} is the timing report: {}",
            outcome.stderr
        );
    }
}

#[test]
fn the_auto_report_is_silent_where_data_is_printed() {
    let directory = workspace("report-auto");
    write(&directory, "program.rls", REACH);

    // Printed results and a printed trace leave no summary beside them.
    for printing in [&["-P"][..], &["-e", "none", "--trace", "reach(1, 3)"]] {
        let mut arguments = vec!["program.rls", "--report", "auto", "--log", "warn"];
        arguments.extend(printing);
        let outcome = run(&directory, &arguments);
        assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
        assert!(outcome.stdout.contains("reach(1, 3)"), "{}", outcome.stdout);
        assert_eq!(outcome.stderr, "", "{printing:?}");
    }

    // A trace that is written to a file prints nothing, so the summary is shown.
    let outcome = run(
        &directory,
        &[
            "program.rls",
            "-e",
            "none",
            "--report",
            "auto",
            "--trace",
            "reach(1, 3)",
            "--trace-output",
            "trace.json",
        ],
    );
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(outcome.stderr.contains("Finished in"), "{}", outcome.stderr);
}

/// A program that declares no outputs has as outputs the predicates that its rules and facts
/// give facts, and not those that only its imports give facts.
#[test]
fn a_program_declaring_no_outputs_has_what_its_rules_and_facts_give_as_outputs() {
    let directory = workspace("no-outputs");
    write(&directory, "start.csv", "1\n");
    write(
        &directory,
        "program.rls",
        "@import start from csv { resource: \"start.csv\" } .\n\
         edge(1, 2) . edge(2, 3) .\n\
         reach(?y) :- start(?x), edge(?x, ?y) .\n\
         reach(?z) :- reach(?y), edge(?y, ?z) .\n",
    );

    // The summary counts every output.
    let outcome = run(&directory, &["program.rls", "-e", "none"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    assert!(!outcome.stderr.contains("start "), "{}", outcome.stderr);
    assert!(outcome.stderr.contains("edge "), "{}", outcome.stderr);
    assert!(outcome.stderr.contains("reach "), "{}", outcome.stderr);

    // A bare `--print` prints every output.
    let outcome = run(&directory, &["program.rls", "--print"]);
    assert_eq!(outcome.status, Some(0), "{}", outcome.stderr);
    let mut facts: Vec<&str> = outcome.stdout.lines().collect();
    facts.sort_unstable();
    assert_eq!(
        facts,
        ["edge(1, 2) .", "edge(2, 3) .", "reach(2) .", "reach(3) ."]
    );
}
