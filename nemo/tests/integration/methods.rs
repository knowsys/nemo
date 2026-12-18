//! The engine's methods around reasoning: predicate listings, cursors,
//! cancellation, telemetry, exports, and the errors of an engine that has not
//! reached its fixpoint.

use std::{sync::Arc, time::Duration};

use nemo::{
    codes,
    engine::{
        Engine, ExportFormat, ExportSpec, PredicateCursor, PredicateRole, PredicateSelection,
    },
    model::{Fact, SourceId},
    telemetry::Recorder,
    values::{ColumnFormat, ValueFormat},
};
use nemo_io::compression::Compression;
use nemo_physical::{
    diagnostics::{Code, Diagnostic, Severity},
    value::{DataValue, ValueRef},
};

use crate::common::{TempDirectory, arities, count, extend, one_error, parse, roles, run};

/// A predicate's role follows from where its rows come from: rules and facts, imports and
/// `@input`, or both.
///
/// A predicate that is only read counts as extensional, and has no facts.
#[test]
fn a_predicates_role_follows_where_its_rows_come_from() {
    let mut engine = Engine::new();
    engine
        .add_rows("imported", [vec![DataValue::integer(1)]])
        .expect("rows register before the load");
    let program = parse(
        "edge(1, 2) .
         reach(?x, ?y) :- edge(?x, ?y) .
         @input both .
         both(?x) :- edge(?x, _) .
         @input given .
         @input imported .
         uses(?x) :- given(?x) .
         lonely(?x) :- reach(?x, ?y), ~unseen(?y) .
         @declare unseen(int) .",
    );
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");
    let roles = roles(&engine);
    let role = |name: &str| {
        roles
            .iter()
            .find(|(predicate, _)| predicate == name)
            .map(|(_, role)| *role)
            .unwrap_or_else(|| panic!("{name} has a role: {roles:?}"))
    };
    assert_eq!(
        role("edge"),
        PredicateRole::Intensional,
        "a fact gives facts like a rule"
    );
    assert_eq!(role("reach"), PredicateRole::Intensional);
    assert_eq!(role("both"), PredicateRole::Both);
    assert_eq!(
        role("given"),
        PredicateRole::Extensional,
        "an input is given"
    );
    assert_eq!(
        role("imported"),
        PredicateRole::Extensional,
        "rows added through `add_rows` are given"
    );
    assert_eq!(role("lonely"), PredicateRole::Intensional);
    assert_eq!(role("unseen"), PredicateRole::Extensional, "only ever read");
    assert!(
        roles.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "sorted by name: {roles:?}"
    );
}

/// A cancellation from before a run is cleared when the run starts,
/// and one during a run stops it at a rule boundary, after which a later run continues to the
/// same fixpoint.
#[test]
fn cancellation_stops_at_a_boundary_and_resumes() {
    let mut source = String::new();
    for index in 0..60 {
        source += &format!("edge({index}, {}) . ", index + 1);
    }

    source += "path(?x, ?y) :- edge(?x, ?y) . path(?x, ?z) :- edge(?x, ?y), path(?y, ?z) .";
    let load = || {
        let program = parse(&source);
        let mut engine = Engine::new();
        engine.set_program(program).expect("the program loads");
        engine
    };

    // A stale cancellation is cleared when the run starts.
    let mut engine = load();
    engine.cancel_token().cancel();
    engine
        .reason()
        .expect("a stale cancellation does not stop a fresh run");
    assert_eq!(count(&mut engine, "path"), 61 * 60 / 2);

    // A concurrent cancellation lands at a rule boundary or after the
    // fixpoint. Either way the engine ends at the same fixpoint,
    // continuing if it was cancelled. (Moving the engine into the thread
    // is also the compile-time proof that it is `Send`.)
    let mut engine = load();
    let token = engine.cancel_token();
    let handle = std::thread::spawn(move || {
        let outcome = engine.reason();
        (engine, outcome)
    });
    token.cancel();
    let (mut engine, outcome) = handle.join().expect("the run does not panic");
    if let Err(report) = outcome {
        assert_eq!(report.code(), codes::CANCELLED, "{report}");
        engine.reason().expect("resuming reaches the fixpoint");
    }

    assert_eq!(count(&mut engine, "path"), 61 * 60 / 2);
}

/// A cursor delivers a predicate's rows in bounded chunks, the same rows as reading them at
/// once, and delivers empty chunks once it is exhausted.
#[test]
fn cursors_page_through_the_rows() {
    let mut engine = run("
        edge(1, 2) . edge(2, 3) . edge(3, 4) . edge(4, 5) .
        path(?x, ?y) :- edge(?x, ?y) .
        path(?x, ?z) :- edge(?x, ?y), path(?y, ?z) .
    ");
    let all = engine.rows("path").expect("the predicate exists");
    assert_eq!(all.len(), 10);

    let mut cursor = engine.cursor("path").expect("the predicate exists");
    assert_eq!(cursor.remaining(), 10);
    let mut paged = Vec::new();
    let mut reads = 0;
    while !cursor.is_done() {
        let chunk = engine.read_rows(&mut cursor, 3).expect("the read succeeds");
        assert!(!chunk.is_empty() && chunk.len() <= 3);
        assert_eq!(chunk.arity(), 2);
        assert_eq!(chunk.column(0).len(), chunk.len());
        paged.extend(chunk.rows());
        reads += 1;
    }

    assert_eq!(reads, all.len().div_ceil(3));
    assert_eq!(paged, all);

    // An exhausted cursor keeps reading empty chunks, never errors.
    assert!(
        engine
            .read_rows(&mut cursor, 3)
            .expect("an exhausted cursor is not an error")
            .is_empty()
    );
}

/// A cursor that skips rows reads the rows after them, as a read from the start delivers them,
/// and a skip past the last row leaves nothing to read.
#[test]
fn a_cursor_skips_to_a_row() {
    let mut engine = run("
        edge(1, 2) . edge(2, 3) . edge(3, 4) . edge(4, 5) .
        path(?x, ?y) :- edge(?x, ?y) .
        path(?x, ?z) :- edge(?x, ?y), path(?y, ?z) .
    ");
    let all = engine.rows("path").expect("the predicate exists");
    assert_eq!(all.len(), 10);

    let mut cursor = engine.cursor("path").expect("the predicate exists");
    cursor.skip(4);
    assert_eq!((cursor.position(), cursor.remaining()), (4, 6));
    let chunk = engine.read_rows(&mut cursor, 3).expect("the read succeeds");
    assert_eq!(chunk.rows().collect::<Vec<_>>(), all[4..7]);

    // Skipping adds to what was read.
    cursor.skip(2);
    let chunk = engine.read_rows(&mut cursor, 3).expect("the read succeeds");
    assert_eq!(chunk.rows().collect::<Vec<_>>(), all[9..]);

    let mut cursor = engine.cursor("path").expect("the predicate exists");
    cursor.skip(25);
    assert!(cursor.is_done());
    assert_eq!(cursor.position(), 10);
    assert!(
        engine
            .read_rows(&mut cursor, 3)
            .expect("an exhausted cursor is not an error")
            .is_empty()
    );
}

/// The telemetry events of a run record that it reached the fixpoint,
/// how many facts it derived, and the rules it applied.
#[test]
fn telemetry_events_account_for_the_run() {
    let program = parse(
        "edge(1, 2) . edge(2, 3) . edge(3, 4) .
         reach(?x, ?y) :- edge(?x, ?y) .
         reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
    );
    let mut engine = Engine::new();
    let recorder = Arc::new(Recorder::new());
    engine.set_telemetry(recorder.clone());
    engine.set_program(program).expect("the program loads");
    recorder.set_rules(engine.compiled_rules());
    engine.reason().expect("reasoning reaches the fixpoint");

    assert_eq!(engine.compiled_rules().len(), 2);
    assert!(engine.compiled_rules()[0].contains("edge"));
    let snapshot = recorder.snapshot_json();
    assert!(snapshot.contains("\"finished\":true"), "{snapshot}");
    assert!(snapshot.contains("\"fixpoint\":true"), "{snapshot}");
    assert!(
        snapshot.contains(&format!("\"derived\":{}", engine.derived_fact_count())),
        "the stream's total matches the engine's: {snapshot}"
    );
    assert!(snapshot.contains("reach(?x, ?y)"), "{snapshot}");
}

/// The total that telemetry reports counts the facts of the program's predicates,
/// as the engine does, and not the tables that the engine adds for its own use.
#[test]
fn telemetry_counts_the_facts_that_the_engine_counts() {
    let program = parse(
        "p(1) . p(2) .
         c(1) :- ~p(7) .
         d(?x, ?y) :- p(?x), ?y = 5 .
         s(?x, #count(?y)) :- d(?x, ?y) .
         t(?x, !n) :- p(?x) .",
    );
    let mut engine = Engine::new();
    let recorder = Arc::new(Recorder::new());
    engine.set_telemetry(recorder.clone());
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let facts = engine.input_fact_count() + engine.derived_fact_count();
    assert_eq!(facts, 9);
    let snapshot = recorder.snapshot_json();
    assert!(
        snapshot.contains(&format!("\"total\":{facts},")),
        "{snapshot}"
    );
}

/// Telemetry compares the delta atom of a variant with the atoms that bind the first variable
/// of the rule's order, so a rule without variables, which has no order, is not observed.
#[test]
fn telemetry_observes_no_variant_of_a_rule_without_variables() {
    let program = parse(
        "p(1) .
         found() :- p(_) .
         copied(?x) :- found(), p(?x) .
         answer(yes) :- found() .",
    );
    let mut engine = Engine::new();
    let recorder = Arc::new(Recorder::new());
    engine.set_telemetry(recorder.clone());
    engine.set_program(program).expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    // Only the variant of `copied` led by `found()` sums the rows of the atom that leads, `p`.
    let snapshot = recorder.snapshot_json();
    let led: Vec<u64> = snapshot
        .split("\"ledRows\":")
        .skip(1)
        .map(|rest| {
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            digits.parse().expect("a count")
        })
        .collect();
    assert!(!led.is_empty(), "{snapshot}");
    assert!(led.iter().all(|&rows| rows <= 1), "{snapshot}");
}

/// The file name of an export under gzip compression ends with `.gz`, which is added once.
#[test]
fn a_gzipped_export_says_so_in_its_name() {
    let specification = |resource: Option<&str>, compression| {
        let mut specification = ExportSpec::csv("p");
        specification.resource = resource.map(str::to_owned);
        specification.compression = compression;
        specification
    };

    // Otherwise nothing that detects compression by name, this
    // engine's own reader included, can read the file back.
    assert_eq!(
        specification(None, Compression::Gzip).file_name(),
        "p.csv.gz"
    );
    assert_eq!(
        specification(Some("mine.csv"), Compression::Gzip).file_name(),
        "mine.csv.gz"
    );

    // A name that already ends with `.gz` does not get it twice.
    assert_eq!(
        specification(Some("mine.csv.gz"), Compression::Gzip).file_name(),
        "mine.csv.gz"
    );
    assert_eq!(specification(None, Compression::Auto).file_name(), "p.csv");
}

/// An export to memory under gzip compression is one whole gzip stream
/// of the bytes that the same export without compression writes.
#[test]
fn a_gzipped_export_to_memory_holds_the_whole_export() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("p(1, \"a\") . p(2, \"b\") ."))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let plain = engine
        .export_bytes(&ExportSpec::csv("p"))
        .expect("the export writes");
    let mut gzipped = ExportSpec::csv("p");
    gzipped.compression = Compression::Gzip;
    let compressed = engine.export_bytes(&gzipped).expect("the export writes");
    let mut read = Vec::new();
    Compression::Gzip
        .open_bytes(compressed.into(), "p.csv.gz")
        .read_to_end(&mut read)
        .expect("the bytes are one whole gzip stream");
    assert_eq!(read, plain);
}

/// Every method that reads a predicate's facts refuses one that no output needs alike,
/// also an import that no atom reads, whose number of columns the program does not give.
#[test]
fn a_predicate_that_no_output_needs_is_refused_alike_by_reads_and_exports() {
    let mut engine = Engine::new();
    engine
        .set_program(parse(
            "@import p from csv { resource: \"missing.csv\" } . q(1) . @output q .",
        ))
        .expect("the import is not read");
    engine.reason().expect("reasoning reaches the fixpoint");

    let read = engine.rows("p").expect_err("p is not loaded");
    assert_eq!(read.code(), codes::NOT_KEPT_IN_FULL);
    let exported = engine
        .export_bytes(&ExportSpec::csv("p"))
        .expect_err("p is not loaded");
    assert_eq!(exported.code(), codes::NOT_KEPT_IN_FULL);
    assert_eq!(exported.message(), read.message());
}

/// An export of delimiter-separated values refuses the `json` format also when it is given
/// through the API, since a cell is text and not a JSON value, while a JSON export takes it.
#[test]
fn only_a_json_export_takes_the_json_format() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("p(1, \"a\") ."))
        .expect("the program loads");
    engine.reason().expect("reasoning reaches the fixpoint");

    let formats = Some(vec![
        ColumnFormat::new(ValueFormat::Any),
        ColumnFormat::new(ValueFormat::Json),
    ]);
    let mut spec = ExportSpec::csv("p");
    spec.format = ExportFormat::Dsv {
        delimiter: b',',
        extension: String::from("csv"),
        formats: formats.clone(),
        columns: None,
    };
    let problem = engine
        .export_bytes(&spec)
        .expect_err("a cell of CSV is text");
    assert_eq!(problem.code(), codes::JSON_ONLY_FORMAT, "{problem:?}");

    spec.format = ExportFormat::Json {
        lines: true,
        formats,
        columns: None,
    };
    let written = engine.export_bytes(&spec).expect("JSON takes `json`");
    assert_eq!(String::from_utf8_lossy(&written).trim_end(), r#"[1, "a"]"#);
}

/// An export directive with an option that only applies to reading fails the load.
#[test]
fn an_export_rejects_the_options_that_describe_reading() {
    for (format, option) in [
        ("csv", "ignore_headers: true"),
        ("csv", "quoting: false"),
        ("csv", "on_error: warn"),
        ("json", "http_headers: { Accept: \"application/json\" }"),
        ("json", "on_error: warn"),
    ] {
        let source = format!(
            "p(1) .
@export p to {format} {{ {option} }} .
"
        );
        let program = parse(&source);
        let mut engine = Engine::new();
        let problem = one_error(
            engine
                .set_program(program)
                .expect_err("an option about reading has no business here"),
        );
        assert_eq!(problem.code(), codes::READ_OPTION_ON_EXPORT, "{problem:?}");
    }
}

/// A cursor notices any later work on its table, new blocks as much as a changed count,
/// and returns an error rather than rows that no longer match the table.
#[test]
fn cursors_notice_later_work_on_their_table() {
    let mut engine = run("
        @input edge .
        edge(1, 2) . edge(2, 3) .
        t(?x, ?y) :- edge(?x, ?y) .
        t(?x, ?z) :- t(?x, ?y), edge(?y, ?z) .
    ");
    let mut cursor = engine.cursor("t").expect("the predicate exists");
    let first = engine
        .read_rows(&mut cursor, 1)
        .expect("the first row reads");
    assert_eq!(first.len(), 1);
    engine
        .add_rows("edge", [vec![DataValue::integer(3), DataValue::integer(4)]])
        .expect("the rows land");
    engine.reason().expect("reasoning continues");
    let refusal = engine
        .read_rows(&mut cursor, 1)
        .expect_err("the table gained blocks since the cursor opened");
    assert_eq!(refusal.code(), codes::CURSOR_INVALIDATED, "{refusal:?}");
}

/// A read through a cursor on a predicate that a replacement rebuilt returns an error.
#[test]
fn cursors_notice_a_replacement_that_rebuilds_their_predicate() {
    let mut engine = run("p(1) . p(2) . q(?x) :- p(?x) .");
    let mut cursor = engine.cursor("p").expect("the predicate exists");

    // A changed fact of `p` makes the replacement drop the table of `p` and build another.
    engine
        .set_program(parse("p(1) . p(3) . q(?x) :- p(?x) ."))
        .expect("the program loads");
    let refusal = engine
        .read_rows(&mut cursor, 1)
        .expect_err("the table that the cursor was opened on is dropped");
    assert_eq!(refusal.code(), codes::CURSOR_INVALIDATED, "{refusal:?}");
}

/// An export of a predicate that no statement of the program mentions is an error,
/// and an output that the program declares but never uses is exported without rows.
#[test]
fn an_export_fails_for_a_predicate_the_program_does_not_mention() {
    let mut engine = run("p(1) .\n@output p, unused .");
    let refusal = engine
        .export_bytes(&ExportSpec::csv("typo"))
        .expect_err("no statement mentions `typo`");
    assert_eq!(refusal.code(), codes::UNKNOWN_PREDICATE, "{refusal:?}");
    assert_eq!(refusal.field("predicate"), Some("typo"));

    let bytes = engine
        .export_bytes(&ExportSpec::csv("unused"))
        .expect("a declared output is exported");
    assert!(bytes.is_empty(), "{bytes:?}");
}

/// The export methods return an error for an engine without a program,
/// also if there is nothing to write.
#[test]
fn an_export_fails_without_a_program() {
    let directory = TempDirectory::new();
    let mut engine = Engine::new();
    let refusal = engine
        .export(directory.path())
        .expect_err("no program is loaded");
    assert_eq!(refusal.code(), codes::NO_PROGRAM, "{refusal:?}");
    let refusal = engine
        .export_bytes(&ExportSpec::csv("p"))
        .expect_err("no program is loaded");
    assert_eq!(refusal.code(), codes::NO_PROGRAM, "{refusal:?}");
}

/// A source registered after a program whose text is not registered
/// gets a source id that the spans of the program do not use.
#[test]
fn a_registered_source_shares_no_file_id_with_an_unregistered_program() {
    let mut engine = Engine::new();

    // The program is parsed with the source id 0, and its text is not registered.
    engine
        .set_program(parse("p(1) ."))
        .expect("the program loads");
    let file = engine
        .register_source("later.rls", "q(1) .")
        .expect("the text is small");
    assert_ne!(file, SourceId::new(0));
    let registered: Vec<SourceId> = engine.sources().map(|source| source.file).collect();
    assert_eq!(registered, [file]);
}

/// A trace fails until a run has reached the fixpoint,
/// both before any run and after a cancelled one.
#[test]
fn traces_fail_on_a_store_short_of_the_fixpoint() {
    let mut source = String::new();
    for index in 0..60 {
        source += &format!("edge({index}, {}) . ", index + 1);
    }

    source += "path(?x, ?y) :- edge(?x, ?y) . path(?x, ?z) :- edge(?x, ?y), path(?y, ?z) .";
    let program = parse(&source);
    let mut engine = Engine::new();
    engine.set_program(program).expect("the program loads");
    let fact = Fact::parse("path(0, 60) .").expect("a fact");

    // Before any run and after a cancelled one, the stored facts are not at the
    // fixpoint, and after a completed run they are.
    let refusal = engine
        .trace(std::slice::from_ref(&fact))
        .expect_err("nothing ran yet");
    assert!(
        [codes::PENDING_UPDATES, codes::UNFINISHED].contains(&refusal.code()),
        "{refusal:?}"
    );
    let token = engine.cancel_token();
    let handle = std::thread::spawn(move || {
        let outcome = engine.reason();
        (engine, outcome)
    });
    token.cancel();
    let (mut engine, outcome) = handle.join().expect("the run does not panic");
    if outcome.is_err() {
        let refusal = engine
            .trace(std::slice::from_ref(&fact))
            .expect_err("the run was cut short");
        assert_eq!(refusal.code(), codes::UNFINISHED, "{refusal:?}");
        engine.reason().expect("resuming reaches the fixpoint");
    }

    let response = engine.trace(&[fact]).expect("the fixpoint is traceable");
    assert!(response.proof(0).is_some());
}

/// [set_program_text](Engine::set_program_text) registers, parses and sets a program text.
#[test]
fn a_program_text_is_carried_through_a_program_method() {
    let mut engine = Engine::new();
    engine
        .set_program_text("test.rls", "p(1) .\nq(?x) :- p(?x) .\n")
        .expect("the program loads");
    assert_eq!(
        arities(&engine),
        vec![(String::from("p"), 1), (String::from("q"), 1)]
    );
}

/// A text that does not parse fails with the parser's errors, whose spans point into the
/// registered text, and nothing is loaded.
#[test]
fn a_text_with_errors_fails_with_what_parsing_reported() {
    let mut engine = Engine::new();
    let refused = engine
        .set_program_text("test.rls", "p(1 .\nq(?x) :- p(?x) .\n")
        .expect_err("the first statement does not parse");
    assert!(!refused.is_empty());
    assert!(
        refused
            .iter()
            .all(|diagnostic| diagnostic.severity() == Severity::Error)
    );

    // The spans point into the registered text.
    let location = engine
        .span_location(refused[0].labels()[0].span)
        .expect("the text is registered");
    assert_eq!(location.source.as_deref(), Some("test.rls"));
    assert_eq!((location.line, location.column), (1, 5));
    assert!(engine.predicates().is_empty(), "nothing loaded");
}

/// [check_program_text](Engine::check_program_text) reports both the parser's errors
/// and the check's, and loads nothing.
#[test]
fn a_check_collects_what_parsing_and_the_engine_report() {
    let mut engine = Engine::new();

    // One statement does not parse, and the other is unsafe.
    let reported = engine.check_program_text("test.rls", "p(1 .\nq(?x, ?y) :- p(?x) .\n");
    let codes: Vec<String> = reported
        .diagnostics()
        .iter()
        .map(|diagnostic| diagnostic.code().to_string())
        .collect();
    assert!(codes.contains(&String::from("N1001")), "{codes:?}");
    assert!(codes.contains(&String::from("N2101")), "{codes:?}");
    assert!(engine.predicates().is_empty(), "nothing loaded");
}

/// Returns the instant in the one row of a predicate, in milliseconds since 1970.
fn instant(engine: &mut Engine, predicate: &str) -> i64 {
    let rows = engine.rows(predicate).expect("the predicate exists");
    let [row] = rows.as_slice() else {
        panic!("one row of {predicate}: {rows:?}");
    };
    match row[0].as_ref() {
        ValueRef::DateTime(instant) => instant
            .unix_millis()
            .expect("`NOW()` has whole milliseconds"),
        other => panic!("{predicate} holds no instant: {other:?}"),
    }
}

/// Every `NOW()` of an engine returns the instant at which the engine was created:
/// in parameters, facts and rules, after a setting changes, in an extension,
/// and in a run after the derived facts are discarded.
#[test]
fn every_now_returns_the_instant_at_which_the_engine_was_created() {
    let pause = || std::thread::sleep(Duration::from_millis(5));
    let mut earlier = Engine::new();
    pause();
    let mut later = Engine::new();
    later
        .set_program(parse("at(NOW()) ."))
        .expect("the program is set");
    later.reason().expect("reasoning reaches the fixpoint");

    pause();
    earlier
        .set_program(parse(
            "@parameter $set = NOW() .
             set($set) .
             fact(NOW()) .
             derived(?t) :- fact(?t), ?t = NOW() .
             spare(NOW()) .
             @output set, fact, derived .",
        ))
        .expect("the program is set");
    pause();
    earlier.reason().expect("reasoning reaches the fixpoint");
    let created = instant(&mut earlier, "fact");
    assert!(
        created < instant(&mut later, "at"),
        "the engine created first has the earlier instant"
    );

    pause();
    earlier
        .keep_predicates(PredicateSelection::Named(vec![String::from("spare")]))
        .expect("the fact is stored");
    pause();
    extend(&mut earlier, "extended(NOW()) . @output extended .")
        .expect("the extension is accepted");
    pause();
    earlier
        .discard_derived_facts()
        .expect("the engine has a program");
    earlier.reason().expect("reasoning reaches the fixpoint");
    for predicate in ["set", "derived", "spare", "extended"] {
        assert_eq!(instant(&mut earlier, predicate), created, "{predicate}");
    }
}

/// A replacement that fails leaves the sources of the engine's program,
/// so the engine still says where the program's rules are written.
#[test]
fn a_failed_replacement_keeps_the_sources_of_the_program() {
    let mut engine = Engine::new();
    engine
        .set_program_text(
            "main.rls",
            "r(1) .
q(?x) :- r(?x) .
",
        )
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    let written = engine
        .written_rule(1)
        .expect("the second statement is a rule")
        .source;
    assert!(written.is_some());

    engine
        .set_program_text("next.rls", "r(1, 2) . q(?x) :- r(?x) .\n")
        .expect_err("`r` is used with two numbers of columns");
    let rule = engine.written_rule(1).expect("the program is as it was");
    assert_eq!(rule.source, written);
}

/// A replacement drops the reports about the program that it replaces.
/// It keeps the reports about the new program, also those of linking it,
/// and a replacement that fails drops nothing.
#[test]
fn a_replacement_drops_the_reports_about_the_replaced_program() {
    let codes_of =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };

    let mut engine = Engine::new();
    engine
        .register_module("promises", "@output real, ghost . real(1) .")
        .expect("the name is a module name");
    engine
        .set_program_text(
            "main.rls",
            "r(1) . q(?x) :- r(?x) . never(?x) :- r(?x), 1/0 > 0 .\n",
        )
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    assert_eq!(codes_of(&engine), [codes::NEVER_FIRES]);

    engine
        .set_program_text("main.rls", "r(1, 2) . q(?x) :- r(?x) .\n")
        .expect_err("`r` is used with two numbers of columns");
    assert_eq!(codes_of(&engine), [codes::NEVER_FIRES]);

    engine
        .set_program_text(
            "main.rls",
            "@use promises {} as g .\nanswer(?x) :- g::real(?x) .\n",
        )
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    assert_eq!(codes_of(&engine), [codes::OFFERS_UNWRITTEN]);

    engine
        .set_program_text("main.rls", "r(1) . q(?x) :- r(?x) .\n")
        .unwrap_or_else(|problems| panic!("{problems:?}"));
    assert_eq!(codes_of(&engine), []);
}

/// A replacement keeps the reports about its own program
/// when it drops an import whose reading reported a warning.
#[test]
fn a_replacement_that_drops_a_read_import_keeps_its_own_reports() {
    let codes_of =
        |engine: &Engine| -> Vec<Code> { engine.reports().iter().map(Diagnostic::code).collect() };

    let mut engine = Engine::new();
    engine
        .register_module("promises", "@output real, ghost . real(1) .")
        .expect("the name is a module name");
    engine
        .register_resource("odd.csv", b"1\nx\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            "@import odd from csv { resource: \"odd.csv\", format: (int) } .\n\
             q(?x) :- odd(?x) .\n",
        ))
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(codes_of(&engine), [codes::MALFORMED_ROWS]);

    // The new program has no import, and linking it warns about `ghost`.
    engine
        .set_program(parse(
            "@use promises {} as g .\nanswer(?x) :- g::real(?x) .\n",
        ))
        .expect("the program is set");
    assert_eq!(codes_of(&engine), [codes::OFFERS_UNWRITTEN]);
}

/// A cursor on a predicate whose number of arguments only its import gives reads no rows
/// until a run reads a row of the import.
#[test]
fn a_cursor_on_a_predicate_that_no_run_sized_reads_no_rows() {
    let mut engine = Engine::new();
    engine
        .register_resource("p.csv", b"1,2\n".to_vec())
        .expect("the engine has no program");
    engine
        .set_program(parse(
            r#"@import p from csv { resource: "p.csv" } . @output p ."#,
        ))
        .expect("the program is set");

    let mut cursor = engine.cursor("p").expect("`p` has no rows yet");
    assert!(cursor.is_done());
    assert!(
        engine
            .read_rows(&mut cursor, PredicateCursor::DEFAULT_LIMIT)
            .expect("the cursor is valid")
            .is_empty()
    );

    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.cursor("p").expect("`p` has a row").remaining(), 1);
}

/// An output that no other statement names has no rows, before and after a run,
/// and no number of arguments, so that no listing of predicates names it.
#[test]
fn an_output_that_no_other_statement_names_has_no_rows() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("@output q, p . p(1) ."))
        .expect("the program is set");
    assert_eq!(engine.outputs(), ["q", "p"]);

    let reads_no_rows = |engine: &mut Engine, when: &str| {
        let rows = engine.row_count("q").expect("`q` is an output");
        assert_eq!(rows, 0, "{when}");
        let mut cursor = engine.cursor("q").expect("`q` is an output");
        assert!(cursor.is_done(), "{when}");
        let chunk = engine
            .read_rows(&mut cursor, PredicateCursor::DEFAULT_LIMIT)
            .expect("the cursor is valid");
        assert!(chunk.is_empty(), "{when}");
        let rows = engine.rows("q").expect("`q` is an output");
        assert!(rows.is_empty(), "{when}");
        assert!(engine.argument_types("q").is_none(), "{when}");
        assert_eq!(engine.predicate("q"), None, "{when}");
        assert_eq!(arities(engine), [("p".into(), 1)], "{when}");
    };

    reads_no_rows(&mut engine, "before a run");
    engine.reason().expect("reasoning reaches the fixpoint");
    reads_no_rows(&mut engine, "after a run");
}

/// An `@input` that no statement gives a number of arguments has no rows until rows are added,
/// which give it their number of values.
#[test]
fn an_input_without_a_number_of_arguments_has_no_rows_until_rows_are_added() {
    let mut engine = Engine::new();
    engine
        .set_program(parse("@input q ."))
        .expect("the program is set");
    assert_eq!(engine.row_count("q").expect("`q` is an input"), 0);
    assert!(engine.rows("q").expect("`q` is an input").is_empty());
    assert_eq!(engine.predicate("q"), None);

    engine
        .add_rows("q", [vec![DataValue::integer(1), DataValue::integer(2)]])
        .expect("`q` is an input");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("`q` is an input"), 1);
    assert_eq!(arities(&engine), [("q".into(), 2)]);
}

/// A change that leaves nothing to read or derive keeps the fixpoint,
/// so the facts can be traced without another run.
#[test]
fn a_change_that_leaves_nothing_to_derive_keeps_the_fixpoint() {
    let source = "@parameter $limit: int = 2 .
                  n(1) . n(2) . n(3) .
                  small(?x) :- n(?x), ?x < $limit .";
    let mut engine = run(source);
    assert!(engine.is_at_fixpoint());

    engine
        .set_program(parse(source))
        .expect("the same program is set");
    assert!(engine.is_at_fixpoint(), "the same program");
    engine
        .set_parameter("limit", 2)
        .expect("the program declares the parameter");
    assert!(
        engine.is_at_fixpoint(),
        "the value that the declaration states"
    );
    engine
        .keep_predicates(PredicateSelection::Named(vec![String::from("small")]))
        .expect("the predicate is an output already");
    assert!(
        engine.is_at_fixpoint(),
        "a predicate that is kept in full already"
    );

    let fact = Fact::parse("small(1) .").expect("the fact parses");
    let response = engine
        .trace(&[fact])
        .expect("the engine is at the fixpoint");
    assert!(response.proof(0).is_some(), "the fact holds");
}

/// A change that leaves something to read or derive ends the fixpoint until the next run.
#[test]
fn a_change_that_leaves_work_ends_the_fixpoint() {
    let rules = "low(?x) :- n(?x), ?x < 2 . low(?x) :- n(?x), ?x < 1 . @output low .";
    let mut engine = run(&format!("n(1) . n(2) . {rules}"));
    let fact = Fact::parse("low(1) .").expect("the fact parses");

    let changes = [
        ("a new fact", format!("n(0) . n(1) . n(2) . {rules}")),
        ("a removed fact", format!("n(1) . n(2) . {rules}")),
        (
            "a removed rule",
            String::from("n(1) . n(2) . low(?x) :- n(?x), ?x < 2 . @output low ."),
        ),
    ];
    for (change, source) in changes {
        engine
            .set_program(parse(&source))
            .expect("the program is replaced");
        assert!(!engine.is_at_fixpoint(), "{change}");
        engine
            .trace(std::slice::from_ref(&fact))
            .expect_err("the engine is not at the fixpoint");
        engine.reason().expect("reasoning continues");
        assert!(engine.is_at_fixpoint(), "{change}");
    }

    engine
        .register_resource("t.csv", b"7\n".to_vec())
        .expect("no import reads the resource");
    assert!(engine.is_at_fixpoint(), "a resource that no import reads");
    extend(
        &mut engine,
        r#"@import t from csv { resource: "t.csv", format: (int) } . @output t ."#,
    )
    .expect("the program is extended");
    assert!(!engine.is_at_fixpoint(), "an import that is not read yet");
    engine.reason().expect("reasoning continues");
    assert!(engine.is_at_fixpoint());
    assert_eq!(count(&mut engine, "t"), 1);
}
