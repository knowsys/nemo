//! The wasm API, end to end:
//! real `wasm_bindgen_test`s, run with `wasm-pack test --node nemo-wasm`
//! (or headless browsers in CI).

#![cfg(target_arch = "wasm32")]

use js_sys::{Array, Reflect};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::wasm_bindgen_test;

use nemo_wasm::{NemoEngine, NemoProgram};

/// The ancestor program every test uses.
const ANCESTORS: &str = "
    parent(alice, bob) . parent(bob, carol) .
    ancestor(?x, ?y) :- parent(?x, ?y) .
    ancestor(?x, ?z) :- parent(?x, ?y), ancestor(?y, ?z) .
";

/// An engine with the ancestor program, reasoned to the fixpoint.
fn reasoned() -> NemoEngine {
    let program = NemoProgram::parse(String::from(ANCESTORS), None);
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    engine
}

#[wasm_bindgen_test]
fn programs_parse_and_inspect() {
    let program = NemoProgram::parse(String::from(ANCESTORS), None);
    assert!(program.ok());
    assert_eq!(program.statement_count(), 4);
    assert_eq!(program.predicates().length(), 2);
}

#[wasm_bindgen_test]
fn parse_is_total_and_reports() {
    let program = NemoProgram::parse(String::from("p(?x :- q(?x) ."), None);
    assert!(!program.ok());
    let diagnostics: Array = program.diagnostics().into();
    let first = diagnostics.get(0);
    let code = Reflect::get(&first, &JsValue::from_str("code")).expect("a code");
    assert_eq!(code.as_string().as_deref(), Some("N1001"));
}

#[wasm_bindgen_test]
fn reasoning_and_rows() {
    let mut engine = reasoned();
    let rows = engine.rows("ancestor").expect("the predicate exists");
    assert_eq!(rows.length(), 3);
    assert_eq!(engine.row_count("ancestor").expect("registered"), 3);
    // Cells are tagged IRI objects.
    let row: Array = rows.get(0).into();
    let cell = row.get(0);
    let kind = Reflect::get(&cell, &JsValue::from_str("kind")).expect("a kind");
    assert_eq!(kind.as_string().as_deref(), Some("iri"));
}

#[wasm_bindgen_test]
fn substrings_reach_past_32_bit_counts() {
    // `usize` has 32 bits here, fewer than a window without a length spans.
    let program = NemoProgram::parse(
        String::from(
            r#"tail(SUBSTR("abcdef", 3)) . far(SUBSTR("abcdef", 5000000000)) .
               window(SUBSTR("abcdef", 3, 5000000000)) ."#,
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    for (predicate, expected) in [("tail", "cdef"), ("far", ""), ("window", "cdef")] {
        let rows = engine.rows(predicate).expect("the predicate exists");
        let row: Array = rows.get(0).into();
        assert_eq!(
            row.get(0).as_string().as_deref(),
            Some(expected),
            "{predicate}"
        );
    }
}

#[wasm_bindgen_test]
fn the_clock_and_the_draws_come_from_javascript() {
    let program = NemoProgram::parse(
        String::from(
            "seed(1) . seed(2) .
             drawn(?s, ?t, ?r, ?u) :- seed(?s), ?t = NOW(), ?r = RAND(), ?u = UUID() .",
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("drawn").expect("registered"), 2);

    // The instant is JavaScript's, not the epoch of a missing clock.
    let row: Array = engine
        .rows("drawn")
        .expect("the predicate exists")
        .get(0)
        .into();
    let lexical = Reflect::get(&row.get(1), &JsValue::from_str("lexical")).expect("a lexical");
    assert!(!lexical.as_string().expect("a string").starts_with("1970"));
}

#[wasm_bindgen_test]
fn cursors_page_through_the_rows() {
    let mut engine = reasoned();
    let mut cursor = engine.cursor("ancestor").expect("the predicate exists");
    assert_eq!(cursor.remaining(), 3);
    // A read returns as many rows as its limit, until the rows run out.
    let mut delivered = Vec::new();
    for expected in [2, 1, 0] {
        let rows = engine
            .read_rows(&mut cursor, Some(2), None)
            .expect("the read succeeds");
        assert_eq!(rows.length(), expected);
        delivered.extend(rows.iter());
    }
    assert!(cursor.done());

    // Each row carries its entry id, its tagged values, and the same
    // values in term syntax.
    let field = |row: &JsValue, name: &str| Reflect::get(row, &name.into()).expect("the field");
    for (position, row) in delivered.iter().enumerate() {
        assert_eq!(field(row, "entryId").as_f64(), Some(position as f64));
    }
    let values: Array = field(&delivered[0], "values").into();
    let kind = Reflect::get(&values.get(0), &"kind".into()).expect("a kind");
    assert_eq!(kind.as_string().as_deref(), Some("iri"));
    let terms: Array = field(&delivered[0], "terms").into();
    let text = terms.get(0).as_string().expect("a term");
    // A bare name is written without angle brackets.
    assert!(["alice", "bob"].contains(&text.as_str()), "{text}");
    // Without `forms`, a row has no parts.
    assert!(field(&delivered[0], "parts").is_undefined());

    // A cursor that skips rows reads the rows after them, under their entry ids.
    let mut cursor = engine.cursor("ancestor").expect("the predicate exists");
    cursor.skip(2);
    assert_eq!((cursor.position(), cursor.remaining()), (2, 1));
    let rows = engine
        .read_rows(&mut cursor, Some(5), None)
        .expect("the read succeeds");
    assert_eq!(rows.length(), 1);
    assert_eq!(field(&rows.get(0), "entryId").as_f64(), Some(2.0));
    let skipped: Array = field(&rows.get(0), "terms").into();
    let last: Array = field(&delivered[2], "terms").into();
    assert_eq!(skipped.get(0).as_string(), last.get(0).as_string());
}

/// The kind of a dateTime, a date and a duration is the name of its type,
/// as `argumentTypes` writes it.
#[wasm_bindgen_test]
fn the_kind_of_a_temporal_value_is_the_name_of_its_type() {
    let typed = |lexical: &str, datatype: &str| {
        format!("\"{lexical}\"^^<http://www.w3.org/2001/XMLSchema#{datatype}>")
    };
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(
            format!(
                "p({}, {}, {}, {}) .",
                typed("2024-03-01", "date"),
                typed("2024-03-01T12:00:00Z", "dateTime"),
                typed("PT1H", "dayTimeDuration"),
                typed("P1Y", "yearMonthDuration"),
            ),
            None,
        )
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    let types = engine
        .argument_types("p")
        .expect("the predicate is an output");
    let row: Array = engine
        .rows("p")
        .expect("the predicate exists")
        .get(0)
        .into();
    let kinds: Vec<String> = row
        .iter()
        .map(|value| {
            Reflect::get(&value, &"kind".into())
                .expect("a kind")
                .as_string()
                .expect("a string")
        })
        .collect();
    assert_eq!(
        kinds,
        ["date", "datetime", "daytimeduration", "yearmonthduration"]
    );
    assert_eq!(types, kinds);

    // A value is given to the engine under the same kinds.
    engine
        .set_program_text(String::from("@input q . r(?x) :- q(?x) ."), None)
        .expect("the program is set");
    engine
        .add_rows("q", &Array::of1(&row.slice(2, 3)))
        .expect("the duration converts");
    engine.reason().expect("reasoning reaches the fixpoint");
    let derived: Array = engine
        .rows("r")
        .expect("the predicate exists")
        .get(0)
        .into();
    let kind = Reflect::get(&derived.get(0), &"kind".into()).expect("a kind");
    assert_eq!(kind.as_string().as_deref(), Some("daytimeduration"));
}

/// A row read with the form `parts` has each value as the parts of its term, with the IRIs
/// under the prefixes of the program, and only the forms that were asked for.
#[wasm_bindgen_test]
fn rows_have_the_parts_of_their_values_on_request() {
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(
            String::from("@prefix ex: <http://example.org/> . p(ex:stop(\"Hbf\", ex:a)) ."),
            None,
        )
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    let mut cursor = engine.cursor("p").expect("the predicate exists");
    let rows = engine
        .read_rows(&mut cursor, None, Some(vec![String::from("parts")]))
        .expect("the read succeeds");
    let row = rows.get(0);
    let field = |object: &JsValue, name: &str| Reflect::get(object, &name.into()).expect("a field");
    assert!(field(&row, "values").is_undefined());
    assert!(field(&row, "terms").is_undefined());

    let values: Array = field(&row, "parts").into();
    let parts: Array = values.get(0).into();
    let described: Vec<[String; 3]> = parts
        .iter()
        .map(|part| {
            let text = |name: &str| field(&part, name).as_string().expect("a string");
            [text("role"), text("type"), text("text")]
        })
        .collect();
    let part = |role: &str, datatype: &str, text: &str| [role, datatype, text].map(str::to_owned);
    assert_eq!(
        described,
        [
            part("label", "tuple", "ex:stop"),
            part("punctuation", "tuple", "("),
            part("content", "string", "\"Hbf\""),
            part("punctuation", "tuple", ", "),
            part("content", "iri", "ex:a"),
            part("punctuation", "tuple", ")"),
        ]
    );
    // A part that names an IRI has the IRI, and any other part has none.
    assert_eq!(
        field(&parts.get(0), "iri").as_string().as_deref(),
        Some("http://example.org/stop")
    );
    assert!(field(&parts.get(1), "iri").is_undefined());

    // A form of another name is refused.
    let mut cursor = engine.cursor("p").expect("the predicate exists");
    engine
        .read_rows(&mut cursor, None, Some(vec![String::from("cells")]))
        .expect_err("`cells` is no form");
}

#[wasm_bindgen_test]
fn discarded_rows_can_be_given_again() {
    let one_row = |value: JsValue| JsValue::from(Array::of1(&Array::of1(&value).into()));
    let mut engine = NemoEngine::new();
    engine
        .add_rows("p", &one_row(JsValue::from_str("x")))
        .expect("rows import");
    let program = NemoProgram::parse(
        String::from("@input p . @declare p(int) . q(?x) :- p(?x) ."),
        None,
    );
    assert!(
        engine.set_program(&program).is_err(),
        "the declaration refuses the row"
    );
    assert!(engine.discard_added_rows("p").expect("not suspended"));
    assert!(!engine.discard_added_rows("p").expect("not suspended"));
    engine
        .add_rows("p", &one_row(JsValue::from_f64(2.0)))
        .expect("rows import");
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("registered"), 1);
}

#[wasm_bindgen_test]
fn imported_rows_round_trip() {
    // One value per conversion-table row, through a rule and back.
    let values = Array::new();
    values.push(&JsValue::from_str("plain"));
    values.push(&JsValue::from_bool(true));
    values.push(&JsValue::from_f64(42.0));
    values.push(&JsValue::from_f64(2.5));
    values.push(
        &js_sys::BigInt::new(&JsValue::from_str("12345678901234567890123"))
            .unwrap()
            .into(),
    );
    // The extremes of the engine's integers cross as BigInts too.
    for extreme in [i64::MIN, i64::MAX] {
        values.push(&js_sys::BigInt::from(extreme).into());
    }
    for tagged in [
        r#"{"kind": "iri", "value": "alice"}"#,
        r#"{"kind": "lang", "text": "hallo", "language": "de"}"#,
        r#"{"kind": "float", "value": 2.5}"#,
        r#"{"kind": "decimal", "lexical": "1.5"}"#,
        r#"{"kind": "datetime", "lexical": "2024-03-01T12:30:00Z"}"#,
        r#"{"kind": "date", "lexical": "2024-03-01+05:30"}"#,
        r#"{"kind": "time", "lexical": "12:30:00.25"}"#,
        r#"{"kind": "duration", "lexical": "P1Y2M"}"#,
        r#"{"kind": "literal", "lexical": "5cm", "datatype": "http://example.org/unit"}"#,
        r#"{"kind": "tuple", "label": "point", "elements": [1, 2]}"#,
        r#"{"kind": "map", "pairs": [[{"kind": "iri", "value": "port"}, 8080]]}"#,
    ] {
        values.push(&js_sys::JSON::parse(tagged).expect("the sample parses"));
    }
    let nested = Array::of2(&JsValue::from_f64(1.0), &JsValue::from_f64(2.0));
    values.push(&nested.into());

    let rows: Array = values
        .iter()
        .map(|value| JsValue::from(Array::of1(&value)))
        .collect();
    let mut engine = NemoEngine::new();
    engine.add_rows("p", &rows.into()).expect("rows import");
    let program = NemoProgram::parse(String::from("@input p . q(?x) :- p(?x) ."), None);
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let back = engine.rows("q").expect("the predicate exists");
    assert_eq!(back.length(), values.length());
    // Every cell comes back in the JS form the conversion table
    // promises, since a kind that changed on the way would keep the count.
    let mut forms: Vec<String> = back
        .iter()
        .map(|row| describe(&Array::from(&row).get(0)))
        .collect();
    forms.sort();
    let mut expected: Vec<String> = [
        r#""plain""#,
        "true",
        "42",
        "2.5",
        "12345678901234567890123n",
        "-9223372036854775808n",
        "9223372036854775807n",
        r#"{kind:"iri",value:"alice"}"#,
        r#"{kind:"lang",text:"hallo",language:"de"}"#,
        r#"{kind:"float",value:2.5}"#,
        r#"{kind:"decimal",lexical:"1.5"}"#,
        r#"{kind:"datetime",lexical:"2024-03-01T12:30:00Z"}"#,
        r#"{kind:"date",lexical:"2024-03-01+05:30"}"#,
        r#"{kind:"time",lexical:"12:30:00.25"}"#,
        // A duration of months only has the kind of its type.
        r#"{kind:"yearmonthduration",lexical:"P1Y2M"}"#,
        r#"{kind:"literal",lexical:"5cm",datatype:"http://example.org/unit"}"#,
        r#"{kind:"tuple",label:"point",elements:[1,2]}"#,
        r#"{kind:"map",pairs:[[{kind:"iri",value:"port"},8080]]}"#,
        "[1,2]",
    ]
    .map(String::from)
    .to_vec();
    expected.sort();
    assert_eq!(forms, expected);
    // Feeding the results back derives the identical table, the
    // round-trip check on the engine's side.
    let mut again = NemoEngine::new();
    again
        .add_rows("p", &back.into())
        .expect("results re-import");
    let program = NemoProgram::parse(String::from("@input p . q(?x) :- p(?x) ."), None);
    again.set_program(&program).expect("the program is set");
    again.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(
        again.row_count("q").expect("registered"),
        values.length() as usize
    );
}

/// A JS value spelled out for comparison:
/// JSON, except that a BigInt, which `JSON.stringify` cannot serialize, is written as `<digits>n`.
fn describe(value: &JsValue) -> String {
    if let Ok(big) = value.clone().dyn_into::<js_sys::BigInt>() {
        let digits = big.to_string(10).expect("radix 10 is valid");
        return format!("{}n", String::from(digits));
    }
    if let Some(text) = value.as_string() {
        return format!("{text:?}");
    }
    if let Some(flag) = value.as_bool() {
        return flag.to_string();
    }
    if let Some(number) = value.as_f64() {
        return number.to_string();
    }
    if Array::is_array(value) {
        let elements: Vec<String> = Array::from(value)
            .iter()
            .map(|element| describe(&element))
            .collect();
        return format!("[{}]", elements.join(","));
    }
    let object = js_sys::Object::from(value.clone());
    let fields: Vec<String> = js_sys::Object::keys(&object)
        .iter()
        .map(|key| {
            let field = Reflect::get(value, &key).expect("a listed key reads");
            format!(
                "{}:{}",
                key.as_string().expect("keys are strings"),
                describe(&field)
            )
        })
        .collect();
    format!("{{{}}}", fields.join(","))
}

#[wasm_bindgen_test]
fn registered_modules_are_what_a_use_reads() {
    let mut engine = NemoEngine::new();
    engine
        .register_module(
            "lib::tc",
            String::from(
                "@input edge . @output reach . reach(?x, ?y) :- edge(?x, ?y) . \
                 reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .",
            ),
        )
        .expect("the module registers");
    let program = NemoProgram::parse(
        String::from(
            "link(1, 2) . link(2, 3) . @use lib::tc { edge: link } as t . \
             out(?x, ?y) :- t::reach(?x, ?y) .",
        ),
        None,
    );
    engine.set_program(&program).expect("the module links");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("out").expect("registered"), 3);
}

#[wasm_bindgen_test]
fn registered_resources_feed_imports() {
    let mut engine = NemoEngine::new();
    engine
        .register_resource("data.csv", &JsValue::from_str("a,1\nb,2\nc,3\n"))
        .expect("the resource registers");
    let program = NemoProgram::parse(
        String::from("@import p from csv { resource: \"data.csv\" } . q(?x) :- p(?x, ?y) ."),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("the import reads the bytes");
    assert_eq!(engine.row_count("q").expect("registered"), 3);
}

/// The code of the first diagnostic a thrown error carries.
fn thrown_code(thrown: &JsValue) -> Option<String> {
    let diagnostics: Array = Reflect::get(thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    Reflect::get(&diagnostics.get(0), &JsValue::from_str("code"))
        .expect("a code")
        .as_string()
}

/// A response for `resume`, to the request listed as `entry`.
fn response_to(entry: &JsValue, fields: &[(&str, JsValue)]) -> JsValue {
    let response = js_sys::Object::new();
    let id = Reflect::get(entry, &JsValue::from_str("id")).expect("an id");
    Reflect::set(&response, &JsValue::from_str("id"), &id).expect("settable");
    for (name, value) in fields {
        Reflect::set(&response, &JsValue::from_str(name), value).expect("settable");
    }
    response.into()
}

#[wasm_bindgen_test]
fn a_started_run_is_suspended_until_resume_has_the_responses() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/data.csv\", \
             http_headers: { Authorization: \"Bearer t\" } } . q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    // A wasm build has no client: the synchronous run throws.
    engine.set_program(&program).expect("the program is set");
    let thrown = engine.reason().expect_err("nothing fetches");
    assert_eq!(thrown_code(&thrown).as_deref(), Some("N6302"));
    assert_eq!(engine.pending_requests().expect("the list").length(), 0);

    let requests: Array = engine.start_reason().expect("the run is suspended").into();
    assert_eq!(requests.length(), 1);
    assert_eq!(engine.pending_requests().expect("the list").length(), 1);
    let entry = requests.get(0);
    let field = |name: &str| Reflect::get(&entry, &JsValue::from_str(name)).expect("the field");
    assert_eq!(
        field("url").as_string().as_deref(),
        Some("https://example.org/data.csv")
    );
    assert_eq!(field("method").as_string().as_deref(), Some("GET"));
    assert_eq!(field("accept").as_string().as_deref(), Some("text/csv"));
    let headers: Array = field("headers").into();
    let header: Array = headers.get(0).into();
    assert_eq!(header.get(0).as_string().as_deref(), Some("Authorization"));
    assert_eq!(header.get(1).as_string().as_deref(), Some("Bearer t"));
    assert!(field("form").is_null());

    assert!(u64::try_from(field("id")).is_ok(), "the id is a BigInt");
    let responses = Array::of1(&response_to(
        &entry,
        &[("body", JsValue::from_str("a,1\nb,2\n"))],
    ));
    let done = engine
        .resume(&responses)
        .expect("the run reaches the fixpoint");
    assert!(done.is_null(), "nothing is suspended any more");
    assert_eq!(engine.pending_requests().expect("the list").length(), 0);
    assert_eq!(engine.row_count("q").expect("registered"), 2);
}

#[wasm_bindgen_test]
fn a_failed_response_fails_the_run() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/data.csv\" } . \
             q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    let requests: Array = engine.start_reason().expect("the run is suspended").into();
    let entry = requests.get(0);
    let responses = Array::of1(&response_to(
        &entry,
        &[
            ("status", JsValue::from(404)),
            ("message", JsValue::from_str("Not Found")),
        ],
    ));
    let failed = engine.resume(&responses).expect_err("the import fails");
    assert_eq!(thrown_code(&failed).as_deref(), Some("N5401"));
    assert_eq!(engine.pending_requests().expect("the list").length(), 0);
}

#[wasm_bindgen_test]
fn a_status_that_is_no_http_status_is_refused() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/data.csv\" } . \
             q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    let requests: Array = engine.start_reason().expect("the run is suspended").into();
    let entry = requests.get(0);
    for status in [
        JsValue::from(70000),
        JsValue::from(-1),
        JsValue::from_str("404"),
    ] {
        let responses = Array::of1(&response_to(
            &entry,
            &[("status", status), ("message", JsValue::from_str("odd"))],
        ));
        engine
            .resume(&responses)
            .expect_err("the response is refused");
        // Nothing was taken: the request is still pending.
        assert_eq!(engine.pending_requests().expect("the list").length(), 1);
    }
}

#[wasm_bindgen_test]
fn resume_throws_for_ids_the_pending_requests_do_not_list() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/data.csv\" } . \
             q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    let requests: Array = engine.start_reason().expect("the run is suspended").into();
    let body = [("body", JsValue::from_str("a,1\n"))];
    let listed = response_to(&requests.get(0), &body);
    let unlisted = js_sys::Object::new();
    Reflect::set(
        &unlisted,
        &JsValue::from_str("id"),
        &JsValue::from(1_000_000),
    )
    .expect("settable");
    let unlisted = response_to(&unlisted, &body);
    for responses in [Array::of1(&unlisted), Array::of2(&listed, &listed)] {
        engine
            .resume(&responses)
            .expect_err("the ids do not match the pending requests");
        // Nothing was taken: the request is still pending.
        assert_eq!(engine.pending_requests().expect("the list").length(), 1);
    }
}

#[wasm_bindgen_test]
fn predicates_report_their_roles_and_the_declared_outputs() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from("edge(1, 2) . reach(?x, ?y) :- edge(?x, ?y) . @output reach ."),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let outputs = engine.outputs();
    assert_eq!(outputs.length(), 1);
    assert_eq!(outputs.get(0).as_string().as_deref(), Some("reach"));
    let predicates = engine.predicates();
    assert_eq!(predicates.length(), 2);
    let first: Array = predicates.get(0).into();
    assert_eq!(first.get(0).as_string().as_deref(), Some("edge"));
    assert_eq!(first.get(1).as_f64(), Some(2.0));
    // A fact gives its predicate facts as a rule does.
    assert_eq!(first.get(2).as_string().as_deref(), Some("intensional"));
    // A cursor knows the entry id of its next row.
    let mut cursor = engine.cursor("reach").expect("the predicate exists");
    assert_eq!(cursor.position(), 0);
    engine
        .read_rows(&mut cursor, Some(1), None)
        .expect("the read succeeds");
    assert_eq!(cursor.position(), 1);
}

/// An output that no other statement names has no rows and no types,
/// and the predicates do not list it.
#[wasm_bindgen_test]
fn an_output_that_no_other_statement_names_has_no_rows() {
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(String::from("@output q, p . p(1) ."), None)
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.outputs().length(), 2);
    assert_eq!(engine.row_count("q").expect("`q` is an output"), 0);
    assert_eq!(engine.rows("q").expect("`q` is an output").length(), 0);
    assert!(engine.argument_types("q").is_none());
    assert_eq!(engine.predicates().length(), 1);
}

#[wasm_bindgen_test]
fn evaluation_errors_are_counted_by_kind() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from("p(1, 0) . p(4, 2) . q(?z) :- p(?x, ?y), ?z = ?x / ?y ."),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let counts: Array = engine
        .evaluation_error_counts()
        .expect("the counts convert")
        .into();
    assert_eq!(counts.length(), 1);
    let entry = counts.get(0);
    let field = |name: &str| Reflect::get(&entry, &JsValue::from_str(name)).expect("a field");
    assert_eq!(
        field("kind").as_string().as_deref(),
        Some("division by zero")
    );
    assert_eq!(field("count").as_f64(), Some(1.0));
}

#[wasm_bindgen_test]
fn exports_serialize_to_bytes() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from("p(1, alice) . p(2, bob) . @export p to csv ."),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let tables = engine.export_files().expect("exports serialize");
    let content = Reflect::get(&tables, &JsValue::from_str("p.csv")).expect("the file exists");
    let bytes: js_sys::Uint8Array = content.into();
    let text = String::from_utf8(bytes.to_vec()).expect("CSV is text");
    let sorted = |text: &str| {
        let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
        lines.sort_unstable();
        lines
    };
    assert_eq!(sorted(&text), ["1,alice", "2,bob"]);
    // Any predicate serializes on request, declared export or not.
    let bytes = engine
        .export_predicate("p")
        .expect("a held predicate serializes");
    let text = String::from_utf8(bytes.to_vec()).expect("CSV is text");
    assert_eq!(sorted(&text), ["1,alice", "2,bob"]);
    assert!(engine.export_predicate("nowhere").is_err());
}

#[wasm_bindgen_test]
fn each_listed_export_serializes_by_its_file_name() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(
        String::from(
            "p(1, alice) . q(2, bob) . r(3, <http://example.org/is>, 4) .\n\
             @export p to csv .\n\
             @export p to tsv { resource: \"out/pairs.tsv\" } .\n\
             @export q to tsv { resource: \"\" } .\n\
             @export r to ntriples { resource: \"\" } .",
        ),
        None,
    );
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let specs: Array = engine.export_specs().expect("the exports convert").into();
    let listed: Vec<(String, String)> = specs
        .iter()
        .map(|spec| {
            let field = |name: &str| {
                Reflect::get(&spec, &JsValue::from_str(name))
                    .expect("a field")
                    .as_string()
                    .expect("a string")
            };
            (field("predicate"), field("fileName"))
        })
        .collect();
    // The export to standard output has the name of one without a resource.
    let expected = [
        ("p", "p.csv"),
        ("p", "out/pairs.tsv"),
        ("q", "q.tsv"),
        ("r", "r.nt"),
    ];
    assert_eq!(
        listed
            .iter()
            .map(|(predicate, name)| (predicate.as_str(), name.as_str()))
            .collect::<Vec<_>>(),
        expected
    );
    let content = |engine: &mut NemoEngine, name: &str| {
        let bytes = engine
            .export_file(name)
            .expect("a listed export serializes");
        String::from_utf8(bytes.to_vec()).expect("the export is text")
    };
    assert_eq!(content(&mut engine, "p.csv").trim_end(), "1,alice");
    assert_eq!(content(&mut engine, "out/pairs.tsv").trim_end(), "1\talice");
    assert_eq!(content(&mut engine, "q.tsv").trim_end(), "2\tbob");
    let files = engine.export_files().expect("exports serialize");
    assert_eq!(
        js_sys::Object::keys(&files)
            .iter()
            .filter_map(|name| name.as_string())
            .collect::<Vec<_>>(),
        ["p.csv", "out/pairs.tsv", "q.tsv", "r.nt"]
    );
    assert!(engine.export_file("p.tsv").is_err());
    // A warning about an export names the file as the export is listed: RDF cannot write the
    // fact of `r`, whose subject is a number.
    assert_eq!(content(&mut engine, "r.nt"), "");
    let reports: Array = engine.reports().into();
    let warning = reports.get(reports.length() - 1);
    let fields = Reflect::get(&warning, &JsValue::from_str("fields")).expect("the fields");
    assert_eq!(
        Reflect::get(&fields, &JsValue::from_str("resource"))
            .expect("a field")
            .as_string()
            .as_deref(),
        Some("r.nt")
    );
}

#[wasm_bindgen_test]
fn the_engine_continues_across_stages() {
    // Rows given after the fixpoint are deltas; the program set again with one more rule
    // keeps the stored data; another program refuses the given rows until they are
    // discarded; and discarding the derived facts makes the next run derive them again.
    let program = NemoProgram::parse(format!("@input parent .\n{ANCESTORS}"), None);
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    let row = Array::of1(&JsValue::from(Array::of2(
        &js_sys::JSON::parse(r#"{"kind": "iri", "value": "carol"}"#).expect("parses"),
        &js_sys::JSON::parse(r#"{"kind": "iri", "value": "dave"}"#).expect("parses"),
    )));
    engine
        .add_rows("parent", &row.into())
        .expect("rows join an engine with a program");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.row_count("ancestor").expect("registered"), 6);

    let more = NemoProgram::parse(String::from("forebear(?x) :- ancestor(?x, ?y) ."), None);
    let extended = engine
        .program()
        .expect("the engine has a program")
        .concat(&more);
    engine
        .set_program(&extended)
        .expect("the program with the new rule is set");
    engine.reason().expect("the new rule reasons");
    assert_eq!(engine.row_count("forebear").expect("registered"), 3);

    let replacement = NemoProgram::parse(
        String::from("parent(alice, bob) . ancestor(?x, ?y) :- parent(?x, ?y) ."),
        None,
    );
    engine
        .set_program(&replacement)
        .expect_err("the replacement does not declare `parent` with `@input`");
    assert!(
        engine
            .discard_added_rows("parent")
            .expect("no run is suspended")
    );
    engine
        .set_program(&replacement)
        .expect("the replacement is set");
    engine.reason().expect("reasoning continues");
    assert_eq!(engine.row_count("ancestor").expect("registered"), 1);

    engine
        .discard_derived_facts()
        .expect("the engine has a program");
    assert_eq!(engine.row_count("ancestor").expect("registered"), 0);
    engine.reason().expect("reasoning starts over");
    assert_eq!(engine.row_count("ancestor").expect("registered"), 1);
}

#[wasm_bindgen_test]
fn program_failures_throw_structured_diagnostics() {
    let mut engine = NemoEngine::new();
    let program = NemoProgram::parse(String::from("q(?x, ?y) :- p(?x) ."), None);
    let thrown = engine
        .set_program(&program)
        .expect_err("the rule is unsafe");
    let diagnostics: Array = Reflect::get(&thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    let code = Reflect::get(&diagnostics.get(0), &JsValue::from_str("code")).expect("a code");
    assert_eq!(code.as_string().as_deref(), Some("N2101"));
    // The values of the message are fields of a plain object.
    let fields = Reflect::get(&diagnostics.get(0), &JsValue::from_str("fields")).expect("fields");
    let variable = Reflect::get(&fields, &JsValue::from_str("variable")).expect("a field");
    assert_eq!(variable.as_string().as_deref(), Some("y"));
}

/// The code of every diagnostic a thrown error carries.
fn thrown_codes(thrown: &JsValue) -> Vec<Option<String>> {
    let diagnostics: Array = Reflect::get(thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    diagnostics
        .iter()
        .map(|diagnostic| {
            Reflect::get(&diagnostic, &JsValue::from_str("code"))
                .expect("a code")
                .as_string()
        })
        .collect()
}

/// A program that is refused, and a setting that the program refuses, throw every error.
#[wasm_bindgen_test]
fn a_refusal_throws_every_error() {
    let mut engine = NemoEngine::new();
    let unsafe_rules = "p(1) .\nq(?a) :- p(?y) .\nr(?b) :- p(?z) .";
    let thrown = engine
        .set_program(&NemoProgram::parse(String::from(unsafe_rules), None))
        .expect_err("two rules are unsafe");
    let unsafe_variable = Some(String::from("N2101"));
    assert_eq!(
        thrown_codes(&thrown),
        [unsafe_variable.clone(), unsafe_variable]
    );

    let typed = "@declare a(int) .\n@declare b(int) .\n@parameter $v = 1 .\na($v) .\nb($v) .";
    engine
        .set_program(&NemoProgram::parse(String::from(typed), None))
        .expect("the program is set");
    let thrown = engine
        .set_parameter("v", &JsValue::from_str("one"))
        .expect_err("`a` and `b` hold integers");
    let outside_declaration = Some(String::from("N3202"));
    assert_eq!(
        thrown_codes(&thrown),
        [outside_declaration.clone(), outside_declaration]
    );
}

/// An import of a resource that was not provided throws with the resource as a field,
/// and with a hint that names the method that provides it.
#[wasm_bindgen_test]
fn an_import_of_a_resource_that_was_not_provided_names_it() {
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(
            String::from(
                "@import edge from csv { resource: \"data/edges.csv\", format: (int) } . \
                 @output edge .",
            ),
            None,
        )
        .expect("the program is set");
    let thrown = engine.reason().expect_err("the resource was not provided");
    assert_eq!(thrown_code(&thrown).as_deref(), Some("N5513"));

    let diagnostics: Array = Reflect::get(&thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    let field = |name: &str| Reflect::get(&diagnostics.get(0), &name.into()).expect("a field");
    let resource = Reflect::get(&field("fields"), &"resource".into()).expect("a field");
    assert_eq!(resource.as_string().as_deref(), Some("data/edges.csv"));
    let hints: Array = field("hints").into();
    assert!(
        hints
            .get(0)
            .as_string()
            .is_some_and(|hint| hint.contains("registerResource"))
    );
}

/// A `@use` reads the module of a provided resource, whose import reads the resource next to it.
#[wasm_bindgen_test]
fn provided_resources_are_modules_and_their_data() {
    let mut engine = NemoEngine::new();
    engine
        .register_resource(
            "lib/data.rls",
            &JsValue::from_str(
                "@import p from csv { resource: \"numbers.csv\", format: (int) } . @output p .",
            ),
        )
        .expect("the resource is provided");
    engine
        .set_program_text(
            String::from("@use lib::data {} as d . q(?x) :- d::p(?x) . @output q ."),
            None,
        )
        .expect("the module is found");

    // The module's data is looked for next to the module.
    let thrown = engine.reason().expect_err("the data was not provided");
    assert_eq!(thrown_code(&thrown).as_deref(), Some("N5513"));
    let diagnostics: Array = Reflect::get(&thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    let fields = Reflect::get(&diagnostics.get(0), &"fields".into()).expect("fields");
    let resource = Reflect::get(&fields, &"resource".into()).expect("a field");
    assert_eq!(resource.as_string().as_deref(), Some("lib/numbers.csv"));

    engine
        .register_resource("lib/numbers.csv", &JsValue::from_str("1\n2\n"))
        .expect("the resource is provided");
    engine.reason().expect("the data is next to the module");
    assert_eq!(engine.row_count("q").expect("an output"), 2);
}

/// A module provided after the program leaves the engine's program as it is,
/// and the next program reads it.
/// So a module and the program that uses it change together.
#[wasm_bindgen_test]
fn a_provided_module_is_read_by_the_next_program() {
    let uses =
        |offered: &str| format!("@use lib::m {{}} as m . q(?x) :- m::{offered}(?x) . @output q .");
    let mut engine = NemoEngine::new();
    engine
        .register_resource("lib/m.rls", &JsValue::from_str("@output p . p(1) ."))
        .expect("the resource is provided");
    engine
        .set_program_text(uses("p"), None)
        .expect("the module offers `p`");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("an output"), 1);

    // The engine's program does not fit this text.
    engine
        .register_resource(
            "lib/m.rls",
            &JsValue::from_str("@output other . other(2) . other(3) ."),
        )
        .expect("the text is not linked");
    assert_eq!(engine.row_count("q").expect("an output"), 1);
    engine.reason().expect("the engine keeps its program");
    assert_eq!(engine.row_count("q").expect("an output"), 1);

    engine
        .set_program_text(uses("other"), None)
        .expect("the program fits the text");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("q").expect("an output"), 2);
}

/// A removed resource is as one that was never provided:
/// the next run reads its import again, which finds no resource,
/// and the rows of the other imports are still read.
#[wasm_bindgen_test]
fn a_removed_resource_is_as_one_that_was_never_provided() {
    let mut engine = NemoEngine::new();
    engine
        .register_resource("p.csv", &JsValue::from_str("1\n"))
        .expect("the resource is provided");
    engine
        .register_resource("r.csv", &JsValue::from_str("5\n"))
        .expect("the resource is provided");
    engine
        .set_program_text(
            String::from(
                "@import p from csv { resource: \"p.csv\", format: (int) } . \
                 @import r from csv { resource: \"r.csv\", format: (int) } . \
                 @output p, r .",
            ),
            None,
        )
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");

    assert!(
        engine
            .unregister_resource("p.csv")
            .expect("no run is suspended")
    );
    assert!(
        !engine
            .unregister_resource("p.csv")
            .expect("no run is suspended"),
        "nothing is provided under the name"
    );
    let thrown = engine.reason().expect_err("`p.csv` is not provided");
    assert_eq!(thrown_code(&thrown).as_deref(), Some("N5513"));
    assert_eq!(engine.row_count("r").expect("an output"), 1);
}

/// Any value has its parts under the program's declarations, such as the name of a predicate,
/// which is an IRI.
#[wasm_bindgen_test]
fn a_value_has_its_parts_under_the_prefixes_of_the_program() {
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(
            String::from("@prefix ex: <http://example.org/> . ex:q(1) ."),
            None,
        )
        .expect("the program is set");
    let predicate = engine.outputs().get(0);
    assert_eq!(
        predicate.as_string().as_deref(),
        Some("http://example.org/q")
    );

    let name = js_sys::Object::new();
    Reflect::set(&name, &"kind".into(), &"iri".into()).expect("a plain object");
    Reflect::set(&name, &"value".into(), &predicate).expect("a plain object");
    let parts = engine.term_parts(&name).expect("the value converts");
    assert_eq!(parts.length(), 1);
    let text = Reflect::get(&parts.get(0), &"text".into()).expect("a text");
    assert_eq!(text.as_string().as_deref(), Some("ex:q"));

    // A value that does not convert is refused.
    engine
        .term_parts(&JsValue::UNDEFINED)
        .expect_err("`undefined` is no value");
}

/// A text that does not parse is refused with the diagnostics of parsing,
/// under the name that the text was given.
#[wasm_bindgen_test]
fn a_program_text_is_set_under_its_name() {
    let mut engine = NemoEngine::new();
    engine
        .set_program_text(String::from(ANCESTORS), None)
        .expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("ancestor").expect("registered"), 3);

    let thrown = engine
        .set_program_text(String::from("p(1"), Some(String::from("main.rls")))
        .expect_err("the text does not parse");
    let diagnostics: Array = Reflect::get(&thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    let labels: Array = Reflect::get(&diagnostics.get(0), &JsValue::from_str("labels"))
        .expect("labels")
        .into();
    let range = Reflect::get(&labels.get(0), &JsValue::from_str("range")).expect("a range");
    let source = Reflect::get(&range, &JsValue::from_str("source")).expect("a source");
    assert_eq!(source.as_string().as_deref(), Some("main.rls"));
    // The engine keeps the program that it had.
    assert_eq!(engine.row_count("ancestor").expect("registered"), 3);
}

/// A check of a text with a statement that does not parse reports that statement,
/// and not what the program lacks without it.
#[wasm_bindgen_test]
fn a_check_does_not_report_what_a_broken_statement_may_give() {
    // `p(1` does not parse, and without it the rule could never fire.
    let program = NemoProgram::parse(String::from("p(1\nq(?x) :- p(?x) ."), None);
    let diagnostics: Array = NemoEngine::new()
        .check_program(&program)
        .expect("the check runs")
        .into();
    let codes: Vec<Option<String>> = diagnostics
        .iter()
        .map(|diagnostic| {
            Reflect::get(&diagnostic, &JsValue::from_str("code"))
                .expect("a code")
                .as_string()
        })
        .collect();
    assert_eq!(codes, [Some(String::from("N1001"))]);
}

/// A program joined from two texts keeps each statement with the text that it was parsed
/// from, so a diagnostic names the text and the line of its statement.
#[wasm_bindgen_test]
fn a_joined_program_points_into_the_text_of_each_statement() {
    let parse =
        |text: &str, name: &str| NemoProgram::parse(String::from(text), Some(String::from(name)));
    let first = parse("p(1) .\np(2) .", "first.rls");
    let second = parse("\nq(?y) :- p(?x) .", "second.rls");
    let joined = first.concat(&second);
    assert_eq!(joined.statement_count(), 3);

    let mut engine = NemoEngine::new();
    let diagnostics: Array = engine
        .check_program(&joined)
        .expect("the check runs")
        .into();
    let labels: Array = Reflect::get(&diagnostics.get(0), &JsValue::from_str("labels"))
        .expect("labels")
        .into();
    let range = Reflect::get(&labels.get(0), &JsValue::from_str("range")).expect("a range");
    let field = |name: &str| Reflect::get(&range, &JsValue::from_str(name)).expect("the field");
    assert_eq!(field("source").as_string().as_deref(), Some("second.rls"));
    assert_eq!(field("line").as_f64(), Some(2.0));

    // The engine has the program that was set last, and none before the first.
    engine.set_program(&joined).expect_err("the rule is unsafe");
    assert!(engine.program().is_none());
    engine.set_program(&first).expect("the facts are set");
    let held = engine.program().expect("the engine has a program");
    assert_eq!(held.statement_count(), 2);
}

/// A label gives its range in UTF-16 code units:
/// the `𝄞` before `?y` is two of them, though one character and four bytes.
#[wasm_bindgen_test]
fn labels_give_their_range_in_utf16_code_units() {
    let text = "p(\"𝄞\") .\nq(\"𝄞\", ?y) :- p(?x) .";
    let mut engine = NemoEngine::new();
    let thrown = engine
        .set_program_text(String::from(text), None)
        .expect_err("the rule is unsafe");
    let diagnostics: Array = Reflect::get(&thrown, &JsValue::from_str("diagnostics"))
        .expect("the error carries diagnostics")
        .into();
    let labels: Array = Reflect::get(&diagnostics.get(0), &JsValue::from_str("labels"))
        .expect("labels")
        .into();
    let range = Reflect::get(&labels.get(0), &JsValue::from_str("range")).expect("a range");
    let field = |name: &str| Reflect::get(&range, &JsValue::from_str(name)).expect("the field");

    // `?y` is at columns 9 and 10 of line 2.
    assert_eq!(
        ["line", "column", "endLine", "endColumn"].map(|name| field(name).as_f64()),
        [Some(2.0), Some(9.0), Some(2.0), Some(11.0)]
    );
    assert_eq!(field("source").as_string().as_deref(), Some("<program>"));
    assert_eq!(
        field("lineText").as_string().as_deref(),
        Some("q(\"𝄞\", ?y) :- p(?x) .")
    );
}

#[wasm_bindgen_test]
fn tracing_returns_trees_and_query_responses() {
    let mut engine = reasoned();

    // The simple trace: the protocol response as a JS object.
    let response = engine
        .trace(vec![String::from("ancestor(alice, carol)")])
        .expect("tracing succeeds");
    let facts: Array = Reflect::get(&response, &"facts".into())
        .expect("the response holds facts")
        .into();
    let traced = facts.get(0);
    let node = Reflect::get(&traced, &"node".into()).expect("a node");
    assert_eq!(
        Reflect::get(&node, &"fact".into()).expect("a fact"),
        JsValue::from_str("ancestor(alice, carol)")
    );
    // The node's premises are the nodes themselves, and its rule the rule.
    let premises: Array = Reflect::get(&node, &"premises".into())
        .expect("premises")
        .into();
    let nodes: Array = Reflect::get(&response, &"nodes".into())
        .expect("nodes")
        .into();
    assert!(premises.iter().all(|premise| nodes.includes(&premise, 0)));
    let rule = Reflect::get(&node, &"rule".into()).expect("a rule");
    assert!(
        Reflect::get(&rule, &"text".into())
            .expect("a text")
            .as_string()
            .is_some_and(|text| text.contains(":-"))
    );

    // The ASCII convenience renders an instantiated rule.
    let ascii = engine
        .trace_ascii(vec![String::from("ancestor(alice, bob)")])
        .expect("tracing succeeds");
    assert!(ascii.contains(":-"), "{ascii}");

    // The explanation view's tree query expands server-side.
    let query = js_sys::JSON::parse(
        r#"{"predicate": "ancestor", "tableEntries": {"queries": ["alice, carol"]}}"#,
    )
    .expect("the query parses");
    let response = engine.tree_for_table(query).expect("the query succeeds");
    let expansion = Reflect::get(&response, &"childInformation".into()).expect("an expansion");
    let rule = Reflect::get(&expansion, &"rule".into()).expect("a rule");
    let id = Reflect::get(&rule, &"id".into())
        .expect("an id")
        .as_f64()
        .expect("a number");
    let children: Array = Reflect::get(&expansion, &"children".into())
        .expect("children")
        .into();
    assert_eq!(children.length(), 2, "one per premise");

    // An editor jumps to the rule by its id.
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let found = engine.written_rule(id as usize).expect("the rule is found");
    let source = Reflect::get(&found, &"source".into()).expect("a source");
    let line = Reflect::get(&source, &"line".into()).expect("a line");
    assert_eq!(line.as_f64(), Some(4.0), "the recursive rule's line");
    assert!(
        engine
            .written_rule(0)
            .expect("the lookup succeeds")
            .is_undefined()
    );

    // The node query returns the nodes of the shape it is given, flat.
    let query = js_sys::JSON::parse(
        r#"{"predicate": "ancestor", "childInformation": {"rule": 2, "headIndex": 0,
            "children": [{"tableEntries": {"queries": ["alice, bob"]}}]}}"#,
    )
    .expect("the query parses");
    let nodes: Array = engine
        .table_entries_for_tree_nodes(query)
        .expect("the query succeeds")
        .into();
    assert_eq!(nodes.length(), 2);
    let address = Reflect::get(&nodes.get(1), &"addressInTree".into()).expect("an address");
    assert_eq!(Array::from(&address).get(0).as_f64(), Some(0.0));
}

#[wasm_bindgen_test]
fn retained_import_columns_trace_at_their_written_width() {
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"data.csv\", format: (string, string, int) } .
             big(?x) :- p(?x, ?label, ?n), ?n > 5 . @output big .",
        ),
        None,
    );
    let query = || {
        js_sys::JSON::parse(r#"{"predicate": "p", "tableEntries": {"queries": [0]}}"#)
            .expect("the query parses")
    };
    let mut pruned = NemoEngine::new();
    pruned
        .register_resource("data.csv", &JsValue::from_str("a,label,7\nb,other,2\n"))
        .expect("the resource registers");
    pruned.set_program(&program).expect("the program is set");
    pruned.reason().expect("reasoning reaches the fixpoint");
    // The rules never read `?label`: the import stores without it.
    assert!(pruned.tree_for_table(query()).is_err());

    // Retained, the import keeps the column, and the premise of a derived fact shows it.
    let mut retained = NemoEngine::new();
    retained.keep_import_columns().expect("not busy");
    retained
        .register_resource("data.csv", &JsValue::from_str("a,label,7\nb,other,2\n"))
        .expect("the resource registers");
    retained.set_program(&program).expect("the program is set");
    retained.reason().expect("reasoning reaches the fixpoint");
    let derived = js_sys::JSON::parse(r#"{"predicate": "big", "tableEntries": {"queries": [0]}}"#)
        .expect("the query parses");
    let response = retained
        .tree_for_table(derived)
        .expect("the query succeeds");
    let json = String::from(js_sys::JSON::stringify(&response).expect("the response is JSON"));
    assert!(json.contains(r#"["\"a\"","\"label\"","7"]"#), "{json}");
    // The row that no rule can use is still left out, so the facts have no entry ids.
    assert!(retained.tree_for_table(query()).is_err());
}

#[wasm_bindgen_test]
fn kept_predicates_are_stored_whole() {
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"data.csv\", format: (string, string, int) } .
             big(?x) :- p(?x, _, ?n), ?n > 5 . @output big .",
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    assert!(
        engine.keep_predicates(&JsValue::from_str("p")).is_err(),
        "a string is a role"
    );
    engine
        .keep_predicates(&Array::of1(&JsValue::from_str("p")))
        .expect("names select");
    engine
        .register_resource("data.csv", &JsValue::from_str("a,label,7\nb,other,2\n"))
        .expect("the resource registers");
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert_eq!(engine.rows("p").expect("p is kept whole").length(), 2);
}

#[wasm_bindgen_test]
fn a_keep_after_set_program_stores_what_the_program_left_out() {
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"data.csv\", format: (string, string, int) } .
             @import m from csv { resource: \"missing.csv\", format: (int) } .
             big(?x) :- p(?x, _, ?n), ?n > 5 . @output big .",
        ),
        None,
    );
    let names = |name: &str| JsValue::from(Array::of1(&JsValue::from_str(name)));
    let mut engine = NemoEngine::new();
    engine
        .register_resource("data.csv", &JsValue::from_str("a,label,7\nb,other,2\n"))
        .expect("the resource registers");
    engine.set_program(&program).expect("the program is set");
    engine.reason().expect("reasoning reaches the fixpoint");
    assert!(engine.rows("p").is_err(), "the import is stored in part");

    engine.keep_predicates(&names("p")).expect("p is kept");
    engine.reason().expect("the run reads the import whole");
    assert_eq!(engine.rows("p").expect("p is kept whole").length(), 2);
    // The file of `m` is missing, which no run noticed, since no output needed `m`.
    engine.keep_predicates(&names("m")).expect("m is kept");
    assert!(engine.reason().is_err(), "the file of `m` is missing");
    assert_eq!(engine.rows("p").expect("p is still whole").length(), 2);
}

/// Replaces the global `fetch` with a function of `url` and `init` written in JavaScript.
///
/// `globalThis.fetched` counts its calls.
fn install_fetch(body: &str) {
    let fake = js_sys::Function::new_with_args(
        "url, init",
        &format!("globalThis.fetched = (globalThis.fetched ?? 0) + 1; {body}"),
    );
    Reflect::set(&js_sys::global(), &"fetch".into(), &fake).expect("the global sets");
    Reflect::set(&js_sys::global(), &"fetched".into(), &JsValue::from(0)).expect("the global sets");
}

/// How often the replaced `fetch` was called.
fn fetched() -> f64 {
    Reflect::get(&js_sys::global(), &"fetched".into())
        .expect("the global reads")
        .as_f64()
        .unwrap_or(0.0)
}

#[wasm_bindgen_test]
async fn async_methods_fetch_what_a_bound_import_requests() {
    // A fake endpoint: the parent of every node the query binds.
    install_fetch(
        r#"
        const query = new URL(url).searchParams.get("query")
            ?? new URLSearchParams(init.body ?? "").get("query");
        const parents = { "urn:a": "urn:b", "urn:b": "urn:c" };
        let body = "?c\t?p\n";
        for (const [, node] of query.matchAll(/<(urn:[a-z])>/g)) {
            if (parents[node]) body += `<${node}>\t<${parents[node]}>\n`;
        }
        return Promise.resolve(new Response(body, { status: 200 }));
        "#,
    );
    let program = NemoProgram::parse(
        String::from(
            r#"@import parent(?c, ?p) from sparql {
                endpoint: <http://example.org/sparql>,
                query: "SELECT ?c ?p WHERE { ?c <urn:parent> ?p }"
            } where anc(?c) .
            anc(<urn:a>) .
            anc(?p) :- parent(?c, ?p) ."#,
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    let reasoning = engine.reason_async().expect("not busy");
    // The engine is busy until the fixpoint, but still serves reads.
    assert!(engine.row_count("anc").is_ok());
    JsFuture::from(reasoning)
        .await
        .expect("reasoning reaches the fixpoint");
    assert_eq!(engine.row_count("anc").expect("registered"), 3);
    assert!(fetched() >= 2.0, "the bindings grew twice");
}

#[wasm_bindgen_test]
async fn async_methods_send_a_long_query_as_a_form() {
    // A fake endpoint that, as Wikidata's does, takes a POST not labeled as a
    // form for an update and refuses it.
    install_fetch(
        r#"
        const request = new Request(url, init);
        const type = request.headers.get("content-type") ?? "";
        if (request.method === "POST" && !type.startsWith("application/x-www-form-urlencoded")) {
            return Promise.resolve(new Response("Not writable", { status: 405 }));
        }
        globalThis.method = request.method;
        return Promise.resolve(new Response("?c\n<urn:a>\n", { status: 200 }));
        "#,
    );
    // A query too long for a URL goes out as a POST form.
    let filler = "x".repeat(2_000);
    let program = NemoProgram::parse(
        format!(
            "@import p from sparql {{ endpoint: <http://example.org/sparql>, \
             query: \"SELECT ?c WHERE {{ ?c <urn:p> '{filler}' }}\" }} . @output p ."
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    JsFuture::from(engine.reason_async().expect("not busy"))
        .await
        .expect("reasoning reaches the fixpoint");
    let method = Reflect::get(&js_sys::global(), &"method".into()).expect("the global reads");
    assert_eq!(method.as_string().as_deref(), Some("POST"));
    assert_eq!(engine.row_count("p").expect("registered"), 1);
}

#[wasm_bindgen_test]
async fn async_methods_retry_an_overloaded_server_and_reject_a_missing_resource() {
    install_fetch(
        r#"
        if (url.endsWith("missing.csv")) return Promise.resolve(new Response("no", { status: 404 }));
        if (globalThis.fetched === 1) {
            return Promise.resolve(new Response("busy", { status: 503, headers: { "Retry-After": "0" } }));
        }
        return Promise.resolve(new Response("a,1\nb,2\n", { status: 200 }));
        "#,
    );
    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/data.csv\" } . \
             q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    let reasoning = engine.reason_async().expect("not busy");
    // A method that may change the engine throws meanwhile.
    assert!(engine.reason().is_err(), "the engine is busy");
    JsFuture::from(reasoning).await.expect("the retry succeeds");
    assert_eq!(fetched(), 2.0, "one 503, one success");
    assert_eq!(engine.row_count("q").expect("registered"), 2);

    let program = NemoProgram::parse(
        String::from(
            "@import p from csv { resource: \"https://example.org/missing.csv\" } . \
             q(?x) :- p(?x, ?y) .",
        ),
        None,
    );
    let mut engine = NemoEngine::new();
    engine.set_program(&program).expect("the program is set");
    let failed = JsFuture::from(engine.reason_async().expect("not busy"))
        .await
        .expect_err("a 404 is final");
    assert_eq!(thrown_code(&failed).as_deref(), Some("N5401"));
}

/// The language server runs in the browser: an editor opens a
/// document over the message channel and the diagnostics come back
/// as a server-initiated message.
#[wasm_bindgen_test]
async fn the_language_server_responds_over_messages() {
    use nemo_wasm::{LspClientChannel, language_server_handles};

    let (mut channel, mut requests, _responses) = language_server_handles();

    let send = |channel: &mut LspClientChannel, json: &str| {
        let message = js_sys::JSON::parse(json).expect("the message parses");
        channel.send_request(message).expect("a request")
    };
    let initialized = JsFuture::from(send(
        &mut channel,
        r#"{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"capabilities": {}}}"#,
    ))
    .await
    .expect("initialize responds");
    let capabilities = Reflect::get(&initialized, &JsValue::from_str("result"))
        .and_then(|result| Reflect::get(&result, &JsValue::from_str("capabilities")))
        .expect("the result carries capabilities");
    assert!(!capabilities.is_undefined());

    let opened = JsFuture::from(send(
        &mut channel,
        r#"{"jsonrpc": "2.0", "method": "textDocument/didOpen", "params": {"textDocument": {
            "uri": "untitled:one", "languageId": "nemo", "version": 1,
            "text": "p(?x :- q(?x) ."}}}"#,
    ))
    .await
    .expect("a notification is accepted");
    assert!(opened.is_null(), "a notification has no response");

    let published = requests
        .next_request()
        .await
        .expect("the server publishes diagnostics");
    let method = Reflect::get(&published, &JsValue::from_str("method")).expect("a method");
    assert_eq!(
        method.as_string().as_deref(),
        Some("textDocument/publishDiagnostics")
    );
    let code = Reflect::get(&published, &JsValue::from_str("params"))
        .and_then(|params| Reflect::get(&params, &JsValue::from_str("diagnostics")))
        .map(|diagnostics| Array::from(&diagnostics).get(0))
        .and_then(|first| Reflect::get(&first, &JsValue::from_str("code")))
        .expect("the first diagnostic carries a code");
    assert_eq!(code.as_string().as_deref(), Some("N1001"));
}
