//! Tests of reading and writing JSON records.

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::Dictionary,
    function::EvaluationContext,
    value::{DataValue, MapValue, TupleValue, ValueRef},
};

use crate::{
    load::{Loaded, Reader, RowCounts},
    value_format::ColumnFormat,
    write::Writer,
};

use super::{JsonReader, JsonReaderOptions, JsonWriter, JsonWriterOptions};

/// Returns the formats with the given names.
fn formats(names: &[&str]) -> Vec<ColumnFormat> {
    names
        .iter()
        .map(|name| ColumnFormat::from_name(name).expect("the format exists"))
        .collect()
}

/// Reads a text with the given options, and returns the rows and the counts.
fn read(
    options: JsonReaderOptions,
    text: &str,
) -> Result<(Vec<Vec<DataValue>>, RowCounts), Diagnostic> {
    let mut dictionary = Dictionary::new();
    let loaded: Loaded = JsonReader::new(options).read(
        text.as_bytes(),
        &mut dictionary,
        EvaluationContext::now(),
    )?;

    Ok((loaded.decoded(&dictionary), loaded.counts))
}

/// Reads a document of one record with one cell of the given format,
/// and returns the cell's value, or `None` if the row is not read.
fn cell(format: &str, text: &str) -> Option<DataValue> {
    let (rows, _) = read(
        JsonReaderOptions::new(formats(&[format])),
        &format!("[[{text}]]"),
    )
    .expect("the text reads");

    rows.into_iter().next().map(|mut row| row.remove(0))
}

/// Writes rows with the given options, and returns the text and the number of dropped rows.
fn write(options: JsonWriterOptions, rows: &[Vec<DataValue>]) -> (String, u64) {
    let mut target = Vec::new();
    let written = JsonWriter::new(options)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the rows write");

    (
        String::from_utf8(target).expect("the output is text"),
        written.dropped,
    )
}

/// Writes one value in a column of the given format, with one record per line,
/// and returns the text and the number of dropped rows.
fn write_one(format: &str, value: &DataValue) -> (String, u64) {
    let mut options = JsonWriterOptions::new(formats(&[format]));
    options.lines = true;

    write(options, &[vec![value.clone()]])
}

/// Returns the ids of the nulls in a value, at any depth.
fn nulls(value: ValueRef<'_>) -> Vec<u64> {
    match value {
        ValueRef::Null(id) => vec![id],
        ValueRef::Tuple(tuple) => tuple.elements().flat_map(nulls).collect(),
        ValueRef::Map(map) => map
            .pairs()
            .flat_map(|(key, value)| [nulls(key), nulls(value)].concat())
            .collect(),
        _ => Vec::new(),
    }
}

/// Returns the tuple without a label of the given elements.
fn tuple(elements: Vec<DataValue>) -> DataValue {
    DataValue::tuple(TupleValue::new(elements))
}

/// Returns the map without a label of the given pairs.
fn map(pairs: Vec<(DataValue, DataValue)>) -> DataValue {
    DataValue::map(MapValue::new(pairs).expect("the keys differ"))
}

/// Returns the value of an XSD datatype with the given lexical form.
fn typed(datatype: &str, lexical: &str) -> DataValue {
    let datatype = format!("http://www.w3.org/2001/XMLSchema#{datatype}");
    DataValue::typed_literal(&datatype, lexical).expect("the literal is valid")
}

/// One value of every kind, of which each row has three.
fn every_kind() -> Vec<Vec<DataValue>> {
    let values = vec![
        DataValue::string("Alice"),
        DataValue::string("say \"hi\"\\\n\t\u{1}é"),
        DataValue::boolean(true),
        DataValue::integer(34),
        DataValue::decimal_from_lexical("-123456789012345678901234567890").expect("valid"),
        DataValue::double(2.0),
        DataValue::double(-1e300),
        DataValue::double(f64::NEG_INFINITY),
        DataValue::float(2.5),
        DataValue::decimal_from_lexical("1.5").expect("valid"),
        DataValue::iri("http://example.org/bob"),
        DataValue::iri("alice"),
        DataValue::language_string("hallo", "de").expect("the tag is valid"),
        typed("dateTime", "2026-10-18T12:00:00Z"),
        typed("date", "2026-10-18"),
        typed("time", "12:00:00"),
        typed("duration", "P1Y2M3DT4H"),
        typed("dayTimeDuration", "PT1H"),
        DataValue::other("http://example.org/length", "5cm").expect("not native"),
        tuple(vec![]),
        tuple(vec![
            DataValue::integer(1),
            tuple(vec![DataValue::iri("x")]),
        ]),
        DataValue::tuple(TupleValue::labeled("point", vec![DataValue::integer(1)])),
        map(vec![
            (DataValue::string("host"), DataValue::string("example.org")),
            (DataValue::string("port"), DataValue::integer(80)),
        ]),
        map(vec![(DataValue::integer(1), DataValue::string("one"))]),
        map(vec![(
            DataValue::string("@iri"),
            DataValue::string("no tag"),
        )]),
        DataValue::map(MapValue::labeled("box", []).expect("the map is empty")),
        map(vec![]),
    ];

    values.chunks(3).map(<[DataValue]>::to_vec).collect()
}

/// Rows of every kind of value are read back as they were written under `any` and under
/// `nemo`, as arrays and as objects, in a document and with one record per line.
#[test]
fn written_records_are_read_back() {
    let rows = every_kind();
    for format in ["any", "nemo"] {
        for (lines, keys) in [(false, false), (false, true), (true, false), (true, true)] {
            let columns =
                keys.then(|| vec![String::from("a"), String::from("b c"), String::from("@d")]);
            let mut writing = JsonWriterOptions::new(formats(&[format, format, format]));
            writing.lines = lines;
            writing.columns = columns.clone();
            let (text, dropped) = write(writing, &rows);
            assert_eq!(dropped, 0);

            let mut reading = JsonReaderOptions::new(formats(&[format, format, format]));
            reading.lines = lines;
            reading.columns = columns;
            let (read, counts) = read(reading, &text).expect("the text reads");
            assert_eq!(read, rows, "{text}");
            assert_eq!(counts.malformed, 0, "{text}");
        }
    }
}

/// A written document has one record per line inside its array,
/// and each value is written as its kind in JSON or as a tagged object.
#[test]
fn a_document_writes_one_record_per_line() {
    let rows = vec![
        vec![
            DataValue::string("Alice"),
            DataValue::integer(34),
            DataValue::boolean(true),
        ],
        vec![
            DataValue::iri("http://example.org/bob"),
            DataValue::decimal_from_lexical("1.5").expect("valid"),
            DataValue::language_string("hallo", "de").expect("valid"),
        ],
        vec![
            tuple(vec![DataValue::integer(1), DataValue::null(5)]),
            map(vec![(DataValue::string("port"), DataValue::integer(80))]),
            DataValue::double(2.0),
        ],
    ];

    let (text, _) = write(
        JsonWriterOptions::new(formats(&["any", "any", "any"])),
        &rows,
    );
    assert_eq!(
        text,
        concat!(
            "[\n",
            "[\"Alice\", 34, true],\n",
            "[{\"@iri\": \"http://example.org/bob\"}, {\"@decimal\": \"1.5\"}, ",
            "{\"@langstring\": \"hallo\", \"@language\": \"de\"}],\n",
            "[[1, {\"@null\": 5}], {\"port\": 80}, 2.0]\n",
            "]\n"
        )
    );

    // Without rows, the document is the empty array.
    let (text, _) = write(JsonWriterOptions::new(formats(&["any"])), &[]);
    assert_eq!(text, "[\n]\n");

    // With keys and formats, a record is an object of bare forms, and a skipped column is
    // left out.
    let mut options = JsonWriterOptions::new(formats(&["iri", "skip", "datetime?"]));
    options.lines = true;
    options.columns = Some(vec![
        String::from("who"),
        String::from("x"),
        String::from("when"),
    ]);
    let when = DataValue::datetime_from_lexical("2026-10-18T12:00:00Z").expect("valid");
    let rows = vec![
        vec![
            DataValue::iri("http://example.org/alice"),
            DataValue::integer(1),
            when,
        ],
        vec![
            DataValue::iri("urn:b"),
            DataValue::integer(2),
            DataValue::null(3),
        ],
        vec![
            DataValue::string("no IRI"),
            DataValue::integer(3),
            DataValue::null(4),
        ],
    ];
    assert_eq!(
        write(options, &rows),
        (
            String::from(concat!(
                "{\"who\": \"http://example.org/alice\", \"when\": \"2026-10-18T12:00:00Z\"}\n",
                "{\"who\": \"urn:b\", \"when\": null}\n",
            )),
            1
        )
    );
}

/// The records of another tool are read by the keys and formats of the columns:
/// a key that is not named is ignored, a string holds the text of a number, an array is a
/// tuple, and `null` and an absent key are missing values, except under `any`.
#[test]
fn objects_are_read_by_the_keys_of_the_columns() {
    let text = r#"[
        {"id": 1, "name": "Alice", "email": "a@example.org", "tags": ["admin", "dev"]},
        {"id": 2, "name": "Bob", "email": null, "tags": ["ops"]},
        {"id": 3, "name": "Carol", "tags": ["dev"], "address": {"city": "Dresden"}},
        {"id": "4", "name": "Dan", "email": "d@example.org"},
        {"id": {"value": 5}, "name": "Eve", "email": "e@example.org", "tags": []},
        ["6", "Frank", null, []]
    ]"#;
    let keys = ["id", "name", "email", "tags"].map(String::from).to_vec();
    let mut options = JsonReaderOptions::new(formats(&["int", "string", "string?", "any"]));
    options.columns = Some(keys.clone());
    let (rows, counts) = read(options, text).expect("the text reads");

    let strings = |texts: &[&str]| {
        tuple(
            texts
                .iter()
                .map(|&text| DataValue::string(text))
                .collect::<Vec<_>>(),
        )
    };
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0][3], strings(&["admin", "dev"]));
    assert_eq!(rows[0][2], DataValue::string("a@example.org"));
    assert_eq!(rows[1][1..2], [DataValue::string("Bob")]);
    assert!(matches!(rows[1][2].as_ref(), ValueRef::Null(_)));
    assert!(matches!(rows[2][2].as_ref(), ValueRef::Null(_)));
    assert_ne!(
        rows[1][2], rows[2][2],
        "each missing value is a null of its own"
    );
    assert_eq!(rows[3][0], DataValue::integer(4));
    assert!(matches!(rows[3][3].as_ref(), ValueRef::Null(_)));

    // The fifth record has an object as its id, and the sixth is no object.
    assert_eq!((counts.malformed, counts.missing), (2, 0));

    // Without the marker, the two records without an email are counted apart.
    let mut options = JsonReaderOptions::new(formats(&["int", "string", "string", "any"]));
    options.columns = Some(keys);
    let (rows, counts) = read(options, text).expect("the text reads");
    assert_eq!((rows.len(), counts.missing, counts.malformed), (2, 2, 2));
}

/// A column with any format but `any` and `json` reads the text of a cell as it reads a
/// cell of delimiter-separated values: the content of a string, the spelling of a number
/// as it is written, or `true` or `false`.
/// An array and an object have no text.
#[test]
fn typed_columns_read_the_text_of_a_cell() {
    let decimal = |text: &str| DataValue::decimal_from_lexical(text).expect("valid");
    for (format, text, value) in [
        ("decimal", "19.99", decimal("19.99")),
        ("decimal", r#""19.99""#, decimal("19.99")),
        (
            "decimal",
            "0.1234567890123456789012345",
            decimal("0.1234567890123456789012345"),
        ),
        ("double", r#""INF""#, DataValue::double(f64::INFINITY)),
        ("double", "2", DataValue::double(2.0)),
        ("int", r#""4""#, DataValue::integer(4)),
        ("number", "1e3", DataValue::double(1000.0)),
        ("string", "5", DataValue::string("5")),
        ("string", "1.50", DataValue::string("1.50")),
        ("string", "true", DataValue::string("true")),
        ("bool", "1", DataValue::boolean(true)),
        ("bool", r#""false""#, DataValue::boolean(false)),
        (
            "langstring",
            r#""\"test\"@en""#,
            DataValue::language_string("test", "en").expect("valid"),
        ),
        ("date", r#""2026-10-18""#, typed("date", "2026-10-18")),
    ] {
        assert_eq!(cell(format, text), Some(value), "{text} under {format}");
    }

    for (format, text) in [
        ("decimal", "1e3"),
        ("double", r#""inf""#),
        ("int", "[4]"),
        ("string", r#"{"a": 1}"#),
        (
            "langstring",
            r#"{"@langstring": "test", "@language": "en"}"#,
        ),
        ("langstring", r#""test""#),
        ("bool", r#""yes""#),
        ("date", r#""October""#),
        ("text", r#""plain""#),
    ] {
        assert_eq!(cell(format, text), None, "{text} under {format}");
    }
}

/// A `nemo` column holds one constant in a string, or a number or a boolean by its
/// spelling, and a null label names one null throughout the document,
/// the same as in `{"@null": …}` under `any`.
#[test]
fn nemo_cells_hold_constants_in_strings() {
    for (text, value) in [
        (
            r#""<http://example.org/a>""#,
            DataValue::iri("http://example.org/a"),
        ),
        (r#""alice""#, DataValue::iri("alice")),
        (r#""42""#, DataValue::integer(42)),
        ("42", DataValue::integer(42)),
        (
            "1.5",
            DataValue::decimal_from_lexical("1.5").expect("valid"),
        ),
        ("true", DataValue::boolean(true)),
        (r#""\"x\"""#, DataValue::string("x")),
        (
            r#""\"hallo\"@de""#,
            DataValue::language_string("hallo", "de").expect("valid"),
        ),
    ] {
        assert_eq!(cell("nemo", text), Some(value), "{text}");
    }
    assert_eq!(cell("nemo", r#""Alice Smith""#), None);

    let text = r#"[["_:5", {"@null": 5}, [null], "_:6"]]"#;
    let (rows, _) = read(
        JsonReaderOptions::new(formats(&["nemo", "any", "any", "nemo"])),
        text,
    )
    .expect("the text reads");
    let row = &rows[0];
    assert!(matches!(row[0].as_ref(), ValueRef::Null(_)));
    assert_eq!(row[0], row[1]);
    assert_ne!(nulls(row[2].as_ref()), nulls(row[0].as_ref()));
    assert_ne!(row[3], row[0]);

    // Written nulls keep their identity within the document, and `?` writes `null`.
    let rows = vec![vec![
        DataValue::null(5),
        tuple(vec![DataValue::null(5), DataValue::null(6)]),
        DataValue::null(7),
    ]];
    let mut options = JsonWriterOptions::new(formats(&["nemo", "nemo", "nemo?"]));
    options.lines = true;
    let (text, _) = write(options, &rows);
    assert_eq!(text, "[\"_:5\", \"(_:5, _:6)\", null]\n");

    let mut options = JsonReaderOptions::new(formats(&["nemo", "nemo", "nemo?"]));
    options.lines = true;
    let (read, _) = read(options, &text).expect("the text reads");
    let found = [&read[0][0], &read[0][1], &read[0][2]].map(|value| nulls(value.as_ref()));
    assert_eq!(found[0].len(), 1);
    assert_eq!(found[1][0], found[0][0]);
    assert_ne!(found[1][1], found[0][0]);
    assert!(!found[1].contains(&found[2][0]));
}

/// A column with a number format writes a JSON number where the text of its cell is one and a
/// string otherwise, `bool` writes `true` or `false`, and every other format but `any`, `json`
/// and `text` writes a string that holds the text of the cell, a number under `nemo` too.
/// The rows are read back with the same options.
#[test]
fn typed_columns_write_the_text_of_a_value() {
    let names = ["double", "number", "langstring", "nemo", "bool", "string?"];
    let hallo = DataValue::language_string("hallo", "de").expect("valid");
    let rows = vec![
        vec![
            DataValue::double(2.5),
            DataValue::double(1e300),
            hallo.clone(),
            DataValue::iri("http://example.org/a"),
            DataValue::boolean(true),
            DataValue::string(""),
        ],
        vec![
            DataValue::double(f64::INFINITY),
            DataValue::double(f64::NAN),
            DataValue::language_string("x", "en").expect("valid"),
            DataValue::string("x"),
            DataValue::boolean(false),
            DataValue::null(4),
        ],
        vec![
            DataValue::double(f64::NEG_INFINITY),
            DataValue::integer(5),
            hallo.clone(),
            DataValue::integer(42),
            DataValue::boolean(true),
            DataValue::string("y"),
        ],
        // A string is no double, so the row has no form.
        vec![
            DataValue::string("2.5"),
            DataValue::integer(5),
            hallo,
            DataValue::integer(1),
            DataValue::boolean(true),
            DataValue::string("y"),
        ],
    ];

    let mut options = JsonWriterOptions::new(formats(&names));
    options.lines = true;
    let (text, dropped) = write(options, &rows);
    assert_eq!(
        text,
        concat!(
            r#"[2.5, 1E300, "\"hallo\"@de", "<http://example.org/a>", true, ""]"#,
            "\n",
            r#"["INF", "NaN", "\"x\"@en", "\"x\"", false, null]"#,
            "\n",
            r#"["-INF", 5, "\"hallo\"@de", "42", true, "y"]"#,
            "\n",
        )
    );
    assert_eq!(dropped, 1);

    let mut options = JsonReaderOptions::new(formats(&names));
    options.lines = true;
    let (read, counts) = read(options, &text).expect("the text reads");
    assert_eq!(counts.malformed, 0);
    assert_eq!(read[0], rows[0]);
    assert_eq!(read[1][..5], rows[1][..5]);
    assert!(matches!(read[1][5].as_ref(), ValueRef::Null(_)));
    assert_eq!(read[2], rows[2]);
}

/// In an `any` column, the spelling of a number decides, and an object with `@` keys is one of
/// the tagged forms or nothing.
#[test]
fn term_cells_say_what_they_are() {
    let cell = |text: &str| cell("any", text);

    assert_eq!(cell("2"), Some(DataValue::integer(2)));
    assert_eq!(cell("2.0"), Some(DataValue::double(2.0)));
    assert_eq!(cell("2e0"), Some(DataValue::double(2.0)));
    assert_eq!(cell("-0"), Some(DataValue::integer(0)));
    assert_eq!(cell(r#"{"@int": "7"}"#), Some(DataValue::integer(7)));
    assert_eq!(cell(r#"{"@iri": "urn:a"}"#), Some(DataValue::iri("urn:a")));
    assert_eq!(
        cell(r#"{"@double": "NaN"}"#),
        Some(DataValue::double(f64::NAN))
    );
    assert_eq!(
        cell(r#"{"@tuple": [1], "@label": "point"}"#),
        Some(DataValue::tuple(TupleValue::labeled(
            "point",
            vec![DataValue::integer(1)]
        )))
    );

    // A label names one null throughout a document.
    let nulls = cell(r#"[{"@null": "x"}, {"@null": "x"}, {"@null": 7}]"#).expect("the cell reads");
    let ValueRef::Tuple(nulls) = nulls.as_ref() else {
        panic!("an array is a tuple: {nulls}");
    };
    let nulls: Vec<ValueRef<'_>> = nulls.elements().collect();
    assert!(matches!(nulls[0], ValueRef::Null(_)));
    assert_eq!(nulls[0], nulls[1]);
    assert_ne!(nulls[0], nulls[2]);

    for text in [
        r#"1e999"#,
        r#"{"@unknown": "x"}"#,
        r#"{"@iri": "urn:a", "extra": 1}"#,
        r#"{"@iri": "urn:a", "@language": "de"}"#,
        r#"{"@iri": 5}"#,
        r#"{"@int": 7}"#,
        r#"{"@int": "seven"}"#,
        r#"{"@any": "alice"}"#,
        r#"{"@nemo": "alice"}"#,
        r#"{"@json": "alice"}"#,
        r#"{"@langstring": "hallo"}"#,
        r#"{"@map": [[1]]}"#,
        r#"{"a": 1, "a": 2}"#,
    ] {
        assert_eq!(cell(text), None, "{text}");
    }
}

/// Under `any` and `json`, each `null` is a null of its own at any depth,
/// also at the top of a column without the marker, and so is an absent key:
/// no row misses a value.
#[test]
fn every_null_is_its_own_under_any_and_json() {
    let text = r#"[
        {"a": [null, {"b": null}], "b": null},
        {"a": null}
    ]"#;
    for format in ["any", "json"] {
        let mut options = JsonReaderOptions::new(formats(&[format, format]));
        options.columns = Some(vec![String::from("a"), String::from("b")]);
        let (rows, counts) = read(options, text).expect("the text reads");
        assert_eq!(
            (rows.len(), counts.missing, counts.malformed),
            (2, 0, 0),
            "{format}"
        );

        let mut found: Vec<u64> = rows
            .iter()
            .flatten()
            .flat_map(|value| nulls(value.as_ref()))
            .collect();
        found.sort_unstable();
        found.dedup();
        assert_eq!(found.len(), 5, "{format}");
    }
}

/// A file of another tool reads under `json` as it is: nested objects and arrays,
/// `null` members, and keys that start with `@`, which are ordinary keys there at any depth.
/// Under `any` such a key is a tag, so `@iri` makes an IRI and `@type` a malformed row.
#[test]
fn json_columns_read_a_file_as_it_is() {
    let text = r#"[
        {"id": 1, "user": {"@type": "Person", "name": "Alice", "boss": null, "roles": ["admin"]}},
        {"id": 2, "user": {"@iri": "urn:bob"}},
        {"id": 3}
    ]"#;
    let key = |key: &str| DataValue::string(key);
    let mut options = JsonReaderOptions::new(formats(&["int", "json"]));
    options.columns = Some(vec![String::from("id"), String::from("user")]);
    let (rows, counts) = read(options.clone(), text).expect("the text reads");
    assert_eq!((rows.len(), counts.malformed), (3, 0));

    let ValueRef::Map(alice) = rows[0][1].as_ref() else {
        panic!("an object is a map: {}", rows[0][1]);
    };
    assert_eq!(
        alice.get(key("@type").as_ref()),
        Some(DataValue::string("Person").as_ref())
    );
    assert!(matches!(
        alice.get(key("boss").as_ref()),
        Some(ValueRef::Null(_))
    ));
    assert_eq!(
        alice.get(key("roles").as_ref()),
        Some(tuple(vec![DataValue::string("admin")]).as_ref())
    );
    assert_eq!(rows[1][1], map(vec![(key("@iri"), key("urn:bob"))]));
    assert!(matches!(rows[2][1].as_ref(), ValueRef::Null(_)));

    options.formats = formats(&["int", "any"]);
    let (rows, counts) = read(options, text).expect("the text reads");
    assert_eq!((rows.len(), counts.malformed), (2, 1));
    assert_eq!(rows[0][1], DataValue::iri("urn:bob"));

    // A key that starts with `@` is an ordinary key at any depth, in an array and in an object.
    assert_eq!(
        cell("json", r#"[{"@iri": "urn:a"}, {"k": {"@null": 5}}]"#),
        Some(tuple(vec![
            map(vec![(key("@iri"), key("urn:a"))]),
            map(vec![(
                key("k"),
                map(vec![(key("@null"), DataValue::integer(5))]),
            )]),
        ]))
    );

    // An object with a repeated key and a number beyond the doubles are not read.
    assert_eq!(cell("json", r#"{"a": 1, "a": 2}"#), None);
    assert_eq!(cell("json", "1e999"), None);
}

/// A `json` column writes a value of one of JSON's own kinds as `any` does,
/// except a null, which is `null` at any depth, and a map with a key that starts with `@`,
/// which is a plain object.
/// Every other value has no form, also inside a tuple or a map.
/// The written rows are read back under `json`, with a new null for each `null`.
#[test]
fn json_columns_write_plain_json() {
    let alike = [
        DataValue::string("say \"hi\"\n"),
        DataValue::boolean(false),
        DataValue::decimal_from_lexical("-123456789012345678901234567890").expect("valid"),
        DataValue::double(2.0),
        DataValue::double(-1e300),
        tuple(vec![DataValue::integer(1), tuple(vec![])]),
        map(vec![(DataValue::string("port"), DataValue::integer(80))]),
        map(vec![]),
    ];
    for value in &alike {
        assert_eq!(write_one("json", value), write_one("any", value), "{value}");
    }

    let tagless = map(vec![(
        DataValue::string("@iri"),
        DataValue::string("urn:a"),
    )]);
    let with_nulls = tuple(vec![
        DataValue::null(5),
        map(vec![(DataValue::string("a"), DataValue::null(5))]),
    ]);
    for (value, text) in [
        (DataValue::null(5), "[null]\n"),
        (with_nulls.clone(), "[[null, {\"a\": null}]]\n"),
        (tagless.clone(), "[{\"@iri\": \"urn:a\"}]\n"),
    ] {
        assert_eq!(
            write_one("json", &value),
            (String::from(text), 0),
            "{value}"
        );
    }

    for value in [
        DataValue::iri("http://example.org/a"),
        DataValue::decimal_from_lexical("1.5").expect("valid"),
        DataValue::float(2.5),
        DataValue::double(f64::INFINITY),
        DataValue::language_string("hallo", "de").expect("valid"),
        typed("date", "2026-10-18"),
        DataValue::tuple(TupleValue::labeled("point", vec![])),
        DataValue::map(MapValue::labeled("box", []).expect("the map is empty")),
        map(vec![(DataValue::integer(1), DataValue::string("one"))]),
        tuple(vec![DataValue::integer(1), DataValue::iri("x")]),
        map(vec![(DataValue::string("a"), DataValue::iri("x"))]),
    ] {
        assert_eq!(write_one("json", &value), (String::new(), 1), "{value}");
    }

    let rows: Vec<Vec<DataValue>> = alike
        .into_iter()
        .chain([tagless])
        .map(|value| vec![value])
        .collect();
    let (text, _) = write(JsonWriterOptions::new(formats(&["json"])), &rows);
    let (read_back, _) =
        read(JsonReaderOptions::new(formats(&["json"])), &text).expect("the text reads");
    assert_eq!(read_back, rows, "{text}");

    let (text, _) = write_one("json", &with_nulls);
    let mut options = JsonReaderOptions::new(formats(&["json"]));
    options.lines = true;
    let (read_back, _) = read(options, &text).expect("the text reads");
    let mut found = nulls(read_back[0][0].as_ref());
    found.dedup();
    assert_eq!(found.len(), 2, "{text}");
}

/// A `text` column writes a number, a boolean, a null, a tuple and a map in JSON's own form,
/// without labels and with the text of each key, and every other value as a string that
/// holds its lexical form. It drops no row and reads none.
#[test]
fn text_columns_write_the_natural_form() {
    let nested = tuple(vec![
        DataValue::integer(1),
        DataValue::string("a"),
        DataValue::iri("http://example.org/a"),
        DataValue::language_string("hallo", "de").expect("valid"),
        DataValue::double(f64::INFINITY),
        DataValue::null(3),
        DataValue::tuple(TupleValue::labeled(
            "point",
            vec![
                DataValue::boolean(true),
                DataValue::decimal_from_lexical("1.5").expect("valid"),
            ],
        )),
        DataValue::map(
            MapValue::labeled(
                "box",
                [(DataValue::integer(1), typed("date", "2026-10-18"))],
            )
            .expect("one key"),
        ),
    ]);
    let rows = vec![vec![
        nested,
        DataValue::double(1e300),
        DataValue::double(f64::NAN),
    ]];

    let mut options = JsonWriterOptions::new(formats(&["text", "text", "text"]));
    options.lines = true;
    assert_eq!(
        write(options, &rows),
        (
            String::from(concat!(
                r#"[[1, "a", "http://example.org/a", "hallo", "INF", null, [true, 1.5], "#,
                r#"{"1": "2026-10-18"}], 1.0E300, "NaN"]"#,
                "\n"
            )),
            0
        )
    );

    assert_eq!(cell("text", "1"), None);
}

/// The `path` option names the array of records inside a document.
/// A document that is not JSON fails the read, and so does a place that holds no array.
#[test]
fn the_records_are_an_array_in_the_document() {
    let text = r#"{"message": {"items": [["a"], ["b"]], "total": 2}}"#;
    let mut options = JsonReaderOptions::new(formats(&["any"]));
    options.path = Some(String::from("/message/items"));
    let (rows, _) = read(options.clone(), text).expect("the text reads");
    assert_eq!(rows.len(), 2);

    for (path, text, code) in [
        (Some("/message/total"), text, crate::codes::NOT_RECORDS),
        (Some("/message/none"), text, crate::codes::NOT_RECORDS),
        (None, text, crate::codes::NOT_RECORDS),
        (None, r#"[["a"], ["b"]"#, crate::codes::NOT_JSON),
        (None, r#"[["a"]] x"#, crate::codes::NOT_JSON),
        (None, r#"{"message": "#, crate::codes::NOT_JSON),
        (Some("/message"), r#"{"message": "#, crate::codes::NOT_JSON),
    ] {
        options.path = path.map(String::from);
        let problem = read(options.clone(), text).expect_err(text);
        assert_eq!(problem.code(), code, "{path:?} in {text}");
    }
}

/// With one record per line, a line that is not JSON is one malformed row,
/// an empty line is no record, and the limit counts the well-formed rows.
#[test]
fn lines_are_records_of_their_own() {
    let text = "[1, \"a\"]\n\n[2, \"b\"\n[3]\n[4, \"d\"]\r\n[5, \"e\"]";
    let mut options = JsonReaderOptions::new(formats(&["int", "string"]));
    options.lines = true;
    let (rows, counts) = read(options.clone(), text).expect("the text reads");

    assert_eq!(rows.len(), 3);
    assert_eq!(rows[2], [DataValue::integer(5), DataValue::string("e")]);
    assert_eq!((counts.malformed, counts.first_malformed), (2, Some(3)));

    options.limit = Some(2);
    let (rows, counts) = read(options, text).expect("the text reads");
    assert_eq!((rows.len(), counts.malformed), (2, 2));
}

/// The first record gives the number of columns of a resource of arrays.
#[test]
fn the_width_is_the_length_of_the_first_record() {
    let width = |text: &str, lines: bool, path: Option<&str>| {
        JsonReader::sniff_width_from(text.as_bytes(), lines, path).expect("the text is JSON")
    };

    assert_eq!(width(r#"[[1, 2, 3], [4]]"#, false, None), Some(3));
    assert_eq!(width(r#"[]"#, false, None), None);
    assert_eq!(
        width(r#"{"items": [[1, 2]]}"#, false, Some("/items")),
        Some(2)
    );
    assert_eq!(width("\n[1, 2]\n[3]\n", true, None), Some(2));
    assert_eq!(width("", true, None), None);
}

/// A first record that is not an array gives no width, which fails the sniff,
/// unless the document is not JSON at all.
/// A resource without a record has no width.
#[test]
fn a_first_record_that_is_no_array_has_no_width() {
    let sniff = |text: &str, lines: bool, path: Option<&str>| {
        JsonReader::sniff_width_from(text.as_bytes(), lines, path)
    };

    let objects = r#"[{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]"#;
    let broken = r#"[{"id": 1}, this is not JSON at all"#;
    let in_place = r#"{"items": [{"id": 1}, {"id": 2}]}"#;
    let not_an_array = crate::codes::RECORD_NOT_AN_ARRAY;
    for (text, lines, path, code) in [
        (objects, false, None, not_an_array),
        (broken, false, None, crate::codes::NOT_JSON),
        // A document that is no array holds no records, and is JSON all the same.
        (in_place, false, None, crate::codes::NOT_RECORDS),
        ("{ this is not JSON", false, None, crate::codes::NOT_JSON),
        ("{\"id\": 1}\n[2]\n", true, None, not_an_array),
        (in_place, false, Some("/items"), not_an_array),
    ] {
        let problem = sniff(text, lines, path).expect_err(text);
        assert_eq!(problem.code(), code, "{text}");
    }

    let width = |text| sniff(text, false, None).expect("the text is JSON");
    assert_eq!(width("[]"), None);
    assert_eq!(width("[[1, 2], [3]]"), Some(2));
}
