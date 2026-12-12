//! Tests of reading and writing Parquet files.

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, AsArray, BinaryArray, Date32Array, Decimal128Array, Decimal256Array,
        DictionaryArray, DurationMillisecondArray, Float32Array, Float64Array, Int32Array,
        Int64Array, Int64Builder, LargeListArray, LargeStringArray, ListArray, MapBuilder,
        RecordBatch, StringArray, StringBuilder, StructArray, Time64NanosecondArray,
        TimestampMicrosecondArray, TimestampMillisecondArray, TimestampSecondArray, UInt64Array,
    },
    buffer::NullBuffer,
    compute::cast,
    datatypes::{
        DataType, Date32Type, Field, Fields, Int32Type, Int64Type, IntervalUnit, Schema,
        Time64MicrosecondType, TimeUnit, TimestampMicrosecondType, UnionFields, UnionMode, i256,
    },
};
use bytes::Bytes;
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::Dictionary,
    function::EvaluationContext,
    value::{DataValue, MapValue, TupleValue, ValueDomain},
};

use crate::{
    arrow::{CellReading, ColumnForm, ColumnSurvey},
    load::{Resource, RowCounts},
    selection::RowSelection,
    testing::TempDirectory,
    value_format::{ColumnFormat, ValueFormat},
};

use super::{ParquetReader, ParquetReaderOptions, ParquetWriter, ParquetWriterOptions};

/// Returns the value that a format reads from a cell.
fn parse(format: ValueFormat, cell: &str) -> DataValue {
    format
        .parse(cell, &mut |_| DataValue::null(0))
        .unwrap_or_else(|| panic!("{format} reads {cell}"))
}

/// Returns the value that a cell in term syntax holds.
fn term(cell: &str) -> DataValue {
    parse(ValueFormat::Nemo, cell)
}

/// Returns the values that cells in term syntax hold.
fn terms(cells: &[&str]) -> Vec<DataValue> {
    cells.iter().map(|cell| term(cell)).collect()
}

/// Returns a writer of rows with the given number of columns, each in the format `any`.
fn writer_of_any(arity: usize) -> ParquetWriter {
    ParquetWriter::new(ParquetWriterOptions::new(vec![ValueFormat::Any; arity]))
}

/// Returns a reader that delivers the given columns, each in the format `any`.
fn reader_of(columns: Vec<bool>) -> ParquetReader {
    ParquetReader::new(ParquetReaderOptions {
        selection: RowSelection {
            columns: Some(columns),
            condition: None,
        },
        ..ParquetReaderOptions::default()
    })
}

/// Writes rows with the given number of columns to the bytes of a Parquet file.
fn written(arity: usize, rows: &[Vec<DataValue>]) -> Vec<u8> {
    let mut target = Vec::new();
    let written = writer_of_any(arity)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the rows write");
    assert_eq!(written.dropped, 0);

    target
}

/// Writes a record batch to the bytes of a Parquet file, as another tool would.
fn file_of(batch: &RecordBatch) -> Vec<u8> {
    let mut target = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut target, batch.schema(), None).expect("the writer starts");
    writer.write(batch).expect("the batch writes");
    writer.close().expect("the file closes");

    target
}

/// Reads the bytes of a Parquet file with a reader, and returns the decoded rows and the
/// counts of the rows that were not stored.
fn read_with(
    reader: &ParquetReader,
    bytes: Vec<u8>,
) -> Result<(Vec<Vec<DataValue>>, RowCounts), Diagnostic> {
    let resource = Resource::Bytes {
        name: String::from("table.parquet"),
        bytes: bytes.into(),
    };
    let mut dictionary = Dictionary::new();
    let loaded = reader.read(&resource, &mut dictionary, EvaluationContext::now())?;

    Ok((loaded.decoded(&dictionary), loaded.counts))
}

/// Reads all rows of the bytes of a Parquet file, which are all well-formed.
fn read_back(bytes: Vec<u8>) -> Vec<Vec<DataValue>> {
    let (rows, counts) = read_with(&ParquetReader::default(), bytes).expect("the file reads");
    assert_eq!(counts.malformed, 0, "{counts:?}");

    rows
}

/// Returns the Arrow field that the writer gives a column of the given values.
fn field_of(values: &[DataValue]) -> Field {
    let rows: Vec<Vec<DataValue>> = values.iter().map(|value| vec![value.clone()]).collect();
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(written(1, &rows)))
        .expect("the file opens");

    builder.schema().field(0).clone()
}

/// Returns a field with a tag without parameters.
fn tagged(field: Field, tag: &str) -> Field {
    tagged_with(field, tag, "")
}

/// Returns a field with a tag and its parameters.
fn tagged_with(field: Field, tag: &str, parameters: &str) -> Field {
    field.with_metadata(HashMap::from([
        (String::from("ARROW:extension:name"), String::from(tag)),
        (
            String::from("ARROW:extension:metadata"),
            String::from(parameters),
        ),
    ]))
}

/// Returns a field with a tag whose parameters hold a label.
fn labeled(field: Field, tag: &str, label: &str) -> Field {
    tagged_with(field, tag, &format!("{{\"label\":\"{label}\"}}"))
}

/// Returns a value in term syntax with every null written as `_:?`,
/// so that values compare without the numbers of their nulls.
fn shown(value: &DataValue) -> String {
    let text = value.to_string();
    let mut shown = String::new();
    let mut rest = text.as_str();
    while let Some(start) = rest.find("_:") {
        shown.push_str(&rest[..start]);
        shown.push_str("_:?");
        rest = rest[start + 2..].trim_start_matches(|character: char| character.is_ascii_digit());
    }
    shown.push_str(rest);

    shown
}

/// Returns the values of the IRI `http://example.org/` followed by `local`.
fn iri(local: &str) -> DataValue {
    DataValue::iri(format!("http://example.org/{local}"))
}

/// Returns three values of each kind, one kind after the other.
fn values_of_each_kind() -> Vec<[DataValue; 3]> {
    let language = |text: &str, tag: &str| DataValue::language_string(text, tag).expect("a tag");

    vec![
        [iri("a"), DataValue::iri("alice"), DataValue::iri("")],
        [
            DataValue::string("plain"),
            DataValue::string(""),
            DataValue::string("http://example.org/a"),
        ],
        [
            language("hallo", "de"),
            language("colour", "en-GB"),
            language("", "fr"),
        ],
        [
            DataValue::boolean(true),
            DataValue::boolean(false),
            DataValue::boolean(true),
        ],
        [
            DataValue::integer(1),
            DataValue::integer(i64::MIN),
            DataValue::integer(i64::MAX),
        ],
        [
            parse(ValueFormat::Decimal, "1.5"),
            parse(ValueFormat::Decimal, "-0.000001"),
            parse(ValueFormat::Integer, "1180591620717411303424"),
        ],
        [
            DataValue::float(2.5),
            DataValue::float(f32::NEG_INFINITY),
            DataValue::float(f32::NAN),
        ],
        [
            DataValue::double(0.1),
            DataValue::double(f64::INFINITY),
            DataValue::double(f64::NAN),
        ],
        [
            parse(ValueFormat::Date, "2026-12-12"),
            parse(ValueFormat::Date, "2026-12-12+01:00"),
            parse(ValueFormat::Date, "-0044-03-15"),
        ],
        [
            parse(ValueFormat::Time, "12:30:00.5"),
            parse(ValueFormat::Time, "23:59:59Z"),
            parse(ValueFormat::Time, "00:00:00.000000001-05:00"),
        ],
        [
            parse(ValueFormat::DateTime, "2026-12-12T12:00:00"),
            parse(ValueFormat::DateTime, "2026-12-12T12:00:00.123456789+05:30"),
            parse(ValueFormat::DateTime, "9999-12-31T23:59:59Z"),
        ],
        [
            parse(ValueFormat::Duration, "P1Y2M"),
            parse(ValueFormat::Duration, "PT1H30M"),
            parse(ValueFormat::Duration, "-P1Y2DT3H"),
        ],
        [
            DataValue::typed_literal("http://example.org/length", "5cm").expect("a literal"),
            DataValue::typed_literal("http://example.org/length", "").expect("a literal"),
            DataValue::typed_literal("http://example.org/weight", "2kg").expect("a literal"),
        ],
        [
            term("(1, \"a\")"),
            term("()"),
            term("(<http://example.org/a>,)"),
        ],
        [
            term("point{\"b\": (2, 3), \"c\": <http://example.org/a>}"),
            term("point{}"),
            term("point{\"b\": 1}"),
        ],
    ]
}

/// A column of values of one kind, and a column of values of every kind, are read back as the
/// same values.
#[test]
fn every_kind_reads_back_alone_and_in_a_mixed_column() {
    let kinds = values_of_each_kind();

    let rows: Vec<Vec<DataValue>> = (0..3)
        .map(|row| kinds.iter().map(|values| values[row].clone()).collect())
        .collect();
    assert_eq!(read_back(written(kinds.len(), &rows)), rows);

    // An invalid IRI and a number with more than 38 digits are beyond the forms of their
    // kinds.
    let mut mixed: Vec<Vec<DataValue>> = kinds
        .iter()
        .flatten()
        .map(|value| vec![value.clone()])
        .collect();
    mixed.push(vec![DataValue::iri("a b")]);
    mixed.push(vec![parse(
        ValueFormat::Integer,
        "-123456789012345678901234567890123456789",
    )]);
    assert_eq!(read_back(written(1, &mixed)), mixed);
}

/// A null label names one null throughout the file, in every column and inside tuples,
/// and different labels name different nulls.
#[test]
fn a_null_label_names_one_null_throughout_the_file() {
    let pair = |first| DataValue::tuple(TupleValue::new(vec![first, DataValue::integer(1)]));
    let rows = vec![
        vec![DataValue::null(7), pair(DataValue::null(7))],
        vec![DataValue::null(7), DataValue::integer(2)],
        vec![DataValue::null(8), DataValue::null(7)],
    ];

    let read = read_back(written(2, &rows));
    let seven = read[0][0].clone();
    assert_eq!(seven.domain(), ValueDomain::Null);
    assert_eq!(read[1][0], seven);
    assert_eq!(read[2][1], seven);
    assert_eq!(read[0][1], pair(seven.clone()));
    assert_eq!(read[2][0].domain(), ValueDomain::Null);
    assert_ne!(read[2][0], seven);
}

/// The Arrow type and the tag of a column follow from its values.
#[test]
fn the_schema_follows_the_values() {
    let integers = [DataValue::integer(1), DataValue::integer(-2)];
    assert_eq!(
        field_of(&integers),
        Field::new("column0", DataType::Int64, false)
    );

    // The scale is the largest, and the precision holds the most integer digits besides.
    let exact = [
        DataValue::integer(1),
        parse(ValueFormat::Integer, "1180591620717411303424"),
        parse(ValueFormat::Decimal, "1.25"),
    ];
    assert_eq!(
        field_of(&exact),
        Field::new("column0", DataType::Decimal128(24, 2), false)
    );

    let iris = [iri("a"), iri("b")];
    assert_eq!(
        field_of(&iris),
        tagged(Field::new("column0", DataType::Utf8, false), "nemo.iri")
    );

    // A number of more than 38 digits is beyond the form of the other exact numbers,
    // and so is a number with more integer digits than the largest scale leaves.
    let term = tagged(Field::new("term", DataType::Utf8, true), "nemo.term");
    let wide = [
        DataValue::integer(1),
        parse(ValueFormat::Integer, &"9".repeat(39)),
    ];
    let mixed = |fields: Vec<Field>| {
        tagged(
            Field::new("column0", DataType::Struct(Fields::from(fields)), false),
            "nemo.any",
        )
    };
    assert_eq!(
        field_of(&wide),
        mixed(vec![Field::new("int", DataType::Int64, true), term.clone()])
    );
    let crowded = [
        parse(ValueFormat::Integer, &"9".repeat(30)),
        parse(ValueFormat::Decimal, "0.000000001"),
    ];
    assert_eq!(
        field_of(&crowded),
        mixed(vec![
            Field::new("decimal", DataType::Decimal128(38, 9), true),
            term
        ])
    );

    let kinds = [
        iri("a"),
        DataValue::string("a"),
        DataValue::language_string("a", "en").expect("a tag"),
        DataValue::integer(1),
        parse(ValueFormat::Date, "2026-12-12"),
        DataValue::null(3),
    ];
    let language = Fields::from(vec![
        Field::new("value", DataType::Utf8, false),
        Field::new("language", DataType::Utf8, false),
    ]);
    assert_eq!(
        field_of(&kinds),
        mixed(vec![
            tagged(Field::new("iri", DataType::Utf8, true), "nemo.iri"),
            Field::new("string", DataType::Utf8, true),
            tagged(
                Field::new("langstring", DataType::Struct(language), true),
                "nemo.langstring"
            ),
            Field::new("int", DataType::Int64, true),
            Field::new("date", DataType::Date32, true),
            tagged(Field::new("null", DataType::Utf8, true), "nemo.null"),
        ])
    );
}

/// The tuples and maps at a place take the first of their forms that applies, at every level
/// down to the limit, and each is read back as the same values, alone and in a column with
/// values of another kind.
#[test]
fn tuples_and_maps_take_the_first_form_that_applies() {
    let int = |name: &str| Field::new(name, DataType::Int64, false);
    let text = |name: &str| Field::new(name, DataType::Utf8, false);
    let in_term = |name: &str| tagged(text(name), "nemo.term");
    let list = |item: Field| DataType::List(Arc::new(item.with_name("item")));
    let record = |fields: Vec<Field>| DataType::Struct(Fields::from(fields));
    let map = |key: Field, value: Field| {
        let entries = record(vec![key.with_name("key"), value.with_name("value")]);
        DataType::Map(Arc::new(Field::new("entries", entries, false)), false)
    };
    let field = |data_type: DataType| Field::new("column0", data_type, false);
    let mixed = |fields: Vec<Field>| {
        let fields = fields.into_iter().map(|field| field.with_nullable(true));
        tagged(field(record(fields.collect())), "nemo.any")
    };
    let strings_and_ints = || mixed(vec![text("string"), int("int")]);
    let language = record(vec![text("value"), text("language")]);

    let mut cases: Vec<(Vec<DataValue>, Field)> = vec![
        // Tuples: different labels, where no label is one of them.
        (terms(&["(1,)", "p(1)"]), in_term("column0")),
        // Elements of one kind, or none.
        (terms(&["(1, 2)", "(3,)", "()"]), field(list(int("")))),
        (
            terms(&["point(1, 2)", "point(3)"]),
            labeled(field(list(int(""))), "nemo.tuple", "point"),
        ),
        (
            terms(&["()", "()"]),
            field(list(Field::new("", DataType::Null, true))),
        ),
        // The same number of elements of several kinds.
        (
            terms(&["(\"a\", 1)", "(\"b\", 2)"]),
            tagged(field(record(vec![text("0"), int("1")])), "nemo.tuple"),
        ),
        (
            terms(&["person(\"Alice\", 42)", "person(\"Bob\", 7)"]),
            labeled(
                field(record(vec![text("0"), int("1")])),
                "nemo.tuple",
                "person",
            ),
        ),
        // Elements of several kinds, in tuples of different lengths.
        (
            terms(&["(1, \"a\")", "(2,)"]),
            field(list(strings_and_ints())),
        ),
        // Maps: different labels, keys of several kinds, no entries.
        (terms(&["{\"a\": 1}", "m{\"a\": 1}"]), in_term("column0")),
        (terms(&["{1: \"a\", \"b\": \"c\"}"]), in_term("column0")),
        (terms(&["{}", "{}"]), in_term("column0")),
        // Values of one kind, under keys of any one form.
        (
            terms(&["{\"a\": 1, \"b\": 2}", "{\"c\": 3}", "{}"]),
            field(map(text(""), int(""))),
        ),
        (
            terms(&["server{\"host\": \"a\"}"]),
            labeled(field(map(text(""), text(""))), "nemo.map", "server"),
        ),
        (
            terms(&["{\"a\"@en: 1}"]),
            field(map(
                tagged(Field::new("", language, false), "nemo.langstring"),
                int(""),
            )),
        ),
        // The same keys, which are strings, with values of several kinds.
        (
            terms(&[
                "{\"name\": \"Alice\", \"age\": 42}",
                "{\"name\": \"Bob\", \"age\": 7}",
            ]),
            field(record(vec![int("age"), text("name")])),
        ),
        (
            terms(&["r{\"name\": \"Alice\", \"age\": 42}"]),
            labeled(
                field(record(vec![int("age"), text("name")])),
                "nemo.map",
                "r",
            ),
        ),
        // Values of several kinds, under different keys or keys that are no strings.
        (
            terms(&["{\"a\": 1}", "{\"b\": \"x\"}"]),
            field(map(text(""), strings_and_ints())),
        ),
        (
            terms(&["{1: \"x\", 2: 3}"]),
            field(map(int(""), strings_and_ints())),
        ),
        // Structures inside structures.
        (
            terms(&["({\"a\": 1}, {\"b\": 2})", "({\"c\": 3},)"]),
            field(list(field(map(text(""), int(""))))),
        ),
        (
            terms(&["{\"a\": (1, 2), \"b\": (3, \"x\")}"]),
            field(map(
                text(""),
                tagged(
                    field(record(vec![int("0"), strings_and_ints().with_name("1")])),
                    "nemo.tuple",
                ),
            )),
        ),
        (terms(&["(p(1), q(2))"]), field(list(in_term("")))),
        // A mixed column, whose fields are nullable.
        (
            terms(&["\"s\"", "1", "p(\"a\", 1)", "{\"a\": 1}"]),
            mixed(vec![
                text("string"),
                int("int"),
                labeled(
                    Field::new("tuple", record(vec![text("0"), int("1")]), false),
                    "nemo.tuple",
                    "p",
                ),
                Field::new("map", map(text(""), int("")), false),
            ]),
        ),
    ];

    // Tuples and maps in turn from level 1 to a tuple or a map at level 17,
    // which is written in the field `term`.
    for (innermost, tuples_at_odd_levels) in [("(1,)", true), ("{\"v\": 1}", false)] {
        let mut value = term(innermost);
        let mut expected = in_term("");
        for level in (1..=16).rev() {
            if (level % 2 == 1) == tuples_at_odd_levels {
                value = DataValue::tuple(TupleValue::new(vec![value]));
                expected = field(list(expected));
            } else {
                let pairs = [(DataValue::string("v"), value)];
                value = DataValue::map(MapValue::new(pairs).expect("one key"));
                expected = field(map(text(""), expected));
            }
        }
        cases.push((vec![value], expected));
    }

    for (values, expected) in cases {
        let rows: Vec<Vec<DataValue>> = values.iter().map(|value| vec![value.clone()]).collect();
        assert_eq!(field_of(&values), expected, "{values:?}");
        assert_eq!(read_back(written(1, &rows)), rows);

        let mut mixed = rows.clone();
        mixed.push(vec![DataValue::boolean(true)]);
        assert_eq!(read_back(written(1, &mixed)), mixed);
    }
}

/// Maps nested far beyond the limit, with values of several kinds at every level,
/// have the most deeply nested forms, and are written and read back.
#[test]
fn the_most_deeply_nested_forms_are_read_back() {
    let mut value = DataValue::integer(1);
    for level in 0..40 {
        let pairs = [
            (DataValue::integer(1), value),
            (DataValue::integer(level + 2), DataValue::string("x")),
        ];
        value = DataValue::map(MapValue::new(pairs).expect("the keys differ"));
    }
    let rows = vec![vec![value], vec![DataValue::string("top")]];

    assert_eq!(read_back(written(1, &rows)), rows);
}

/// The tags `nemo.tuple` and `nemo.map` are read on every Arrow type that they fit:
/// a struct tagged `nemo.tuple` holds the elements in the order of its fields, whatever their
/// names, and a tag without parameters has no label.
#[test]
fn tuples_and_maps_of_other_tools_are_read_by_their_tags() {
    let pair = StructArray::new(
        Fields::from(vec![
            Field::new("x", DataType::Utf8, false),
            Field::new("y", DataType::Int64, false),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["a"])),
            Arc::new(Int64Array::from(vec![1])),
        ],
        None,
    );
    let large =
        LargeListArray::from_iter_primitive::<Int64Type, _, _>(vec![Some(vec![Some(1), Some(2)])]);
    let mut entries = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    entries.keys().append_value("k");
    entries.values().append_value(1);
    entries.append(true).expect("the map builds");
    let entries = entries.finish();
    let bare = |name: &str, array: &dyn Array| {
        Field::new(name, array.data_type().clone(), false).with_metadata(HashMap::from([(
            String::from("ARROW:extension:name"),
            String::from("nemo.tuple"),
        )]))
    };

    let bytes = file_with(vec![
        (
            labeled(
                Field::new("pair", pair.data_type().clone(), false),
                "nemo.tuple",
                "p",
            ),
            Arc::new(pair.clone()),
        ),
        (bare("large", &large), Arc::new(large)),
        (
            labeled(
                Field::new("record", pair.data_type().clone(), false),
                "nemo.map",
                "m",
            ),
            Arc::new(pair),
        ),
        (
            labeled(
                Field::new("entries", entries.data_type().clone(), false),
                "nemo.map",
                "m",
            ),
            Arc::new(entries),
        ),
    ]);

    assert_eq!(
        read_back(bytes),
        vec![terms(&[
            "p(\"a\", 1)",
            "(1, 2)",
            "m{\"x\": \"a\", \"y\": 1}",
            "m{\"k\": 1}"
        ])]
    );
}

/// A tuple or a map that the survey did not see has a form in its column if it fits the forms
/// of the tuples or maps there, and otherwise only in the column's field `term`.
#[test]
fn an_unseen_tuple_or_map_has_a_form_only_where_it_fits() {
    let form = |seen: &[&str]| {
        let mut survey = ColumnSurvey::default();
        for value in terms(seen) {
            survey.add(value.as_ref());
        }

        survey.form()
    };
    let holds = |form: &ColumnForm, cell: &str| form.holds(term(cell).as_ref());

    let lists = form(&["p(1, 2)", "{\"a\": 1}"]);
    let records = form(&["(\"a\", 1)", "{\"name\": \"Alice\", \"age\": 42}"]);
    for (form, cell, expected) in [
        (&lists, "p(3)", true),
        (&lists, "q(3)", false),
        (&lists, "(3,)", false),
        (&lists, "p(\"a\")", false),
        (&lists, "{\"b\": 2}", true),
        (&lists, "{\"a\": \"x\"}", false),
        (&lists, "m{\"a\": 1}", false),
        (&records, "(\"b\", 2)", true),
        (&records, "(\"b\",)", false),
        (&records, "(\"b\", \"c\")", false),
        (&records, "{\"name\": \"Bob\", \"age\": 7}", true),
        (&records, "{\"name\": \"Bob\"}", false),
        (&records, "{\"age\": 7, \"nick\": \"Bob\"}", false),
        (&records, "{\"name\": \"Bob\", \"age\": \"x\"}", false),
    ] {
        assert_eq!(holds(form, cell), expected, "{cell}");
    }

    let wide = "9".repeat(39);
    let with_term = form(&["p(1, 2)", &wide]);
    assert!(holds(&with_term, "q(3)"));
}

/// The Arrow types that other tools write are read as the values they hold,
/// and every Arrow null, at any depth, is a null of its own.
#[test]
fn files_of_other_tools_read_as_their_values() {
    let nulls = |valid: [bool; 3]| Some(NullBuffer::from(valid.to_vec()));

    let list = ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1), None]),
        Some(vec![]),
        None,
    ]);
    let record = StructArray::new(
        Fields::from(vec![
            Field::new("name", DataType::Utf8, true),
            Field::new("age", DataType::Int32, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec![Some("Alice"), Some("Bob"), None])),
            Arc::new(Int32Array::from(vec![Some(42), None, None])),
        ],
        nulls([true, true, false]),
    );
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    map.keys().append_value("a");
    map.values().append_value(1);
    map.append(true).expect("the map builds");
    map.append(true).expect("the map builds");
    map.keys().append_value("b");
    map.values().append_null();
    map.append(true).expect("the map builds");
    let words: DictionaryArray<Int32Type> = vec!["x", "y", "x"].into_iter().collect();

    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "date",
            Arc::new(Date32Array::from(vec![Some(0), Some(-1), None])),
        ),
        (
            "local",
            Arc::new(TimestampMicrosecondArray::from(vec![
                Some(0),
                Some(1_500_000),
                None,
            ])),
        ),
        (
            "offset",
            Arc::new(
                TimestampMillisecondArray::from(vec![Some(0), Some(-1), None])
                    .with_timezone("+01:00"),
            ),
        ),
        (
            "utc",
            Arc::new(
                TimestampSecondArray::from(vec![Some(86_400), Some(0), None]).with_timezone("UTC"),
            ),
        ),
        (
            "named",
            Arc::new(
                TimestampSecondArray::from(vec![Some(3_600), Some(0), None])
                    .with_timezone("Europe/Berlin"),
            ),
        ),
        (
            "decimal",
            Arc::new(
                Decimal128Array::from(vec![Some(12_345), Some(-100), None])
                    .with_precision_and_scale(5, 2)
                    .expect("the type is valid"),
            ),
        ),
        (
            "wide",
            Arc::new(
                Decimal256Array::from(vec![
                    Some(
                        format!("1{}", "0".repeat(45))
                            .parse::<i256>()
                            .expect("a number"),
                    ),
                    Some(i256::from(-5)),
                    None,
                ])
                .with_precision_and_scale(50, 3)
                .expect("the type is valid"),
            ),
        ),
        (
            "unsigned",
            Arc::new(UInt64Array::from(vec![Some(u64::MAX), Some(0), None])),
        ),
        (
            "half",
            cast(
                &Float32Array::from(vec![Some(1.5), None, None]),
                &DataType::Float16,
            )
            .expect("a float casts"),
        ),
        (
            "time",
            Arc::new(Time64NanosecondArray::from(vec![
                Some(3_600_000_000_500),
                Some(0),
                None,
            ])),
        ),
        (
            "duration",
            Arc::new(DurationMillisecondArray::from(vec![
                Some(90_000),
                Some(-1),
                None,
            ])),
        ),
        (
            "large",
            Arc::new(LargeStringArray::from(vec![Some("plain"), Some(""), None])),
        ),
        ("list", Arc::new(list)),
        ("record", Arc::new(record)),
        ("map", Arc::new(map.finish())),
        ("words", Arc::new(words)),
    ];
    let schema = Schema::new(
        columns
            .iter()
            .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_new(
        Arc::new(schema),
        columns.into_iter().map(|(_, column)| column).collect(),
    )
    .expect("the batch builds");
    let read = read_back(file_of(&batch));

    let null = DataValue::null(0);
    let date = |cell| parse(ValueFormat::Date, cell);
    let datetime = |cell| parse(ValueFormat::DateTime, cell);
    let exact = |cell| parse(ValueFormat::Decimal, cell);
    let tuple = |elements: Vec<DataValue>| DataValue::tuple(TupleValue::new(elements));
    let map = |pairs: Vec<(&str, DataValue)>| {
        DataValue::map(
            MapValue::new(
                pairs
                    .into_iter()
                    .map(|(key, value)| (DataValue::string(key), value)),
            )
            .expect("the keys differ"),
        )
    };
    let expected = [
        [date("1970-01-01"), date("1969-12-31"), null.clone()],
        [
            datetime("1970-01-01T00:00:00"),
            datetime("1970-01-01T00:00:01.5"),
            null.clone(),
        ],
        [
            datetime("1970-01-01T01:00:00+01:00"),
            datetime("1970-01-01T00:59:59.999+01:00"),
            null.clone(),
        ],
        [
            datetime("1970-01-02T00:00:00Z"),
            datetime("1970-01-01T00:00:00Z"),
            null.clone(),
        ],
        [
            datetime("1970-01-01T01:00:00Z"),
            datetime("1970-01-01T00:00:00Z"),
            null.clone(),
        ],
        [exact("123.45"), DataValue::integer(-1), null.clone()],
        [
            exact(&format!("1{}", "0".repeat(42))),
            exact("-0.005"),
            null.clone(),
        ],
        [
            exact("18446744073709551615"),
            DataValue::integer(0),
            null.clone(),
        ],
        [DataValue::float(1.5), null.clone(), null.clone()],
        [
            parse(ValueFormat::Time, "01:00:00.0000005"),
            parse(ValueFormat::Time, "00:00:00"),
            null.clone(),
        ],
        [
            parse(ValueFormat::Duration, "PT1M30S"),
            parse(ValueFormat::Duration, "-PT0.001S"),
            null.clone(),
        ],
        [
            DataValue::string("plain"),
            DataValue::string(""),
            null.clone(),
        ],
        [
            tuple(vec![DataValue::integer(1), null.clone()]),
            tuple(vec![]),
            null.clone(),
        ],
        [
            map(vec![
                ("name", DataValue::string("Alice")),
                ("age", DataValue::integer(42)),
            ]),
            map(vec![
                ("name", DataValue::string("Bob")),
                ("age", null.clone()),
            ]),
            null.clone(),
        ],
        [
            map(vec![("a", DataValue::integer(1))]),
            map(vec![]),
            map(vec![("b", null.clone())]),
        ],
        [
            DataValue::string("x"),
            DataValue::string("y"),
            DataValue::string("x"),
        ],
    ];
    for (column, expected) in expected.iter().enumerate() {
        for (row, expected) in expected.iter().enumerate() {
            assert_eq!(
                shown(&read[row][column]),
                shown(expected),
                "row {row} of column {column}"
            );
        }
    }

    // Each Arrow null is a null of its own.
    let mut nulls: Vec<&DataValue> = read
        .iter()
        .flatten()
        .filter(|value| value.domain() == ValueDomain::Null)
        .collect();
    let count = nulls.len();
    nulls.sort();
    nulls.dedup();
    assert_eq!(nulls.len(), count);
}

/// A column of a type that Nemo does not read, with an unknown tag of Nemo,
/// or with a tag of tuples or maps on a type that the tag does not fit or with parameters that
/// hold no label, fails the read under `any` with an error that names it,
/// whether or not the column is delivered.
/// Under a typed format, such a column has only malformed rows.
#[test]
fn columns_that_nemo_does_not_read_are_refused() {
    let binary: ArrayRef = Arc::new(BinaryArray::from(vec![&b"\x00"[..]]));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["a"]));
    let number: ArrayRef = Arc::new(Int64Array::from(vec![1]));
    let nested: ArrayRef = Arc::new(StructArray::new(
        Fields::from(vec![Field::new("bytes", DataType::Binary, false)]),
        vec![binary.clone()],
        None,
    ));
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
        Some(vec![Some(1)]),
    ]));
    let positions = Fields::from(vec![tagged(
        Field::new("0", DataType::Int64, false),
        "nemo.tuple",
    )]);
    let pair: ArrayRef = Arc::new(StructArray::new(
        positions.clone(),
        vec![number.clone()],
        None,
    ));
    let list_field = |tag: &str, parameters: &str| {
        tagged_with(
            Field::new("list", list.data_type().clone(), false),
            tag,
            parameters,
        )
    };

    for (field, column, description) in [
        (
            Field::new("bytes", DataType::Binary, false),
            binary,
            "Binary",
        ),
        (
            Field::new("nested", nested.data_type().clone(), false),
            nested,
            "Binary",
        ),
        (
            tagged(Field::new("unknown", DataType::Utf8, false), "nemo.unknown"),
            text.clone(),
            "Utf8 tagged nemo.unknown",
        ),
        (
            tagged(Field::new("any", DataType::Utf8, false), "nemo.any"),
            text.clone(),
            "Utf8 tagged nemo.any",
        ),
        (
            tagged(Field::new("number", DataType::Int64, false), "nemo.iri"),
            number,
            "Int64 tagged nemo.iri",
        ),
        (
            tagged(Field::new("tuple", DataType::Utf8, false), "nemo.tuple"),
            text,
            "Utf8 tagged nemo.tuple",
        ),
        (list_field("nemo.map", ""), list.clone(), "tagged nemo.map"),
        (
            list_field("nemo.tuple", "{\"label\":5}"),
            list.clone(),
            "tagged nemo.tuple with the parameters {\"label\":5}",
        ),
        (
            list_field("nemo.tuple", "{\"label\":\"p\",\"x\":1}"),
            list.clone(),
            "with the parameters {\"label\":\"p\",\"x\":1}",
        ),
        (
            list_field("nemo.tuple", "point"),
            list.clone(),
            "with the parameters point",
        ),
        (
            tagged(
                Field::new("pair", DataType::Struct(positions), false),
                "nemo.tuple",
            ),
            pair,
            "Int64 tagged nemo.tuple",
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("kept", DataType::Int64, false),
            field,
        ]));
        let kept: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let batch = RecordBatch::try_new(schema, vec![kept, column]).expect("the batch builds");
        let reader = reader_of(vec![true, false]);

        let error = read_with(&reader, file_of(&batch)).expect_err("the column is not read");
        assert_eq!(error.code(), crate::codes::UNSUPPORTED_COLUMN_TYPE);
        let named = error.field("data_type").expect("the type is named");
        assert!(named.contains(description), "{named}");
    }

    let unread = file_with(vec![(list_field("nemo.tuple", "point"), list)]);
    let reader = ParquetReader::new(ParquetReaderOptions {
        formats: Some(vec![ColumnFormat::new(ValueFormat::String)]),
        ..ParquetReaderOptions::default()
    });
    let (rows, counts) = read_with(&reader, unread).expect("the file reads");
    assert_eq!((rows.len(), counts.malformed), (0, 1));

    // Parquet holds no unions, and no intervals with nanoseconds.
    for data_type in [
        DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::Union(UnionFields::empty(), UnionMode::Sparse),
    ] {
        let field = Field::new("other", data_type, false);
        assert!(CellReading::of(&field).is_err(), "{field}");
    }
}

/// A cell that its column does not read makes its row malformed.
#[test]
fn cells_that_are_not_read_make_their_rows_malformed() {
    let pair = |first: Vec<&str>, second: Vec<&str>| -> Vec<ArrayRef> {
        vec![
            Arc::new(StringArray::from(first)),
            Arc::new(StringArray::from(second)),
        ]
    };
    let language = StructArray::new(
        Fields::from(vec![
            Field::new("value", DataType::Utf8, false),
            Field::new("language", DataType::Utf8, false),
        ]),
        pair(
            vec!["hallo", "a", "a", "a", "a", "a"],
            vec!["de", "de", "de", "no tag", "de", "de"],
        ),
        None,
    );
    let mixed = StructArray::new(
        Fields::from(vec![
            Field::new("int", DataType::Int64, true),
            Field::new("string", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(Int64Array::from(vec![
                Some(1),
                Some(1),
                Some(1),
                Some(1),
                Some(1),
                None,
            ])),
            Arc::new(StringArray::from(vec![
                None,
                None,
                None,
                None,
                Some("both"),
                Some("one"),
            ])),
        ],
        None,
    );
    let columns: Vec<(Field, ArrayRef)> = vec![
        (
            tagged(Field::new("iri", DataType::Utf8, false), "nemo.iri"),
            Arc::new(StringArray::from(vec!["a", "a b", "a", "a", "a", "a"])),
        ),
        (
            tagged(Field::new("term", DataType::Utf8, false), "nemo.term"),
            Arc::new(StringArray::from(vec![
                "(1, 2)", "1", "\"open", "1", "1", "1",
            ])),
        ),
        (
            tagged(
                Field::new("langstring", language.data_type().clone(), false),
                "nemo.langstring",
            ),
            Arc::new(language),
        ),
        (
            tagged(
                Field::new("any", mixed.data_type().clone(), false),
                "nemo.any",
            ),
            Arc::new(mixed),
        ),
        (
            Field::new("time", DataType::Time64(TimeUnit::Nanosecond), false),
            Arc::new(Time64NanosecondArray::from(vec![
                0,
                0,
                0,
                0,
                0,
                86_400_000_000_000,
            ])),
        ),
    ];
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns.into_iter().unzip();
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("the batch builds");

    // The first row is well-formed, and each other row has one cell that is not read:
    // an invalid IRI, an unclosed string, a malformed language tag, a mixed cell with two
    // values, and a time beyond a day.
    let (rows, counts) =
        read_with(&ParquetReader::default(), file_of(&batch)).expect("the file reads");
    assert_eq!((rows.len(), counts.malformed), (1, 5), "{rows:?}");
    assert_eq!(rows[0][0], DataValue::iri("a"));
}

/// A cell that a column does not read makes its row malformed,
/// whether or not the column is delivered, and also if the cell is inside a tuple.
#[test]
fn a_column_that_is_not_delivered_decides_whether_a_row_is_well_formed() {
    let iri = |name: &str| tagged(Field::new(name, DataType::Utf8, false), "nemo.iri");
    let iris = |cells: Vec<&str>| -> ArrayRef { Arc::new(StringArray::from(cells)) };
    let tuples = StructArray::new(
        Fields::from(vec![iri("0")]),
        vec![iris(vec![
            "http://example.org/a",
            "http://example.org/a",
            "a b",
        ])],
        None,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        iri("b"),
        Field::new("c", DataType::Int64, true),
        tagged(
            Field::new("d", tuples.data_type().clone(), false),
            "nemo.tuple",
        ),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            iris(vec!["http://example.org/a", "a b", "http://example.org/a"]),
            Arc::new(Int64Array::from(vec![Some(10), None, Some(30)])),
            Arc::new(tuples),
        ],
    )
    .expect("the batch builds");

    let reader = reader_of(vec![true, false, false, false]);
    let (rows, counts) = read_with(&reader, file_of(&batch)).expect("the file reads");
    assert_eq!(
        (rows, counts.malformed),
        (vec![vec![DataValue::integer(1)]], 2)
    );
}

/// A file written without rows keeps the writer's number of columns, each of the type `Null`,
/// and its load has as many columns as the reader delivers.
#[test]
fn a_file_without_rows_keeps_its_columns() {
    let directory = TempDirectory::new();
    let path = directory.path().join("empty.parquet");
    let written = writer_of_any(2)
        .write_path(&path, std::iter::empty())
        .expect("no rows write");
    assert_eq!(written.rows, 0);
    assert_eq!(
        ParquetReader::width(&Resource::Path(path.clone())).expect("the schema reads"),
        2
    );
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        std::fs::File::open(&path).expect("the file opens"),
    )
    .expect("the file is Parquet");
    assert!(
        builder
            .schema()
            .fields()
            .iter()
            .all(|field| *field.data_type() == DataType::Null)
    );

    let read = |reader: ParquetReader| {
        reader
            .read(
                &Resource::Path(path.clone()),
                &mut Dictionary::new(),
                EvaluationContext::now(),
            )
            .expect("the file reads")
    };
    let whole = read(ParquetReader::default());
    assert_eq!((whole.rows.len(), whole.rows.arity()), (0, 2));

    let selected = read(reader_of(vec![false, true]));
    assert_eq!((selected.rows.len(), selected.rows.arity()), (0, 1));
}

/// A file cannot hold a row without columns, so such a row is dropped and counted.
#[test]
fn a_row_without_columns_is_dropped_and_counted() {
    let rows: Vec<Vec<DataValue>> = vec![Vec::new()];
    let mut target = Vec::new();
    let written = writer_of_any(0)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the file writes");
    assert_eq!((written.rows, written.dropped), (0, 1));

    let resource = Resource::Bytes {
        name: String::from("nullary.parquet"),
        bytes: target.into(),
    };
    let loaded = ParquetReader::default()
        .read(&resource, &mut Dictionary::new(), EvaluationContext::now())
        .expect("the file reads back");
    assert_eq!(loaded.rows.len(), 0);
}

/// Returns the options that read the columns of the given names in the given formats.
fn named(columns: &[&str], formats: Vec<ColumnFormat>) -> ParquetReaderOptions {
    ParquetReaderOptions {
        formats: Some(formats),
        columns: Some(columns.iter().map(|name| String::from(*name)).collect()),
        ..ParquetReaderOptions::default()
    }
}

/// Returns the bytes of a Parquet file with the given columns, all of them nullable.
fn file_with(columns: Vec<(Field, ArrayRef)>) -> Vec<u8> {
    let (fields, arrays): (Vec<Field>, Vec<ArrayRef>) = columns
        .into_iter()
        .map(|(field, array)| (field.with_nullable(true), array))
        .unzip();
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("the batch builds");

    file_of(&batch)
}

/// A typed format reads each cell of a text column without a tag of Nemo as it reads a cell of
/// delimiter-separated values, and from any other column the value that `any` reads, if it is
/// of the format's domains.
/// Every other cell makes its row malformed.
#[test]
fn typed_formats_read_plain_text_and_the_values_of_other_columns() {
    let texts = || vec!["42", "http://example.org/a", "a b"];
    let language = StructArray::new(
        Fields::from(vec![
            Field::new("value", DataType::Utf8, false),
            Field::new("language", DataType::Utf8, false),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(StringArray::from(vec!["en", "de", "fr"])),
        ],
        None,
    );
    let mixed = StructArray::new(
        Fields::from(vec![
            tagged(Field::new("iri", DataType::Utf8, true), "nemo.iri"),
            Field::new("string", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec![
                Some("http://example.org/a"),
                None,
                Some("http://example.org/c"),
            ])),
            Arc::new(StringArray::from(vec![
                None,
                Some("http://example.org/b"),
                None,
            ])),
        ],
        None,
    );
    let words: DictionaryArray<Int32Type> = texts().into_iter().collect();
    let column =
        |name: &str, array: ArrayRef| (Field::new(name, array.data_type().clone(), true), array);
    let bytes = file_with(vec![
        column("text", Arc::new(StringArray::from(texts()))),
        column("words", Arc::new(words)),
        (
            tagged(Field::new("other", DataType::Utf8, true), "example.text"),
            Arc::new(StringArray::from(texts())),
        ),
        (
            tagged(
                Field::new("mixed", mixed.data_type().clone(), true),
                "nemo.any",
            ),
            Arc::new(mixed),
        ),
        (
            tagged(
                Field::new("langstring", language.data_type().clone(), true),
                "nemo.langstring",
            ),
            Arc::new(language),
        ),
        (
            tagged(Field::new("iri", DataType::Utf8, true), "nemo.iri"),
            Arc::new(StringArray::from(vec![
                "http://example.org/a",
                "http://example.org/b",
                "http://example.org/c",
            ])),
        ),
        column("double", Arc::new(Float64Array::from(vec![1.0, 2.5, 3.0]))),
        column("float", Arc::new(Float32Array::from(vec![1.5, 2.0, 3.0]))),
        column(
            "decimal",
            Arc::new(
                Decimal128Array::from(vec![200, 250, 300])
                    .with_precision_and_scale(3, 2)
                    .expect("the type is valid"),
            ),
        ),
        column("small", Arc::new(Int32Array::from(vec![1, -2, 3]))),
        column(
            "list",
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(vec![
                Some(vec![Some(1)]),
                Some(vec![]),
                Some(vec![Some(2), Some(3)]),
            ])),
        ),
    ]);

    let integer = DataValue::integer;
    let cases: Vec<(&str, ValueFormat, Vec<DataValue>, u64)> = vec![
        // Text without a tag of Nemo, also dictionary-encoded or with a tag of another tool.
        ("text", ValueFormat::Integer, vec![integer(42)], 2),
        ("words", ValueFormat::Integer, vec![integer(42)], 2),
        ("other", ValueFormat::Integer, vec![integer(42)], 2),
        (
            "text",
            ValueFormat::Iri,
            vec![DataValue::iri("42"), iri("a")],
            1,
        ),
        (
            "text",
            ValueFormat::String,
            texts().into_iter().map(DataValue::string).collect(),
            0,
        ),
        ("text", ValueFormat::Nemo, vec![integer(42), iri("a")], 1),
        // Every other column holds the values that `any` reads, and no text is read.
        ("mixed", ValueFormat::Iri, vec![iri("a"), iri("c")], 1),
        ("langstring", ValueFormat::Iri, vec![], 3),
        (
            "iri",
            ValueFormat::Iri,
            vec![iri("a"), iri("b"), iri("c")],
            0,
        ),
        ("iri", ValueFormat::String, vec![], 3),
        ("double", ValueFormat::Integer, vec![], 3),
        ("float", ValueFormat::Double, vec![], 3),
        (
            "decimal",
            ValueFormat::Integer,
            vec![integer(2), integer(3)],
            1,
        ),
        (
            "small",
            ValueFormat::Integer,
            vec![integer(1), integer(-2), integer(3)],
            0,
        ),
        ("list", ValueFormat::String, vec![], 3),
    ];
    for (name, format, values, malformed) in cases {
        let reader = ParquetReader::new(named(&[name], vec![ColumnFormat::new(format)]));
        let (rows, counts) = read_with(&reader, bytes.clone()).expect("the file reads");
        let read: Vec<DataValue> = rows.into_iter().flatten().collect();
        assert_eq!(
            (read, counts.malformed),
            (values, malformed),
            "`{name}` under `{format}`"
        );
    }
}

/// Under a format other than `any`, an Arrow null is a missing value, and a cell that is not
/// read after it still makes the row malformed.
#[test]
fn an_arrow_null_is_a_missing_value_under_other_formats_than_any() {
    let bytes = file_with(vec![
        (
            Field::new("number", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![Some(1), None, None])),
        ),
        (
            tagged(Field::new("iri", DataType::Utf8, true), "nemo.iri"),
            Arc::new(StringArray::from(vec![
                "http://example.org/a",
                "http://example.org/a",
                "a b",
            ])),
        ),
    ]);
    let read = |first: ColumnFormat| {
        let options = ParquetReaderOptions {
            formats: Some(vec![first, ColumnFormat::new(ValueFormat::Iri)]),
            ..ParquetReaderOptions::default()
        };
        let (rows, counts) =
            read_with(&ParquetReader::new(options), bytes.clone()).expect("the file reads");
        let rows: Vec<Vec<String>> = rows
            .iter()
            .map(|row| row.iter().map(shown).collect())
            .collect();

        (rows, counts.missing, counts.malformed)
    };
    let row = |first: &str| vec![String::from(first), shown(&iri("a"))];

    assert_eq!(
        read(ColumnFormat::new(ValueFormat::Integer)),
        (vec![row("1")], 1, 1)
    );
    assert_eq!(
        read(ColumnFormat::optional(ValueFormat::Integer)),
        (vec![row("1"), row("_:?")], 0, 1)
    );
    assert_eq!(
        read(ColumnFormat::new(ValueFormat::Any)),
        (vec![row("1"), row("_:?")], 0, 1)
    );
}

/// A `skip` column is never read, so its type does not matter,
/// while under a typed format a column of a type that Nemo does not read has only malformed
/// rows.
#[test]
fn a_skip_column_is_not_read_whatever_its_type() {
    let bytes = file_with(vec![
        (
            Field::new("bytes", DataType::Binary, true),
            Arc::new(BinaryArray::from(vec![&b"\x00"[..], &b"\x01"[..]])),
        ),
        (
            Field::new("number", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1, 2])),
        ),
    ]);
    let read = |first: ValueFormat| {
        let options = ParquetReaderOptions {
            formats: Some(vec![
                ColumnFormat::new(first),
                ColumnFormat::new(ValueFormat::Integer),
            ]),
            ..ParquetReaderOptions::default()
        };
        let (rows, counts) =
            read_with(&ParquetReader::new(options), bytes.clone()).expect("the file reads");

        (rows, counts.malformed)
    };

    assert_eq!(
        read(ValueFormat::Skip),
        (
            vec![vec![DataValue::integer(1)], vec![DataValue::integer(2)]],
            0
        )
    );
    assert_eq!(read(ValueFormat::String), (vec![], 2));
}

/// Named columns are found by their names, in any order and also twice, and the other columns
/// of the file are not read.
/// A name that the file lacks or has twice is an error, except for a `skip` column.
/// Without names, a file with another number of columns than formats has only malformed rows.
#[test]
fn columns_are_found_by_name_or_by_position() {
    let bytes = file_with(vec![
        (
            Field::new("a", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1])),
        ),
        (
            Field::new("b", DataType::Binary, true),
            Arc::new(BinaryArray::from(vec![&b"\x00"[..]])),
        ),
        (
            Field::new("c", DataType::Utf8, true),
            Arc::new(StringArray::from(vec!["x"])),
        ),
    ]);
    let read =
        |options: ParquetReaderOptions| read_with(&ParquetReader::new(options), bytes.clone());
    let any = ColumnFormat::new(ValueFormat::Any);

    let by_name = ParquetReaderOptions {
        columns: Some(vec![String::from("c"), String::from("a")]),
        ..ParquetReaderOptions::default()
    };
    let (rows, _) = read(by_name).expect("the file reads");
    assert_eq!(
        rows,
        vec![vec![DataValue::string("x"), DataValue::integer(1)]]
    );

    let lacking = read(named(&["d", "a"], vec![any, any])).expect_err("`d` is not a column");
    assert_eq!(lacking.code(), crate::codes::HEADER_LACKS_COLUMN);
    let skipped = named(&["d", "a"], vec![ColumnFormat::new(ValueFormat::Skip), any]);
    let (rows, _) = read(skipped).expect("a `skip` column is not looked up");
    assert_eq!(rows, vec![vec![DataValue::integer(1)]]);
    let (rows, _) = read(named(&["a", "a"], vec![any, any])).expect("a name can repeat");
    assert_eq!(
        rows,
        vec![vec![DataValue::integer(1), DataValue::integer(1)]]
    );

    let by_position = ParquetReaderOptions {
        formats: Some(vec![any; 4]),
        ..ParquetReaderOptions::default()
    };
    let (rows, counts) = read(by_position).expect("the file reads");
    assert_eq!((rows.len(), counts.malformed), (0, 1));

    let twice = file_with(vec![
        (
            Field::new("a", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1])),
        ),
        (
            Field::new("a", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![2])),
        ),
    ]);
    let repeated = read_with(&ParquetReader::new(named(&["a"], vec![any])), twice)
        .expect_err("`a` is two columns");
    assert_eq!(repeated.code(), crate::codes::HEADER_REPEATS_COLUMN);
}

/// A column in a typed format that is not delivered still decides whether a row is malformed
/// or misses a value.
#[test]
fn a_typed_column_that_is_not_delivered_decides_whether_a_row_is_kept() {
    let bytes = file_with(vec![
        (
            Field::new("a", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![1, 2, 3])),
        ),
        (
            Field::new("b", DataType::Decimal128(3, 2), true),
            Arc::new(
                Decimal128Array::from(vec![200, 250, 300])
                    .with_precision_and_scale(3, 2)
                    .expect("the type is valid"),
            ),
        ),
        (
            Field::new("c", DataType::Int64, true),
            Arc::new(Int64Array::from(vec![Some(1), Some(2), None])),
        ),
    ]);
    let options = ParquetReaderOptions {
        formats: Some(vec![ColumnFormat::new(ValueFormat::Integer); 3]),
        columns: None,
        selection: RowSelection {
            columns: Some(vec![true, false, false]),
            condition: None,
        },
    };

    let (rows, counts) = read_with(&ParquetReader::new(options), bytes).expect("the file reads");
    assert_eq!(
        (rows, counts.malformed, counts.missing),
        (vec![vec![DataValue::integer(1)]], 1, 1)
    );
}

/// Writes rows with the given options, none of which is dropped,
/// and returns the bytes and the fields of the written file.
fn fields_written(options: ParquetWriterOptions, rows: &[Vec<DataValue>]) -> (Vec<u8>, Vec<Field>) {
    let mut target = Vec::new();
    let written = ParquetWriter::new(options)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the rows write");
    assert_eq!(written.dropped, 0);
    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(target.clone()))
        .expect("the file opens");
    let fields = builder
        .schema()
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();

    (target, fields)
}

/// A format other than `any` gives its column a form whatever its values,
/// and a file written in typed formats reads back with the same options as the same rows.
#[test]
fn each_format_writes_its_column_in_its_own_form() {
    let formats = [
        "skip",
        "int",
        "decimal",
        "float",
        "double",
        "bool",
        "string",
        "iri",
        "langstring",
        "date",
        "yearmonthduration",
        "number",
        "nemo",
        "int?",
        "any?",
    ]
    .map(|name| ColumnFormat::from_name(name).expect("a format"));
    let language = |text| DataValue::language_string(text, "en").expect("a tag");
    let rows = vec![
        vec![
            DataValue::integer(1),
            DataValue::integer(1),
            parse(ValueFormat::Decimal, "1.5"),
            DataValue::float(1.5),
            DataValue::double(0.5),
            DataValue::boolean(true),
            DataValue::string("a"),
            iri("a"),
            language("a"),
            parse(ValueFormat::Date, "2026-12-12"),
            parse(ValueFormat::Duration, "P1Y"),
            DataValue::integer(1),
            iri("a"),
            DataValue::integer(1),
            DataValue::integer(1),
        ],
        vec![
            DataValue::null(5),
            DataValue::integer(2),
            DataValue::integer(2),
            DataValue::float(2.0),
            DataValue::double(1.5),
            DataValue::boolean(false),
            DataValue::string(""),
            iri("b"),
            language("b"),
            parse(ValueFormat::Date, "2026-12-13"),
            parse(ValueFormat::Duration, "P2M"),
            DataValue::integer(2),
            DataValue::null(5),
            DataValue::null(5),
            DataValue::null(5),
        ],
    ];
    let options = ParquetWriterOptions::new(formats);
    let (bytes, fields) = fields_written(options.clone(), &rows);

    let text = |name: &str, tag: &str| tagged(Field::new(name, DataType::Utf8, false), tag);
    let language = Fields::from(vec![
        Field::new("value", DataType::Utf8, false),
        Field::new("language", DataType::Utf8, false),
    ]);
    let expected = vec![
        Field::new("column0", DataType::Int64, false),
        Field::new("column1", DataType::Decimal128(38, 1), false),
        Field::new("column2", DataType::Float32, false),
        Field::new("column3", DataType::Float64, false),
        Field::new("column4", DataType::Boolean, false),
        Field::new("column5", DataType::Utf8, false),
        text("column6", "nemo.iri"),
        tagged(
            Field::new("column7", DataType::Struct(language), false),
            "nemo.langstring",
        ),
        Field::new("column8", DataType::Date32, false),
        text("column9", "nemo.duration"),
        Field::new("column10", DataType::Int64, false),
        text("column11", "nemo.term"),
        Field::new("column12", DataType::Int64, true),
        Field::new("column13", DataType::Int64, true),
    ];
    assert_eq!(fields, expected);

    // The `skip` column is not written, so the file is read back by name.
    let names: Vec<String> = std::iter::once(String::from("skipped"))
        .chain((0..expected.len()).map(|column| format!("column{column}")))
        .collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let reader = ParquetReader::new(named(&names, options.formats.clone()));
    let (read, counts) = read_with(&reader, bytes).expect("the file reads");
    assert_eq!(counts.malformed, 0);
    let shown_rows = |rows: Vec<&[DataValue]>| -> Vec<Vec<String>> {
        rows.into_iter()
            .map(|row| row.iter().map(shown).collect())
            .collect()
    };
    assert_eq!(
        shown_rows(read.iter().map(Vec::as_slice).collect()),
        shown_rows(rows.iter().map(|row| &row[1..]).collect())
    );

    // Without values, a typed column still has its form.
    let empty = ParquetWriterOptions::new([
        ColumnFormat::new(ValueFormat::Decimal),
        ColumnFormat::optional(ValueFormat::Integer),
        ColumnFormat::new(ValueFormat::Any),
        ColumnFormat::new(ValueFormat::DateTime),
    ]);
    let (_, fields) = fields_written(empty, &[]);
    assert_eq!(
        fields,
        vec![
            Field::new("column0", DataType::Decimal128(38, 0), false),
            Field::new("column1", DataType::Int64, true),
            Field::new("column2", DataType::Null, true),
            Field::new(
                "column3",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false
            ),
        ]
    );
}

/// A row with a value that has no form in its column is dropped and counted.
/// Under `decimal`, the scale is the largest among the column's numbers of at most 38 digits,
/// and a number that does not fit 38 digits at that scale has no form.
#[test]
fn a_value_without_a_form_drops_its_row() {
    let formats = ["int", "iri", "decimal", "text"]
        .map(|name| ColumnFormat::from_name(name).expect("a format"));
    let row = |number: DataValue, link: DataValue, decimal: &str| {
        vec![
            number,
            link,
            parse(ValueFormat::Decimal, decimal),
            DataValue::integer(5),
        ]
    };
    let one = || DataValue::integer(1);
    let rows = [
        row(one(), iri("a"), "1.5"),
        row(
            parse(ValueFormat::Integer, "1180591620717411303424"),
            iri("a"),
            "1.5",
        ),
        row(one(), DataValue::iri("a b"), "1.5"),
        row(DataValue::null(5), iri("a"), "1.5"),
        row(one(), DataValue::string("http://example.org/a"), "1.5"),
        row(one(), iri("a"), &format!("1{}", "0".repeat(36))),
        row(one(), iri("a"), "0.25"),
    ];
    let mut options = ParquetWriterOptions::new(formats);
    options.columns = Some(["n", "i", "d", "t"].map(String::from).to_vec());
    let mut target = Vec::new();
    let written = ParquetWriter::new(options)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the rows write");
    assert_eq!((written.rows, written.dropped), (2, 5));

    let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(target.clone()))
        .expect("the file opens");
    let schema = builder.schema();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["n", "i", "d", "t"]
    );
    assert_eq!(*schema.field(2).data_type(), DataType::Decimal128(38, 2));
    assert_eq!(*schema.field(3).data_type(), DataType::Utf8);
    assert_eq!(schema.field(3).extension_type_name(), None);

    let (read, _) = read_with(&ParquetReader::default(), target).expect("the file reads");
    assert_eq!(
        read,
        vec![
            vec![
                one(),
                iri("a"),
                parse(ValueFormat::Decimal, "1.5"),
                DataValue::string("5")
            ],
            vec![
                one(),
                iri("a"),
                parse(ValueFormat::Decimal, "0.25"),
                DataValue::string("5")
            ],
        ]
    );
}

/// Returns the first record batch of a Parquet file.
fn batch_in(bytes: Vec<u8>) -> RecordBatch {
    ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .expect("the file opens")
        .build()
        .expect("the file reads")
        .next()
        .expect("the file has a batch")
        .expect("the batch reads")
}

/// Returns the number in a cell of a `Date32` array, or of a `Time64` or `Timestamp` array of
/// microseconds.
fn temporal_cell(array: &dyn Array, row: usize) -> i64 {
    match array.data_type() {
        DataType::Date32 => i64::from(array.as_primitive::<Date32Type>().value(row)),
        DataType::Time64(_) => array.as_primitive::<Time64MicrosecondType>().value(row),
        _ => array.as_primitive::<TimestampMicrosecondType>().value(row),
    }
}

/// Dates, times and dateTimes have the Arrow types of their kinds if every value of their kind
/// fits, and one value that does not fit makes every value of its kind text.
/// A cell holds the days since the Unix epoch of a date, the microseconds since midnight of a
/// time, or the microseconds since the Unix epoch, UTC, of a dateTime.
#[test]
fn temporal_values_have_arrow_types_of_their_own_where_all_fit() {
    let date = |cell| parse(ValueFormat::Date, cell);
    let time = |cell| parse(ValueFormat::Time, cell);
    let datetime = |cell| parse(ValueFormat::DateTime, cell);
    let column = |data_type| Field::new("column0", data_type, false);
    let text = |tag| tagged(column(DataType::Utf8), tag);
    let timestamp = |zone: Option<&str>| {
        column(DataType::Timestamp(
            TimeUnit::Microsecond,
            zone.map(Arc::from),
        ))
    };

    let cases: Vec<(Vec<DataValue>, Field, Vec<i64>)> = vec![
        (
            vec![date("2026-12-12"), date("0001-01-01")],
            column(DataType::Date32),
            vec![20_799, -719_162],
        ),
        (
            vec![date("2026-12-12"), date("2026-12-12Z")],
            text("nemo.date"),
            vec![],
        ),
        (
            vec![date("2026-12-12"), date("10000-01-01")],
            text("nemo.date"),
            vec![],
        ),
        (
            vec![time("12:30:00.5"), time("00:00:00.000001")],
            column(DataType::Time64(TimeUnit::Microsecond)),
            vec![45_000_500_000, 1],
        ),
        (
            vec![time("12:30:00.5"), time("12:30:00Z")],
            text("nemo.time"),
            vec![],
        ),
        (
            vec![time("12:30:00.5"), time("00:00:00.0000001")],
            text("nemo.time"),
            vec![],
        ),
        // A dateTime without an offset is counted as if its local time were UTC.
        (
            vec![
                datetime("2026-12-12T10:30:00"),
                datetime("1969-12-31T23:59:59.999999"),
            ],
            timestamp(None),
            vec![1_797_071_400_000_000, -1],
        ),
        (
            vec![
                datetime("2026-12-12T10:30:00+01:00"),
                datetime("1970-01-01T01:00:00+01:00"),
            ],
            timestamp(Some("+01:00")),
            vec![1_797_067_800_000_000, 0],
        ),
        (
            vec![datetime("2026-12-12T10:30:00Z")],
            timestamp(Some("+00:00")),
            vec![1_797_071_400_000_000],
        ),
        (
            vec![datetime("2026-12-12T05:00:00-05:30")],
            timestamp(Some("-05:30")),
            vec![1_797_071_400_000_000],
        ),
        (
            vec![
                datetime("2026-12-12T10:30:00+01:00"),
                datetime("2026-12-12T11:30:00+02:00"),
            ],
            text("nemo.datetime"),
            vec![],
        ),
        (
            vec![
                datetime("2026-12-12T10:30:00Z"),
                datetime("2026-12-12T10:30:00"),
            ],
            text("nemo.datetime"),
            vec![],
        ),
        (
            vec![
                datetime("2026-12-12T10:30:00"),
                datetime("2026-12-12T10:30:00.0000001"),
            ],
            text("nemo.datetime"),
            vec![],
        ),
        (
            vec![
                datetime("2026-12-12T10:30:00"),
                datetime("10000-01-01T00:00:00"),
            ],
            text("nemo.datetime"),
            vec![],
        ),
    ];
    for (values, expected, cells) in cases {
        let rows: Vec<Vec<DataValue>> = values.iter().map(|value| vec![value.clone()]).collect();
        let bytes = written(1, &rows);
        assert_eq!(field_of(&values), expected, "{values:?}");
        if !cells.is_empty() {
            let batch = batch_in(bytes.clone());
            let read: Vec<i64> = (0..batch.num_rows())
                .map(|row| temporal_cell(batch.column(0).as_ref(), row))
                .collect();
            assert_eq!(read, cells, "{values:?}");
        }
        assert_eq!(read_back(bytes), rows);
    }
}

/// Dates and dateTimes at the ends of the years 1 to 9999, times at the ends of the day,
/// and dateTimes with the offsets zero and fourteen hours have their Arrow types and exact cells.
/// One step beyond, they are text, as is a dateTime whose year is another one in its own offset
/// or in UTC. Each is read back as the same value, with its offset or without one,
/// and with its precision.
#[test]
fn temporal_corner_cases_read_back_as_the_same_values() {
    let timestamp =
        |zone: Option<&str>| DataType::Timestamp(TimeUnit::Microsecond, zone.map(Arc::from));
    let time64 = DataType::Time64(TimeUnit::Microsecond);
    let native: Vec<(ValueFormat, &str, DataType, i64)> = vec![
        (ValueFormat::Date, "9999-12-31", DataType::Date32, 2_932_896),
        (ValueFormat::Date, "0001-01-01", DataType::Date32, -719_162),
        (ValueFormat::Time, "24:00:00", time64.clone(), 0),
        (ValueFormat::Time, "23:59:59.999999", time64, 86_399_999_999),
        (
            ValueFormat::DateTime,
            "9999-12-31T23:59:59.999999",
            timestamp(None),
            253_402_300_799_999_999,
        ),
        (
            ValueFormat::DateTime,
            "0001-01-01T00:00:00",
            timestamp(None),
            -62_135_596_800_000_000,
        ),
        (
            ValueFormat::DateTime,
            "0001-01-01T00:00:00Z",
            timestamp(Some("+00:00")),
            -62_135_596_800_000_000,
        ),
        (
            ValueFormat::DateTime,
            "0001-01-01T14:00:00+14:00",
            timestamp(Some("+14:00")),
            -62_135_596_800_000_000,
        ),
        (
            ValueFormat::DateTime,
            "9999-12-31T09:59:59.999999-14:00",
            timestamp(Some("-14:00")),
            253_402_300_799_999_999,
        ),
        (
            ValueFormat::DateTime,
            "1999-12-31T24:00:00",
            timestamp(None),
            946_684_800_000_000,
        ),
    ];
    for (format, cell, data_type, number) in native {
        let rows = vec![vec![parse(format, cell)]];
        let bytes = written(1, &rows);
        let batch = batch_in(bytes.clone());
        assert_eq!(*batch.schema().field(0).data_type(), data_type, "{cell}");
        assert_eq!(temporal_cell(batch.column(0).as_ref(), 0), number, "{cell}");
        assert_eq!(read_back(bytes), rows, "{cell}");
    }

    let text = [
        (ValueFormat::Date, "10000-01-01"),
        (ValueFormat::Date, "0000-12-31"),
        (ValueFormat::Date, "-0044-03-15"),
        (ValueFormat::Date, "2026-12-12-14:00"),
        (ValueFormat::Time, "23:59:59.9999999"),
        (ValueFormat::Time, "00:00:00Z"),
        (ValueFormat::DateTime, "10000-01-01T00:00:00"),
        (ValueFormat::DateTime, "0000-12-31T23:59:59.999999"),
        // The year is 0 in UTC, and 10000 in UTC.
        (ValueFormat::DateTime, "0001-01-01T13:59:59+14:00"),
        (ValueFormat::DateTime, "9999-12-31T10:00:00-14:00"),
        // The year is 10000 in the value's offset, and 0 there.
        (ValueFormat::DateTime, "10000-01-01T00:00:00+01:00"),
        (ValueFormat::DateTime, "0000-12-31T23:00:00-01:00"),
        (ValueFormat::DateTime, "2026-12-12T10:30:00.000000001Z"),
    ];
    for (format, cell) in text {
        let rows = vec![vec![parse(format, cell)]];
        let expected = tagged(
            Field::new("column0", DataType::Utf8, false),
            &format!("nemo.{format}"),
        );
        assert_eq!(field_of(&rows[0]), expected, "{cell}");
        assert_eq!(read_back(written(1, &rows)), rows, "{cell}");
    }
}

/// Dates, times and dateTimes inside tuples and in a column with values of other kinds have
/// the Arrow types of their kinds where every value of their kind at their place fits,
/// and are read back as the same values.
#[test]
fn temporal_values_in_tuples_and_mixed_columns_have_their_arrow_types() {
    let date = |cell| parse(ValueFormat::Date, cell);
    let time = |cell| parse(ValueFormat::Time, cell);
    let datetime = |cell| parse(ValueFormat::DateTime, cell);
    let tuple = |elements: Vec<DataValue>| DataValue::tuple(TupleValue::new(elements));
    let field = |name: &str, data_type: DataType| Field::new(name, data_type, false);
    let date_text = |name: &str| tagged(field(name, DataType::Utf8), "nemo.date");
    let record = |fields: Vec<Field>| DataType::Struct(Fields::from(fields));
    let list = |item: Field| DataType::List(Arc::new(item));
    let mixed = |fields: Vec<Field>| tagged(field("column0", record(fields)), "nemo.any");

    let cases = vec![
        // The elements of tuples of one kind are at one place.
        (
            vec![
                tuple(vec![date("2026-12-12"), date("2026-12-13")]),
                tuple(vec![date("2026-12-14")]),
            ],
            field("column0", list(field("item", DataType::Date32))),
        ),
        (
            vec![tuple(vec![date("2026-12-12"), date("2026-12-13Z")])],
            field("column0", list(date_text("item"))),
        ),
        // Each position of tuples of several kinds is a place of its own.
        (
            vec![
                tuple(vec![
                    date("2026-12-12"),
                    datetime("2026-12-12T10:30:00+01:00"),
                    date("2026-12-12Z"),
                ]),
                tuple(vec![
                    date("2026-12-13"),
                    datetime("2026-12-13T10:30:00+01:00"),
                    date("2026-12-13"),
                ]),
            ],
            tagged(
                field(
                    "column0",
                    record(vec![
                        field("0", DataType::Date32),
                        field(
                            "1",
                            DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+01:00"))),
                        ),
                        date_text("2"),
                    ]),
                ),
                "nemo.tuple",
            ),
        ),
        (
            vec![
                date("2026-12-12"),
                time("12:30:00"),
                datetime("2026-12-12T10:30:00"),
                DataValue::integer(1),
            ],
            mixed(vec![
                Field::new("int", DataType::Int64, true),
                Field::new("date", DataType::Date32, true),
                Field::new("time", DataType::Time64(TimeUnit::Microsecond), true),
                Field::new(
                    "datetime",
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                ),
            ]),
        ),
        (
            vec![
                date("2026-12-12"),
                date("2026-12-12Z"),
                DataValue::integer(1),
            ],
            mixed(vec![
                Field::new("int", DataType::Int64, true),
                date_text("date").with_nullable(true),
            ]),
        ),
    ];
    for (values, expected) in cases {
        let rows: Vec<Vec<DataValue>> = values.iter().map(|value| vec![value.clone()]).collect();
        assert_eq!(field_of(&values), expected, "{values:?}");
        assert_eq!(read_back(written(1, &rows)), rows);
    }
}

/// A column in `date`, `time` or `datetime` has the Arrow type of its kind if all of its values
/// fit it, and is text otherwise, without dropping a row,
/// and in both forms it is read back under the same format as the same values.
#[test]
fn temporal_formats_give_their_columns_the_form_of_their_values() {
    let date = |cell| parse(ValueFormat::Date, cell);
    let time = |cell| parse(ValueFormat::Time, cell);
    let datetime = |cell| parse(ValueFormat::DateTime, cell);
    let formats =
        ["date", "time", "datetime"].map(|name| ColumnFormat::from_name(name).expect("a format"));
    let text = |name: &str, tag: &str| tagged(Field::new(name, DataType::Utf8, false), tag);
    let first = vec![
        date("2026-12-12"),
        time("12:30:00"),
        datetime("2026-12-12T10:30:00+01:00"),
    ];
    let fitting = vec![
        first.clone(),
        vec![
            date("2026-12-13"),
            time("13:00:00.25"),
            datetime("2026-12-13T10:30:00+01:00"),
        ],
    ];
    let beyond = vec![
        first,
        vec![
            date("2026-12-13Z"),
            time("13:00:00.0000001"),
            datetime("2026-12-13T10:30:00"),
        ],
    ];

    let cases = [
        (
            fitting,
            vec![
                Field::new("column0", DataType::Date32, false),
                Field::new("column1", DataType::Time64(TimeUnit::Microsecond), false),
                Field::new(
                    "column2",
                    DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("+01:00"))),
                    false,
                ),
            ],
        ),
        (
            beyond,
            vec![
                text("column0", "nemo.date"),
                text("column1", "nemo.time"),
                text("column2", "nemo.datetime"),
            ],
        ),
    ];
    for (rows, expected) in cases {
        let (bytes, fields) = fields_written(ParquetWriterOptions::new(formats), &rows);
        assert_eq!(fields, expected);

        let reader = ParquetReader::new(ParquetReaderOptions {
            formats: Some(formats.to_vec()),
            ..ParquetReaderOptions::default()
        });
        let (read, counts) = read_with(&reader, bytes).expect("the file reads");
        assert_eq!((read, counts.malformed, counts.missing), (rows, 0, 0));
    }
}

/// A date, a time or a dateTime that the survey of a column did not see is written in the field
/// `term` if the Arrow type of its kind in the column does not hold it,
/// and has no form in a column without that field.
#[test]
fn an_unseen_temporal_value_that_its_arrow_type_does_not_hold_is_a_term() {
    let date = |cell| parse(ValueFormat::Date, cell);
    let time = |cell| parse(ValueFormat::Time, cell);
    let datetime = |cell| parse(ValueFormat::DateTime, cell);
    let form = |seen: &[DataValue]| {
        let mut survey = ColumnSurvey::default();
        for value in seen {
            survey.add(value.as_ref());
        }

        survey.form()
    };
    let mut seen = vec![
        date("2026-12-12"),
        time("12:30:00"),
        datetime("2026-12-12T10:30:00+01:00"),
    ];
    let without_term = form(&seen);
    seen.push(parse(ValueFormat::Integer, &"9".repeat(39)));
    let with_term = form(&seen);

    let fitting = [
        date("2026-12-13"),
        time("13:00:00"),
        datetime("2026-12-13T00:00:00+01:00"),
    ];
    let beyond = [
        date("2026-12-13Z"),
        time("13:00:00Z"),
        time("13:00:00.0000001"),
        datetime("2026-12-13T00:00:00Z"),
        datetime("2026-12-13T00:00:00"),
        datetime("2026-12-13T00:00:00.0000001+01:00"),
    ];
    for value in &fitting {
        assert!(without_term.holds(value.as_ref()), "{value}");
        assert!(with_term.holds(value.as_ref()), "{value}");
    }
    for value in &beyond {
        assert!(!without_term.holds(value.as_ref()), "{value}");
        assert!(with_term.holds(value.as_ref()), "{value}");
    }

    let values: Vec<DataValue> = fitting.iter().chain(&beyond).cloned().collect();
    let schema = Arc::new(Schema::new(vec![with_term.field("column0")]));
    let array = with_term.array(values.iter().map(DataValue::as_ref));
    let batch = RecordBatch::try_new(schema, vec![array]).expect("the batch builds");
    let rows: Vec<Vec<DataValue>> = values.into_iter().map(|value| vec![value]).collect();
    assert_eq!(read_back(file_of(&batch)), rows);
}
