//! Tests of reading and writing Parquet files.

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, Date32Array, Decimal128Array, Decimal256Array,
        DictionaryArray, DurationMillisecondArray, Float32Array, Int32Array, Int64Array,
        Int64Builder, LargeStringArray, ListArray, MapBuilder, RecordBatch, StringArray,
        StringBuilder, StructArray, Time64NanosecondArray, TimestampMicrosecondArray,
        TimestampMillisecondArray, TimestampSecondArray, UInt64Array,
    },
    buffer::NullBuffer,
    compute::cast,
    datatypes::{
        DataType, Field, Fields, Int32Type, IntervalUnit, Schema, TimeUnit, UnionFields, UnionMode,
        i256,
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
    arrow::CellReading,
    load::{Resource, RowCounts},
    selection::RowSelection,
    testing::TempDirectory,
    value_format::ValueFormat,
};

use super::{ParquetReader, ParquetWriter};

/// Returns the value that a format reads from a cell.
fn parse(format: ValueFormat, cell: &str) -> DataValue {
    format
        .parse(cell, &mut |_| DataValue::null(0))
        .unwrap_or_else(|| panic!("{format} reads {cell}"))
}

/// Writes rows with the given number of columns to the bytes of a Parquet file.
fn written(arity: usize, rows: &[Vec<DataValue>]) -> Vec<u8> {
    let mut target = Vec::new();
    let written = ParquetWriter::new(arity)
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
    let (rows, counts) = read_with(&ParquetReader::new(), bytes).expect("the file reads");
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

/// Returns a field with a tag.
fn tagged(field: Field, tag: &str) -> Field {
    field.with_metadata(HashMap::from([
        (String::from("ARROW:extension:name"), String::from(tag)),
        (String::from("ARROW:extension:metadata"), String::new()),
    ]))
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
    let term = |cell: &str| parse(ValueFormat::Nemo, cell);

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
            term("point(1, <http://example.org/a>)"),
            term("{a: 1, \"b\": (2, 3)}"),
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
            tagged(Field::new("date", DataType::Utf8, true), "nemo.date"),
            tagged(Field::new("null", DataType::Utf8, true), "nemo.null"),
        ])
    );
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

/// A column of a type that Nemo does not read, or with an unknown tag of Nemo, fails the read
/// with an error that names it, whether or not the column is delivered.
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
            text,
            "Utf8 tagged nemo.any",
        ),
        (
            tagged(Field::new("number", DataType::Int64, false), "nemo.iri"),
            number,
            "Int64 tagged nemo.iri",
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![
            Field::new("kept", DataType::Int64, false),
            field,
        ]));
        let kept: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        let batch = RecordBatch::try_new(schema, vec![kept, column]).expect("the batch builds");
        let reader = ParquetReader::with_selection(RowSelection {
            columns: Some(vec![true, false]),
            condition: None,
        });

        let error = read_with(&reader, file_of(&batch)).expect_err("the column is not read");
        assert_eq!(error.code(), crate::codes::UNSUPPORTED_COLUMN_TYPE);
        let named = error.field("data_type").expect("the type is named");
        assert!(named.contains(description), "{named}");
    }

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
    let (rows, counts) = read_with(&ParquetReader::new(), file_of(&batch)).expect("the file reads");
    assert_eq!((rows.len(), counts.malformed), (1, 5), "{rows:?}");
    assert_eq!(rows[0][0], DataValue::iri("a"));
}

/// A cell that a column does not read makes its row malformed,
/// whether or not the column is delivered.
#[test]
fn a_column_that_is_not_delivered_decides_whether_a_row_is_well_formed() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        tagged(Field::new("b", DataType::Utf8, false), "nemo.iri"),
        Field::new("c", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["http://example.org/a", "a b"])),
            Arc::new(Int64Array::from(vec![Some(10), None])),
        ],
    )
    .expect("the batch builds");

    let reader = ParquetReader::with_selection(RowSelection {
        columns: Some(vec![true, false, false]),
        condition: None,
    });
    let (rows, counts) = read_with(&reader, file_of(&batch)).expect("the file reads");
    assert_eq!(
        (rows, counts.malformed),
        (vec![vec![DataValue::integer(1)]], 1)
    );
}

/// A file written without rows keeps the writer's number of columns, each of the type `Null`,
/// and its load has as many columns as the reader delivers.
#[test]
fn a_file_without_rows_keeps_its_columns() {
    let directory = TempDirectory::new();
    let path = directory.path().join("empty.parquet");
    let written = ParquetWriter::new(2)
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
    let whole = read(ParquetReader::new());
    assert_eq!((whole.rows.len(), whole.rows.arity()), (0, 2));

    let selection = RowSelection {
        columns: Some(vec![false, true]),
        condition: None,
    };
    let selected = read(ParquetReader::with_selection(selection));
    assert_eq!((selected.rows.len(), selected.rows.arity()), (0, 1));
}

/// A file cannot hold a row without columns, so such a row is dropped and counted.
#[test]
fn a_row_without_columns_is_dropped_and_counted() {
    let rows: Vec<Vec<DataValue>> = vec![Vec::new()];
    let mut target = Vec::new();
    let written = ParquetWriter::new(0)
        .write(&mut target, rows.iter().map(Vec::as_slice))
        .expect("the file writes");
    assert_eq!((written.rows, written.dropped), (0, 1));

    let resource = Resource::Bytes {
        name: String::from("nullary.parquet"),
        bytes: target.into(),
    };
    let loaded = ParquetReader::new()
        .read(&resource, &mut Dictionary::new(), EvaluationContext::now())
        .expect("the file reads back");
    assert_eq!(loaded.rows.len(), 0);
}
