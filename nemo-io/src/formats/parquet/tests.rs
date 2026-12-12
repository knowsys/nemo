//! Tests of reading and writing Parquet files.

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::{
        Array, ArrayRef, BinaryArray, Date32Array, Decimal128Array, Decimal256Array,
        DictionaryArray, DurationMillisecondArray, Float32Array, Float64Array, Int32Array,
        Int64Array, Int64Builder, LargeStringArray, ListArray, MapBuilder, RecordBatch,
        StringArray, StringBuilder, StructArray, Time64NanosecondArray, TimestampMicrosecondArray,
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
    value_format::{ColumnFormat, ValueFormat},
};

use super::{ParquetReader, ParquetReaderOptions, ParquetWriter, ParquetWriterOptions};

/// Returns the value that a format reads from a cell.
fn parse(format: ValueFormat, cell: &str) -> DataValue {
    format
        .parse(cell, &mut |_| DataValue::null(0))
        .unwrap_or_else(|| panic!("{format} reads {cell}"))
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
        let reader = reader_of(vec![true, false]);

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
    let (rows, counts) =
        read_with(&ParquetReader::default(), file_of(&batch)).expect("the file reads");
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

    let reader = reader_of(vec![true, false, false]);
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
        text("column8", "nemo.date"),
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
    ]);
    let (_, fields) = fields_written(empty, &[]);
    assert_eq!(
        fields,
        vec![
            Field::new("column0", DataType::Decimal128(38, 0), false),
            Field::new("column1", DataType::Int64, true),
            Field::new("column2", DataType::Null, true),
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
