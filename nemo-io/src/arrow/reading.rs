//! The reading of Arrow arrays as values.

use arrow::{
    array::{Array, AsArray},
    datatypes::{
        DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type,
        Decimal256Type, DurationMicrosecondType, DurationMillisecondType, DurationNanosecondType,
        DurationSecondType, Field, Fields, Float16Type, Float32Type, Float64Type, Int8Type,
        Int16Type, Int32Type, Int64Type, Time32MillisecondType, Time32SecondType,
        Time64MicrosecondType, Time64NanosecondType, TimeUnit, TimestampMicrosecondType,
        TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type,
        UInt16Type, UInt32Type, UInt64Type,
    },
};

use nemo_physical::value::{
    DataValue, DateTime, DomainSet, Duration, MapValue, ReadValue, Time, TimezoneOffset,
    TupleValue, ValueDomain,
};

use crate::{
    formats::json::parse::{Json, Parser},
    value_format::{CellRead, ColumnFormat, ValueFormat},
};

use super::{LABEL_KEY, MAP, MIXED, TAG_PREFIX, TUPLE};

/// The number of attoseconds in a second.
const ATTOSECONDS_PER_SECOND: i128 = 1_000_000_000_000_000_000;

/// The number of attoseconds in a millisecond.
const ATTOSECONDS_PER_MILLISECOND: i128 = 1_000_000_000_000_000;

/// The number of attoseconds in a day.
const ATTOSECONDS_PER_DAY: i128 = 86_400 * ATTOSECONDS_PER_SECOND;

/// The way the cells of an Arrow array are read as values,
/// built from the field of the array as the [module](super) describes.
///
/// Each reading is used on arrays of the field that it was built from.
#[derive(Debug, Clone)]
pub(crate) enum CellReading {
    /// Every cell is an Arrow null.
    Null,
    /// Booleans.
    Boolean,
    /// Integers of any width.
    Integer,
    /// Floats of 16 or 32 bits, read as floats.
    Float,
    /// 64-bit floats, read as doubles.
    Double,
    /// Decimals of any width, with the given scale.
    Decimal(i8),
    /// Text in any layout.
    Text(TextReading),
    /// Days.
    Date,
    /// Times of day.
    Time,
    /// Instants, read as dateTimes with the given offset, or without one for `None`.
    Timestamp(Option<TimezoneOffset>),
    /// Spans of time.
    Duration,
    /// Structs of the text and the language of a language string,
    /// which are the struct's fields at the given positions.
    LanguageString {
        /// The position of the text.
        text: usize,
        /// The position of the language.
        language: usize,
    },
    /// Structs of the lexical form and the datatype of a literal,
    /// which are the struct's fields at the given positions.
    Literal {
        /// The position of the lexical form.
        lexical: usize,
        /// The position of the datatype.
        datatype: usize,
    },
    /// Structs with one field set in each row, read by the readings of the fields.
    Mixed(Vec<CellReading>),
    /// Lists of any layout, read as tuples.
    List {
        /// The label of the tuples, if they have one.
        label: Option<Box<str>>,
        /// The reading of the elements.
        elements: Box<CellReading>,
    },
    /// Structs, read as tuples whose elements are the fields in order.
    TupleStruct {
        /// The label of the tuples, if they have one.
        label: Option<Box<str>>,
        /// The reading of each field.
        positions: Vec<CellReading>,
    },
    /// Structs, read as maps from the names of the fields as strings to their values.
    Struct {
        /// The label of the maps, if they have one.
        label: Option<Box<str>>,
        /// The name and the reading of each field.
        fields: Vec<(String, CellReading)>,
    },
    /// Arrow maps, read as maps.
    Map {
        /// The label of the maps, if they have one.
        label: Option<Box<str>>,
        /// The reading of the keys.
        keys: Box<CellReading>,
        /// The reading of the values.
        values: Box<CellReading>,
    },
    /// Dictionary-encoded arrays, whose values have the given reading.
    Dictionary(Box<CellReading>),
}

/// The way the cells of a text array are read.
#[derive(Debug, Clone, Copy)]
pub(crate) enum TextReading {
    /// A cell is a string.
    String,
    /// A cell is read by a format, as it reads a cell of delimiter-separated values.
    Format(ValueFormat),
    /// A cell is read by the format `nemo`.
    Term,
    /// A cell is read by the format `nemo`, and must be a null.
    Null,
}

impl CellReading {
    /// Returns the reading of the arrays of a field,
    /// or the description of the part of the field that is not read.
    pub(crate) fn of(field: &Field) -> Result<Self, String> {
        let data_type = field.data_type();
        let Some(name) = field
            .extension_type_name()
            .and_then(|tag| tag.strip_prefix(TAG_PREFIX))
        else {
            return Self::of_type(data_type);
        };

        let parameters = field.extension_type_metadata();
        Self::tagged(data_type, name, parameters).unwrap_or_else(|| {
            Err(
                match parameters.filter(|parameters| !parameters.is_empty()) {
                    Some(parameters) => {
                        format!(
                            "{data_type} tagged {TAG_PREFIX}{name} with the parameters {parameters}"
                        )
                    }
                    None => format!("{data_type} tagged {TAG_PREFIX}{name}"),
                },
            )
        })
    }

    /// Returns the reading of arrays of a type under the tag `nemo.` followed by `name`,
    /// with the given parameters,
    /// or `None` if Nemo does not read the type under that tag and these parameters.
    ///
    /// The reading is the description of the part that is not read if a field inside the type
    /// is not read.
    fn tagged(
        data_type: &DataType,
        name: &str,
        parameters: Option<&str>,
    ) -> Option<Result<Self, String>> {
        let position = |fields: &Fields, name: &str| {
            fields
                .iter()
                .position(|field| field.name() == name && is_text(field.data_type()))
        };

        let reading = match (data_type, name) {
            (DataType::Dictionary(_, values), name) => {
                return Self::tagged(values, name, parameters)
                    .map(|reading| reading.map(|reading| Self::Dictionary(Box::new(reading))));
            }
            (
                DataType::List(element)
                | DataType::LargeList(element)
                | DataType::FixedSizeList(element, _),
                TUPLE,
            ) => return Some(Self::list(element, label_in(parameters)?)),
            (DataType::Struct(fields), TUPLE) => {
                let label = label_in(parameters)?;
                let positions = fields.iter().map(|field| Self::of(field));

                return Some(
                    positions
                        .collect::<Result<_, _>>()
                        .map(|positions| Self::TupleStruct { label, positions }),
                );
            }
            (DataType::Struct(fields), MAP) => {
                return Some(Self::record(fields, label_in(parameters)?));
            }
            (DataType::Map(entries, _), MAP) => {
                return Some(Self::map(data_type, entries, label_in(parameters)?));
            }
            (text, "term") if is_text(text) => Self::Text(TextReading::Term),
            (text, "null") if is_text(text) => Self::Text(TextReading::Null),
            (text, name) if is_text(text) => {
                let format = ValueFormat::from_name(name).filter(|format| {
                    !matches!(
                        format,
                        ValueFormat::Any
                            | ValueFormat::Nemo
                            | ValueFormat::Json
                            | ValueFormat::Text
                            | ValueFormat::Skip
                    )
                })?;
                Self::Text(TextReading::Format(format))
            }
            (DataType::Struct(fields), MIXED) => {
                let readings = fields.iter().map(|field| Self::of(field));

                return Some(readings.collect::<Result<_, _>>().map(Self::Mixed));
            }
            (DataType::Struct(fields), "langstring") => Self::LanguageString {
                text: position(fields, "value")?,
                language: position(fields, "language")?,
            },
            (DataType::Struct(fields), "literal") => Self::Literal {
                lexical: position(fields, "lexical")?,
                datatype: position(fields, "datatype")?,
            },
            _ => return None,
        };

        Some(Ok(reading))
    }

    /// Returns the reading of arrays of a type without a tag,
    /// or the description of the part of the type that is not read.
    fn of_type(data_type: &DataType) -> Result<Self, String> {
        Ok(match data_type {
            DataType::Null => Self::Null,
            DataType::Boolean => Self::Boolean,
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => Self::Integer,
            DataType::Float16 | DataType::Float32 => Self::Float,
            DataType::Float64 => Self::Double,
            DataType::Decimal32(_, scale)
            | DataType::Decimal64(_, scale)
            | DataType::Decimal128(_, scale)
            | DataType::Decimal256(_, scale) => Self::Decimal(*scale),
            text if is_text(text) => Self::Text(TextReading::String),
            DataType::Date32 | DataType::Date64 => Self::Date,
            DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
            | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond) => Self::Time,
            DataType::Timestamp(_, None) => Self::Timestamp(None),
            DataType::Timestamp(_, Some(zone)) => {
                Self::Timestamp(Some(fixed_offset(zone).unwrap_or(TimezoneOffset::UTC)))
            }
            DataType::Duration(_) => Self::Duration,
            DataType::List(element)
            | DataType::LargeList(element)
            | DataType::FixedSizeList(element, _) => Self::list(element, None)?,
            DataType::Struct(fields) => Self::record(fields, None)?,
            DataType::Map(entries, _) => Self::map(data_type, entries, None)?,
            DataType::Dictionary(_, values) => Self::Dictionary(Box::new(Self::of_type(values)?)),
            _ => return Err(data_type.to_string()),
        })
    }

    /// Returns the reading of lists of the given elements as tuples with a label, or without
    /// one, or the description of the part of the elements that is not read.
    fn list(element: &Field, label: Option<Box<str>>) -> Result<Self, String> {
        Ok(Self::List {
            label,
            elements: Box::new(Self::of(element)?),
        })
    }

    /// Returns the reading of structs of the given fields as maps with a label, or without one,
    /// or the description of the part of the fields that is not read.
    fn record(fields: &Fields, label: Option<Box<str>>) -> Result<Self, String> {
        let fields = fields
            .iter()
            .map(|field| Ok((field.name().clone(), Self::of(field)?)))
            .collect::<Result<_, String>>()?;

        Ok(Self::Struct { label, fields })
    }

    /// Returns the reading of Arrow maps of a type with the given entries as maps with a label,
    /// or without one, or the description of the part of the type that is not read.
    fn map(data_type: &DataType, entries: &Field, label: Option<Box<str>>) -> Result<Self, String> {
        match entries.data_type() {
            DataType::Struct(fields) if fields.len() == 2 => Ok(Self::Map {
                label,
                keys: Box::new(Self::of(&fields[0])?),
                values: Box::new(Self::of(&fields[1])?),
            }),
            _ => Err(data_type.to_string()),
        }
    }

    /// Returns whether a cell of the reading's arrays can be one that is not read.
    pub(crate) fn fallible(&self) -> bool {
        match self {
            CellReading::Null
            | CellReading::Boolean
            | CellReading::Integer
            | CellReading::Float
            | CellReading::Double
            | CellReading::Decimal(_)
            | CellReading::Duration
            | CellReading::Text(TextReading::String) => false,
            CellReading::List {
                elements: inner, ..
            }
            | CellReading::Dictionary(inner) => inner.fallible(),
            CellReading::TupleStruct { positions, .. } => {
                positions.iter().any(CellReading::fallible)
            }
            // Fields with the same name are the same key of a map.
            CellReading::Struct { fields, .. } => {
                fields.iter().enumerate().any(|(index, field)| {
                    field.1.fallible() || fields[..index].iter().any(|other| other.0 == field.0)
                })
            }
            CellReading::Text(_)
            | CellReading::Date
            | CellReading::Time
            | CellReading::Timestamp(_)
            | CellReading::LanguageString { .. }
            | CellReading::Literal { .. }
            | CellReading::Mixed(_)
            | CellReading::Map { .. } => true,
        }
    }

    /// Reads one cell of an array, or returns `None` for a cell that is not read.
    ///
    /// `null` returns the null that a label names in the resource,
    /// and a new null for `None`.
    ///
    /// # Panics
    ///
    /// Panics if the array is not of the field that the reading was built from.
    pub(crate) fn read(
        &self,
        array: &dyn Array,
        row: usize,
        null: &mut dyn FnMut(Option<&str>) -> DataValue,
    ) -> Option<DataValue> {
        if array.is_null(row) || matches!(self, CellReading::Null) {
            return Some(null(None));
        }

        match self {
            CellReading::Null => unreachable!("every cell of a null array is an Arrow null"),
            CellReading::Boolean => Some(DataValue::boolean(array.as_boolean().value(row))),
            CellReading::Integer => DataValue::decimal(integer(array, row), 0),
            CellReading::Float => Some(DataValue::float(match array.data_type() {
                DataType::Float16 => array.as_primitive::<Float16Type>().value(row).to_f32(),
                _ => array.as_primitive::<Float32Type>().value(row),
            })),
            CellReading::Double => Some(DataValue::double(
                array.as_primitive::<Float64Type>().value(row),
            )),
            CellReading::Decimal(scale) => decimal(array, row, *scale),
            CellReading::Text(reading) => read_text(*reading, text(array, row), null),
            CellReading::Date => match array.data_type() {
                DataType::Date32 => instant(
                    i128::from(array.as_primitive::<Date32Type>().value(row)) * ATTOSECONDS_PER_DAY,
                    None,
                ),
                _ => instant(
                    i128::from(array.as_primitive::<Date64Type>().value(row))
                        * ATTOSECONDS_PER_MILLISECOND,
                    None,
                ),
            }?
            .date()
            .map(DataValue::date),
            CellReading::Time => time(span(array, row)).map(DataValue::time),
            CellReading::Timestamp(offset) => {
                instant(span(array, row), *offset).map(DataValue::datetime)
            }
            CellReading::Duration => Duration::new(0, span(array, row)).map(DataValue::duration),
            CellReading::LanguageString { text: at, language } => {
                let pair = array.as_struct();
                let (value, language) =
                    (pair.column(*at).as_ref(), pair.column(*language).as_ref());
                if value.is_null(row) || language.is_null(row) {
                    return None;
                }

                DataValue::language_string(text(value, row), text(language, row))
            }
            CellReading::Literal { lexical, datatype } => {
                let pair = array.as_struct();
                let (lexical, datatype) = (
                    pair.column(*lexical).as_ref(),
                    pair.column(*datatype).as_ref(),
                );
                if lexical.is_null(row) || datatype.is_null(row) {
                    return None;
                }

                DataValue::typed_literal(text(datatype, row), text(lexical, row))
            }
            CellReading::Mixed(fields) => {
                let mixed = array.as_struct();
                let mut set = fields
                    .iter()
                    .zip(mixed.columns())
                    .filter(|(_, field)| !arrow_null(field.as_ref(), row));
                match (set.next(), set.next()) {
                    (None, _) => Some(null(None)),
                    (Some((reading, field)), None) => reading.read(field.as_ref(), row, null),
                    (Some(_), Some(_)) => None,
                }
            }
            CellReading::List { label, elements } => {
                let (values, range) = match array.data_type() {
                    DataType::List(_) => {
                        let list = array.as_list::<i32>();
                        let offsets = list.value_offsets();
                        (
                            list.values(),
                            as_index(offsets[row])..as_index(offsets[row + 1]),
                        )
                    }
                    DataType::LargeList(_) => {
                        let list = array.as_list::<i64>();
                        let offsets = list.value_offsets();
                        (
                            list.values(),
                            as_index(offsets[row])..as_index(offsets[row + 1]),
                        )
                    }
                    _ => {
                        let list = array.as_fixed_size_list();
                        let start = list.value_offset_at(row);
                        (list.values(), start..list.value_offset_at(row + 1))
                    }
                };
                let elements = range
                    .map(|index| elements.read(values.as_ref(), index, null))
                    .collect::<Option<Vec<_>>>()?;

                Some(tuple_of(label.as_deref(), elements))
            }
            CellReading::TupleStruct { label, positions } => {
                let record = array.as_struct();
                let elements = positions
                    .iter()
                    .zip(record.columns())
                    .map(|(reading, field)| reading.read(field.as_ref(), row, null))
                    .collect::<Option<Vec<_>>>()?;

                Some(tuple_of(label.as_deref(), elements))
            }
            CellReading::Struct { label, fields } => {
                let record = array.as_struct();
                let pairs = fields
                    .iter()
                    .zip(record.columns())
                    .map(|((name, reading), field)| {
                        Some((
                            DataValue::string(name.as_str()),
                            reading.read(field.as_ref(), row, null)?,
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?;

                map_of(label.as_deref(), pairs)
            }
            CellReading::Map {
                label,
                keys,
                values,
            } => {
                let entries = array.as_map();
                let offsets = entries.value_offsets();
                let pairs = (as_index(offsets[row])..as_index(offsets[row + 1]))
                    .map(|index| {
                        Some((
                            keys.read(entries.keys().as_ref(), index, null)?,
                            values.read(entries.values().as_ref(), index, null)?,
                        ))
                    })
                    .collect::<Option<Vec<_>>>()?;

                map_of(label.as_deref(), pairs)
            }
            CellReading::Dictionary(values) => {
                let dictionary = array.as_any_dictionary();
                let key = usize::try_from(integer(dictionary.keys(), row)).ok()?;

                values.read(dictionary.values().as_ref(), key, null)
            }
        }
    }

    /// Returns the domains of the values read from the cells that are not Arrow nulls.
    fn domains(&self) -> DomainSet {
        match self {
            CellReading::Null => DomainSet::EMPTY,
            CellReading::Boolean => DomainSet::BOOLEAN,
            CellReading::Integer => DomainSet::INTEGER,
            CellReading::Float => DomainSet::FLOAT,
            CellReading::Double => DomainSet::DOUBLE,
            CellReading::Decimal(_) => DomainSet::EXACT,
            CellReading::Text(TextReading::String) => DomainSet::STRING,
            CellReading::Text(TextReading::Format(format)) => format.domains(),
            CellReading::Text(TextReading::Term) => DomainSet::ANY,
            CellReading::Text(TextReading::Null) => DomainSet::NULL,
            CellReading::Date => DomainSet::DATE,
            CellReading::Time => DomainSet::TIME,
            CellReading::Timestamp(_) => DomainSet::DATE_TIME,
            CellReading::Duration => DomainSet::DAY_TIME_DURATION,
            CellReading::LanguageString { .. } => DomainSet::LANGUAGE_STRING,
            // A literal of a datatype with native support is read as a value of that
            // datatype.
            CellReading::Literal { .. } => DomainSet::ANY,
            // A struct in which no field is set is read as a null.
            CellReading::Mixed(fields) => fields.iter().fold(DomainSet::NULL, |domains, field| {
                domains.union(field.domains())
            }),
            CellReading::List { .. } | CellReading::TupleStruct { .. } => DomainSet::TUPLE,
            CellReading::Struct { .. } | CellReading::Map { .. } => DomainSet::MAP,
            CellReading::Dictionary(values) => values.domains(),
        }
    }

    /// Returns the reading of the same arrays under a format other than `any`,
    /// or `None` if no cell of them is read.
    fn under(self, format: ValueFormat) -> Option<Self> {
        match (format, self.text()) {
            // Each cell of text without a tag of Nemo is read by the column's format.
            (_, Some(TextReading::String)) => Some(self.with_text(TextReading::Format(format))),
            (ValueFormat::Nemo, Some(TextReading::Term)) => Some(self),
            (ValueFormat::Nemo, _) => None,
            _ => Some(self),
        }
    }

    /// Returns how the reading reads text, or `None` for a reading of anything other than
    /// text.
    fn text(&self) -> Option<TextReading> {
        match self {
            CellReading::Text(reading) => Some(*reading),
            CellReading::Dictionary(values) => values.text(),
            _ => None,
        }
    }

    /// Returns the reading of the same arrays of text with each text read by `reading`.
    fn with_text(self, reading: TextReading) -> Self {
        match self {
            CellReading::Dictionary(values) => {
                CellReading::Dictionary(Box::new(values.with_text(reading)))
            }
            _ => CellReading::Text(reading),
        }
    }
}

/// The way the cells of an Arrow array are read under a column format.
///
/// Under `any`, each cell is read as its [CellReading] reads it.
/// Under any other format, an Arrow null at the top of the array is a missing value,
/// and each other cell is read as follows:
/// - the text of a field without a tag of Nemo is read by the format,
///   as the format reads a cell of delimiter-separated values,
/// - `nemo` also reads the text of a field tagged `nemo.term`,
/// - a typed format reads from any other field the value that `any` reads,
///   if it is of the column format's [domains](ColumnFormat::domains),
/// - and no other cell is read.
#[derive(Debug, Clone)]
pub(crate) struct ColumnReading {
    /// The format of the column.
    format: ColumnFormat,
    /// The reading of the cells that are not Arrow nulls, or `None` if none of them is read.
    cells: Option<CellReading>,
    /// Whether a cell can be an Arrow null.
    nullable: bool,
}

impl ColumnReading {
    /// Returns the reading of the arrays of a field under a column format,
    /// or, under `any`, the description of the part of the field that is not read.
    ///
    /// Under any other format, a field that `any` does not read has no cell that is read.
    pub(crate) fn of(field: &Field, format: ColumnFormat) -> Result<Self, String> {
        let cells = match format.value {
            ValueFormat::Any => Some(CellReading::of(field)?),
            ValueFormat::Json | ValueFormat::Text | ValueFormat::Skip => None,
            format => CellReading::of(field)
                .ok()
                .and_then(|cells| cells.under(format)),
        };

        Ok(Self {
            format,
            cells,
            // The values of a dictionary can be Arrow nulls whatever the field says.
            nullable: field.is_nullable()
                || matches!(field.data_type(), DataType::Null | DataType::Dictionary(..)),
        })
    }

    /// Returns whether a cell can make its row malformed or miss a value that the column
    /// does not admit.
    pub(crate) fn fallible(&self) -> bool {
        let Some(cells) = &self.cells else {
            return true;
        };

        match self.format.value {
            ValueFormat::Any => cells.fallible(),
            _ => {
                cells.fallible()
                    || (self.nullable && !self.format.optional)
                    || !cells.domains().is_subset(self.format.domains())
            }
        }
    }

    /// Reads one cell of an array.
    ///
    /// `null` returns the null that a label names in the resource,
    /// and a new null for `None`.
    ///
    /// # Panics
    ///
    /// Panics if the array is not of the field that the reading was built from.
    pub(crate) fn read(
        &self,
        array: &dyn Array,
        row: usize,
        null: &mut dyn FnMut(Option<&str>) -> DataValue,
    ) -> CellRead<'static> {
        let value = match &self.cells {
            Some(cells) if self.format.value == ValueFormat::Any => cells.read(array, row, null),
            _ if arrow_null(array, row) => {
                return if self.format.optional {
                    CellRead::Missing
                } else {
                    CellRead::Unadmitted
                };
            }
            Some(cells) => cells
                .read(array, row, null)
                .filter(|value| self.format.domains().contains(value.domain())),
            None => None,
        };

        match value {
            Some(value) => CellRead::Value(ReadValue::Value(value)),
            None => CellRead::Malformed,
        }
    }
}

/// Reads the text of a cell by a text reading, or returns `None` if the reading does not
/// read it.
fn read_text(
    reading: TextReading,
    text: &str,
    null: &mut dyn FnMut(Option<&str>) -> DataValue,
) -> Option<DataValue> {
    let mut label = |label: &str| null(Some(label));

    match reading {
        TextReading::String => Some(DataValue::string(text)),
        TextReading::Format(format) => format.parse(text, &mut label),
        TextReading::Term => ValueFormat::Nemo.parse(text, &mut label),
        TextReading::Null => ValueFormat::Nemo
            .parse(text, &mut label)
            .filter(|value| value.domain() == ValueDomain::Null),
    }
}

/// Returns the tuple of the given elements, with a label or without one.
fn tuple_of(label: Option<&str>, elements: Vec<DataValue>) -> DataValue {
    DataValue::tuple(match label {
        Some(label) => TupleValue::labeled(label, elements),
        None => TupleValue::new(elements),
    })
}

/// Returns the map of the given pairs, with a label or without one,
/// or `None` if two pairs have the same key.
fn map_of(label: Option<&str>, pairs: Vec<(DataValue, DataValue)>) -> Option<DataValue> {
    match label {
        Some(label) => MapValue::labeled(label, pairs),
        None => MapValue::new(pairs),
    }
    .map(DataValue::map)
}

/// Returns the label that the parameters of the tag of tuples or maps hold, `Some(None)` for
/// parameters without a label, or `None` for parameters that hold no label in the way that
/// [label_parameters](super::label_parameters) writes it.
///
/// Parameters that are missing are parameters without a label.
fn label_in(parameters: Option<&str>) -> Option<Option<Box<str>>> {
    let parameters = match parameters {
        None | Some("") => return Some(None),
        Some(parameters) => parameters,
    };

    match Parser::document(parameters).ok()? {
        Json::Object(members) => match members.as_slice() {
            [(key, Json::String(label))] if key == LABEL_KEY => Some(Some(Box::from(&**label))),
            _ => None,
        },
        _ => None,
    }
}

/// Returns whether an Arrow type is text, in one of its three layouts.
fn is_text(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Returns the offset of a time zone with a fixed offset,
/// written `+01:00`, `+0100` or `+01`, or `None` for any other time zone.
fn fixed_offset(zone: &str) -> Option<TimezoneOffset> {
    let (sign, digits) = match zone.split_at_checked(1)? {
        ("+", digits) => (1, digits),
        ("-", digits) => (-1, digits),
        _ => return None,
    };
    let (hours, minutes) = match digits.len() {
        2 => (digits, "00"),
        4 => digits.split_at(2),
        5 if digits.as_bytes()[2] == b':' => (&digits[..2], &digits[3..]),
        _ => return None,
    };
    let number = |text: &str| {
        text.bytes()
            .all(|byte| byte.is_ascii_digit())
            .then(|| text.parse::<i16>().ok())
            .flatten()
    };

    TimezoneOffset::new(sign * (number(hours)? * 60 + number(minutes)?))
}

/// Returns whether a cell of an array is an Arrow null,
/// including a dictionary-encoded cell whose key refers to an Arrow null.
fn arrow_null(array: &dyn Array, row: usize) -> bool {
    match array.data_type() {
        DataType::Null => true,
        DataType::Dictionary(..) if array.is_valid(row) => {
            let dictionary = array.as_any_dictionary();
            match usize::try_from(integer(dictionary.keys(), row)) {
                Ok(key) => arrow_null(dictionary.values().as_ref(), key),
                Err(_) => true,
            }
        }
        _ => array.is_null(row),
    }
}

/// Returns a cell of an integer array.
///
/// # Panics
///
/// Panics if the array is not of an integer type.
fn integer(array: &dyn Array, row: usize) -> i128 {
    match array.data_type() {
        DataType::Int8 => array.as_primitive::<Int8Type>().value(row).into(),
        DataType::Int16 => array.as_primitive::<Int16Type>().value(row).into(),
        DataType::Int32 => array.as_primitive::<Int32Type>().value(row).into(),
        DataType::Int64 => array.as_primitive::<Int64Type>().value(row).into(),
        DataType::UInt8 => array.as_primitive::<UInt8Type>().value(row).into(),
        DataType::UInt16 => array.as_primitive::<UInt16Type>().value(row).into(),
        DataType::UInt32 => array.as_primitive::<UInt32Type>().value(row).into(),
        DataType::UInt64 => array.as_primitive::<UInt64Type>().value(row).into(),
        other => unreachable!("{other} is no integer type"),
    }
}

/// Returns a cell of a decimal array whose values have the given scale.
fn decimal(array: &dyn Array, row: usize, scale: i8) -> Option<DataValue> {
    let mantissa: i128 = match array.data_type() {
        DataType::Decimal32(..) => array.as_primitive::<Decimal32Type>().value(row).into(),
        DataType::Decimal64(..) => array.as_primitive::<Decimal64Type>().value(row).into(),
        DataType::Decimal128(..) => array.as_primitive::<Decimal128Type>().value(row),
        _ => {
            let wide = array.as_primitive::<Decimal256Type>().value(row);
            match wide.to_i128() {
                Some(mantissa) => mantissa,
                None => return wide_decimal(&wide.to_string(), scale),
            }
        }
    };

    DataValue::decimal(mantissa, -i64::from(scale))
}

/// Returns the decimal with the given digits, as an integer with a sign, and scale.
fn wide_decimal(digits: &str, scale: i8) -> Option<DataValue> {
    let (sign, digits) = match digits.strip_prefix('-') {
        Some(digits) => ("-", digits),
        None => ("", digits),
    };
    let lexical = match usize::try_from(scale) {
        Ok(scale) if scale > 0 => {
            let digits = format!("{digits:0>width$}", width = scale + 1);
            let point = digits.len() - scale;
            format!("{sign}{}.{}", &digits[..point], &digits[point..])
        }
        _ => format!(
            "{sign}{digits}{}",
            "0".repeat(usize::from(scale.unsigned_abs()))
        ),
    };

    DataValue::decimal_from_lexical(&lexical)
}

/// Returns a cell of a text array.
///
/// # Panics
///
/// Panics if the array is not of a text type.
fn text(array: &dyn Array, row: usize) -> &str {
    match array.data_type() {
        DataType::Utf8 => array.as_string::<i32>().value(row),
        DataType::LargeUtf8 => array.as_string::<i64>().value(row),
        _ => array.as_string_view().value(row),
    }
}

/// Returns a cell of a time, timestamp or duration array as a number of attoseconds.
///
/// # Panics
///
/// Panics if the array is not of one of these types.
fn span(array: &dyn Array, row: usize) -> i128 {
    let (count, unit): (i64, &TimeUnit) = match array.data_type() {
        DataType::Time32(unit @ TimeUnit::Second) => (
            array.as_primitive::<Time32SecondType>().value(row).into(),
            unit,
        ),
        DataType::Time32(unit) => (
            array
                .as_primitive::<Time32MillisecondType>()
                .value(row)
                .into(),
            unit,
        ),
        DataType::Time64(unit @ TimeUnit::Microsecond) => (
            array.as_primitive::<Time64MicrosecondType>().value(row),
            unit,
        ),
        DataType::Time64(unit) => (
            array.as_primitive::<Time64NanosecondType>().value(row),
            unit,
        ),
        DataType::Timestamp(unit, _) => (
            match unit {
                TimeUnit::Second => array.as_primitive::<TimestampSecondType>().value(row),
                TimeUnit::Millisecond => {
                    array.as_primitive::<TimestampMillisecondType>().value(row)
                }
                TimeUnit::Microsecond => {
                    array.as_primitive::<TimestampMicrosecondType>().value(row)
                }
                TimeUnit::Nanosecond => array.as_primitive::<TimestampNanosecondType>().value(row),
            },
            unit,
        ),
        DataType::Duration(unit) => (
            match unit {
                TimeUnit::Second => array.as_primitive::<DurationSecondType>().value(row),
                TimeUnit::Millisecond => array.as_primitive::<DurationMillisecondType>().value(row),
                TimeUnit::Microsecond => array.as_primitive::<DurationMicrosecondType>().value(row),
                TimeUnit::Nanosecond => array.as_primitive::<DurationNanosecondType>().value(row),
            },
            unit,
        ),
        other => unreachable!("{other} is no type of a span of time"),
    };
    let per_unit = match unit {
        TimeUnit::Second => ATTOSECONDS_PER_SECOND,
        TimeUnit::Millisecond => ATTOSECONDS_PER_MILLISECOND,
        TimeUnit::Microsecond => 1_000_000_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    };

    i128::from(count) * per_unit
}

/// Returns the dateTime a number of attoseconds after the Unix epoch, UTC,
/// written with the given offset,
/// or `None` if it is beyond the value space of dateTimes.
fn instant(attoseconds: i128, offset: Option<TimezoneOffset>) -> Option<DateTime> {
    let millis = attoseconds.div_euclid(ATTOSECONDS_PER_MILLISECOND);
    let rest = attoseconds.rem_euclid(ATTOSECONDS_PER_MILLISECOND);

    match i64::try_from(millis) {
        Ok(millis) if rest == 0 => Some(DateTime::from_unix_millis(millis, offset)),
        Ok(millis) => {
            DateTime::from_unix_millis(millis, offset).checked_add(Duration::new(0, rest)?)
        }
        Err(_) => DateTime::from_unix_millis(0, offset).checked_add(Duration::new(0, attoseconds)?),
    }
}

/// Returns the time a number of attoseconds after midnight,
/// or `None` if that is not within one day.
fn time(attoseconds: i128) -> Option<Time> {
    if !(0..ATTOSECONDS_PER_DAY).contains(&attoseconds) {
        return None;
    }

    let seconds = attoseconds / ATTOSECONDS_PER_SECOND;
    let field = |value: i128| u8::try_from(value).expect("a field of a time of day fits");
    Time::from_components(
        field(seconds / 3600),
        field(seconds / 60 % 60),
        field(seconds % 60),
        u64::try_from(attoseconds % ATTOSECONDS_PER_SECOND).expect("a fraction of a second fits"),
        None,
    )
}

/// Returns an offset into the children of a list or a map as an index.
fn as_index(offset: impl TryInto<usize>) -> usize {
    offset
        .try_into()
        .unwrap_or_else(|_| panic!("the offsets of an Arrow array are not negative"))
}
