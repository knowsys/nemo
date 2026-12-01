//! The mapping between Nemo's values and Arrow arrays, in which Parquet files and dataframes
//! hold columns of values.
//!
//! The Arrow form of a column depends on its values.
//! Each value is of one *kind*, and a column whose values are all of one kind has that kind's
//! form.
//! A kind that Arrow lacks is marked by a *tag* on the field:
//! an Arrow extension name, the entry `ARROW:extension:name` of the field's metadata.
//! A tool that does not know a tag reads the field by its Arrow type alone.
//!
//! | Kind | Field | Arrow type | Tag |
//! |---|---|---|---|
//! | IRI | `iri` | `Utf8` | `nemo.iri` |
//! | string | `string` | `Utf8` | |
//! | language string | `langstring` | struct of `value` and `language`, both `Utf8` | `nemo.langstring` |
//! | boolean | `bool` | `Boolean` | |
//! | integer and decimal | `int` or `decimal` | `Int64` or `Decimal128` | |
//! | float | `float` | `Float32` | |
//! | double | `double` | `Float64` | |
//! | date | `date` | `Date32` or `Utf8` | `nemo.date` on `Utf8` |
//! | time | `time` | `Time64` or `Utf8` | `nemo.time` on `Utf8` |
//! | dateTime | `datetime` | `Timestamp` or `Utf8` | `nemo.datetime` on `Utf8` |
//! | duration of any kind | `duration` | `Utf8` | `nemo.duration` |
//! | literal of another datatype | `literal` | struct of `lexical` and `datatype`, both `Utf8` | `nemo.literal` |
//! | null | `null` | `Utf8` | `nemo.null` |
//! | tuple | `tuple` | list or struct, as described below | `nemo.tuple` or none |
//! | map | `map` | Arrow map or struct, as described below | `nemo.map` or none |
//!
//! Integers and decimals are one kind, since an integral decimal is an integer.
//! They are `Int64` if every one of them is an integer of 64 bits, under the field `int`.
//! Otherwise they are `Decimal128(p, s)` under the field `decimal`,
//! with `s` the largest scale among them
//! and `p` the smallest precision that holds every one of them, but at most 38.
//!
//! Dates, times and dateTimes have an Arrow type of their own if every one of their kind fits
//! it, and are text otherwise:
//! - dates are `Date32`, the days since `1970-01-01`,
//!   if none of them has an offset and each is in the years 1 to 9999,
//! - times are `Time64` of microseconds since midnight,
//!   if none of them has an offset and each is a whole number of microseconds,
//! - dateTimes are `Timestamp` of microseconds since `1970-01-01T00:00:00Z`,
//!   if each is a whole number of microseconds in the years 1 to 9999,
//!   both in its own offset and in UTC,
//!   and either none of them has an offset or all have the same one.
//!
//! The offset of such dateTimes is the time zone of their `Timestamp`, such as `+01:00`,
//! and `+00:00` for UTC.
//! DateTimes without an offset have a `Timestamp` without a time zone,
//! which counts their local time as if it were UTC.
//! The years 1 to 9999 are those of Python's `datetime`,
//! and pandas does not read a file with a `Date32` column that has another year.
//! As text, dates, times, dateTimes and durations are written in XSD's lexical form,
//! such as `2026-12-12`, and a null as `_:` followed by its label, such as `_:5`.
//!
//! The field `term` holds a value in term syntax.
//! It holds every value beyond the form of its kind:
//! an integer or a decimal that the form of its column does not hold,
//! such as one with more than 38 digits,
//! a date, a time or a dateTime that the `Date32`, `Time64` or `Timestamp` of its column does
//! not hold,
//! an IRI that the [format](ValueFormat::Iri) `iri` does not write,
//! and a tuple or a map without a form of its own, as described below.
//!
//! A column whose values take the forms of several fields is a struct tagged `nemo.any`.
//! It has one nullable field for each of these forms, in the order of the table with `term`
//! last, and exactly one of them is set in each row.
//! A column without values has the type `Null`.
//!
//! The values inside tuples and maps get their forms in the same way.
//! A *place* holds the values that get a form together, and a column is one place.
//! The tuples at a place have all their elements at one place,
//! and the elements at each of their positions at another.
//! The maps at a place have their keys at one place, their values at another,
//! and the values under each of their keys at one place per key.
//! The values at each place have a form as the values of a column do,
//! with forms of their own for integers and decimals, dates, times and dateTimes.
//!
//! The tuples at a place have the first of these forms that applies:
//! - `term`, if they do not all have the same label,
//!   where a tuple without a label and a tuple with one differ,
//! - a list of the form of their elements, if that form is one field,
//!   which has the type `Null` if no tuple has an element,
//! - a struct with the fields `0`, `1`, … if the tuples all have the same number of elements,
//!   each field with the form of the elements at its position,
//! - a list of structs tagged `nemo.any`, the form of their elements.
//!
//! The maps at a place have the first of these forms that applies:
//! - `term`, if they do not all have the same label, or if their keys do not have a form of one
//!   field, as when no map has an entry,
//! - an Arrow map from the form of their keys to the form of their values,
//!   if the latter is one field,
//! - a struct with one field for each key, named by the key and with the form of the values
//!   under the key, if the maps all have the same keys and these are strings,
//! - an Arrow map from the form of their keys to structs tagged `nemo.any`,
//!   the form of their values.
//!
//! A tuple or a map in a column is at level 1,
//! and one among the elements, keys or values of a tuple or a map at level `n` is at level
//! `n + 1`.
//! A tuple or a map at a level beyond 16 is written in the field `term`.
//!
//! The tag `nemo.tuple` is on each list of tuples with a label and on each struct of tuples,
//! and the tag `nemo.map` is on each Arrow map or struct of maps with a label.
//! The parameters of these tags, the entry `ARROW:extension:metadata` of the field's metadata,
//! hold the label as a JSON object such as `{"label":"point"}`.
//! Without a label they are empty, as are the parameters of every other tag.
//! The elements of a list are the field `item`,
//! and the entries of an Arrow map are a struct `entries` of the fields `key` and `value`.
//! These fields and the fields of the structs of tuples and maps are not nullable,
//! except a field of the type `Null`.
//!
//! This is the form of a column in the [format](ColumnFormat) `any`.
//! Other formats give a column its form as follows:
//! - a typed format gives its column the form of the format's kind,
//!   and a value outside the format's domains has no form,
//! - `number` gives each number the form that `any` gives it, and other values have no form,
//! - `nemo` writes every value in term syntax, as the field `term` does,
//! - `text` writes every value as text without a tag, as the format [text](ValueFormat::Text)
//!   writes a cell.
//!
//! A column in `int` is `Int64`, so an integer beyond 64 bits has no form there.
//! A column in `date`, `time` or `datetime` has the form that `any` gives a column of only
//! dates, times or dateTimes, so it is text if one of its values does not fit the Arrow type of
//! its kind.
//! An IRI that the format `iri` does not write has no form under `iri`.
//! The three formats of durations write the form of durations.
//! A column in `decimal` is `Decimal128(38, s)`,
//! with `s` the largest scale among the column's numbers of at most 38 digits,
//! and a number has a form there if it fits 38 digits at that scale.
//! Under the marker `?`, the column is nullable and a null is an Arrow null.
//! Under `any?` and `number?`, a null is then no kind of the column.
//! Without the marker, a null has no form under a typed format.
//!
//! In the other direction, each cell of an Arrow array is read by the field of the array.
//! A cell is read back as the value that it was written from, except that a null is read back
//! as the null that its label names throughout the resource.
//! The cells that other tools write are read as well:
//! - an integer of any width, and a decimal of any width, as an integer or a decimal,
//! - `Float16` and `Float32` as a float, and `Float64` as a double,
//! - text without a tag as a string, in any of Arrow's three layouts,
//! - `Date32` and `Date64` as a date, `Time32` and `Time64` as a time,
//!   and `Duration` as a dayTimeDuration,
//! - `Timestamp` without a time zone as a dateTime without an offset,
//! - `Timestamp` with a time zone as a dateTime with the offset of the time zone if that is
//!   fixed, such as `+01:00`, and in UTC for any other time zone, such as `Europe/Berlin`,
//! - a list as a tuple without a label,
//!   a struct without a tag as a map without a label whose keys are the names of its fields as
//!   strings, and an Arrow map as a map without a label,
//! - a dictionary-encoded cell as the value that its key refers to,
//! - an Arrow null as a null of its own, at any depth.
//!
//! Under a tag `nemo.` followed by the name of a typed [format](ValueFormat),
//! each cell of a text field is read as that format reads a cell of delimiter-separated
//! values.
//! Under `nemo.term` it is read as the format `nemo` reads it, and under `nemo.null` as a null.
//! In the cells of `nemo.term` and `nemo.null`, a label names one null throughout the
//! resource.
//! Under `nemo.tuple`, a list or a struct is read as a tuple with the label of the tag,
//! whose elements are the elements of the list or the fields of the struct in order.
//! Under `nemo.map`, an Arrow map or a struct is read as a map with the label of the tag.
//! A field with another tag that starts with `nemo.` is not read,
//! and neither is a field tagged `nemo.tuple` or `nemo.map` of another type or with parameters
//! that do not hold a label as above.
//! A tag that does not start with `nemo.` is ignored.
//! Fields of other types, such as binary data, intervals and unions, are not read either.

mod build;
mod form;
mod number;
#[cfg(feature = "parquet")]
mod reading;
mod survey;
mod temporal;

use std::{collections::HashMap, sync::Arc};

use arrow::{
    array::ArrayRef,
    datatypes::{DataType, Field, Fields, Schema, SchemaRef},
};

use nemo_physical::value::{NumberRef, ValueRef};

use crate::{
    formats::json::value::write_string,
    value_format::{ColumnFormat, ValueFormat},
};

use self::{
    build::ValuesBuilder,
    form::{FieldForm, ValuesForm},
    number::{DECIMAL_DIGITS, ExactForm},
    survey::Survey,
};

#[cfg(all(test, feature = "parquet"))]
pub(crate) use reading::CellReading;
#[cfg(feature = "parquet")]
pub(crate) use reading::ColumnReading;

/// The metadata key of a field's tag.
const TAG_KEY: &str = "ARROW:extension:name";

/// The metadata key of the parameters of a field's tag.
const TAG_PARAMETERS_KEY: &str = "ARROW:extension:metadata";

/// The start of every tag that Nemo writes and reads.
const TAG_PREFIX: &str = "nemo.";

/// The name that follows the [prefix](TAG_PREFIX) in the tag of a place with several kinds.
const MIXED: &str = "any";

/// The name that follows the [prefix](TAG_PREFIX) in the tag of tuples.
const TUPLE: &str = "tuple";

/// The name that follows the [prefix](TAG_PREFIX) in the tag of maps.
const MAP: &str = "map";

/// The key of the label in the parameters of the tags of tuples and maps.
const LABEL_KEY: &str = "label";

/// The deepest level at which a tuple or a map has a form of its own.
///
/// A tuple or a map in a column is at level 1,
/// and one among the elements, keys or values of a tuple or a map at level `n` is at level
/// `n + 1`.
/// Each level nests the Arrow schema deeper, and tools refuse schemas that are nested too
/// deeply.
const DEPTH_LIMIT: usize = 16;

/// A kind of value, in the order of the fields of a place with several kinds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    /// An IRI that the format `iri` writes.
    Iri,
    /// A plain string.
    String,
    /// A language-tagged string.
    LanguageString,
    /// A boolean.
    Boolean,
    /// An integer or a decimal that the form of the exact numbers at its place holds.
    Exact,
    /// A 32-bit floating-point number.
    Float,
    /// A 64-bit floating-point number.
    Double,
    /// A date.
    Date,
    /// A time.
    Time,
    /// A dateTime.
    DateTime,
    /// A duration of any kind.
    Duration,
    /// A literal of a datatype without native support.
    Literal,
    /// A null.
    Null,
    /// A tuple in the form of the tuples at its place.
    Tuple,
    /// A map in the form of the maps at its place.
    Map,
    /// A value beyond the form of its kind, in term syntax.
    Term,
    /// A value of any kind, as the format `text` writes it.
    ///
    /// Only a column in that format has this field.
    Text,
}

impl Kind {
    /// Every kind that a value of a place can be of, in order.
    const ALL: [Kind; 16] = [
        Kind::Iri,
        Kind::String,
        Kind::LanguageString,
        Kind::Boolean,
        Kind::Exact,
        Kind::Float,
        Kind::Double,
        Kind::Date,
        Kind::Time,
        Kind::DateTime,
        Kind::Duration,
        Kind::Literal,
        Kind::Null,
        Kind::Tuple,
        Kind::Map,
        Kind::Term,
    ];

    /// Returns the kind of a value, which is [Exact](Self::Exact) for every integer and decimal.
    fn of(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Iri(iri) if ValueFormat::writes_iri(iri) => Kind::Iri,
            ValueRef::String(_) => Kind::String,
            ValueRef::LanguageString(_) => Kind::LanguageString,
            ValueRef::Boolean(_) => Kind::Boolean,
            ValueRef::Number(NumberRef::Decimal(_)) => Kind::Exact,
            ValueRef::Number(NumberRef::Float(_)) => Kind::Float,
            ValueRef::Number(NumberRef::Double(_)) => Kind::Double,
            ValueRef::Date(_) => Kind::Date,
            ValueRef::Time(_) => Kind::Time,
            ValueRef::DateTime(_) => Kind::DateTime,
            ValueRef::Duration(_) => Kind::Duration,
            ValueRef::Other(_) => Kind::Literal,
            ValueRef::Null(_) => Kind::Null,
            ValueRef::Tuple(_) => Kind::Tuple,
            ValueRef::Map(_) => Kind::Map,
            ValueRef::Iri(_) => Kind::Term,
            ValueRef::Triple(_) => Kind::Term,
        }
    }

    /// Returns the kind of the one field of a column in a format,
    /// or `None` for a format whose columns have no fixed field.
    ///
    /// The values decide the fields of a column in `any` and `number`,
    /// and a column in `json` or `skip` has none.
    fn of_format(format: ValueFormat) -> Option<Self> {
        Some(match format {
            ValueFormat::Nemo => Kind::Term,
            ValueFormat::Text => Kind::Text,
            ValueFormat::String => Kind::String,
            ValueFormat::Iri => Kind::Iri,
            ValueFormat::LanguageString => Kind::LanguageString,
            ValueFormat::Boolean => Kind::Boolean,
            ValueFormat::Integer | ValueFormat::Decimal => Kind::Exact,
            ValueFormat::Float => Kind::Float,
            ValueFormat::Double => Kind::Double,
            ValueFormat::Date => Kind::Date,
            ValueFormat::Time => Kind::Time,
            ValueFormat::DateTime => Kind::DateTime,
            ValueFormat::Duration
            | ValueFormat::DayTimeDuration
            | ValueFormat::YearMonthDuration => Kind::Duration,
            ValueFormat::Any | ValueFormat::Number | ValueFormat::Json | ValueFormat::Skip => {
                return None;
            }
        })
    }

    /// Returns the bit of the kind in a set of kinds.
    fn bit(self) -> u32 {
        1 << self as u32
    }

    /// Returns the name of the kind's field, which follows `nemo.` in the field's tag.
    ///
    /// `exact` is the form of the exact numbers at the field's place.
    fn name(self, exact: ExactForm) -> &'static str {
        match self {
            Kind::Iri => "iri",
            Kind::String => "string",
            Kind::LanguageString => "langstring",
            Kind::Boolean => "bool",
            Kind::Exact if exact == ExactForm::Int64 => "int",
            Kind::Exact => "decimal",
            Kind::Float => "float",
            Kind::Double => "double",
            Kind::Date => "date",
            Kind::Time => "time",
            Kind::DateTime => "datetime",
            Kind::Duration => "duration",
            Kind::Literal => "literal",
            Kind::Null => "null",
            Kind::Tuple => TUPLE,
            Kind::Map => MAP,
            Kind::Term => "term",
            Kind::Text => "text",
        }
    }

    /// Returns whether the kind's field has a tag, for a kind other than tuples and maps.
    fn tagged(self) -> bool {
        !matches!(
            self,
            Kind::String | Kind::Boolean | Kind::Exact | Kind::Float | Kind::Double | Kind::Text
        )
    }

    /// Returns the format that writes a value of the kind as text,
    /// or `None` for a kind whose field is not text.
    fn text_format(self) -> Option<ValueFormat> {
        Some(match self {
            Kind::Iri => ValueFormat::Iri,
            Kind::String => ValueFormat::String,
            Kind::Date => ValueFormat::Date,
            Kind::Time => ValueFormat::Time,
            Kind::DateTime => ValueFormat::DateTime,
            Kind::Duration => ValueFormat::Duration,
            Kind::Null | Kind::Term => ValueFormat::Nemo,
            Kind::Text => ValueFormat::Text,
            _ => return None,
        })
    }

    /// Returns the field of a kind other than tuples and maps, whose fields follow their forms,
    /// in which dates, times and dateTimes are text.
    ///
    /// `exact` is the form of the exact numbers at the field's place.
    fn field(self, name: impl Into<String>, exact: ExactForm, nullable: bool) -> Field {
        let data_type = match self {
            Kind::LanguageString => DataType::Struct(text_pair("value", "language")),
            Kind::Literal => DataType::Struct(text_pair("lexical", "datatype")),
            Kind::Boolean => DataType::Boolean,
            Kind::Exact => exact.data_type(),
            Kind::Float => DataType::Float32,
            Kind::Double => DataType::Float64,
            Kind::Tuple | Kind::Map => {
                unreachable!("the fields of tuples and maps follow their forms")
            }
            _ => DataType::Utf8,
        };
        let field = Field::new(name, data_type, nullable);

        if self.tagged() {
            field.with_metadata(tag(self.name(exact)))
        } else {
            field
        }
    }
}

/// Returns the fields of a struct of two texts, neither of which is nullable.
fn text_pair(first: &str, second: &str) -> Fields {
    Fields::from(vec![
        Field::new(first, DataType::Utf8, false),
        Field::new(second, DataType::Utf8, false),
    ])
}

/// Returns the metadata of a field with the tag `nemo.` followed by `name`, without parameters.
fn tag(name: &str) -> HashMap<String, String> {
    tag_with(name, String::new())
}

/// Returns the metadata of a field with the tag `nemo.` followed by `name`, and the given
/// parameters.
fn tag_with(name: &str, parameters: String) -> HashMap<String, String> {
    HashMap::from([
        (TAG_KEY.to_owned(), format!("{TAG_PREFIX}{name}")),
        (TAG_PARAMETERS_KEY.to_owned(), parameters),
    ])
}

/// Returns the parameters of the tag of tuples or maps with the given label, or without one.
///
/// They are empty without a label, and otherwise a JSON object whose one key `label` has the
/// label as a string, such as `{"label":"point"}`.
fn label_parameters(label: Option<&str>) -> String {
    let Some(label) = label else {
        return String::new();
    };

    let mut parameters = format!("{{\"{LABEL_KEY}\":");
    write_string(label, &mut parameters);
    parameters.push('}');

    parameters
}

/// Returns whether a column in a format can hold a value of the value's domain.
///
/// The formats `nemo` and `text` write every value, and `json` and `skip` none.
fn holds_domain(format: ValueFormat, value: ValueRef<'_>) -> bool {
    match format {
        ValueFormat::Any | ValueFormat::Nemo | ValueFormat::Text => true,
        ValueFormat::Json | ValueFormat::Skip => false,
        typed => typed.domains().contains(value.domain()),
    }
}

/// What the values of one column need of their Arrow form, gathered one value at a time.
///
/// A survey of all values of a column decides the column's [form](ColumnForm),
/// together with the column's format.
///
/// # Example
///
/// ```
/// use arrow::datatypes::DataType;
/// use nemo_io::arrow::ColumnSurvey;
/// use nemo_physical::value::DataValue;
///
/// let values = [DataValue::integer(1), DataValue::decimal(25, -1).unwrap()];
/// let mut survey = ColumnSurvey::default();
/// for value in &values {
///     survey.add(value.as_ref());
/// }
/// let form = survey.form();
///
/// assert_eq!(*form.field("price").data_type(), DataType::Decimal128(2, 1));
/// assert_eq!(form.array(values.iter().map(DataValue::as_ref)).len(), 2);
/// ```
#[derive(Debug, Clone)]
pub struct ColumnSurvey {
    /// The format of the column.
    format: ColumnFormat,
    /// The survey of the values that have a form in the column.
    values: Survey,
}

impl Default for ColumnSurvey {
    /// Creates the survey of a column in the format `any`.
    fn default() -> Self {
        Self::new(ColumnFormat::new(ValueFormat::Any))
    }
}

impl ColumnSurvey {
    /// Creates the survey of a column in the given format.
    pub fn new(format: ColumnFormat) -> Self {
        Self {
            format,
            values: Survey::default(),
        }
    }

    /// Adds one value of the column to the survey.
    ///
    /// A value that has no form in the column's format is left out,
    /// and so is a null in a column whose format has the marker `?`.
    pub fn add(&mut self, value: ValueRef<'_>) {
        if (self.format.optional && matches!(value, ValueRef::Null(_)))
            || !holds_domain(self.format.value, value)
        {
            return;
        }

        self.values.add(value, 0);
    }

    /// Returns the form of the column, as the [module](crate::arrow) describes it.
    pub fn form(&self) -> ColumnForm {
        let values = match self.format.value {
            ValueFormat::Any | ValueFormat::Number => self.values.form(),
            ValueFormat::Decimal => ValuesForm::of_field(
                FieldForm::Plain(Kind::Exact),
                ExactForm::Decimal128 {
                    precision: DECIMAL_DIGITS,
                    scale: self.values.scale(),
                },
            ),
            format => match Kind::of_format(format) {
                Some(kind) => ValuesForm::of_field(self.values.field(kind), ExactForm::Int64),
                None => ValuesForm::default(),
            },
        };

        ColumnForm {
            values,
            format: self.format,
        }
    }
}

/// The Arrow form of one column, which its format and a [survey](ColumnSurvey) of its values
/// decide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnForm {
    /// The form of the column's values.
    values: ValuesForm,
    /// The format of the column.
    format: ColumnFormat,
}

/// Where a value is written in a column.
#[derive(Debug, Clone, Copy)]
enum Slot {
    /// In the field at the given position among the fields of the column.
    Field(usize),
    /// As an Arrow null.
    Null,
}

impl ColumnForm {
    /// Returns the schema of columns with the given forms,
    /// with fields named `column0`, `column1`, …
    pub fn schema(forms: &[ColumnForm]) -> SchemaRef {
        Arc::new(Schema::new(
            forms
                .iter()
                .enumerate()
                .map(|(index, form)| form.field(format!("column{index}")))
                .collect::<Vec<_>>(),
        ))
    }

    /// Returns the field of a column of this form with the given name.
    ///
    /// The field is nullable if the column's format has the marker `?`.
    pub fn field(&self, name: impl Into<String>) -> Field {
        self.values.field(name, self.format.optional)
    }

    /// Returns whether a value has a form in a column of this form.
    ///
    /// A value has none if the column's format does not write it,
    /// or if the survey that decided the form did not see it.
    pub fn holds(&self, value: ValueRef<'_>) -> bool {
        self.slot(value).is_some()
    }

    /// Builds the Arrow array of a column of this form from its values.
    ///
    /// # Panics
    ///
    /// Panics if a value has no form in the column, as [holds](Self::holds) decides.
    pub fn array<'a>(&self, values: impl IntoIterator<Item = ValueRef<'a>>) -> ArrayRef {
        let mut builder = ValuesBuilder::new(&self.values);
        for value in values {
            match self.slot(value) {
                Some(Slot::Field(position)) => builder.append_to(position, value),
                Some(Slot::Null) => builder.append_null(),
                None => panic!("the value {value} has no form in the column"),
            }
        }

        builder.finish()
    }

    /// Returns where a value is written in a column of this form,
    /// or `None` if it has no form there.
    fn slot(&self, value: ValueRef<'_>) -> Option<Slot> {
        if self.format.optional && matches!(value, ValueRef::Null(_)) {
            return Some(Slot::Null);
        }

        match self.format.value {
            // The one field of these formats writes every value.
            ValueFormat::Nemo | ValueFormat::Text => Some(Slot::Field(0)),
            format if holds_domain(format, value) => {
                self.values.position_of(value).map(Slot::Field)
            }
            _ => None,
        }
    }
}
