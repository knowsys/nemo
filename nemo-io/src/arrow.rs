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
//! | date | `date` | `Utf8` | `nemo.date` |
//! | time | `time` | `Utf8` | `nemo.time` |
//! | dateTime | `datetime` | `Utf8` | `nemo.datetime` |
//! | duration of any kind | `duration` | `Utf8` | `nemo.duration` |
//! | literal of another datatype | `literal` | struct of `lexical` and `datatype`, both `Utf8` | `nemo.literal` |
//! | null | `null` | `Utf8` | `nemo.null` |
//! | tuple and map | `term` | `Utf8` | `nemo.term` |
//!
//! Integers and decimals are one kind, since an integral decimal is an integer.
//! They are `Int64` if every one of them is an integer of 64 bits, under the field `int`.
//! Otherwise they are `Decimal128(p, s)` under the field `decimal`,
//! with `s` the largest scale among them
//! and `p` the smallest precision that holds every one of them, but at most 38.
//! Temporal values and durations are written in XSD's lexical form, such as `2026-12-12`,
//! and a null as `_:` followed by its label, such as `_:5`.
//! The field `term` holds a value in term syntax.
//! It holds every tuple and map, and every value beyond the form of its kind:
//! an integer or a decimal that the form of its column does not hold,
//! such as one with more than 38 digits,
//! and an IRI that the [format](ValueFormat::Iri) `iri` does not write.
//!
//! A column whose values take the forms of several fields is a struct tagged `nemo.any`.
//! It has one nullable field for each of these forms, in the order of the table,
//! and exactly one of them is set in each row.
//! A column without values has the type `Null`.
//!
//! This is the form of a column in the [format](ColumnFormat) `any`.
//! Other formats give a column its form as follows:
//! - a typed format gives its column the form of the format's kind, whatever its values,
//!   and a value outside the format's domains has no form,
//! - `number` gives each number the form that `any` gives it, and other values have no form,
//! - `nemo` writes every value in term syntax, as the field `term` does,
//! - `text` writes every value as text without a tag, as the format [text](ValueFormat::Text)
//!   writes a cell.
//!
//! A column in `int` is `Int64`, so an integer beyond 64 bits has no form there.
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
//! A field with another tag that starts with `nemo.` is not read,
//! and a tag that does not start with `nemo.` is ignored.
//! Fields of other types, such as binary data, intervals and unions, are not read either.

use std::{
    collections::HashMap,
    fmt::{self, Write as _},
    sync::Arc,
};

use arrow::{
    array::{
        ArrayRef, BooleanBuilder, Decimal128Builder, Float32Builder, Float64Builder, Int64Builder,
        NullBufferBuilder, StringBuilder, StructArray, new_null_array,
    },
    datatypes::{DataType, Field, Fields, Schema, SchemaRef},
};

use nemo_physical::value::{NumberRef, ValueRef};

use crate::value_format::{ColumnFormat, ValueFormat};

#[cfg(all(test, feature = "parquet"))]
pub(crate) use reading::CellReading;
#[cfg(feature = "parquet")]
pub(crate) use reading::ColumnReading;

/// The metadata key of a field's tag.
const TAG_KEY: &str = "ARROW:extension:name";

/// The metadata key of the parameters of a field's tag, which Nemo's tags do not have.
const TAG_PARAMETERS_KEY: &str = "ARROW:extension:metadata";

/// The start of every tag that Nemo writes and reads.
const TAG_PREFIX: &str = "nemo.";

/// The name that follows the [prefix](TAG_PREFIX) in the tag of a column with several kinds.
const MIXED: &str = "any";

/// The most digits that a `Decimal128` holds.
const DECIMAL_DIGITS: u8 = 38;

/// A kind of value, in the order of the fields of a column with several kinds.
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
    /// An integer or a decimal that the form of the column's exact numbers holds.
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
    /// A tuple, a map, or a value beyond the form of its kind, in term syntax.
    Term,
    /// A value of any kind, as the format `text` writes it.
    ///
    /// Only a column in that format has this field.
    Text,
}

impl Kind {
    /// Every kind, in order.
    const ALL: [Kind; 14] = [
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
            ValueRef::Iri(_) | ValueRef::Tuple(_) | ValueRef::Map(_) => Kind::Term,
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
    fn bit(self) -> u16 {
        1 << self as u16
    }

    /// Returns the name of the kind's field, which follows `nemo.` in the field's tag.
    ///
    /// `exact` is the form of the column's exact numbers.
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
            Kind::Term => "term",
            Kind::Text => "text",
        }
    }

    /// Returns whether the kind's field has a tag.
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

    /// Returns the field of the kind.
    ///
    /// `exact` is the form of the column's exact numbers.
    fn field(self, name: impl Into<String>, exact: ExactForm, nullable: bool) -> Field {
        let data_type = match self {
            Kind::LanguageString => DataType::Struct(text_pair("value", "language")),
            Kind::Literal => DataType::Struct(text_pair("lexical", "datatype")),
            Kind::Boolean => DataType::Boolean,
            Kind::Exact => exact.data_type(),
            Kind::Float => DataType::Float32,
            Kind::Double => DataType::Float64,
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

/// Returns the metadata of a field with the tag `nemo.` followed by `name`.
fn tag(name: &str) -> HashMap<String, String> {
    HashMap::from([
        (TAG_KEY.to_owned(), format!("{TAG_PREFIX}{name}")),
        (TAG_PARAMETERS_KEY.to_owned(), String::new()),
    ])
}

/// The Arrow type of the exact numbers of a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExactForm {
    /// 64-bit integers.
    Int64,
    /// Decimals with at most `precision` digits, of which `scale` follow the decimal point.
    Decimal128 {
        /// The number of digits.
        precision: u8,
        /// The number of digits after the decimal point.
        scale: u8,
    },
}

impl ExactForm {
    /// Returns the Arrow type of the form.
    fn data_type(self) -> DataType {
        match self {
            ExactForm::Int64 => DataType::Int64,
            ExactForm::Decimal128 { precision, scale } => {
                DataType::Decimal128(precision, scale_of(scale))
            }
        }
    }

    /// Returns whether the form holds an exact number with the given digits.
    fn holds(self, digits: &Digits) -> bool {
        match self {
            ExactForm::Int64 => digits.integer_of_64_bits,
            ExactForm::Decimal128 { precision, scale } => {
                digits.scale <= scale && digits.integer <= precision - scale
            }
        }
    }
}

/// Returns a scale of at most 38 as Arrow's type of scales.
fn scale_of(scale: u8) -> i8 {
    i8::try_from(scale).expect("a scale of at most 38 digits fits")
}

/// The digits of an exact number of at most 38 digits.
#[derive(Debug, Clone, Copy)]
struct Digits {
    /// The number of digits before the decimal point, without leading zeros.
    integer: u8,
    /// The number of digits after the decimal point, without trailing zeros.
    scale: u8,
    /// All digits as one integer, with the number's sign.
    mantissa: i128,
    /// Whether the number is an integer of 64 bits.
    integer_of_64_bits: bool,
}

impl Digits {
    /// Returns the digits of an exact number, or `None` if it has more than 38 digits.
    fn of(number: NumberRef<'_>) -> Option<Self> {
        if let Some(integer) = number.to_i64() {
            let integer_digits = integer
                .unsigned_abs()
                .checked_ilog10()
                .map_or(0, |log| log + 1);

            return Some(Self {
                integer: u8::try_from(integer_digits).expect("an i64 has at most 19 digits"),
                scale: 0,
                mantissa: i128::from(integer),
                integer_of_64_bits: true,
            });
        }

        // The canonical form has no exponent.
        let mut text = BoundedText(String::new());
        write!(text, "{number}").ok()?;
        let unsigned = text.0.strip_prefix('-').unwrap_or(&text.0);
        let (integer, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
        let integer = integer.trim_start_matches('0');
        let digits = integer.len() + fraction.len();
        if digits > usize::from(DECIMAL_DIGITS) {
            return None;
        }

        let magnitude: i128 = format!("{integer}{fraction}")
            .parse()
            .expect("at most 38 digits fit an i128");
        Some(Self {
            integer: u8::try_from(integer.len()).expect("at most 38 digits"),
            scale: u8::try_from(fraction.len()).expect("at most 38 digits"),
            mantissa: if text.0.starts_with('-') {
                -magnitude
            } else {
                magnitude
            },
            integer_of_64_bits: false,
        })
    }

    /// Returns the digits as the mantissa of a decimal with the given scale,
    /// which is at least the number's own.
    fn mantissa_at(&self, scale: u8) -> i128 {
        self.mantissa * 10i128.pow(u32::from(scale - self.scale))
    }
}

/// A text of at most 41 characters, which refuses to grow longer.
///
/// The canonical form of an exact number of at most 38 digits has at most 41 characters:
/// a sign, a leading `0` and a decimal point besides its digits.
struct BoundedText(String);

impl fmt::Write for BoundedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.0.len() + text.len() > usize::from(DECIMAL_DIGITS) + 3 {
            return Err(fmt::Error);
        }

        self.0.push_str(text);
        Ok(())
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
    /// The kinds of the values, one bit for each kind, with no bit for the exact numbers.
    kinds: u16,
    /// Whether an exact number has more than 38 digits.
    wide: bool,
    /// Whether an exact number of at most 38 digits is not an integer of 64 bits.
    beyond_64_bits: bool,
    /// The most digits before the decimal point of an exact number of at most 38 digits.
    integer_digits: Option<u8>,
    /// The largest scale of an exact number of at most 38 digits.
    scale: u8,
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
            kinds: 0,
            wide: false,
            beyond_64_bits: false,
            integer_digits: None,
            scale: 0,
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

        let kind = Kind::of(value);
        if kind != Kind::Exact {
            self.kinds |= kind.bit();
            return;
        }

        let ValueRef::Number(number) = value else {
            unreachable!("an exact number is a number");
        };
        match Digits::of(number) {
            Some(digits) => {
                self.beyond_64_bits |= !digits.integer_of_64_bits;
                self.integer_digits = self.integer_digits.max(Some(digits.integer));
                self.scale = self.scale.max(digits.scale);
            }
            None => self.wide = true,
        }
    }

    /// Returns the form of the column, as the [module](crate::arrow) describes it.
    pub fn form(&self) -> ColumnForm {
        let (kinds, exact) = match self.format.value {
            ValueFormat::Any | ValueFormat::Number => self.kinds_of_values(),
            ValueFormat::Decimal => (
                vec![Kind::Exact],
                ExactForm::Decimal128 {
                    precision: DECIMAL_DIGITS,
                    scale: self.scale,
                },
            ),
            format => (
                Kind::of_format(format).into_iter().collect(),
                ExactForm::Int64,
            ),
        };

        ColumnForm {
            kinds,
            exact,
            format: self.format,
        }
    }

    /// Returns the kinds of a column whose values decide its form, in order,
    /// and the form of its exact numbers.
    fn kinds_of_values(&self) -> (Vec<Kind>, ExactForm) {
        let mut kinds = self.kinds;
        let mut exact = ExactForm::Int64;
        if let Some(integer_digits) = self.integer_digits {
            kinds |= Kind::Exact.bit();
            if self.beyond_64_bits {
                let scale = self.scale;
                let needed = integer_digits + scale;
                exact = ExactForm::Decimal128 {
                    precision: needed.clamp(1, DECIMAL_DIGITS),
                    scale,
                };

                // Numbers with more integer digits than the precision leaves beside the scale
                // are written as terms.
                if needed > DECIMAL_DIGITS {
                    kinds |= Kind::Term.bit();
                }
            }
        }
        if self.wide {
            kinds |= Kind::Term.bit();
        }

        let kinds = Kind::ALL
            .into_iter()
            .filter(|kind| kinds & kind.bit() != 0)
            .collect();

        (kinds, exact)
    }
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

/// The Arrow form of one column, which its format and a [survey](ColumnSurvey) of its values
/// decide.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnForm {
    /// The kinds that have a field in the column, in order.
    kinds: Vec<Kind>,
    /// The form of the column's exact numbers.
    exact: ExactForm,
    /// The format of the column.
    format: ColumnFormat,
}

/// Where a value is written in a column.
#[derive(Debug, Clone, Copy)]
enum Place {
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
        let nullable = self.format.optional;
        match self.kinds.as_slice() {
            [] => Field::new(name, DataType::Null, true),
            [kind] => kind.field(name, self.exact, nullable),
            kinds => {
                let fields: Fields = kinds
                    .iter()
                    .map(|kind| kind.field(kind.name(self.exact), self.exact, true))
                    .collect();

                Field::new(name, DataType::Struct(fields), nullable).with_metadata(tag(MIXED))
            }
        }
    }

    /// Returns whether a value has a form in a column of this form.
    ///
    /// A value has none if the column's format does not write it,
    /// or if the survey that decided the form did not see it.
    pub fn holds(&self, value: ValueRef<'_>) -> bool {
        self.place(value).is_some()
    }

    /// Builds the Arrow array of a column of this form from its values.
    ///
    /// # Panics
    ///
    /// Panics if a value has no form in the column, as [holds](Self::holds) decides.
    pub fn array<'a>(&self, values: impl IntoIterator<Item = ValueRef<'a>>) -> ArrayRef {
        let mut builders: Vec<FieldBuilder> = self
            .kinds
            .iter()
            .map(|&kind| FieldBuilder::new(kind, self.exact))
            .collect();
        let mut present = NullBufferBuilder::new(0);
        let mut length = 0;
        for value in values {
            length += 1;
            let place = self
                .place(value)
                .unwrap_or_else(|| panic!("the value {value} has no form in the column"));
            for (index, builder) in builders.iter_mut().enumerate() {
                match place {
                    Place::Field(position) if index == position => builder.append(value),
                    _ => builder.append_null(),
                }
            }
            match place {
                Place::Field(_) => present.append_non_null(),
                Place::Null => present.append_null(),
            }
        }

        match builders.len() {
            0 => new_null_array(&DataType::Null, length),
            1 => builders.remove(0).finish(),
            _ => {
                let DataType::Struct(fields) = self.field("").data_type().clone() else {
                    unreachable!("a column with several kinds is a struct");
                };
                let arrays = builders.into_iter().map(FieldBuilder::finish).collect();

                Arc::new(StructArray::new(fields, arrays, present.finish()))
            }
        }
    }

    /// Returns where a value is written in a column of this form,
    /// or `None` if it has no form there.
    fn place(&self, value: ValueRef<'_>) -> Option<Place> {
        if self.format.optional && matches!(value, ValueRef::Null(_)) {
            return Some(Place::Null);
        }

        let kind = match self.format.value {
            ValueFormat::Nemo => Kind::Term,
            ValueFormat::Text => Kind::Text,
            format if holds_domain(format, value) => self.kind_of(value),
            _ => return None,
        };

        self.kinds.binary_search(&kind).ok().map(Place::Field)
    }

    /// Returns the kind of a value in a column of this form,
    /// which is [Term](Kind::Term) for an exact number that the column's form of exact numbers
    /// does not hold.
    fn kind_of(&self, value: ValueRef<'_>) -> Kind {
        match (Kind::of(value), value) {
            (Kind::Exact, ValueRef::Number(number)) => match Digits::of(number) {
                Some(digits) if self.exact.holds(&digits) => Kind::Exact,
                _ => Kind::Term,
            },
            (kind, _) => kind,
        }
    }
}

/// The builder of the array of one field of a column.
#[derive(Debug)]
enum FieldBuilder {
    /// Text, written by a format.
    Text {
        /// The texts so far.
        texts: StringBuilder,
        /// The format that writes a value as text.
        format: ValueFormat,
        /// The text of the current value.
        scratch: String,
    },
    /// A struct of two texts, for language strings and literals.
    TextPair {
        /// The kind of the values.
        kind: Kind,
        /// The first texts so far.
        first: StringBuilder,
        /// The second texts so far.
        second: StringBuilder,
        /// Which rows have a value.
        present: NullBufferBuilder,
    },
    /// Booleans.
    Boolean(BooleanBuilder),
    /// 64-bit integers.
    Int64(Int64Builder),
    /// Decimals with the given scale.
    Decimal128(Decimal128Builder, u8),
    /// 32-bit floating-point numbers.
    Float(Float32Builder),
    /// 64-bit floating-point numbers.
    Double(Float64Builder),
}

impl FieldBuilder {
    /// Creates the builder of the field of a kind.
    ///
    /// `exact` is the form of the column's exact numbers.
    fn new(kind: Kind, exact: ExactForm) -> Self {
        if let Some(format) = kind.text_format() {
            return FieldBuilder::Text {
                texts: StringBuilder::new(),
                format,
                scratch: String::new(),
            };
        }

        match (kind, exact) {
            (Kind::LanguageString | Kind::Literal, _) => FieldBuilder::TextPair {
                kind,
                first: StringBuilder::new(),
                second: StringBuilder::new(),
                present: NullBufferBuilder::new(0),
            },
            (Kind::Boolean, _) => FieldBuilder::Boolean(BooleanBuilder::new()),
            (Kind::Exact, ExactForm::Int64) => FieldBuilder::Int64(Int64Builder::new()),
            (Kind::Exact, ExactForm::Decimal128 { precision, scale }) => FieldBuilder::Decimal128(
                Decimal128Builder::new()
                    .with_precision_and_scale(precision, scale_of(scale))
                    .expect("the scale is at most the precision, which is at most 38"),
                scale,
            ),
            (Kind::Float, _) => FieldBuilder::Float(Float32Builder::new()),
            (Kind::Double, _) => FieldBuilder::Double(Float64Builder::new()),
            _ => unreachable!("every other kind is text"),
        }
    }

    /// Appends a value of the builder's kind.
    ///
    /// # Panics
    ///
    /// Panics if the value is not of the builder's kind.
    fn append(&mut self, value: ValueRef<'_>) {
        match (self, value) {
            (
                FieldBuilder::Text {
                    texts,
                    format,
                    scratch,
                },
                value,
            ) => {
                scratch.clear();
                if !format.write_into(value, scratch) {
                    mismatch(value);
                }
                texts.append_value(scratch.as_str());
            }
            (
                FieldBuilder::TextPair {
                    kind,
                    first,
                    second,
                    present,
                },
                value,
            ) => {
                let (one, two) = match (*kind, value) {
                    (Kind::LanguageString, ValueRef::LanguageString(text)) => {
                        (text.text(), text.language())
                    }
                    (Kind::Literal, ValueRef::Other(literal)) => {
                        (literal.lexical(), literal.datatype())
                    }
                    _ => mismatch(value),
                };
                first.append_value(one);
                second.append_value(two);
                present.append_non_null();
            }
            (FieldBuilder::Boolean(builder), ValueRef::Boolean(value)) => {
                builder.append_value(value);
            }
            (FieldBuilder::Int64(builder), ValueRef::Number(number)) => {
                builder.append_value(number.to_i64().unwrap_or_else(|| mismatch(value)));
            }
            (FieldBuilder::Decimal128(builder, scale), ValueRef::Number(number)) => {
                let digits = Digits::of(number).unwrap_or_else(|| mismatch(value));
                builder.append_value(digits.mantissa_at(*scale));
            }
            (FieldBuilder::Float(builder), ValueRef::Number(NumberRef::Float(value))) => {
                builder.append_value(value.get());
            }
            (FieldBuilder::Double(builder), ValueRef::Number(NumberRef::Double(value))) => {
                builder.append_value(value.get());
            }
            _ => mismatch(value),
        }
    }

    /// Appends a row in which the field is not set.
    fn append_null(&mut self) {
        match self {
            FieldBuilder::Text { texts, .. } => texts.append_null(),
            FieldBuilder::TextPair {
                first,
                second,
                present,
                ..
            } => {
                // The texts are not nullable, so a row in which the struct is not set holds
                // empty texts.
                first.append_value("");
                second.append_value("");
                present.append_null();
            }
            FieldBuilder::Boolean(builder) => builder.append_null(),
            FieldBuilder::Int64(builder) => builder.append_null(),
            FieldBuilder::Decimal128(builder, _) => builder.append_null(),
            FieldBuilder::Float(builder) => builder.append_null(),
            FieldBuilder::Double(builder) => builder.append_null(),
        }
    }

    /// Returns the array of the values appended.
    fn finish(self) -> ArrayRef {
        match self {
            FieldBuilder::Text { mut texts, .. } => Arc::new(texts.finish()),
            FieldBuilder::TextPair {
                kind,
                mut first,
                mut second,
                mut present,
            } => {
                let field = kind.field("", ExactForm::Int64, true);
                let DataType::Struct(fields) = field.data_type() else {
                    unreachable!("language strings and literals are structs");
                };
                let arrays: Vec<ArrayRef> =
                    vec![Arc::new(first.finish()), Arc::new(second.finish())];

                Arc::new(StructArray::new(fields.clone(), arrays, present.finish()))
            }
            FieldBuilder::Boolean(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Int64(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Decimal128(mut builder, _) => Arc::new(builder.finish()),
            FieldBuilder::Float(mut builder) => Arc::new(builder.finish()),
            FieldBuilder::Double(mut builder) => Arc::new(builder.finish()),
        }
    }
}

/// Panics because a value is not of the kind of the field that it was given to.
fn mismatch(value: ValueRef<'_>) -> ! {
    panic!("the value {value} is not of the field's kind")
}

/// The reading of Arrow arrays as values.
#[cfg(feature = "parquet")]
mod reading {
    use arrow::{
        array::{Array, AsArray},
        datatypes::{
            DataType, Date32Type, Date64Type, Decimal32Type, Decimal64Type, Decimal128Type,
            Decimal256Type, DurationMicrosecondType, DurationMillisecondType,
            DurationNanosecondType, DurationSecondType, Field, Fields, Float16Type, Float32Type,
            Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, Time32MillisecondType,
            Time32SecondType, Time64MicrosecondType, Time64NanosecondType, TimeUnit,
            TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
            TimestampSecondType, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
        },
    };

    use nemo_physical::value::{
        DataValue, DateTime, DomainSet, Duration, MapValue, ReadValue, Time, TimezoneOffset,
        TupleValue, ValueDomain,
    };

    use crate::value_format::{CellRead, ColumnFormat, ValueFormat};

    use super::{MIXED, TAG_PREFIX};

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
        /// Lists of any layout, read as tuples with elements of the given reading.
        List(Box<CellReading>),
        /// Structs without a tag, read as maps from the names of the fields to their values.
        Struct(Vec<(String, CellReading)>),
        /// Arrow maps, with the readings of the keys and of the values.
        Map(Box<CellReading>, Box<CellReading>),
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
            match field
                .extension_type_name()
                .and_then(|tag| tag.strip_prefix(TAG_PREFIX))
            {
                Some(name) => Self::tagged(data_type, name)
                    .unwrap_or_else(|| Err(format!("{data_type} tagged {TAG_PREFIX}{name}"))),
                None => Self::of_type(data_type),
            }
        }

        /// Returns the reading of arrays of a type under the tag `nemo.` followed by `name`,
        /// or `None` if Nemo does not read the type under that tag.
        ///
        /// The reading is the description of the part that is not read if a field of a struct
        /// tagged `nemo.any` is not read.
        fn tagged(data_type: &DataType, name: &str) -> Option<Result<Self, String>> {
            let position = |fields: &Fields, name: &str| {
                fields
                    .iter()
                    .position(|field| field.name() == name && is_text(field.data_type()))
            };

            let reading = match (data_type, name) {
                (DataType::Dictionary(_, values), name) => {
                    return Self::tagged(values, name)
                        .map(|reading| reading.map(|reading| Self::Dictionary(Box::new(reading))));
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
                | DataType::FixedSizeList(element, _) => Self::List(Box::new(Self::of(element)?)),
                DataType::Struct(fields) => Self::Struct(
                    fields
                        .iter()
                        .map(|field| Ok((field.name().clone(), Self::of(field)?)))
                        .collect::<Result<_, String>>()?,
                ),
                DataType::Map(entries, _) => match entries.data_type() {
                    DataType::Struct(fields) if fields.len() == 2 => Self::Map(
                        Box::new(Self::of(&fields[0])?),
                        Box::new(Self::of(&fields[1])?),
                    ),
                    _ => return Err(data_type.to_string()),
                },
                DataType::Dictionary(_, values) => {
                    Self::Dictionary(Box::new(Self::of_type(values)?))
                }
                _ => return Err(data_type.to_string()),
            })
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
                CellReading::List(element) | CellReading::Dictionary(element) => element.fallible(),
                // Fields with the same name are the same key of a map.
                CellReading::Struct(fields) => fields.iter().enumerate().any(|(index, field)| {
                    field.1.fallible() || fields[..index].iter().any(|other| other.0 == field.0)
                }),
                CellReading::Text(_)
                | CellReading::Date
                | CellReading::Time
                | CellReading::Timestamp(_)
                | CellReading::LanguageString { .. }
                | CellReading::Literal { .. }
                | CellReading::Mixed(_)
                | CellReading::Map(..) => true,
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
                        i128::from(array.as_primitive::<Date32Type>().value(row))
                            * ATTOSECONDS_PER_DAY,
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
                CellReading::Duration => {
                    Duration::new(0, span(array, row)).map(DataValue::duration)
                }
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
                CellReading::List(element) => {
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
                        .map(|index| element.read(values.as_ref(), index, null))
                        .collect::<Option<Vec<_>>>()?;

                    Some(DataValue::tuple(TupleValue::new(elements)))
                }
                CellReading::Struct(fields) => {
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

                    MapValue::new(pairs).map(DataValue::map)
                }
                CellReading::Map(key, value) => {
                    let map = array.as_map();
                    let offsets = map.value_offsets();
                    let pairs = (as_index(offsets[row])..as_index(offsets[row + 1]))
                        .map(|index| {
                            Some((
                                key.read(map.keys().as_ref(), index, null)?,
                                value.read(map.values().as_ref(), index, null)?,
                            ))
                        })
                        .collect::<Option<Vec<_>>>()?;

                    MapValue::new(pairs).map(DataValue::map)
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
                CellReading::Mixed(fields) => {
                    fields.iter().fold(DomainSet::NULL, |domains, field| {
                        domains.union(field.domains())
                    })
                }
                CellReading::List(_) => DomainSet::TUPLE,
                CellReading::Struct(_) | CellReading::Map(..) => DomainSet::MAP,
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
                Some(cells) if self.format.value == ValueFormat::Any => {
                    cells.read(array, row, null)
                }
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
                    TimeUnit::Nanosecond => {
                        array.as_primitive::<TimestampNanosecondType>().value(row)
                    }
                },
                unit,
            ),
            DataType::Duration(unit) => (
                match unit {
                    TimeUnit::Second => array.as_primitive::<DurationSecondType>().value(row),
                    TimeUnit::Millisecond => {
                        array.as_primitive::<DurationMillisecondType>().value(row)
                    }
                    TimeUnit::Microsecond => {
                        array.as_primitive::<DurationMicrosecondType>().value(row)
                    }
                    TimeUnit::Nanosecond => {
                        array.as_primitive::<DurationNanosecondType>().value(row)
                    }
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
            Err(_) => {
                DateTime::from_unix_millis(0, offset).checked_add(Duration::new(0, attoseconds)?)
            }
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
            u64::try_from(attoseconds % ATTOSECONDS_PER_SECOND)
                .expect("a fraction of a second fits"),
            None,
        )
    }

    /// Returns an offset into the children of a list or a map as an index.
    fn as_index(offset: impl TryInto<usize>) -> usize {
        offset
            .try_into()
            .unwrap_or_else(|_| panic!("the offsets of an Arrow array are not negative"))
    }
}
