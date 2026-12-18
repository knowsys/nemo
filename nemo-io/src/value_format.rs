//! Value formats: how the text of a cell is read as a value, and how a value is written as a cell.
//!
//! A [ValueFormat] reads and writes the cells that hold a value.
//! A [ColumnFormat] is the format of one column:
//! a value format, and whether the column admits a *missing value*,
//! which is a place in a row where the resource has no value, such as an empty cell.

use std::fmt::{self, Display, Formatter, Write};

use nemo_physical::value::{
    DataValue, DomainSet, Iri, IriRef, NumberRef, ReadValue, ValueDomain, ValueRef,
};

/// The way the cells of one column are read and written.
///
/// [Nemo](Self::Nemo) reads a cell as a constant in Nemo's term syntax, which says what its
/// value is, and [Any](Self::Any) reads a value as the resource itself writes it.
/// [Json](Self::Json) reads a JSON value as it is.
/// [Text](Self::Text) only writes, and [Skip](Self::Skip) neither reads nor writes.
/// Every other format is *typed*: it reads only values of its own [domains](Self::domains),
/// and a cell that does not contain such a value makes its row malformed.
/// In Parquet, a typed format reads the cells of a text column without a tag of Nemo as text,
/// and keeps from any other column the values of its domains that [Any](Self::Any) reads
/// ([parquet](crate::parquet)).
/// The [name](Self::name) of a typed format is the name of its type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueFormat {
    /// The value as the resource itself writes it.
    ///
    /// In delimiter-separated values, this is [Nemo](Self::Nemo).
    /// In JSON, a value is read and written as JSON writes it, with a tag for each kind of value
    /// that JSON lacks, and each `null` is a null of its own.
    /// In Parquet, the values of a column decide its Arrow form, with a tag for each kind of
    /// value that Arrow lacks, and each Arrow null is a null of its own.
    /// Where a source writes terms itself, as RDF and SPARQL results do,
    /// it is the term as written, and the only format besides [Skip](Self::Skip).
    Any,
    /// One constant in Nemo's term syntax, as a program writes it
    /// ([DataValue::from_term_syntax]).
    ///
    /// Examples are `alice`, `<http://example.org/a>`, `42`, `2.5d`, `true`, `"plain"`,
    /// `"hallo"@de`, the null `_:5`, a tuple and a map.
    /// Any other text is a bare name, the IRI with that text, if it is a [valid](Iri::is_valid)
    /// IRI, such as `9_1_0` or `http://example.org/a`.
    /// A cell with any other text is not read: a text with spaces needs its quotes.
    /// The cell is read without a base IRI and without prefixes,
    /// so that a resource means the same to every program:
    /// `ex:a` is the IRI with that text.
    ///
    /// A value is written in term syntax, which [Display] writes and which reads back as the
    /// same value.
    /// A null label, such as `_:5`, names the same null throughout one resource
    /// and another null in another resource.
    ///
    /// In JSON, a cell is a string that holds the constant, such as `"<http://example.org/a>"`,
    /// or a number or a boolean, which is read by its spelling.
    /// A value is written as such a string.
    ///
    /// In Parquet, a cell is text that holds the constant, without a tag of Nemo or tagged
    /// `nemo.term`, and a value is written as such text, tagged `nemo.term`.
    Nemo,
    /// A JSON value as it is, without tags: a string, a boolean, an integer, a double,
    /// a tuple without a label (an array), a map without a label whose keys are strings
    /// (an object), or a null (`null`), at any depth.
    ///
    /// Each `null` is a null of its own, and a value of any other kind has no form.
    /// In delimiter-separated values and Parquet, the format reads and writes no cell.
    Json,
    /// The cell as it is, as a plain string.
    String,
    /// The cell as it is, as an IRI, if it is a [valid](Iri::is_valid) one.
    Iri,
    /// An integer of any size.
    Integer,
    /// A 64-bit floating point number in XSD's lexical form, as
    /// [DataValue::typed_literal] reads an `xsd:double`.
    ///
    /// The special values are spelled `INF`, `-INF` and `NaN` only.
    Double,
    /// A decimal number.
    ///
    /// An integral value is read as an integer.
    Decimal,
    /// A number, read as an integer, a decimal or a double, depending on its XSD lexical form.
    Number,
    /// A 32-bit floating point number in XSD's lexical form.
    Float,
    /// A boolean in XSD's lexical form: `true`, `false`, `1` or `0`.
    Boolean,
    /// A language-tagged string in term syntax, `"…"@lang`.
    LanguageString,
    /// A dateTime in XSD's lexical form.
    DateTime,
    /// A date in XSD's lexical form.
    Date,
    /// A time in XSD's lexical form.
    Time,
    /// A duration of any kind in XSD's lexical form.
    Duration,
    /// A duration without months in XSD's lexical form.
    DayTimeDuration,
    /// A duration of months only in XSD's lexical form.
    ///
    /// The zero duration is a dayTimeDuration, so `P0M` is not read as a yearMonthDuration.
    YearMonthDuration,
    /// The text of a value, for a resource that people or other tools read.
    ///
    /// The format only writes.
    /// It writes the lexical form that the function `STR` returns
    /// ([ValueRef::lexical_form]): a string or an IRI as its text,
    /// a language string without its tag, and any other literal as its lexical form.
    /// A null, a tuple and a map have no lexical form and are written in term syntax.
    /// The text does not say what its value is, so the format reads no cell.
    ///
    /// In JSON, a boolean, a null, a tuple and a map are written in JSON's own form,
    /// and so is a number whose text is a JSON number;
    /// every other value is a string that holds its lexical form.
    Text,
    /// A column that is not read.
    ///
    /// Its cells are never parsed and deliver no value.
    /// The column only counts toward the number of columns in the resource.
    Skip,
}

impl ValueFormat {
    /// The names that [from_name](Self::from_name) accepts, as one comma-separated list.
    pub const NAMES: &str = "int, double, decimal, number, float, bool, string, langstring, iri, \
        datetime, date, time, duration, daytimeduration, yearmonthduration, any, nemo, json, text, \
        skip";

    /// Every format.
    pub const ALL: [Self; 20] = [
        ValueFormat::Any,
        ValueFormat::Nemo,
        ValueFormat::Json,
        ValueFormat::String,
        ValueFormat::Iri,
        ValueFormat::Integer,
        ValueFormat::Double,
        ValueFormat::Decimal,
        ValueFormat::Number,
        ValueFormat::Float,
        ValueFormat::Boolean,
        ValueFormat::LanguageString,
        ValueFormat::DateTime,
        ValueFormat::Date,
        ValueFormat::Time,
        ValueFormat::Duration,
        ValueFormat::DayTimeDuration,
        ValueFormat::YearMonthDuration,
        ValueFormat::Text,
        ValueFormat::Skip,
    ];

    /// Returns the format with the given name, or `None` for an unknown name.
    pub fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "int" => ValueFormat::Integer,
            "double" => ValueFormat::Double,
            "decimal" => ValueFormat::Decimal,
            "number" => ValueFormat::Number,
            "float" => ValueFormat::Float,
            "bool" => ValueFormat::Boolean,
            "string" => ValueFormat::String,
            "langstring" => ValueFormat::LanguageString,
            "iri" => ValueFormat::Iri,
            "datetime" => ValueFormat::DateTime,
            "date" => ValueFormat::Date,
            "time" => ValueFormat::Time,
            "duration" => ValueFormat::Duration,
            "daytimeduration" => ValueFormat::DayTimeDuration,
            "yearmonthduration" => ValueFormat::YearMonthDuration,
            "any" => ValueFormat::Any,
            "nemo" => ValueFormat::Nemo,
            "json" => ValueFormat::Json,
            "text" => ValueFormat::Text,
            "skip" => ValueFormat::Skip,
            _ => return None,
        })
    }

    /// Returns the format's name, which [from_name](Self::from_name) maps back to the format.
    pub fn name(&self) -> &'static str {
        match self {
            ValueFormat::Integer => "int",
            ValueFormat::Double => "double",
            ValueFormat::Decimal => "decimal",
            ValueFormat::Number => "number",
            ValueFormat::Float => "float",
            ValueFormat::Boolean => "bool",
            ValueFormat::String => "string",
            ValueFormat::LanguageString => "langstring",
            ValueFormat::Iri => "iri",
            ValueFormat::DateTime => "datetime",
            ValueFormat::Date => "date",
            ValueFormat::Time => "time",
            ValueFormat::Duration => "duration",
            ValueFormat::DayTimeDuration => "daytimeduration",
            ValueFormat::YearMonthDuration => "yearmonthduration",
            ValueFormat::Any => "any",
            ValueFormat::Nemo => "nemo",
            ValueFormat::Json => "json",
            ValueFormat::Text => "text",
            ValueFormat::Skip => "skip",
        }
    }

    /// Returns the domains of the values the format reads.
    ///
    /// A typed format rejects a cell whose value would be of another domain,
    /// so every value it reads is of these domains.
    pub fn domains(&self) -> DomainSet {
        match self {
            ValueFormat::Any | ValueFormat::Nemo => DomainSet::ANY,
            ValueFormat::Json => DomainSet::STRING
                .union(DomainSet::BOOLEAN)
                .union(DomainSet::INTEGER)
                .union(DomainSet::DOUBLE)
                .union(DomainSet::TUPLE)
                .union(DomainSet::MAP)
                .union(DomainSet::NULL),
            ValueFormat::String => DomainSet::STRING,
            ValueFormat::Iri => DomainSet::IRI,
            ValueFormat::Integer => DomainSet::INTEGER,
            ValueFormat::Double => DomainSet::DOUBLE,
            // An integral decimal is read as an integer.
            ValueFormat::Decimal => DomainSet::EXACT,
            ValueFormat::Number => DomainSet::NUMERIC,
            ValueFormat::Float => DomainSet::FLOAT,
            ValueFormat::Boolean => DomainSet::BOOLEAN,
            ValueFormat::LanguageString => DomainSet::LANGUAGE_STRING,
            ValueFormat::DateTime => DomainSet::DATE_TIME,
            ValueFormat::Date => DomainSet::DATE,
            ValueFormat::Time => DomainSet::TIME,
            ValueFormat::Duration => DomainSet::DURATION,
            ValueFormat::DayTimeDuration => DomainSet::DAY_TIME_DURATION,
            ValueFormat::YearMonthDuration => DomainSet::YEAR_MONTH_DURATION,
            // A skipped column stores nothing, and the text format reads nothing.
            ValueFormat::Text | ValueFormat::Skip => DomainSet::EMPTY,
        }
    }

    /// Returns the XSD datatype whose lexical forms the format reads,
    /// or `None` for a format that reads cells another way.
    fn datatype(&self) -> Option<&'static str> {
        let domain = match self {
            ValueFormat::Integer => ValueDomain::Integer,
            ValueFormat::Double => ValueDomain::Double,
            ValueFormat::Float => ValueDomain::Float,
            ValueFormat::Boolean => ValueDomain::Boolean,
            ValueFormat::DateTime => ValueDomain::DateTime,
            ValueFormat::Date => ValueDomain::Date,
            ValueFormat::Time => ValueDomain::Time,
            ValueFormat::Duration => ValueDomain::Duration,
            ValueFormat::DayTimeDuration => ValueDomain::DayTimeDuration,
            ValueFormat::YearMonthDuration => ValueDomain::YearMonthDuration,
            _ => return None,
        };

        domain.datatype_iri()
    }

    /// Parses one cell, or returns `None` if it does not match the format.
    ///
    /// `null` maps a null label, such as `5` in `_:5`, to the null it names in the cell's
    /// resource.
    /// It is called for each null of a [Nemo](Self::Nemo) or [Any](Self::Any) cell,
    /// and by no other format.
    pub fn parse(&self, cell: &str, null: &mut dyn FnMut(&str) -> DataValue) -> Option<DataValue> {
        self.parse_cell(cell, null).map(ReadValue::into_owned)
    }

    /// Parses one cell as [parse](Self::parse) does,
    /// without copying an IRI or a string that appears in the cell unchanged.
    pub(crate) fn parse_cell<'a>(
        &self,
        cell: &'a str,
        null: &mut dyn FnMut(&str) -> DataValue,
    ) -> Option<ReadValue<'a>> {
        let value = match self {
            // The cell's boundaries delimit a bare name, so a name that a program could not
            // write without angle brackets, such as `9_1_0` or `http://e/a`, is read as well.
            // Whitespace around it is skipped, as around a constant.
            ValueFormat::Any | ValueFormat::Nemo => {
                return ReadValue::from_term_syntax(cell, null).or_else(|| {
                    let name = cell.trim_ascii();
                    (!name.is_empty() && Iri::is_valid(name)).then_some(ReadValue::Iri(name))
                });
            }
            ValueFormat::String => return Some(ReadValue::String(cell)),
            ValueFormat::Iri => return Iri::is_valid(cell).then_some(ReadValue::Iri(cell)),
            ValueFormat::Json | ValueFormat::Text | ValueFormat::Skip => return None,
            ValueFormat::Decimal => DataValue::decimal_from_lexical(cell)?,
            ValueFormat::Number => {
                let integer = ValueFormat::Integer.datatype()?;
                let double = ValueFormat::Double.datatype()?;
                DataValue::typed_literal(integer, cell)
                    .or_else(|| DataValue::decimal_from_lexical(cell))
                    .or_else(|| DataValue::typed_literal(double, cell))?
            }
            // A null is no language string, so none is named here.
            ValueFormat::LanguageString => {
                ReadValue::from_term_syntax(cell, &mut |_| DataValue::null(0))?.into_owned()
            }
            typed => DataValue::typed_literal(typed.datatype()?, cell)?,
        };

        self.domains()
            .contains(value.domain())
            .then_some(ReadValue::Value(value))
    }

    /// Returns whether [Iri](Self::Iri) writes an IRI, which is whether it reads the cell back.
    pub(crate) fn writes_iri(iri: IriRef<'_>) -> bool {
        Iri::is_valid(iri.namespace()) && Iri::is_valid(iri.local())
    }

    /// Returns the text of a value as a cell, or `None` if the value does not fit the format,
    /// as [write_into](Self::write_into) decides.
    pub fn write(&self, value: ValueRef<'_>) -> Option<String> {
        let mut cell = String::new();

        self.write_into(value, &mut cell).then_some(cell)
    }

    /// Appends the text of a value as a cell to `cell`,
    /// and returns whether the value fits the format.
    ///
    /// - [Nemo](Self::Nemo) and [Any](Self::Any) write any value, in term syntax.
    /// - [Text](Self::Text) writes any value, as its lexical form if it has one.
    /// - A typed format writes only values of its own domains,
    ///   as their lexical forms without a datatype.
    ///   [Iri](Self::Iri) writes only an IRI that it reads back, a [valid](Iri::is_valid) one.
    /// - No value fits [Json](Self::Json) or [Skip](Self::Skip).
    ///
    /// Nothing is appended for a value that does not fit.
    pub fn write_into(&self, value: ValueRef<'_>, cell: &mut String) -> bool {
        let written = match (self, value) {
            (ValueFormat::Any | ValueFormat::Nemo, value) => write!(cell, "{value}"),
            (ValueFormat::Text, value) => match value.lexical_form() {
                Some(text) => {
                    cell.push_str(&text);
                    Ok(())
                }
                None => write!(cell, "{value}"),
            },
            (ValueFormat::String, ValueRef::String(text)) => {
                cell.push_str(text);
                Ok(())
            }
            (ValueFormat::Iri, ValueRef::Iri(iri)) if ValueFormat::writes_iri(iri) => {
                write!(cell, "{iri}")
            }
            (ValueFormat::Integer, ValueRef::Number(value)) if value.is_integral() => {
                write!(cell, "{value}")
            }
            (ValueFormat::Double, ValueRef::Number(NumberRef::Double(value))) => {
                write!(cell, "{value}")
            }
            (ValueFormat::Decimal, ValueRef::Number(value))
                if matches!(value.domain(), ValueDomain::Integer | ValueDomain::Decimal) =>
            {
                write!(cell, "{value}")
            }

            // A double is written in exponent form, so that it is not read back as a decimal.
            (ValueFormat::Number, ValueRef::Number(NumberRef::Double(value))) => {
                let value = value.get();
                if value.is_nan() {
                    write!(cell, "NaN")
                } else if value.is_infinite() {
                    write!(cell, "{}", if value > 0.0 { "INF" } else { "-INF" })
                } else {
                    write!(cell, "{value:E}")
                }
            }
            (ValueFormat::Number, ValueRef::Number(value))
                if value.domain() != ValueDomain::Float =>
            {
                write!(cell, "{value}")
            }
            (ValueFormat::Float, ValueRef::Number(NumberRef::Float(value))) => {
                write!(cell, "{value}")
            }
            (ValueFormat::Boolean, ValueRef::Boolean(value)) => write!(cell, "{value}"),
            (ValueFormat::LanguageString, ValueRef::LanguageString(_)) => write!(cell, "{value}"),

            // The canonical lexical form of a temporal value is its `Display`.
            (ValueFormat::DateTime, ValueRef::DateTime(value)) => write!(cell, "{value}"),
            (ValueFormat::Date, ValueRef::Date(value)) => write!(cell, "{value}"),
            (ValueFormat::Time, ValueRef::Time(value)) => write!(cell, "{value}"),
            (
                ValueFormat::Duration
                | ValueFormat::DayTimeDuration
                | ValueFormat::YearMonthDuration,
                ValueRef::Duration(duration),
            ) if self.domains().contains(value.domain()) => write!(cell, "{duration}"),
            _ => return false,
        };
        written.expect("writing to a string does not fail");

        true
    }
}

impl Display for ValueFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The format of one column: how its cells are read and written,
/// and whether the column admits a missing value.
///
/// A column admits a missing value if its format has the marker `?`, as in `int?`.
/// - Read under the marker, a missing value is a null that no label names,
///   so the column also holds nulls.
///   Without the marker, a row with a missing value is skipped and
///   [counted](crate::load::RowCounts::missing).
/// - Written under the marker, a null is a missing value.
///
/// In delimiter-separated values the missing value is the empty cell,
/// so under the marker a value whose cell would be empty has no form
/// ([write_into](Self::write_into)).
/// Without the marker, a format that reads the empty text, as `string` does,
/// reads the empty cell as that value.
///
/// In JSON the missing value is `null` or an absent key.
/// [Any](ValueFormat::Any) and [Json](ValueFormat::Json) read either as a null of its own,
/// with or without the marker, so no row misses a value in their columns.
///
/// In Parquet the missing value is an Arrow null at the top of a column.
/// [Any](ValueFormat::Any) reads it as a null of its own, with or without the marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnFormat {
    /// How a cell that holds a value is read and written.
    pub value: ValueFormat,
    /// Whether the column admits a missing value.
    pub optional: bool,
}

/// What a column's format reads from one cell.
#[derive(Debug)]
pub(crate) enum CellRead<'a> {
    /// The value that the cell holds.
    Value(ReadValue<'a>),
    /// A missing value, which the column admits.
    Missing,
    /// A missing value, which the column does not admit.
    Unadmitted,
    /// A cell that the column's format does not read.
    Malformed,
}

impl ColumnFormat {
    /// The marker of a column that admits a missing value, written after the format's name.
    pub const MARKER: char = '?';

    /// Creates the format of a column that admits no missing value.
    pub const fn new(value: ValueFormat) -> Self {
        Self {
            value,
            optional: false,
        }
    }

    /// Creates the format of a column that admits a missing value.
    pub const fn optional(value: ValueFormat) -> Self {
        Self {
            value,
            optional: true,
        }
    }

    /// Returns the format with the given name, such as `int` or `int?`,
    /// or `None` for an unknown name.
    ///
    /// `skip?` names no format, since a column that is not read has no values to miss.
    pub fn from_name(name: &str) -> Option<Self> {
        match name.strip_suffix(Self::MARKER) {
            Some(name) => ValueFormat::from_name(name)
                .filter(|&value| value != ValueFormat::Skip)
                .map(Self::optional),
            None => ValueFormat::from_name(name).map(Self::new),
        }
    }

    /// Returns the domains of the values that the column holds when it is read:
    /// those of its [value format](ValueFormat::domains), and the nulls if it admits a missing
    /// value.
    pub fn domains(&self) -> DomainSet {
        if self.optional {
            self.value.domains().union(DomainSet::NULL)
        } else {
            self.value.domains()
        }
    }

    /// Reads one cell of a delimiter-separated resource.
    ///
    /// `null` returns the null that a label names in the resource, as for
    /// [ValueFormat::parse].
    pub(crate) fn read<'a>(
        &self,
        cell: &'a str,
        null: &mut dyn FnMut(&str) -> DataValue,
    ) -> CellRead<'a> {
        if cell.is_empty() && self.optional {
            return CellRead::Missing;
        }

        match self.value.parse_cell(cell, null) {
            Some(value) => CellRead::Value(value),
            None if cell.is_empty() => CellRead::Unadmitted,
            None => CellRead::Malformed,
        }
    }

    /// Returns the text of a value as a cell of a delimiter-separated resource,
    /// or `None` if the value has no form in the column,
    /// as [write_into](Self::write_into) decides.
    pub fn write(&self, value: ValueRef<'_>) -> Option<String> {
        let mut cell = String::new();

        self.write_into(value, &mut cell).then_some(cell)
    }

    /// Appends the text of a value as a cell of a delimiter-separated resource to `cell`,
    /// and returns whether the value has a form in the column.
    ///
    /// A column that admits a missing value writes a null as the empty cell.
    /// A value whose cell would be empty, such as the empty string under `string?`,
    /// has no form there, since it would be read back as a missing value.
    /// Nothing is appended for a value without a form.
    pub fn write_into(&self, value: ValueRef<'_>, cell: &mut String) -> bool {
        if !self.optional {
            return self.value.write_into(value, cell);
        }
        if matches!(value, ValueRef::Null(_)) {
            return true;
        }

        let before = cell.len();

        self.value.write_into(value, cell) && cell.len() > before
    }
}

impl From<ValueFormat> for ColumnFormat {
    fn from(value: ValueFormat) -> Self {
        Self::new(value)
    }
}

impl Display for ColumnFormat {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.value.name())?;
        if self.optional {
            write!(f, "{}", Self::MARKER)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nemo_physical::value::TupleValue;

    use super::*;

    /// Reads a cell by a format, with every null read as the null 0.
    fn read(format: ValueFormat, cell: &str) -> Option<DataValue> {
        format.parse(cell, &mut |_| DataValue::null(0))
    }

    /// Every format's name maps back to the format and is among the accepted names,
    /// while `term` and `integer` name no format.
    #[test]
    fn names_round_trip_and_term_names_no_format() {
        for format in ValueFormat::ALL {
            assert_eq!(ValueFormat::from_name(format.name()), Some(format));
            assert!(ValueFormat::NAMES.contains(format.name()));
        }

        assert_eq!(ValueFormat::from_name("term"), None);
        assert_eq!(ValueFormat::from_name("integer"), None);
        assert_eq!(ValueFormat::Integer.to_string(), "int");
    }

    /// A format's name with the marker names the format of a column that admits a missing
    /// value, except for `skip`.
    #[test]
    fn the_marker_names_a_column_that_admits_a_missing_value() {
        let optional = ColumnFormat::from_name("int?").expect("the format exists");
        assert_eq!(optional, ColumnFormat::optional(ValueFormat::Integer));
        assert_eq!(optional.to_string(), "int?");
        assert!(optional.domains().contains(ValueDomain::Null));
        assert!(
            !ColumnFormat::new(ValueFormat::Integer)
                .domains()
                .contains(ValueDomain::Null)
        );

        assert_eq!(
            ColumnFormat::from_name("int"),
            Some(ValueFormat::Integer.into())
        );
        assert_eq!(ColumnFormat::from_name("skip?"), None);
        assert_eq!(ColumnFormat::from_name("int??"), None);
        assert_eq!(ColumnFormat::from_name("?"), None);
    }

    /// The text format writes what `STR` returns, and a value without a lexical form in term
    /// syntax. It reads no cell.
    #[test]
    fn the_text_format_only_writes() {
        let pair = DataValue::tuple(TupleValue::new(vec![
            DataValue::integer(1),
            DataValue::string("a"),
        ]));
        for (value, cell) in [
            (DataValue::string("plain"), "plain"),
            (
                DataValue::iri("http://example.org/a"),
                "http://example.org/a",
            ),
            (
                DataValue::language_string("hallo", "de").expect("valid"),
                "hallo",
            ),
            (DataValue::double(2.5), "2.5"),
            (DataValue::boolean(true), "true"),
            (DataValue::null(7), "_:7"),
            (pair, "(1, \"a\")"),
        ] {
            let written = ValueFormat::Text.write(value.as_ref());
            assert_eq!(written.as_deref(), Some(cell));
        }

        assert_eq!(read(ValueFormat::Text, "plain"), None);
        assert!(ValueFormat::Text.domains().is_empty());
    }

    /// The `json` format holds the values of JSON's own kinds and nulls,
    /// and reads and writes no cell of delimiter-separated values.
    #[test]
    fn the_json_format_holds_json_values_and_no_cells() {
        let domains = ValueFormat::Json.domains();
        for domain in [
            ValueDomain::String,
            ValueDomain::Boolean,
            ValueDomain::Integer,
            ValueDomain::Double,
            ValueDomain::Tuple,
            ValueDomain::Map,
            ValueDomain::Null,
        ] {
            assert!(domains.contains(domain), "{domain:?}");
        }
        for domain in [
            ValueDomain::Iri,
            ValueDomain::Decimal,
            ValueDomain::Float,
            ValueDomain::LanguageString,
            ValueDomain::Date,
            ValueDomain::Other,
        ] {
            assert!(!domains.contains(domain), "{domain:?}");
        }

        for cell in ["1", "\"a\"", "[1]"] {
            assert_eq!(read(ValueFormat::Json, cell), None, "cell {cell:?}");
        }
        assert_eq!(
            ValueFormat::Json.write(DataValue::integer(1).as_ref()),
            None
        );
    }

    /// The `nemo` format writes a value in term syntax and reads it back,
    /// reads any other text that an IRI can hold as that IRI, and reads no other cell.
    #[test]
    fn nemo_cells_hold_one_constant_in_term_syntax() {
        let pair = DataValue::tuple(TupleValue::new(vec![
            DataValue::integer(1),
            DataValue::string("a"),
        ]));
        for (value, cell) in [
            (DataValue::iri("alice"), "alice"),
            (
                DataValue::iri("http://example.org/a"),
                "<http://example.org/a>",
            ),
            (DataValue::iri("42"), "<42>"),
            (DataValue::string("plain"), "\"plain\""),
            (DataValue::integer(42), "42"),
            (DataValue::double(2.5), "2.5d"),
            (DataValue::boolean(true), "true"),
            (DataValue::null(0), "_:0"),
            (pair, "(1, \"a\")"),
        ] {
            let written = ValueFormat::Nemo.write(value.as_ref());
            assert_eq!(written.as_deref(), Some(cell));
            assert_eq!(read(ValueFormat::Nemo, cell), Some(value), "cell {cell:?}");
        }

        // Any other text that an IRI can hold is a bare name. A prefixed name is not
        // expanded, since a cell has no declarations.
        for (cell, iri) in [
            ("9_1_0", "9_1_0"),
            (" 9_1_0 ", "9_1_0"),
            ("http://example.org/a", "http://example.org/a"),
            ("ex:a", "ex:a"),
        ] {
            assert_eq!(
                read(ValueFormat::Nemo, cell),
                Some(DataValue::iri(iri)),
                "cell {cell:?}"
            );
        }

        // A text with spaces needs its quotes, and a broken IRI or string is no name.
        for cell in ["", " ", "Alice Smith", "1 + 2", "<http://e/a", "\"open"] {
            assert_eq!(read(ValueFormat::Nemo, cell), None, "cell {cell:?}");
        }
    }

    /// The IRI format reads the cell as it is, if it is a valid IRI.
    #[test]
    fn the_iri_format_reads_only_valid_iris() {
        let iri = |text: &str| Some(DataValue::iri(text));
        assert_eq!(read(ValueFormat::Iri, "http://e/a"), iri("http://e/a"));
        assert_eq!(read(ValueFormat::Iri, "a{b}"), None);
        assert_eq!(read(ValueFormat::Iri, "<http://e/a>"), None);
    }

    /// The IRI format writes only an IRI that it reads back, and appends nothing for another.
    #[test]
    fn the_iri_format_writes_only_valid_iris() {
        let valid = DataValue::iri("http://example.org/a");
        assert_eq!(
            ValueFormat::Iri.write(valid.as_ref()).as_deref(),
            Some("http://example.org/a")
        );

        let mut cell = "earlier".to_owned();
        let invalid = DataValue::iri("a\"b");
        assert!(!ValueFormat::Iri.write_into(invalid.as_ref(), &mut cell));
        assert_eq!(cell, "earlier");
    }

    /// A typed format reads every lexical form of its type, canonical or not,
    /// and nothing else.
    #[test]
    fn typed_formats_parse_leniently() {
        assert_eq!(
            read(ValueFormat::Integer, "42"),
            Some(DataValue::integer(42))
        );
        assert_eq!(read(ValueFormat::Integer, "abc"), None);
        assert_eq!(
            read(ValueFormat::Double, "2.5"),
            Some(DataValue::double(2.5))
        );
        assert!(read(ValueFormat::Double, "NaN").is_some());
        assert_eq!(
            read(ValueFormat::Double, "-INF"),
            Some(DataValue::double(f64::NEG_INFINITY))
        );

        // Only XSD's spellings of the special values are read, and surrounding whitespace is
        // rejected.
        for cell in ["inf", "nan", "Infinity", " 2.5"] {
            assert_eq!(read(ValueFormat::Double, cell), None, "cell {cell:?}");
        }

        // A typed column stores values, not lexical forms, so a
        // non-canonical lexical form is normalized rather than rejected.
        assert_eq!(
            read(ValueFormat::Decimal, "1.50"),
            Some(DataValue::decimal(15, -1).expect("representable"))
        );
        assert_eq!(read(ValueFormat::Decimal, "x"), None);

        // Strings and IRIs are read verbatim, not as numbers.
        assert_eq!(read(ValueFormat::String, "5"), Some(DataValue::string("5")));
        assert_eq!(
            read(ValueFormat::Iri, "http://example.org/a"),
            Some(DataValue::iri("http://example.org/a"))
        );
    }

    /// Every scalar type has a format that reads its lexical forms and rejects other text.
    #[test]
    fn every_scalar_type_has_a_strict_reading() {
        assert_eq!(
            read(ValueFormat::Boolean, "true"),
            Some(DataValue::boolean(true))
        );
        assert_eq!(
            read(ValueFormat::Boolean, "0"),
            Some(DataValue::boolean(false))
        );
        assert_eq!(read(ValueFormat::Boolean, "yes"), None);
        assert_eq!(
            read(ValueFormat::Float, "1.5").map(|value| value.domain()),
            Some(ValueDomain::Float)
        );
        for (format, cell, domain) in [
            (
                ValueFormat::DateTime,
                "2026-10-18T12:00:00Z",
                ValueDomain::DateTime,
            ),
            (ValueFormat::Date, "2026-10-18", ValueDomain::Date),
            (ValueFormat::Time, "12:00:00", ValueDomain::Time),
            (ValueFormat::Duration, "P1Y1D", ValueDomain::Duration),
            (
                ValueFormat::DayTimeDuration,
                "PT1H",
                ValueDomain::DayTimeDuration,
            ),
            (
                ValueFormat::YearMonthDuration,
                "P1Y",
                ValueDomain::YearMonthDuration,
            ),
        ] {
            assert_eq!(
                read(format, cell).map(|value| value.domain()),
                Some(domain),
                "{format} reads {cell}"
            );
            assert_eq!(read(format, "x"), None, "{format} rejects x");
        }

        // The zero duration is a dayTimeDuration, never a yearMonthDuration.
        assert_eq!(read(ValueFormat::YearMonthDuration, "P0M"), None);

        // A number is an integer, a decimal, or a double, as it is written.
        assert_eq!(read(ValueFormat::Number, "5"), Some(DataValue::integer(5)));
        assert_eq!(
            read(ValueFormat::Number, "1.5").map(|value| value.domain()),
            Some(ValueDomain::Decimal)
        );
        assert_eq!(
            read(ValueFormat::Number, "1.5E0").map(|value| value.domain()),
            Some(ValueDomain::Double)
        );
        assert_eq!(read(ValueFormat::Number, "five"), None);

        // The language string format reads a language-tagged string, and nothing else.
        assert_eq!(
            read(ValueFormat::LanguageString, "\"hello\"@en").map(|value| value.domain()),
            Some(ValueDomain::LanguageString)
        );
        assert_eq!(read(ValueFormat::LanguageString, "\"hello\""), None);
        assert_eq!(read(ValueFormat::LanguageString, "hello"), None);
    }

    /// Writing a value that a format has read gives a cell that the format reads back as that
    /// value.
    #[test]
    fn a_reading_reads_back_what_it_writes() {
        for (format, cell) in [
            (ValueFormat::Boolean, "true"),
            (ValueFormat::Float, "1.5"),
            (ValueFormat::DateTime, "2026-10-18T12:00:00Z"),
            (ValueFormat::Date, "2026-10-18"),
            (ValueFormat::Time, "12:00:00"),
            (ValueFormat::Duration, "P1Y1D"),
            (ValueFormat::DayTimeDuration, "PT1H"),
            (ValueFormat::YearMonthDuration, "P1Y"),
            (ValueFormat::Number, "1.5"),
            (ValueFormat::Number, "2.5E0"),
            (ValueFormat::Number, "1E300"),
            (ValueFormat::Number, "-0E0"),
            (ValueFormat::Number, "INF"),
            (ValueFormat::Number, "NaN"),
            (ValueFormat::Number, "123456789012345678901"),
            (ValueFormat::LanguageString, "\"hello\"@en"),
        ] {
            let value = read(format, cell).expect("the cell reads");
            let written = format.write(value.as_ref()).expect("the value writes");
            assert_eq!(
                read(format, &written),
                Some(value),
                "{format} through {written}"
            );
        }
    }
}
