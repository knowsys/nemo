//! The mapping between JSON values and Nemo's values, which the [module](crate::json)
//! describes.
//!
//! Under `any` and `json`, [term] reads and [write_term] writes a JSON value of its own kind,
//! and [tagged] reads the tagged objects of `any`.
//! `text` writes with [write_text].
//! Every other format reads the [text] of a string, a number or a boolean as a cell of
//! delimiter-separated values, and [write] writes the text of such a cell.

use std::fmt::Write;

use nemo_physical::value::{DataValue, MapValue, NumberRef, TupleValue, ValueDomain, ValueRef};

use crate::value_format::{ColumnFormat, ValueFormat};

use super::parse::Json;

/// What a column's format reads from one cell of a record.
#[derive(Debug)]
pub(super) enum JsonCell {
    /// The value that the cell holds.
    Value(DataValue),
    /// A missing value, which the column admits.
    Missing,
    /// A missing value, which the column does not admit.
    Unadmitted,
    /// A JSON value that the column's format does not read.
    Malformed,
}

/// Reads one cell of a record by its column's format.
///
/// `cell` is `None` for a key that the record does not have, which is read as `null` is:
/// as a null under `any` and `json`, and as a missing value under every other format.
/// `null` returns the null that a label names in the document, and a new null for `None`.
pub(super) fn read(
    cell: Option<&Json<'_>>,
    format: ColumnFormat,
    null: &mut dyn FnMut(Option<&str>) -> DataValue,
) -> JsonCell {
    let cell = cell.unwrap_or(&Json::Null);
    let value = match format.value {
        ValueFormat::Any => term(cell, true, null),
        ValueFormat::Json => term(cell, false, null),
        _ if matches!(cell, Json::Null) => {
            return if format.optional {
                JsonCell::Missing
            } else {
                JsonCell::Unadmitted
            };
        }
        other => text(cell).and_then(|text| other.parse(text, &mut |label| null(Some(label)))),
    };

    match value {
        Some(value) => JsonCell::Value(value),
        None => JsonCell::Malformed,
    }
}

/// Returns the text that a format other than `any` and `json` reads from a JSON value:
/// the content of a string, or the spelling of a number or a boolean as it is written.
///
/// An array, an object and `null` have no such text.
fn text<'a>(cell: &'a Json<'_>) -> Option<&'a str> {
    match cell {
        Json::String(text) => Some(text.as_ref()),
        Json::Number(text) => Some(*text),
        Json::Boolean(true) => Some("true"),
        Json::Boolean(false) => Some("false"),
        Json::Null | Json::Array(_) | Json::Object(_) => None,
    }
}

/// Reads a JSON value as the value of its own kind, or returns `None` for a value that is not
/// read: a number beyond the doubles, and an object with a repeated key.
///
/// With `tags`, as under `any`, an object with a key that starts with `@` is one of the tagged
/// forms, and is not read if it is none.
/// Without them, as under `json`, every object is a map.
fn term(
    cell: &Json<'_>,
    tags: bool,
    null: &mut dyn FnMut(Option<&str>) -> DataValue,
) -> Option<DataValue> {
    match cell {
        Json::Null => Some(null(None)),
        Json::Boolean(value) => Some(DataValue::boolean(*value)),
        Json::Number(text) if text.contains(['.', 'e', 'E']) => text
            .parse::<f64>()
            .ok()
            .filter(|value| value.is_finite())
            .map(DataValue::double),
        Json::Number(text) => DataValue::decimal_from_lexical(text),
        Json::String(text) => Some(DataValue::string(text.as_ref())),
        Json::Array(elements) => {
            let elements = terms(elements, tags, null)?;

            Some(DataValue::tuple(TupleValue::new(elements)))
        }
        Json::Object(members) if tags && members.iter().any(|(key, _)| key.starts_with('@')) => {
            tagged(cell, members.len(), null)
        }
        Json::Object(members) => {
            let pairs = members
                .iter()
                .map(|(key, value)| {
                    Some((DataValue::string(key.as_ref()), term(value, tags, null)?))
                })
                .collect::<Option<Vec<_>>>()?;

            MapValue::new(pairs).map(DataValue::map)
        }
    }
}

/// Reads each JSON value of a list as [term] does.
fn terms(
    cells: &[Json<'_>],
    tags: bool,
    null: &mut dyn FnMut(Option<&str>) -> DataValue,
) -> Option<Vec<DataValue>> {
    cells.iter().map(|cell| term(cell, tags, null)).collect()
}

/// Reads an object with `members` members, of which at least one has a key that starts with
/// `@`.
///
/// The object is one of the tagged forms, with exactly the keys of that form.
fn tagged(
    object: &Json<'_>,
    members: usize,
    null: &mut dyn FnMut(Option<&str>) -> DataValue,
) -> Option<DataValue> {
    let string = |key: &str| match object.member(key) {
        Some(Json::String(text)) => Some(text.as_ref()),
        _ => None,
    };
    let label = string("@label");
    let labeled = members == 1 + usize::from(label.is_some());

    if let Some(iri) = string("@iri").filter(|_| members == 1) {
        return Some(DataValue::iri(iri));
    }
    if let Some(label) = object.member("@null").filter(|_| members == 1) {
        return match label {
            Json::Number(label) => Some(null(Some(label))),
            Json::String(label) => Some(null(Some(label))),
            _ => None,
        };
    }
    if let (Some(text), Some(language), 2) = (string("@langstring"), string("@language"), members) {
        return DataValue::language_string(text, language);
    }
    if let (Some(lexical), Some(datatype), 2) = (string("@literal"), string("@datatype"), members) {
        return DataValue::typed_literal(datatype, lexical);
    }
    if let Some(Json::Array(elements)) = object.member("@tuple").filter(|_| labeled) {
        let elements = terms(elements, true, null)?;

        return Some(DataValue::tuple(match label {
            Some(label) => TupleValue::labeled(label, elements),
            None => TupleValue::new(elements),
        }));
    }
    if let Some(Json::Array(pairs)) = object.member("@map").filter(|_| labeled) {
        let pairs = pairs
            .iter()
            .map(|pair| match pair {
                Json::Array(pair) if pair.len() == 2 => {
                    Some((term(&pair[0], true, null)?, term(&pair[1], true, null)?))
                }
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        let map = match label {
            Some(label) => MapValue::labeled(label, pairs),
            None => MapValue::new(pairs),
        };

        return map.map(DataValue::map);
    }

    // Any other tag is the name of a format, with the value's bare form as a string.
    let Json::Object(pairs) = object else {
        return None;
    };
    let [(tag, Json::String(lexical))] = pairs.as_slice() else {
        return None;
    };
    let format = ValueFormat::from_name(tag.strip_prefix('@')?)?;
    let typed = !matches!(
        format,
        ValueFormat::Any
            | ValueFormat::Nemo
            | ValueFormat::Json
            | ValueFormat::Text
            | ValueFormat::Skip
            | ValueFormat::LanguageString
    );

    typed
        .then(|| format.parse(lexical, &mut |_| DataValue::null(0)))
        .flatten()
}

/// Appends the JSON form of a value in a column of the given format to `out`,
/// and returns whether the value has a form in the column.
///
/// A column that admits a missing value writes a null as `null`.
/// Nothing is appended for a value without a form.
pub(super) fn write(value: ValueRef<'_>, format: ColumnFormat, out: &mut String) -> bool {
    if format.optional && matches!(value, ValueRef::Null(_)) {
        out.push_str("null");
        return true;
    }

    let start = out.len();
    let fits = match format.value {
        ValueFormat::Any => write_term(value, true, out),
        ValueFormat::Json => write_term(value, false, out),
        ValueFormat::Text => {
            write_text(value, out);
            true
        }
        ValueFormat::Boolean => match value {
            ValueRef::Boolean(value) => {
                out.push_str(if value { "true" } else { "false" });
                true
            }
            _ => false,
        },

        // A number is written bare where its text is a JSON number, and as a string otherwise,
        // as `INF` is.
        ValueFormat::Integer
        | ValueFormat::Double
        | ValueFormat::Decimal
        | ValueFormat::Number
        | ValueFormat::Float => {
            let fits = format.value.write_into(value, out);
            if fits && !is_number(&out[start..]) {
                let text = out.split_off(start);
                write_string(&text, out);
            }

            fits
        }
        ValueFormat::Skip => false,

        // Every other format writes a string that holds the text of its cell.
        other => {
            let mut text = String::new();
            let fits = other.write_into(value, &mut text);
            if fits {
                write_string(&text, out);
            }

            fits
        }
    };

    if !fits {
        out.truncate(start);
    }

    fits
}

/// Returns whether a text is a JSON number: digits with an optional sign, fraction and
/// exponent, without a leading `+` and without leading zeros.
fn is_number(text: &str) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exponent) = match unsigned.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (unsigned, None),
    };
    let (whole, fraction) = match mantissa.split_once('.') {
        Some((whole, fraction)) => (whole, Some(fraction)),
        None => (mantissa, None),
    };
    let digits = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());

    digits(whole)
        && (whole == "0" || !whole.starts_with('0'))
        && fraction.is_none_or(digits)
        && exponent
            .is_none_or(|exponent| digits(exponent.strip_prefix(['+', '-']).unwrap_or(exponent)))
}

/// Appends the JSON form of a value under `any` (with `tags`) or under `json` (without them),
/// and returns whether the value has one.
///
/// Both write a value of one of JSON's own kinds as that kind,
/// except that under `any` a null and a map with a key that starts with `@` are tagged objects,
/// as every value of another kind is.
/// Under `json`, a value of another kind has no form,
/// and a part of an enclosing value may have been appended before it is met.
fn write_term(value: ValueRef<'_>, tags: bool, out: &mut String) -> bool {
    let tagged = |tag: &str, format: ValueFormat, out: &mut String| {
        let mut lexical = String::new();
        format.write_into(value, &mut lexical);
        write!(out, "{{\"@{tag}\": ").expect("writing to a string does not fail");
        write_string(&lexical, out);
        out.push('}');
    };
    let element = |element, out: &mut String| write_term(element, tags, out);

    match value {
        ValueRef::String(text) => write_string(text, out),
        ValueRef::Boolean(value) => out.push_str(if value { "true" } else { "false" }),
        ValueRef::Number(number) if number.domain() == ValueDomain::Integer => {
            write!(out, "{number}").expect("writing to a string does not fail");
        }

        // A double has a fraction or an exponent, which distinguishes it from an integer.
        ValueRef::Number(NumberRef::Double(double)) if double.is_finite() => {
            write!(out, "{:?}", double.get()).expect("writing to a string does not fail");
        }
        ValueRef::Null(_) if !tags => out.push_str("null"),
        ValueRef::Tuple(tuple) if tuple.label().is_none() => {
            return write_array(tuple.elements(), out, element);
        }

        // An object has the keys of a map only if they are strings, which under `any` are
        // no tags.
        ValueRef::Map(map)
            if map.label().is_none()
                && map.pairs().all(|(key, _)| {
                    matches!(key, ValueRef::String(key) if !(tags && key.starts_with('@')))
                }) =>
        {
            out.push('{');
            for (index, (key, value)) in map.pairs().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }

                write_term(key, tags, out);
                out.push_str(": ");
                if !write_term(value, tags, out) {
                    return false;
                }
            }
            out.push('}');
        }
        _ if !tags => return false,

        ValueRef::Number(NumberRef::Double(_)) => tagged("double", ValueFormat::Double, out),
        ValueRef::Number(NumberRef::Float(_)) => tagged("float", ValueFormat::Float, out),
        ValueRef::Number(_) => tagged("decimal", ValueFormat::Decimal, out),
        // Every text is read as an IRI, so the text of every IRI is written.
        ValueRef::Iri(_) => tagged("iri", ValueFormat::Text, out),
        ValueRef::DateTime(_) => tagged("datetime", ValueFormat::DateTime, out),
        ValueRef::Date(_) => tagged("date", ValueFormat::Date, out),
        ValueRef::Time(_) => tagged("time", ValueFormat::Time, out),
        ValueRef::Duration(_) => tagged("duration", ValueFormat::Duration, out),
        ValueRef::LanguageString(value) => {
            out.push_str("{\"@langstring\": ");
            write_string(value.text(), out);
            out.push_str(", \"@language\": ");
            write_string(value.language(), out);
            out.push('}');
        }
        ValueRef::Other(literal) => {
            out.push_str("{\"@literal\": ");
            write_string(literal.lexical(), out);
            out.push_str(", \"@datatype\": ");
            write_string(literal.datatype(), out);
            out.push('}');
        }
        ValueRef::Null(_) => {
            let number = value.null_number().unwrap_or_default();
            write!(out, "{{\"@null\": {number}}}").expect("writing to a string does not fail");
        }
        ValueRef::Tuple(tuple) => {
            out.push_str("{\"@tuple\": ");
            write_array(tuple.elements(), out, element);
            if let Some(label) = tuple.label() {
                out.push_str(", \"@label\": ");
                write_string(label, out);
            }
            out.push('}');
        }
        ValueRef::Map(map) => {
            out.push_str("{\"@map\": [");
            for (index, (key, value)) in map.pairs().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }

                out.push('[');
                write_term(key, true, out);
                out.push_str(", ");
                write_term(value, true, out);
                out.push(']');
            }
            out.push(']');
            if let Some(label) = map.label() {
                out.push_str(", \"@label\": ");
                write_string(label, out);
            }
            out.push('}');
        }
        ValueRef::Triple(_) => todo!(),
    }

    true
}

/// Appends a value in the form that `text` writes.
///
/// A number whose text is a JSON number, a boolean and a null are written as JSON writes them,
/// a tuple as an array and a map as an object, without their labels,
/// with the text of each key as a string.
/// Every other value is a string that holds its lexical form.
fn write_text(value: ValueRef<'_>, out: &mut String) {
    let lexical = |value| {
        let mut text = String::new();
        ValueFormat::Text.write_into(value, &mut text);

        text
    };

    match value {
        ValueRef::Boolean(value) => out.push_str(if value { "true" } else { "false" }),
        ValueRef::Null(_) => out.push_str("null"),
        ValueRef::Tuple(tuple) => {
            write_array(tuple.elements(), out, |element, out| {
                write_text(element, out);
                true
            });
        }
        ValueRef::Map(map) => {
            out.push('{');
            for (index, (key, value)) in map.pairs().enumerate() {
                if index > 0 {
                    out.push_str(", ");
                }

                write_string(&lexical(key), out);
                out.push_str(": ");
                write_text(value, out);
            }
            out.push('}');
        }
        other => {
            let text = lexical(other);
            if matches!(other, ValueRef::Number(_)) && is_number(&text) {
                out.push_str(&text);
            } else {
                write_string(&text, out);
            }
        }
    }
}

/// Appends an array of values, each appended by `element`,
/// and returns whether `element` appended each of them.
fn write_array<'a>(
    elements: impl Iterator<Item = ValueRef<'a>>,
    out: &mut String,
    mut element: impl FnMut(ValueRef<'a>, &mut String) -> bool,
) -> bool {
    out.push('[');
    for (index, value) in elements.enumerate() {
        if index > 0 {
            out.push_str(", ");
        }
        if !element(value, out) {
            return false;
        }
    }
    out.push(']');

    true
}

/// Appends a text as a JSON string, with the quote, the backslash and the control characters
/// escaped.
pub(crate) fn write_string(text: &str, out: &mut String) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            control if u32::from(control) < 0x20 => {
                write!(out, "\\u{:04x}", u32::from(control))
                    .expect("writing to a string does not fail");
            }
            other => out.push(other),
        }
    }
    out.push('"');
}
