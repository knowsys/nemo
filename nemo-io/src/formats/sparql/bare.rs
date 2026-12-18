//! Reading the values that QLever writes into SPARQL TSV without quotes or datatype.
//!
//! QLever writes the values it stores inline in their bare lexical form:
//! dates, durations, points and the special doubles, such as `2024-03-01`, `PT1H`,
//! `POINT(13.737262 51.050409)` and `NaN`.
//! No such cell is a term in SPARQL TSV, so reading it changes nothing for an endpoint that
//! writes the format as specified.
//! A year without a timezone, as in `2024`, is read as the integer that it also spells.

use nemo_physical::value::{DataValue, ValueDomain};

/// The datatype of years.
const G_YEAR: &str = "http://www.w3.org/2001/XMLSchema#gYear";
/// The datatype of months of a year.
const G_YEAR_MONTH: &str = "http://www.w3.org/2001/XMLSchema#gYearMonth";
/// The datatype of geometries in GeoSPARQL's Well-Known Text.
const WKT_LITERAL: &str = "http://www.opengis.net/ont/geosparql#wktLiteral";

/// Returns the value of a cell in one of QLever's bare forms, or `None` for any other cell.
///
/// - `INF`, `-INF` and `NaN` are doubles.
/// - `POINT(lon lat)` with two decimal numbers is a `geo:wktLiteral`.
/// - A cell that starts with `P` or `-P` is an `xsd:dayTimeDuration`.
/// - A date is an `xsd:dateTime` if it has a time, and otherwise an `xsd:date`,
///   an `xsd:gYearMonth`, or an `xsd:gYear` if it has a timezone.
///
/// The lexical form must be valid for its datatype.
pub(super) fn value(cell: &str) -> Option<DataValue> {
    match cell {
        "INF" => Some(DataValue::double(f64::INFINITY)),
        "-INF" => Some(DataValue::double(f64::NEG_INFINITY)),
        "NaN" => Some(DataValue::double(f64::NAN)),
        _ if cell.starts_with("POINT(") => point(cell),
        _ if cell.starts_with('P') || cell.starts_with("-P") => {
            DataValue::typed_literal(ValueDomain::DayTimeDuration.datatype_iri()?, cell)
        }
        _ => date(cell),
    }
}

/// Returns the `geo:wktLiteral` of a point written as `POINT(lon lat)`,
/// or `None` if the coordinates are not two decimal numbers.
fn point(cell: &str) -> Option<DataValue> {
    let (longitude, latitude) = cell
        .strip_prefix("POINT(")?
        .strip_suffix(')')?
        .split_once(' ')?;

    (is_decimal(longitude) && is_decimal(latitude))
        .then(|| DataValue::typed_literal(WKT_LITERAL, cell))
        .flatten()
}

/// Returns whether a text is a decimal number: an optional minus, digits,
/// and an optional fraction.
fn is_decimal(text: &str) -> bool {
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, "0"));
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit());

    digits(whole) && digits(fraction)
}

/// Returns the value of a bare date, or `None` for a cell that is not one.
///
/// A date starts with a year of at least four digits, after an optional minus.
/// A year of more than four digits starts with a digit other than zero.
fn date(cell: &str) -> Option<DataValue> {
    // An ASCII cell can be cut at any byte.
    if !cell.is_ascii() {
        return None;
    }

    let unsigned = cell.strip_prefix('-').unwrap_or(cell);
    let year = unsigned.bytes().take_while(u8::is_ascii_digit).count();
    if year < 4 || (year > 4 && unsigned.starts_with('0')) {
        return None;
    }

    let rest = &unsigned[year..];
    if rest.contains('T') {
        return DataValue::typed_literal(ValueDomain::DateTime.datatype_iri()?, cell);
    }

    // gYear and gYearMonth have no value of their own, so their lexical forms are checked here.
    let (month_and_day, zoned) = match rest.strip_suffix('Z') {
        Some(rest) => (rest, true),
        None => match rest.len().checked_sub(6).map(|start| rest.split_at(start)) {
            Some((rest, zone)) if is_offset(zone) => (rest, true),
            _ => (rest, false),
        },
    };
    match month_and_day.len() {
        0 if zoned => DataValue::typed_literal(G_YEAR, cell),
        3 if is_month(month_and_day) => DataValue::typed_literal(G_YEAR_MONTH, cell),
        6 => DataValue::typed_literal(ValueDomain::Date.datatype_iri()?, cell),
        _ => None,
    }
}

/// Returns whether an ASCII text is a month after its hyphen, from `-01` to `-12`.
fn is_month(text: &str) -> bool {
    text.strip_prefix('-')
        .and_then(two_digits)
        .is_some_and(|month| (1..=12).contains(&month))
}

/// Returns whether an ASCII text of six bytes is a timezone offset from `-14:00` to `+14:00`,
/// as in `+05:30`.
fn is_offset(text: &str) -> bool {
    let (sign, rest) = text.split_at(1);
    let Some((hours, minutes)) = rest.split_once(':') else {
        return false;
    };
    let (Some(hours), Some(minutes)) = (two_digits(hours), two_digits(minutes)) else {
        return false;
    };

    matches!(sign, "+" | "-") && minutes < 60 && (hours < 14 || (hours, minutes) == (14, 0))
}

/// Returns the number that a text of exactly two ASCII digits spells.
fn two_digits(text: &str) -> Option<u8> {
    match text.as_bytes() {
        [tens @ b'0'..=b'9', ones @ b'0'..=b'9'] => Some((tens - b'0') * 10 + (ones - b'0')),
        _ => None,
    }
}

#[cfg(test)]
mod tests;
