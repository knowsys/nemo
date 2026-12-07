//! This module defines functions on string.

use num::ToPrimitive;

use crate::{
    datatypes::StorageTypeName,
    datavalues::{AnyDataValue, DataValue, syntax::encodings},
};

use super::{FunctionTypePropagation, UnaryFunction};

/// Parse a string as a 64-bit integer.
///
/// Handles decimal numbers as well as binary (`0b`), octal (`0o`) and hexadecimal (`0x`)
/// encodings. An encoding prefix must be followed by at least one digit.
///
/// Returns `None` if the string is not a valid integer in any of these formats
/// or if the value does not fit into 64 bits.
fn parse_integer_string(lexical_value: &str) -> Option<i64> {
    // Use `strip_prefix` rather than slicing by byte position,
    // since the string may start with multi-byte characters.
    let (digits, radix) = if let Some(digits) = lexical_value.strip_prefix(encodings::BIN) {
        (digits, 2)
    } else if let Some(digits) = lexical_value.strip_prefix(encodings::OCT) {
        (digits, 8)
    } else if let Some(digits) = lexical_value.strip_prefix(encodings::HEX) {
        (digits, 16)
    } else {
        return lexical_value.parse::<i64>().ok();
    };

    // `from_str_radix` would also accept a sign after the prefix, as in `0x-1`
    if digits.starts_with(['+', '-']) {
        return None;
    }

    i64::from_str_radix(digits, radix).ok()
}

/// Casting of values into 64-bit integers
///
/// Returns an integer number representing its input
/// as close as possible.
///
/// This operation is defined for
///   * signed 64-bit integers
///   * unsigned integers that can be represented in 63 bits
///   * floating point numbers that don't contain a fractional part
///   * booleans
///   * strings
///   * other
///
/// Returns `None` when called on values outside the range described above
/// or if the value cannot be converted to an integer.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CastingIntoInteger64;
impl UnaryFunction for CastingIntoInteger64 {
    fn evaluate(&self, parameter: AnyDataValue) -> Option<AnyDataValue> {
        match parameter.value_domain() {
            crate::datavalues::ValueDomain::Tuple
            | crate::datavalues::ValueDomain::Map
            | crate::datavalues::ValueDomain::Null
            | crate::datavalues::ValueDomain::Iri
            | crate::datavalues::ValueDomain::LanguageTaggedString => None,
            crate::datavalues::ValueDomain::PlainString | crate::datavalues::ValueDomain::Other => {
                let result = parse_integer_string(&parameter.lexical_value())?;
                Some(AnyDataValue::new_integer_from_i64(result))
            }
            crate::datavalues::ValueDomain::Float => {
                let value = parameter.to_f32_unchecked();
                if value.round() == value {
                    value.to_i64().map(AnyDataValue::new_integer_from_i64)
                } else {
                    None
                }
            }
            crate::datavalues::ValueDomain::Double => {
                let value = parameter.to_f64_unchecked();
                if value.round() == value {
                    value.to_i64().map(AnyDataValue::new_integer_from_i64)
                } else {
                    None
                }
            }
            crate::datavalues::ValueDomain::Boolean => {
                if parameter.to_boolean_unchecked() {
                    Some(AnyDataValue::new_integer_from_i64(1))
                } else {
                    Some(AnyDataValue::new_integer_from_i64(0))
                }
            }
            crate::datavalues::ValueDomain::UnsignedLong => None,
            crate::datavalues::ValueDomain::NonNegativeLong
            | crate::datavalues::ValueDomain::UnsignedInt
            | crate::datavalues::ValueDomain::NonNegativeInt
            | crate::datavalues::ValueDomain::Long
            | crate::datavalues::ValueDomain::Int => Some(parameter),
        }
    }

    fn type_propagation(&self) -> FunctionTypePropagation {
        FunctionTypePropagation::KnownOutput(StorageTypeName::Int64.bitset())
    }
}

/// Casting of a value into a 32bit floating point number
///
/// Returns a 32-bit floating point number representing its input
/// as close as possible.
///
/// This operation is defined for:
///   * 32bit floating point numbers
///   * all integers
///   * 64bit floating point numbers
///   * strings
///   * other
///
/// Returns `None` when called on values outside the range described above
/// or if value cannot be converted into a 32-bit float.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CastingIntoFloat;
impl UnaryFunction for CastingIntoFloat {
    fn evaluate(&self, parameter: AnyDataValue) -> Option<AnyDataValue> {
        match parameter.value_domain() {
            crate::datavalues::ValueDomain::Tuple
            | crate::datavalues::ValueDomain::Map
            | crate::datavalues::ValueDomain::Null
            | crate::datavalues::ValueDomain::LanguageTaggedString
            | crate::datavalues::ValueDomain::Iri
            | crate::datavalues::ValueDomain::Boolean => None,
            crate::datavalues::ValueDomain::PlainString | crate::datavalues::ValueDomain::Other => {
                // TODO: This is uses rusts string to float implementation and not ours
                let result = parameter.lexical_value().parse::<f32>().ok()?;

                Some(AnyDataValue::new_float_from_f32(result).ok()?)
            }
            crate::datavalues::ValueDomain::Float => Some(parameter),
            crate::datavalues::ValueDomain::Double =>
            {
                #[allow(clippy::cast_possible_truncation)]
                AnyDataValue::new_float_from_f32(parameter.to_f64_unchecked() as f32).ok()
            }
            crate::datavalues::ValueDomain::UnsignedLong => Some(
                AnyDataValue::new_float_from_f32(parameter.to_u64_unchecked() as f32)
                    .expect("resulting float must be finite"),
            ),
            crate::datavalues::ValueDomain::NonNegativeLong
            | crate::datavalues::ValueDomain::UnsignedInt
            | crate::datavalues::ValueDomain::NonNegativeInt
            | crate::datavalues::ValueDomain::Long
            | crate::datavalues::ValueDomain::Int => Some(
                AnyDataValue::new_float_from_f32(parameter.to_i64_unchecked() as f32)
                    .expect("resulting float must be finite"),
            ),
        }
    }

    fn type_propagation(&self) -> FunctionTypePropagation {
        FunctionTypePropagation::KnownOutput(StorageTypeName::Float.bitset())
    }
}

/// Casting of a value into a 64-bit floating point number
///
/// Returns a 64-bit floating point number representing its input
/// as close as possible.
///
/// This operation is defined for:
///   * 64bit floating point numbers
///   * all integers
///   * 32-bit floating point numbers
///   * strings
///   * other
///
/// Returns `None` when called on values outside the range described above
/// or if value cannot be converted into a 64-bit float.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CastingIntoDouble;
impl UnaryFunction for CastingIntoDouble {
    fn evaluate(&self, parameter: AnyDataValue) -> Option<AnyDataValue> {
        match parameter.value_domain() {
            crate::datavalues::ValueDomain::Tuple
            | crate::datavalues::ValueDomain::Map
            | crate::datavalues::ValueDomain::Null
            | crate::datavalues::ValueDomain::LanguageTaggedString
            | crate::datavalues::ValueDomain::Iri
            | crate::datavalues::ValueDomain::Boolean => None,
            crate::datavalues::ValueDomain::PlainString | crate::datavalues::ValueDomain::Other => {
                // TODO: This is uses rusts string to float implementation and not ours
                let result = parameter.lexical_value().parse::<f64>().ok()?;

                Some(AnyDataValue::new_double_from_f64(result).ok()?)
            }
            crate::datavalues::ValueDomain::Double => Some(parameter),
            crate::datavalues::ValueDomain::Float =>
            {
                #[allow(clippy::cast_possible_truncation)]
                Some(
                    AnyDataValue::new_double_from_f64(parameter.to_f32_unchecked() as f64)
                        .expect("resulting float must be finite"),
                )
            }
            crate::datavalues::ValueDomain::UnsignedLong => Some(
                AnyDataValue::new_double_from_f64(parameter.to_u64_unchecked() as f64)
                    .expect("resulting float must be finite"),
            ),
            crate::datavalues::ValueDomain::NonNegativeLong
            | crate::datavalues::ValueDomain::UnsignedInt
            | crate::datavalues::ValueDomain::NonNegativeInt
            | crate::datavalues::ValueDomain::Long
            | crate::datavalues::ValueDomain::Int => Some(
                AnyDataValue::new_double_from_f64(parameter.to_i64_unchecked() as f64)
                    .expect("resulting float must be finite"),
            ),
        }
    }

    fn type_propagation(&self) -> FunctionTypePropagation {
        FunctionTypePropagation::KnownOutput(StorageTypeName::Double.bitset())
    }
}

/// Casting of a string value into an IRI
///
/// Returns an IRI with the same content as the given string.
///
/// Returns `None` when called on values other than plain strings.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CastingIntoIri;
impl UnaryFunction for CastingIntoIri {
    fn evaluate(&self, parameter: AnyDataValue) -> Option<AnyDataValue> {
        parameter
            .to_plain_string()
            .or_else(|| parameter.to_iri())
            .map(AnyDataValue::new_iri)
    }

    fn type_propagation(&self) -> FunctionTypePropagation {
        FunctionTypePropagation::KnownOutput(
            StorageTypeName::Id32
                .bitset()
                .union(StorageTypeName::Id64.bitset()),
        )
    }
}

#[cfg(test)]
mod test {
    use crate::{
        datavalues::AnyDataValue,
        function::definitions::{UnaryFunction, casting::CastingIntoInteger64},
    };

    fn int_of(string: &str) -> Option<AnyDataValue> {
        CastingIntoInteger64.evaluate(AnyDataValue::new_plain_string(string.to_string()))
    }

    fn int(value: i64) -> Option<AnyDataValue> {
        Some(AnyDataValue::new_integer_from_i64(value))
    }

    #[test]
    fn cast_string_to_integer() {
        assert_eq!(int_of("42"), int(42));
        assert_eq!(int_of("-42"), int(-42));
        assert_eq!(int_of("+7"), int(7));
        assert_eq!(int_of("5"), int(5));
        assert_eq!(int_of("0b101"), int(5));
        assert_eq!(int_of("0o17"), int(15));
        assert_eq!(int_of("0xff"), int(255));
        assert_eq!(int_of("0x7fffffffffffffff"), int(i64::MAX));
        assert_eq!(int_of("0x8000000000000000"), None);
        assert_eq!(int_of("0x"), None);
        assert_eq!(int_of("0x-1"), None);
        assert_eq!(int_of("0b+1"), None);
        assert_eq!(int_of("abc"), None);
        assert_eq!(int_of(""), None);
    }

    #[test]
    fn cast_non_ascii_string_to_integer() {
        // Used to panic because the first two bytes were sliced off
        // without checking for a character boundary
        assert_eq!(int_of("1€5"), None);
        assert_eq!(int_of("€12"), None);
        assert_eq!(int_of("ä12"), None);
        assert_eq!(int_of("0€"), None);
        assert_eq!(int_of("１２３"), None);
    }
}
