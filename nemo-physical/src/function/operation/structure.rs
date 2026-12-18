//! Building structured values, tuples and maps, and reading their parts.
//!
//! A structure built from operands of which one is an error is that error,
//! since a structure cannot contain an error.

use std::ops::Range;

use crate::{
    function::StackValue,
    value::{DataValue, EvaluationError, IriRef, MapValue, NumberRef, TupleValue, ValueRef},
};

/// Builds a tuple from its elements, in the given order.
///
/// `label` is the label operand of a labeled tuple, which must be an IRI or a plain string.
/// An error among the elements takes precedence over an error of the label.
pub(crate) fn tuple<'a>(
    label: Option<&StackValue<'_>>,
    elements: &[StackValue<'_>],
) -> StackValue<'a> {
    let elements = match owned(elements) {
        Ok(elements) => elements,
        Err(error) => return StackValue::Error(error),
    };

    match label {
        None => StackValue::Owned(DataValue::tuple(TupleValue::new(elements))),
        Some(label) => match name(label) {
            Ok(label) => StackValue::Owned(DataValue::tuple(TupleValue::labeled(label, elements))),
            Err(error) => StackValue::Error(error),
        },
    }
}

/// Builds a map from alternating keys and values.
///
/// `label` is as for [tuple()].
/// A key given twice is [Malformed](EvaluationError::Malformed).
pub(crate) fn map<'a>(label: Option<&StackValue<'_>>, pairs: &[StackValue<'_>]) -> StackValue<'a> {
    let flat = match owned(pairs) {
        Ok(flat) => flat,
        Err(error) => return StackValue::Error(error),
    };
    let entries: Vec<(DataValue, DataValue)> = flat
        .as_chunks::<2>()
        .0
        .iter()
        .map(|[key, value]| (key.clone(), value.clone()))
        .collect();

    let built = match label {
        None => MapValue::new(entries),
        Some(label) => match name(label) {
            Ok(label) => MapValue::labeled(label, entries),
            Err(error) => return StackValue::Error(error),
        },
    };

    match built {
        Some(map) => StackValue::Owned(DataValue::map(map)),
        // Two pairs with the same key describe no map,
        // since the key's value would depend on which pair comes first.
        None => StackValue::Error(EvaluationError::Malformed),
    }
}

/// Returns the component of a structure at a key.
///
/// The component of a tuple is its element at a 0-based integer index,
/// and the component of a map is its value at the key.
/// An absent component is [Missing](EvaluationError::Missing).
/// A value that is not a structure, or a tuple with a key that is not an integer,
/// is a [TypeMismatch](EvaluationError::TypeMismatch).
///
/// The operands are stack values rather than [ValueRef]s,
/// so that a component of a borrowed structure is returned borrowed.
/// Only a component of an owned structure, one built earlier in the same program, is cloned,
/// since the owned structure does not outlive its place on the stack.
pub(crate) fn get<'a>(structure: &StackValue<'a>, key: &StackValue<'_>) -> StackValue<'a> {
    let key = match structure.as_result().and(key.as_result()) {
        Ok(key) => key,
        Err(error) => return StackValue::Error(error),
    };

    match structure {
        StackValue::Value(value) => match component(*value, key) {
            Ok(component) => StackValue::Value(component),
            Err(error) => StackValue::Error(error),
        },
        StackValue::Owned(value) => match component(value.as_ref(), key) {
            Ok(component) => StackValue::Owned(component.to_owned()),
            Err(error) => StackValue::Error(error),
        },
        StackValue::Error(error) => StackValue::Error(*error),
    }
}

/// Returns the component of a structure at a key, as [get] defines it.
fn component<'a>(
    structure: ValueRef<'a>,
    key: ValueRef<'_>,
) -> Result<ValueRef<'a>, EvaluationError> {
    match (structure, key) {
        (ValueRef::Tuple(tuple), index) => tuple
            .element(offset(index)?)
            .ok_or(EvaluationError::Missing),
        (ValueRef::Map(map), key) => map.get(key).ok_or(EvaluationError::Missing),
        _ => Err(EvaluationError::TypeMismatch),
    }
}

/// Returns an integer as a position in a tuple or as a number of its elements.
///
/// A negative or wide integer is [Missing](EvaluationError::Missing),
/// since it lies outside of every tuple,
/// and any other value is a [TypeMismatch](EvaluationError::TypeMismatch).
fn offset(value: ValueRef<'_>) -> Result<usize, EvaluationError> {
    match value {
        ValueRef::Number(number) if number.is_integral() => number
            .to_i64()
            .and_then(|number| usize::try_from(number).ok())
            .ok_or(EvaluationError::Missing),
        _ => Err(EvaluationError::TypeMismatch),
    }
}

/// Returns the label of a structure as an IRI, or the empty string if it has none.
///
/// Every structure has a result, as every literal has a [language](super::generic::language),
/// so that a test of the label in a condition is a comparison and never an error.
pub(crate) fn label<'a>(structure: &StackValue<'a>) -> StackValue<'a> {
    let as_value = |label: Option<&'a str>| match label {
        Some(label) => StackValue::Value(ValueRef::Iri(IriRef::new(label))),
        None => StackValue::Value(ValueRef::String("")),
    };
    match structure {
        StackValue::Value(ValueRef::Tuple(tuple)) => as_value(tuple.label()),
        StackValue::Value(ValueRef::Map(map)) => as_value(map.label()),
        StackValue::Owned(value) => match value.as_ref() {
            ValueRef::Tuple(tuple) => match tuple.label() {
                Some(label) => StackValue::Owned(DataValue::iri(label)),
                None => StackValue::Value(ValueRef::String("")),
            },
            ValueRef::Map(map) => match map.label() {
                Some(label) => StackValue::Owned(DataValue::iri(label)),
                None => StackValue::Value(ValueRef::String("")),
            },
            _ => StackValue::Error(EvaluationError::TypeMismatch),
        },
        StackValue::Value(_) => StackValue::Error(EvaluationError::TypeMismatch),
        StackValue::Error(error) => StackValue::Error(*error),
    }
}

/// Returns the number of elements or pairs of a structure.
pub(crate) fn length(value: ValueRef<'_>) -> StackValue<'static> {
    match value {
        ValueRef::Tuple(tuple) => count(tuple.len()),
        ValueRef::Map(map) => count(map.len()),
        _ => StackValue::Error(EvaluationError::TypeMismatch),
    }
}

/// Returns a count as an integer value, or an [Overflow](EvaluationError::Overflow)
/// beyond 64 bits.
fn count(length: usize) -> StackValue<'static> {
    match i64::try_from(length) {
        Ok(length) => StackValue::Value(ValueRef::Number(NumberRef::Decimal(length.into()))),
        Err(_) => StackValue::Error(EvaluationError::Overflow),
    }
}

/// Returns `tuple` with `value` added after its last element, keeping the label of `tuple`.
pub(crate) fn append(tuple: ValueRef<'_>, value: ValueRef<'_>) -> StackValue<'static> {
    let ValueRef::Tuple(tuple) = tuple else {
        return StackValue::Error(EvaluationError::TypeMismatch);
    };

    let elements: Vec<DataValue> = tuple
        .elements()
        .chain(std::iter::once(value))
        .map(|element| element.to_owned())
        .collect();
    tuple_with_label(tuple.label(), elements)
}

/// Returns the part of `tuple` from the 0-based position `start` on,
/// to its end or of `length` elements, keeping the label of `tuple`.
///
/// A part that reaches past the end of `tuple`, or a negative start or length,
/// is [Missing](EvaluationError::Missing),
/// and a start or a length that is not an integer is a
/// [TypeMismatch](EvaluationError::TypeMismatch).
pub(crate) fn subtuple(
    tuple: ValueRef<'_>,
    start: ValueRef<'_>,
    length: Option<ValueRef<'_>>,
) -> StackValue<'static> {
    let ValueRef::Tuple(tuple) = tuple else {
        return StackValue::Error(EvaluationError::TypeMismatch);
    };
    let range = match subtuple_range(tuple.len(), start, length) {
        Ok(range) => range,
        Err(error) => return StackValue::Error(error),
    };

    let elements: Vec<DataValue> = tuple
        .elements()
        .skip(range.start)
        .take(range.len())
        .map(|element| element.to_owned())
        .collect();
    tuple_with_label(tuple.label(), elements)
}

/// Returns the positions of the elements that [subtuple()] takes from a tuple of `len` elements.
fn subtuple_range(
    len: usize,
    start: ValueRef<'_>,
    length: Option<ValueRef<'_>>,
) -> Result<Range<usize>, EvaluationError> {
    let start = offset(start)?;
    let length = match length {
        Some(length) => offset(length)?,
        None => len.checked_sub(start).ok_or(EvaluationError::Missing)?,
    };
    let end = start
        .checked_add(length)
        .filter(|&end| end <= len)
        .ok_or(EvaluationError::Missing)?;

    Ok(start..end)
}

/// Returns a tuple of the elements, with the label if there is one.
fn tuple_with_label(label: Option<&str>, elements: Vec<DataValue>) -> StackValue<'static> {
    let tuple = match label {
        None => TupleValue::new(elements),
        Some(label) => TupleValue::labeled(label, elements),
    };

    StackValue::Owned(DataValue::tuple(tuple))
}

/// Returns the keys of a map as a tuple, in term order.
pub(crate) fn keys(value: ValueRef<'_>) -> StackValue<'static> {
    match value {
        ValueRef::Map(map) => {
            let keys: Vec<DataValue> = map.pairs().map(|(key, _)| key.to_owned()).collect();
            StackValue::Owned(DataValue::tuple(TupleValue::new(keys)))
        }
        _ => StackValue::Error(EvaluationError::TypeMismatch),
    }
}

/// Joins a tuple of plain strings with a separator.
///
/// An element that is not a plain string is a [TypeMismatch](EvaluationError::TypeMismatch).
pub(crate) fn join_strings(tuple: ValueRef<'_>, separator: ValueRef<'_>) -> StackValue<'static> {
    let (ValueRef::Tuple(tuple), ValueRef::String(separator)) = (tuple, separator) else {
        return StackValue::Error(EvaluationError::TypeMismatch);
    };

    let mut joined = String::new();
    for (index, element) in tuple.elements().enumerate() {
        let ValueRef::String(text) = element else {
            return StackValue::Error(EvaluationError::TypeMismatch);
        };
        if index > 0 {
            joined.push_str(separator);
        }
        joined.push_str(text);
    }

    StackValue::Owned(DataValue::string(joined))
}

/// Splits a plain string at every occurrence of a separator.
///
/// An empty separator is [Malformed](EvaluationError::Malformed),
/// since it would occur between any two characters.
pub(crate) fn split_string(text: ValueRef<'_>, separator: ValueRef<'_>) -> StackValue<'static> {
    let (ValueRef::String(text), ValueRef::String(separator)) = (text, separator) else {
        return StackValue::Error(EvaluationError::TypeMismatch);
    };
    if separator.is_empty() {
        return StackValue::Error(EvaluationError::Malformed);
    }

    let parts: Vec<DataValue> = text.split(separator).map(DataValue::string).collect();
    StackValue::Owned(DataValue::tuple(TupleValue::new(parts)))
}

/// Returns whether a map has a key.
pub(crate) fn has_key(map: ValueRef<'_>, key: ValueRef<'_>) -> StackValue<'static> {
    match map {
        ValueRef::Map(map) => map.get(key).is_some().into(),
        _ => StackValue::Error(EvaluationError::TypeMismatch),
    }
}

/// Returns the values of the stack values as owned values, or the first error among them.
fn owned(entries: &[StackValue<'_>]) -> Result<Vec<DataValue>, EvaluationError> {
    entries
        .iter()
        .map(|entry| entry.as_result().map(|value| value.to_owned()))
        .collect()
}

/// Returns the label that a label operand names.
///
/// An IRI or a plain string names a label,
/// and any other value is a [TypeMismatch](EvaluationError::TypeMismatch).
fn name(value: &StackValue<'_>) -> Result<String, EvaluationError> {
    match value.as_result()? {
        ValueRef::Iri(iri) => Ok(iri.to_string()),
        ValueRef::String(text) => Ok(text.to_owned()),
        _ => Err(EvaluationError::TypeMismatch),
    }
}
