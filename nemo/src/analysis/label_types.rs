//! The checks of values, and of the tuples and maps that terms build,
//! against the types that `@type` declares for their labels.

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{LabelTypes, Shape, Type, ValueRef},
};

use crate::{
    analysis::{TermResolver, evaluate},
    diagnostics::TypeError,
    model::{Span, Term},
    values::TypeSyntax,
};

/// Checks a ground value and its parts against the element types that `@type` declares
/// for their labels in `label_types`.
///
/// A fact or constant that violates them is an error.
pub(crate) fn check_value_types(
    label_types: &LabelTypes,
    value: ValueRef<'_>,
    span: Option<Span>,
) -> Result<(), Diagnostic> {
    let check = |label: Option<&str>| -> Result<(), Diagnostic> {
        let Some(label) = label else { return Ok(()) };
        let Some(label_type) = label_types.get(label) else {
            return Ok(());
        };
        if !label_type.admits(value, label_types) {
            return Err(TypeError::ValueOutsideType {
                label: label.to_owned(),
                declared: TypeSyntax::of(label_type).to_string(),
                value: TypeSyntax::of(&Type::of_value(value)).to_string(),
            }
            .at(span));
        }
        Ok(())
    };

    // The parts are checked first, so that the innermost value
    // outside its label's type is the one reported.
    match value {
        ValueRef::Tuple(tuple) => {
            for element in tuple.elements() {
                check_value_types(label_types, element, span)?;
            }

            check(tuple.label())?;
        }
        ValueRef::Map(map) => {
            for (key, entry) in map.pairs() {
                check_value_types(label_types, key, span)?;
                check_value_types(label_types, entry, span)?;
            }

            check(map.label())?;
        }
        _ => {}
    }

    Ok(())
}

/// Checks a labeled tuple that a term builds from variables against the type that `@type`
/// declares for its label, as far as the tuple is known before evaluation.
///
/// The label's type must be a tuple of the same length,
/// and the ground elements must be within their declared types.
/// The elements with variables are checked at the declared columns that their values
/// reach.
pub(crate) fn check_tuple_construction(
    resolver: &dyn TermResolver,
    label: &str,
    arguments: &[Term],
    span: Option<Span>,
) -> Result<(), Diagnostic> {
    let label_types = resolver.label_types();
    let Some(label_type) = label_types.get(label) else {
        return Ok(());
    };
    let Some(shape) = written_out(label_type.tuple_shapes()) else {
        return Err(TypeError::ConstructionKind {
            label: label.to_owned(),
            declared: TypeSyntax::of(label_type).to_string(),
            builds: String::from("tuple"),
        }
        .at(span));
    };
    if shape.elements.len() != arguments.len() {
        return Err(TypeError::ConstructionSize {
            label: label.to_owned(),
            declared: shape.elements.len().into(),
            built: arguments.len().into(),
        }
        .at(span));
    }

    for (argument, declared) in arguments.iter().zip(&shape.elements) {
        if let Ok(grounded) = evaluate(resolver, argument)
            && !declared.admits(grounded.as_ref(), label_types)
        {
            return Err(TypeError::TupleFieldOutsideType {
                label: label.to_owned(),
                declared: TypeSyntax::of(declared).to_string(),
                value: TypeSyntax::of(&Type::of_value(grounded.as_ref())).to_string(),
            }
            .at(argument.span.or(span)));
        }
    }

    Ok(())
}

/// Checks a labeled map that a term builds from variables against the type that `@type`
/// declares for its label, as far as the map is known before evaluation.
///
/// The label's type must be a map with the same number of entries,
/// every ground key must be one of its keys,
/// and the ground values must be within their declared types.
pub(crate) fn check_map_construction(
    resolver: &dyn TermResolver,
    label: &str,
    pairs: &[(Term, Term)],
    span: Option<Span>,
) -> Result<(), Diagnostic> {
    let label_types = resolver.label_types();
    let Some(label_type) = label_types.get(label) else {
        return Ok(());
    };
    let Some(shape) = written_out(label_type.map_shapes()) else {
        return Err(TypeError::ConstructionKind {
            label: label.to_owned(),
            declared: TypeSyntax::of(label_type).to_string(),
            builds: String::from("map"),
        }
        .at(span));
    };
    if shape.pairs().len() != pairs.len() {
        return Err(TypeError::ConstructionSize {
            label: label.to_owned(),
            declared: shape.pairs().len().into(),
            built: pairs.len().into(),
        }
        .at(span));
    }

    for (key, value) in pairs {
        let Ok(key_value) = evaluate(resolver, key) else {
            continue;
        };
        let Some(declared) = shape.value_at(key_value.as_ref()) else {
            return Err(TypeError::UnknownField {
                label: label.to_owned(),
                declared: TypeSyntax::of(label_type).to_string(),
                key: key.to_string(),
            }
            .at(key.span.or(span)));
        };
        if let Ok(grounded) = evaluate(resolver, value)
            && !declared.admits(grounded.as_ref(), label_types)
        {
            return Err(TypeError::MapFieldOutsideType {
                key: key.to_string(),
                label: label.to_owned(),
                declared: TypeSyntax::of(declared).to_string(),
                value: TypeSyntax::of(&Type::of_value(grounded.as_ref())).to_string(),
            }
            .at(value.span.or(span)));
        }
    }

    Ok(())
}

/// Returns the one written-out shape of a label's declared type, of tuples or of maps,
/// or `None` if the type has no single written-out shape of that kind.
fn written_out<S>(shapes: Option<&[Shape<S>]>) -> Option<&S> {
    match shapes? {
        [Shape::Structural(shape)] => Some(shape),
        _ => None,
    }
}
