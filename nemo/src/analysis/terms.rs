//! Helpers for terms: tests of a term's form, and the desugaring of patterns.

use nemo_physical::{diagnostics::Diagnostic, value::ValueRef};

use crate::{
    diagnostics::TranslationError,
    model::{
        Aggregate, Identifier, Operation, Operator, Rule, Span, Term, TermKind, VariableKind, Walk,
    },
};

/// Collects the aggregates inside a term, through operations and structures alike,
/// but not inside an aggregate.
pub(crate) fn collect_aggregates<'t>(term: &'t Term, into: &mut Vec<&'t Aggregate>) {
    match &term.kind {
        TermKind::Aggregate(aggregate) => into.push(aggregate),
        _ => {
            for subterm in term.subterms() {
                collect_aggregates(subterm, into);
            }
        }
    }
}

/// Returns whether a rule counts its body matches with `#count()`.
///
/// Every body position then affects the count,
/// even an anonymous one or one whose variable occurs nowhere else.
pub(crate) fn counts_matches(rule: &Rule) -> bool {
    rule.head.iter().any(|atom| {
        atom.any_term(|term| {
            matches!(&term.kind, TermKind::Aggregate(aggregate) if aggregate.counts_matches())
        })
    })
}

/// Collects the names of the parameters that a term reads.
pub(crate) fn collect_globals<'t>(term: &'t Term, into: &mut Vec<&'t str>) {
    into.extend(
        term.variables()
            .into_iter()
            .filter(|variable| variable.kind == VariableKind::Global)
            .map(|variable| variable.name.as_str()),
    );
}

/// Collects the blank node labels that a component mentions.
pub(crate) fn collect_blank_nodes<'t>(component: &'t impl Walk, into: &mut Vec<&'t str>) {
    component.walk(&mut |term| {
        if let TermKind::BlankNode(label) = &term.kind {
            into.push(label);
        }
    });
}

/// Returns whether a component mentions a variable of the given kind.
pub(crate) fn mentions(component: &impl Walk, kind: VariableKind) -> bool {
    component
        .variables()
        .iter()
        .any(|variable| variable.kind == kind)
}

/// Returns whether a term is or contains a variable that a pattern binds or skips,
/// which is a universal or an anonymous variable.
fn has_pattern_variables(term: &Term) -> bool {
    mentions(term, VariableKind::Universal) || mentions(term, VariableKind::Anonymous)
}

/// Returns whether a term is a structured value: a tuple, a labeled tuple, or a map.
pub(crate) fn is_structured(term: &Term) -> bool {
    matches!(
        &term.kind,
        TermKind::Tuple(_) | TermKind::Map { .. } | TermKind::Function { .. }
    )
}

/// Returns whether a term is a pattern, a structured value with variables in it,
/// which a body atom matches by destructuring.
pub(crate) fn is_pattern(term: &Term) -> bool {
    is_structured(term) && has_pattern_variables(term)
}

/// Returns the length of a pattern, or a position in it, as an integer term.
///
/// Arities stay far below the largest `i64`.
fn integer(value: usize) -> Term {
    Term::integer(i64::try_from(value).expect("arities fit an i64"))
}

/// Returns an operation applied to arguments, as a term.
fn applied(operator: Operator, arguments: Vec<Term>, span: Option<Span>) -> Term {
    Term {
        kind: TermKind::Operation(Operation {
            operator,
            arguments,
            span,
        }),
        span,
    }
}

/// Desugars a structured body argument, `pattern`, into operations over `target`,
/// its column variable, and adds them to `synthesized`.
///
/// The first operation is a guard: one condition that proves the whole shape,
/// and reads nothing but the column variable.
/// It tests domains, lengths, labels, ground parts and keys, nested structures included.
/// A row of another shape is an ordinary non-match, not an evaluation error,
/// since a false conjunct absorbs the errors that the accessors raise on a wrong shape
/// (`And(false, error)` is false).
/// Since the guard proves the whole shape, the extractions cannot fail.
///
/// Then each variable position adds an equality between the term written there and a chain
/// of accessor calls on the column variable.
/// Matching is exact: a map pattern must name every key of the maps that it matches.
pub(crate) fn destructure(
    target: &Term,
    pattern: &Term,
    synthesized: &mut Vec<Operation>,
) -> Result<(), Diagnostic> {
    let mut conditions = Vec::new();
    shape_conditions(target.clone(), pattern, &mut conditions)?;
    synthesized.push(Operation {
        operator: Operator::And,
        arguments: conditions
            .into_iter()
            .map(TermKind::Operation)
            .map(Term::new)
            .collect(),
        span: pattern.span,
    });
    extractions(target.clone(), pattern, synthesized);
    Ok(())
}

/// Collects the conditions that prove that the value of `access` has a pattern's shape
/// (see [destructure]).
fn shape_conditions(
    access: Term,
    pattern: &Term,
    conditions: &mut Vec<Operation>,
) -> Result<(), Diagnostic> {
    let span = pattern.span;
    let equals = |left: Term, right: Term| Operation {
        operator: Operator::Equal,
        arguments: vec![left, right],
        span,
    };
    match &pattern.kind {
        TermKind::Tuple(elements) => {
            conditions.push(Operation {
                operator: Operator::IsTuple,
                arguments: vec![access.clone()],
                span,
            });
            conditions.push(equals(
                applied(Operator::Length, vec![access.clone()], span),
                integer(elements.len()),
            ));
            conditions.push(equals(
                applied(Operator::Label, vec![access.clone()], span),
                Term::string(""),
            ));
            for (index, element) in elements.iter().enumerate() {
                position_conditions(&access, integer(index), element, conditions)?;
            }
        }
        TermKind::Function {
            name,
            arguments,
            labels,
        } => {
            if labels.is_some() {
                return Err(TranslationError::LabeledTupleNamedFields.at(span));
            }

            conditions.push(Operation {
                operator: Operator::IsTuple,
                arguments: vec![access.clone()],
                span,
            });
            conditions.push(equals(
                applied(Operator::Length, vec![access.clone()], span),
                integer(arguments.len()),
            ));
            conditions.push(equals(
                applied(Operator::Label, vec![access.clone()], span),
                Term {
                    kind: TermKind::Constant(name.clone()),
                    span,
                },
            ));
            for (index, argument) in arguments.iter().enumerate() {
                position_conditions(&access, integer(index), argument, conditions)?;
            }
        }
        TermKind::Map { label, pairs } => {
            conditions.push(Operation {
                operator: Operator::IsMap,
                arguments: vec![access.clone()],
                span,
            });
            conditions.push(equals(
                applied(Operator::Length, vec![access.clone()], span),
                integer(pairs.len()),
            ));
            conditions.push(equals(
                applied(Operator::Label, vec![access.clone()], span),
                match label {
                    None => Term::string(""),
                    Some(name) => Term {
                        kind: TermKind::Constant(name.clone()),
                        span,
                    },
                },
            ));
            for (key, value) in pairs {
                if has_pattern_variables(key) {
                    return Err(TranslationError::Unsupported {
                        what: String::from("a variable in a map pattern's key"),
                    }
                    .at(key.span));
                }

                conditions.push(Operation {
                    operator: Operator::HasKey,
                    arguments: vec![access.clone(), key.clone()],
                    span,
                });
                position_conditions(&access, key.clone(), value, conditions)?;
            }
        }
        _ => unreachable!("only structured terms are destructured"),
    }

    Ok(())
}

/// Collects the shape conditions that one position of a pattern contributes.
///
/// `key` is the position's index or key, and `subterm` is the term written there.
/// A ground part is checked in place,
/// and a nested pattern adds its own conditions through a chained access.
/// A position with variables contributes nothing,
/// since its value is the concern of the [extractions].
fn position_conditions(
    access: &Term,
    key: Term,
    subterm: &Term,
    conditions: &mut Vec<Operation>,
) -> Result<(), Diagnostic> {
    if is_pattern(subterm) {
        let element = applied(Operator::Get, vec![access.clone(), key], subterm.span);
        return shape_conditions(element, subterm, conditions);
    }
    if has_pattern_variables(subterm) {
        return Ok(());
    }

    let element = applied(Operator::Get, vec![access.clone(), key], subterm.span);
    conditions.push(Operation {
        operator: Operator::Equal,
        arguments: vec![element, subterm.clone()],
        span: subterm.span,
    });
    Ok(())
}

/// Adds to `synthesized` the equalities of a pattern's variable positions
/// (see [destructure]).
///
/// It runs after [shape_conditions] has accepted the pattern, so it cannot fail.
fn extractions(access: Term, pattern: &Term, synthesized: &mut Vec<Operation>) {
    let positions: Vec<(Term, &Term)> = match &pattern.kind {
        TermKind::Tuple(elements) => elements
            .iter()
            .enumerate()
            .map(|(index, element)| (integer(index), element))
            .collect(),
        TermKind::Function { arguments, .. } => arguments
            .iter()
            .enumerate()
            .map(|(index, argument)| (integer(index), argument))
            .collect(),
        TermKind::Map { pairs, .. } => pairs
            .iter()
            .map(|(key, value)| (key.clone(), value))
            .collect(),
        _ => return,
    };
    for (key, subterm) in positions {
        if !(has_pattern_variables(subterm)) {
            // The guard already checked a ground part.
            continue;
        }
        if matches!(&subterm.kind, TermKind::Variable(variable)
            if variable.kind == VariableKind::Anonymous)
        {
            // `_` matches anything and binds nothing.
            continue;
        }

        let element = applied(Operator::Get, vec![access.clone(), key], subterm.span);
        if is_structured(subterm) {
            extractions(element, subterm, synthesized);
        } else {
            synthesized.push(Operation {
                operator: Operator::Equal,
                arguments: vec![subterm.clone(), element],
                span: subterm.span,
            });
        }
    }
}

/// Returns a term that evaluates to a value, without a source position,
/// or `None` for a value that contains a labeled null, which no term writes.
///
/// A literal of a datatype without a term of its own is written with its lexical form and
/// its datatype.
pub(crate) fn value_term(value: ValueRef<'_>) -> Option<Term> {
    let kind = match value {
        ValueRef::Iri(iri) => TermKind::Constant(Identifier::Iri(iri.to_cow().into_owned())),
        ValueRef::String(text) => TermKind::String(text.to_owned()),
        ValueRef::LanguageString(string) => TermKind::LanguageString {
            text: string.text().to_owned(),
            language: string.language().to_owned(),
        },
        ValueRef::Boolean(value) => TermKind::Boolean(value),
        ValueRef::Number(number) => TermKind::Number(number.to_owned()),
        ValueRef::Null(_) => return None,
        ValueRef::Tuple(tuple) => {
            let elements = tuple
                .elements()
                .map(value_term)
                .collect::<Option<Vec<_>>>()?;
            match tuple.label() {
                Some(label) => TermKind::Function {
                    name: Identifier::Iri(label.to_owned()),
                    arguments: elements,
                    labels: None,
                },
                None => TermKind::Tuple(elements),
            }
        }
        ValueRef::Map(map) => TermKind::Map {
            label: map.label().map(|label| Identifier::Iri(label.to_owned())),
            pairs: map
                .pairs()
                .map(|(key, value)| Some((value_term(key)?, value_term(value)?)))
                .collect::<Option<Vec<_>>>()?,
        },
        ValueRef::DateTime(_)
        | ValueRef::Date(_)
        | ValueRef::Time(_)
        | ValueRef::Duration(_)
        | ValueRef::Other(_) => TermKind::RdfLiteral {
            lexical: value.lexical_form()?,
            datatype: Identifier::Iri(value.datatype_iri()?.to_owned()),
        },
    };

    Some(Term::new(kind))
}
