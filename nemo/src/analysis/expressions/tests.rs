//! The documented signatures of the builtins, against the arguments that the engine accepts.

use std::collections::BTreeMap;

use nemo_physical::{
    function::{OpCode, StackProgram},
    value::{DomainSet, ReferencedTypes, Type, ValueDomain},
};

use crate::{
    model::{BaseType, Operator},
    values::TypeSyntax,
};

use super::{BuiltinForm, builtin_form};

/// Returns the kinds of values that a type in a signature names, such as `number | string`.
fn named(written: &str) -> DomainSet {
    written
        .split('|')
        .map(|name| match BaseType::from_name(name.trim()) {
            Some(BaseType::Any) => DomainSet::ANY,
            Some(BaseType::String) => DomainSet::STRING,
            Some(BaseType::LanguageString) => DomainSet::LANGUAGE_STRING,
            Some(BaseType::Iri) => DomainSet::IRI,
            Some(BaseType::Int) => DomainSet::INTEGER,
            Some(BaseType::Double) => DomainSet::DOUBLE,
            Some(BaseType::Float) => DomainSet::FLOAT,
            Some(BaseType::Decimal) => DomainSet::EXACT,
            Some(BaseType::Number) => DomainSet::NUMERIC,
            Some(BaseType::DateTime) => DomainSet::DATE_TIME,
            Some(BaseType::Date) => DomainSet::DATE,
            Some(BaseType::Time) => DomainSet::TIME,
            Some(BaseType::Duration) => DomainSet::DURATION,
            Some(BaseType::DayTimeDuration) => DomainSet::DAY_TIME_DURATION,
            Some(BaseType::YearMonthDuration) => DomainSet::YEAR_MONTH_DURATION,
            Some(BaseType::Bool) => DomainSet::BOOLEAN,
            Some(BaseType::Null) => DomainSet::NULL,
            Some(BaseType::Tuple) => DomainSet::TUPLE,
            Some(BaseType::Map) => DomainSet::MAP,
            None => panic!("a signature names the unknown type `{}`", name.trim()),
        })
        .fold(DomainSet::EMPTY, DomainSet::union)
}

/// Returns the argument types of a signature such as `STRLEN(text: string | langstring) -> int`
/// or `number + number -> number`.
///
/// A last argument `…` repeats the argument before it, which is then read twice.
fn argument_types(signature: &str) -> Vec<DomainSet> {
    let (call, _) = signature
        .split_once(" -> ")
        .unwrap_or_else(|| panic!("`{signature}` has no result"));
    let Some((_, arguments)) = call.split_once('(') else {
        let parts: Vec<&str> = call.split_whitespace().collect();
        return vec![named(parts[0]), named(parts[parts.len() - 1])];
    };

    let mut types: Vec<DomainSet> = Vec::new();
    for argument in arguments.trim_end_matches(')').split(", ") {
        match argument {
            "" => {}
            "…" => types.push(*types.last().expect("an argument to repeat")),
            _ => types.push(named(argument.rsplit(':').next().unwrap_or(argument))),
        }
    }

    types
}

/// Returns the instructions that apply a builtin to the given number of arguments,
/// or `None` if the builtin does not take that many or is applied in another way.
fn instructions(operator: Operator, count: usize) -> Option<Vec<OpCode>> {
    match builtin_form(operator) {
        BuiltinForm::Fixed(arity, codes) => (arity == count).then(|| codes.to_vec()),
        BuiltinForm::Optional(arity, without, with) => (count == arity)
            .then(|| vec![without])
            .or_else(|| (count == arity + 1).then(|| vec![with])),
        BuiltinForm::Folded(code, _) => (count == 2).then(|| vec![code]),
        BuiltinForm::Counted(least, make) => {
            let count = u16::try_from(count).ok()?;
            (usize::from(count) >= least).then(|| vec![make(count)])
        }
        BuiltinForm::Typed(_) => None,
    }
}

/// Returns the kinds of values that applying the instructions to arguments of the given types
/// can give, which is empty if it never succeeds.
fn result(codes: &[OpCode], arguments: &[Type]) -> DomainSet {
    let mut operations: Vec<OpCode> = (0..arguments.len())
        .map(|index| OpCode::Input(u16::try_from(index).expect("few arguments")))
        .collect();
    operations.extend_from_slice(codes);
    let program = StackProgram::new(operations, Vec::new(), arguments.len());

    program
        .infer(arguments, &ReferencedTypes::default())
        .domains()
}

/// Returns the kinds of values that the engine accepts as the argument at `position` of
/// `count` arguments, whatever the other arguments are.
///
/// One argument decides `AND` and `OR` whatever the others are, as in SPARQL,
/// so for them the other arguments are nulls, which decide nothing.
fn accepted(operator: Operator, codes: &[OpCode], count: usize, position: usize) -> DomainSet {
    let beside = if matches!(operator, Operator::And | Operator::Or) {
        Type::of(ValueDomain::Null)
    } else {
        Type::ANY
    };

    ValueDomain::ALL
        .into_iter()
        .filter(|&domain| {
            let mut arguments = vec![beside.clone(); count];
            arguments[position] = Type::of(domain);
            !result(codes, &arguments).is_empty()
        })
        .fold(DomainSet::EMPTY, DomainSet::with)
}

/// The documented signatures of each builtin name exactly the types that the engine accepts
/// for each argument, and their results cover what the engine gives.
///
/// The types of an argument are those that the signatures with as many arguments give it.
/// A literal of a datatype without native support has no type name but `any`,
/// so the signatures need not name it.
#[test]
fn documented_signatures_are_those_of_the_engine() {
    let mut wrong = Vec::new();
    let mut seen = Vec::new();
    for name in Operator::NAMES {
        let operator = Operator::from_name(name).expect("a builtin name");
        // A type test takes a type, which is no value.
        if seen.contains(&operator) || matches!(builtin_form(operator), BuiltinForm::Typed(_)) {
            continue;
        }
        seen.push(operator);

        let mut by_count: BTreeMap<usize, Vec<&str>> = BTreeMap::new();
        for signature in operator.documentation().signatures {
            by_count
                .entry(argument_types(signature).len())
                .or_default()
                .push(signature);
        }
        for (count, signatures) in by_count {
            let listed = signatures.join("`, `");
            let Some(codes) = instructions(operator, count) else {
                wrong.push(format!("`{listed}`: no form takes {count} arguments"));
                continue;
            };

            for signature in &signatures {
                let arguments: Vec<Type> = argument_types(signature)
                    .into_iter()
                    .map(Type::of_domains)
                    .collect();
                let given = result(&codes, &arguments);
                let documented = named(signature.rsplit(" -> ").next().unwrap_or_default());
                for domain in ValueDomain::ALL {
                    if given.contains(domain) && !documented.contains(domain) {
                        wrong.push(format!(
                            "`{signature}`: the result can also be `{}`",
                            TypeSyntax::of(&Type::of(domain))
                        ));
                    }
                }
            }

            for position in 0..count {
                let documented = signatures
                    .iter()
                    .map(|signature| argument_types(signature)[position])
                    .fold(DomainSet::EMPTY, DomainSet::union);
                let accepted = accepted(operator, &codes, count, position);
                for domain in ValueDomain::ALL {
                    let single = Type::of(domain);
                    let shown = TypeSyntax::of(&single);
                    if documented.contains(domain) && !accepted.contains(domain) {
                        wrong.push(format!(
                            "`{listed}`: argument {} is never `{shown}`",
                            position + 1
                        ));
                    } else if accepted.contains(domain)
                        && !documented.contains(domain)
                        && domain != ValueDomain::Other
                    {
                        wrong.push(format!(
                            "`{listed}`: argument {} can also be `{shown}`",
                            position + 1
                        ));
                    }
                }
            }
        }
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
