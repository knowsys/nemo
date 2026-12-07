//! The documented signatures of the builtins, against the arguments that the engine accepts.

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

/// Returns the argument types of a signature such as `STRLEN(text: string) -> int`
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

/// Returns whether the engine accepts arguments of the given types:
/// whether applying the instructions to them can succeed.
fn accepts(codes: &[OpCode], arguments: &[Type]) -> bool {
    let mut operations: Vec<OpCode> = (0..arguments.len())
        .map(|index| OpCode::Input(u16::try_from(index).expect("few arguments")))
        .collect();
    operations.extend_from_slice(codes);
    let program = StackProgram::new(operations, Vec::new(), arguments.len());

    !program
        .infer(arguments, &ReferencedTypes::default())
        .domains()
        .is_empty()
}

/// Every type that a documented signature of a builtin gives an argument is one that the engine
/// accepts there.
///
/// The engine's signatures are coarser than what succeeds when a rule is applied:
/// `YEAR` of a time fails, for example. So the documentation may name fewer types than the
/// engine accepts, and this test does not ask it to name all of them.
#[test]
fn documented_argument_types_are_accepted_by_the_engine() {
    let mut refused = Vec::new();
    let mut seen = Vec::new();
    for name in Operator::NAMES {
        let operator = Operator::from_name(name).expect("a builtin name");
        // A type test takes a type, which is no value.
        if seen.contains(&operator) || matches!(builtin_form(operator), BuiltinForm::Typed(_)) {
            continue;
        }
        seen.push(operator);

        for signature in operator.documentation().signatures {
            let documented = argument_types(signature);
            let Some(codes) = instructions(operator, documented.len()) else {
                refused.push(format!("`{signature}`: no form takes this many arguments"));
                continue;
            };
            for (position, &domains) in documented.iter().enumerate() {
                for domain in ValueDomain::ALL {
                    let mut arguments = vec![Type::ANY; documented.len()];
                    arguments[position] = Type::of(domain);
                    if domains.contains(domain) && !accepts(&codes, &arguments) {
                        refused.push(format!(
                            "`{signature}`: argument {} is never a {}",
                            position + 1,
                            TypeSyntax::of(&Type::of(domain))
                        ));
                    }
                }
            }
        }
    }

    assert!(refused.is_empty(), "{}", refused.join("\n"));
}
