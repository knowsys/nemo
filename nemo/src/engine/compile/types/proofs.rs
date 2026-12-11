//! The proofs that a rule can never fire, the reports on the type names in a rule,
//! and the hints for a label or a predicate whose name is close to a builtin's.

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    function::{Inferred, Outcome},
    management::TableId,
    value::{DomainSet, LabelBound, ReferencedTypes, Type, TypeName},
};

use crate::{
    analysis::cast_not_shown,
    diagnostics::TypeError,
    engine::compile::{
        compiled::{CompiledRule, FilterOrigin, RuleFilter, VariableId},
        types::{
            RuleSourceInfo, TableNames,
            columns::{ConditionTest, condition_tests, read, unproved_casts},
        },
    },
    model::{AggregateKind, Operator, Span},
    values::TypeSyntax,
};

/// One reason why a rule can never fire,
/// with the position of what it is about, if that is more precise than the rule's.
struct Proof {
    /// The position of what the reason is about.
    span: Option<Span>,
    /// The reason.
    text: String,
}

impl Proof {
    /// Creates a reason about the given position.
    fn at(span: Option<Span>, text: impl Into<String>) -> Self {
        Self {
            span,
            text: text.into(),
        }
    }
}

/// What the proofs that a rule can never fire read besides the rule.
pub(super) struct ProofContext<'a> {
    /// What the reports need to know of the rule as it was written.
    pub(super) source: RuleSourceInfo<'a>,
    /// The inferred column types per table.
    pub(super) types: &'a HashMap<TableId, Vec<Type>>,
    /// The name and the arity of each table.
    pub(super) table_names: &'a TableNames<'a>,
    /// What the types refer to.
    pub(super) referenced: &'a ReferencedTypes,
}

/// Returns the warning for a rule that provably never fires, with its proofs as labels and
/// notes, or `None` if no proof exists.
///
/// The proofs are told in terms of the `columns` that the joins give,
/// before the conditions narrow them.
/// Only if those prove nothing does a variable whose `narrowed` type is empty prove it.
pub(super) fn never_fires_warning(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    columns: &[Type],
    narrowed: &[Type],
) -> Option<Diagnostic> {
    let source = context.source;
    let mut proofs = rule_proofs(rule, context, columns);
    if proofs.is_empty() {
        let narrowing = if rule.computed.is_empty() {
            "conditions"
        } else {
            "conditions and assignments"
        };
        proofs.extend(
            narrowed
                .iter()
                .take(rule.variables)
                .enumerate()
                .filter(|(_, column)| column.is_empty())
                .map(|(variable, _)| {
                    let text = match source_name(source, variable) {
                        Some(name) => {
                            format!("no value of {name} satisfies the rule's {narrowing}")
                        }
                        None => format!("nothing satisfies the rule's {narrowing}"),
                    };
                    Proof::at(None, text)
                }),
        );
    }

    let (first, rest) = proofs.split_first()?;
    let mut warning = TypeError::NeverFires.diagnostic();
    warning = match first.span.or(source.span) {
        Some(span) => warning.with_label(span, first.text.clone()),
        None => warning.with_note(first.text.clone()),
    };
    for proof in rest {
        warning = match proof.span {
            Some(span) => warning.with_label(span, proof.text.clone()),
            None => warning.with_note(proof.text.clone()),
        };
    }

    // A label or an empty predicate named close to a builtin probably misspells a call.
    let hint = columns.iter().find_map(builtin_hint).or_else(|| {
        rule.body.iter().find_map(|atom| {
            let empty = context.types[&atom.table].iter().any(Type::is_empty);
            empty
                .then(|| builtin_predicate_hint(context.table_names[&atom.table].predicate))
                .flatten()
        })
    });
    if let Some(hint) = hint {
        warning = warning.with_hint(hint);
    }

    Some(warning)
}

/// Returns the proofs that a rule can never fire, or none if there is no proof.
fn rule_proofs(rule: &CompiledRule, context: &ProofContext<'_>, columns: &[Type]) -> Vec<Proof> {
    let mut proofs = Vec::new();

    for (variable, column) in columns.iter().enumerate().take(rule.variables) {
        if column.is_empty() {
            proofs.push(variable_proof(rule, context, variable));
        }
    }

    let tests = condition_tests(rule, columns, context.referenced);

    // The columns that a pattern that never matches tests.
    // What is extracted from them follows from the pattern, and is not reported again.
    let mut dead_patterns: Vec<VariableId> = Vec::new();
    for filter in &rule.filters {
        if filter.inputs.iter().any(|&input| columns[input].is_empty()) {
            continue;
        }

        let inputs: Vec<Type> = filter
            .inputs
            .iter()
            .map(|&input| columns[input].clone())
            .collect();

        // An exact result decides the condition outright, which is how
        // a pattern's guard against a known shape is proven never to hold.
        let failure = match filter.program.infer(&inputs, context.referenced) {
            Inferred::Exact(exact) => match exact.as_ref().effective_boolean_value() {
                Ok(true) => continue,
                Ok(false) => FilterFailure::False,
                Err(_) => FilterFailure::Fails,
            },
            Inferred::Bound(result) => {
                if result.domains().intersects(DomainSet::TRUTHY) {
                    continue;
                }
                if result.is_empty() {
                    FilterFailure::Fails
                } else {
                    FilterFailure::Never(result)
                }
            }
        };
        if matches!(filter.origin, FilterOrigin::Pattern(_)) {
            dead_patterns.extend(&filter.inputs);
        }

        proofs.push(filter_proof(rule, context, filter, &inputs, &failure));

        // A condition can fail every row because a test in it passes every value,
        // which a test against a type name does where the name suggests otherwise.
        for test in &tests {
            if std::ptr::eq(test.condition, filter)
                && test.always_passes(context.referenced)
                && !test.is_known(context.referenced)
            {
                let note = type_name_note(test, context.referenced);
                if proofs.iter().all(|proof| proof.text != note) {
                    proofs.push(Proof::at(None, note));
                }
            }
        }
    }

    for (index, computed) in rule.computed.iter().enumerate() {
        // A computed column is reported only if all its inputs can hold values,
        // since empty inputs are reported for their own variables.
        // Filters are reported first, since a pattern that never matches
        // explains more than the empty extractions that follow from it.
        let column = rule.variables + index;
        if columns[column].is_empty()
            && computed
                .inputs
                .iter()
                .all(|&input| !columns[input].is_empty() && !dead_patterns.contains(&input))
        {
            let text = match source_name(context.source, column) {
                Some(name) => format!("{name} is always undefined"),
                // Every unnamed computed column that can be empty is an
                // expression in the head or in its aggregate.
                None => String::from("an expression in the head is always undefined"),
            };
            proofs.push(Proof::at(None, text));
        }
    }

    if let Some(aggregate) = &rule.aggregate {
        for function in &aggregate.functions {
            if matches!(function.kind, AggregateKind::Sum | AggregateKind::Average)
                && let Some(input) = function.input
                && !columns[input].is_empty()
                && !columns[input]
                    .domains()
                    .intersects(DomainSet::NUMERIC | DomainSet::ORDERED_DURATION)
            {
                proofs.push(Proof::at(
                    None,
                    format!(
                        "the aggregated values have type {}, never numbers or durations",
                        TypeSyntax::within(&columns[input], context.referenced)
                    ),
                ));
            }
        }
    }

    proofs
}

/// How a filter that provably never holds fails every row.
enum FilterFailure {
    /// It is always false.
    False,
    /// It always fails to evaluate.
    Fails,
    /// It always evaluates to a value of this type, which is never true.
    Never(Type),
}

/// Returns why a filter fails every row,
/// told in terms of the part of the rule's text that the filter comes from.
///
/// `inputs` contains the types of the filter's inputs.
fn filter_proof(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    filter: &RuleFilter,
    inputs: &[Type],
    failure: &FilterFailure,
) -> Proof {
    let is_false = matches!(failure, FilterFailure::False);
    let text = match filter.origin {
        // A shape test reads only the value it tests.
        FilterOrigin::Pattern(_) if is_false && inputs.len() == 1 => format!(
            "this pattern never matches a value of type {}",
            TypeSyntax::within(&inputs[0], context.referenced)
        ),
        FilterOrigin::Pattern(_) => String::from("this pattern never matches"),
        FilterOrigin::Constant(_) if is_false && inputs.len() == 1 => {
            match atom_column(rule, context, filter.inputs[0]) {
                Some((predicate, column)) => format!(
                    "argument {} of `{predicate}` has values of type {}, never this constant",
                    column + 1,
                    TypeSyntax::within(&inputs[0], context.referenced)
                ),
                None => format!(
                    "this argument has values of type {}, never this constant",
                    TypeSyntax::within(&inputs[0], context.referenced)
                ),
            }
        }
        FilterOrigin::Constant(_) => String::from("this constant never matches"),
        // The filter compares the later occurrence with the earlier one.
        FilterOrigin::Repeated(_) if is_false && inputs.len() == 2 => format!(
            "{} would have to be {} and {} at once",
            variable_name(context.source, filter.inputs[1]),
            TypeSyntax::within(&inputs[1], context.referenced),
            TypeSyntax::within(&inputs[0], context.referenced)
        ),
        FilterOrigin::Repeated(_) => String::from("this repeated variable never matches"),
        FilterOrigin::Expression(_) if is_false => {
            String::from("no fact has the value of this expression as this argument")
        }
        FilterOrigin::Expression(_) => String::from("this argument is always undefined"),
        FilterOrigin::Condition(_) => match failure {
            FilterFailure::False => String::from("this condition is always false"),
            FilterFailure::Fails => String::from("this condition is never true"),
            FilterFailure::Never(result) => format!(
                "the value of this condition has type {}, which is never true",
                TypeSyntax::within(result, context.referenced)
            ),
        },
    };

    Proof::at(filter.origin.span(), text)
}

/// Returns the predicate and the column, counted from 0, that a body variable is read
/// from, or `None` if no positive atom binds it.
fn atom_column<'a>(
    rule: &CompiledRule,
    context: &ProofContext<'a>,
    variable: VariableId,
) -> Option<(&'a str, usize)> {
    rule.body.iter().find_map(|atom| {
        let position = atom.variables.iter().position(|&bound| bound == variable)?;
        let table = context.table_names.get(&atom.table)?;
        Some((table.predicate, position))
    })
}

/// Returns why a variable can have no value:
/// the first atom column at which the intersection of its types becomes empty.
///
/// If no atom column empties it, the expression of its binding is always undefined.
fn variable_proof(rule: &CompiledRule, context: &ProofContext<'_>, variable: usize) -> Proof {
    let source = context.source;
    let name = source_name(source, variable);

    let mut running = Type::ANY;
    for atom in &rule.body {
        for (position, &bound) in atom.variables.iter().enumerate() {
            if bound != variable {
                continue;
            }

            let column = &context.types[&atom.table][position];
            let predicate = context.table_names[&atom.table].predicate;
            if column.is_empty() {
                return Proof::at(None, format!("`{predicate}` never has facts"));
            }

            let narrowed = running.intersect_within(column, context.referenced);
            if narrowed.is_empty() {
                return Proof::at(
                    None,
                    format!(
                        "{} would have to be {} and {} at once",
                        variable_name(source, variable),
                        TypeSyntax::within(&running, context.referenced),
                        TypeSyntax::within(column, context.referenced)
                    ),
                );
            }

            running = narrowed;
        }
    }

    // The atoms agree, so the expression bound to the column can have no value.
    match name {
        Some(name) => Proof::at(None, format!("{name} is always undefined")),
        None => {
            let span = rule
                .bindings
                .iter()
                .find(|binding| binding.target == variable)
                .and_then(|binding| binding.span);
            Proof::at(span, "this argument is always undefined")
        }
    }
}

/// Returns the written name of a rule column, formatted as a variable,
/// or `None` if it has none.
fn source_name(source: RuleSourceInfo<'_>, variable: usize) -> Option<String> {
    source
        .names
        .get(variable)
        .and_then(Option::as_deref)
        .map(|name| format!("`?{name}`"))
}

/// Returns the error for each rule column that the rule uses under two type names of which
/// neither contains the other.
///
/// The error has a note for each body atom that the column is read from,
/// and for each column of the other type name that a condition compares it with.
/// Two columns that clash only because a condition compares them are reported once,
/// at the first of them.
///
/// `joined` contains the types of the rule's columns before its conditions narrow them,
/// and `columns` contains the narrowed types.
pub(super) fn type_name_clashes(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    joined: &[Type],
    columns: &[Type],
) -> Vec<Diagnostic> {
    let mut problems = Vec::new();
    // The filters whose comparison the error of an earlier column tells.
    let mut told: Vec<usize> = Vec::new();
    for (column, datatype) in columns.iter().enumerate() {
        let Some(clash) = datatype.name_clash() else {
            continue;
        };

        let compared = if joined[column].name_clash().is_none() {
            comparisons(rule, context, joined, column)
        } else {
            Vec::new()
        };
        if !compared.is_empty() && compared.iter().all(|found| told.contains(&found.filter)) {
            continue;
        }
        told.extend(compared.iter().map(|found| found.filter));

        let variable = variable_name(context.source, column);
        let right = spelled(clash.right.iter());
        let mut problem = TypeError::TypeNameClash {
            variable: variable.clone(),
            left: spelled(clash.left.iter()),
            right: right.clone(),
        }
        .at(context.source.span);
        for origin in origins(rule, context, column, &variable) {
            problem = problem.with_note(origin.note);
        }
        for found in &compared {
            let other = source_name(context.source, found.other);
            match (rule.filters[found.filter].origin, other) {
                (FilterOrigin::Condition(_), Some(other)) => {
                    problem = problem.with_note(format!(
                        "{variable} is compared with {other}, which has values of type {}",
                        TypeSyntax::within(&joined[found.other], context.referenced)
                    ));
                }
                // The other column is the same variable, written again in the atom.
                (FilterOrigin::Repeated(_), None) => {
                    for origin in origins(rule, context, found.other, &variable) {
                        problem = problem.with_note(origin.note);
                    }
                }
                _ => {}
            }
        }

        // A clash inside a tuple or a map is not one that `asType` on the variable removes.
        if datatype.without_type_names().name_clash().as_ref() != Some(&clash) {
            let name = context.source.names.get(column).and_then(Option::as_deref);
            problem = problem.with_hint(match name {
                Some(name) => format!(
                    "if `?{name}` is meant to be both, write `asType(?{name}, {right})` where \
                     the rule uses it as a `{right}`"
                ),
                None => format!(
                    "if the value is meant to be both, write `asType(…, {right})` where the \
                     rule uses it as a `{right}`"
                ),
            });
        }
        problems.push(problem);
    }

    problems
}

/// A filter that gives a rule column the type name of another column that it reads.
struct Comparison {
    /// The index of the filter among the rule's filters.
    filter: usize,
    /// The other column.
    other: usize,
}

/// Returns the filters that give a rule column a second type name, each with the column
/// that the type name comes from.
///
/// Such a filter is a condition that compares the column with a variable of another type
/// name, or the equality of a variable that an atom repeats in an argument of another type
/// name.
///
/// `joined` contains the types of the rule's columns before its conditions narrow them.
fn comparisons(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    joined: &[Type],
    column: usize,
) -> Vec<Comparison> {
    let referenced = context.referenced;
    let mut found = Vec::new();
    for (index, filter) in rule.filters.iter().enumerate() {
        let Some(input) = filter.inputs.iter().position(|&input| input == column) else {
            continue;
        };

        let narrowed =
            filter
                .program
                .narrow(&read(joined, &filter.inputs), referenced, &Outcome::Holds);
        if joined[column]
            .intersect_within(&narrowed[input], referenced)
            .name_clash()
            .is_none()
        {
            continue;
        }

        for &other in &filter.inputs {
            if other != column
                && joined[column]
                    .intersect_within(&joined[other], referenced)
                    .name_clash_within(referenced)
                    .is_some()
            {
                found.push(Comparison {
                    filter: index,
                    other,
                });
            }
        }
    }

    found
}

/// Returns the warning for each condition of a rule that is always true and tests a value
/// against a type name with `isType`.
///
/// `tests` contains the `isType` tests of the rule's conditions on the columns as they are
/// before the conditions narrow them, which is how `joined` has them,
/// and `columns` contains the narrowed types.
/// A test of a column that the rule uses under two clashing type names is not reported,
/// since the rule has an error there.
pub(super) fn passing_type_tests(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    joined: &[Type],
    columns: &[Type],
    tests: &[ConditionTest<'_>],
) -> Vec<Diagnostic> {
    let referenced = context.referenced;
    let mut warnings = Vec::new();
    for tests in tests.chunk_by(|left, right| std::ptr::eq(left.condition, right.condition)) {
        let condition = tests[0].condition;
        let inputs = read(joined, &condition.inputs);
        let holds = match condition.program.infer(&inputs, referenced) {
            Inferred::Exact(exact) => exact.as_ref().effective_boolean_value() == Ok(true),
            _ => false,
        };
        let test = tests.iter().find(|test| {
            let clashes = test
                .column
                .is_some_and(|column| columns[column].name_clash().is_some());
            test.always_passes(referenced) && !clashes
        });
        let Some(test) = test.filter(|_| holds) else {
            continue;
        };

        let variable = test
            .column
            .and_then(|column| source_name(context.source, column));
        let values = match &variable {
            Some(name) => format!("every value of {name}"),
            None => String::from("every tested value"),
        };
        let known = test.is_known(referenced);
        let stated = if known {
            TypeSyntax::within(&test.value, referenced).to_string()
        } else {
            TypeSyntax::within(&test.tested.without_type_names(), referenced).to_string()
        };
        let label = if known {
            format!("{values} has type {stated}")
        } else {
            format!("{values} has type {stated}, which is all that `isType` checks here")
        };

        let mut warning = TypeError::ConditionAlwaysTrue.diagnostic();
        warning = match condition.origin.span().or(context.source.span) {
            Some(span) => warning.with_label(span, label),
            None => warning.with_note(label),
        };
        // The arguments that the value is read from are told if one of them has another
        // type than the label states.
        let origins = test
            .column
            .map(|column| {
                origins(
                    rule,
                    context,
                    column,
                    &variable_name(context.source, column),
                )
            })
            .unwrap_or_default();
        if origins.iter().any(|origin| origin.datatype != stated) {
            for origin in origins {
                warning = warning.with_note(origin.note);
            }
        }
        if !known {
            let tested = spelled(test.given_names());
            let value = variable.as_deref().unwrap_or("the value");
            warning = warning
                .with_note(type_name_note(test, referenced))
                .with_hint(format!(
                    "to keep only the values that are a `{tested}`, add an atom for {value} \
                     whose predicate is declared with `{tested}`"
                ))
                .with_hint(format!(
                    "to give {values} the type name `{tested}`, write `{}` where the rule \
                     needs a `{tested}`",
                    cast_text(context, test)
                ));
        }
        warnings.push(warning);
    }

    warnings
}

/// Returns the type names of one side of a clash of type names, as messages write them.
fn spelled<'a>(names: impl IntoIterator<Item = &'a TypeName>) -> String {
    let names: Vec<&str> = names.into_iter().map(TypeName::as_str).collect();
    names.join(" | ")
}

/// An argument of a body atom that a rule column is read from.
struct Origin {
    /// The type of the argument, as messages write it.
    datatype: String,
    /// The note that says which argument it is and what type it has.
    note: String,
}

/// Returns the arguments of the body atoms that a rule column is read from, in body order.
///
/// The notes call the column `name`.
fn origins(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    column: usize,
    name: &str,
) -> Vec<Origin> {
    let mut origins = Vec::new();
    for atom in &rule.body {
        for (position, _) in atom
            .variables
            .iter()
            .enumerate()
            .filter(|&(_, &variable)| variable == column)
        {
            let datatype =
                TypeSyntax::within(&context.types[&atom.table][position], context.referenced)
                    .to_string();
            let note = format!(
                "{name} is argument {} of `{}`, which has values of type {datatype}",
                position + 1,
                context.table_names[&atom.table].predicate,
            );
            origins.push(Origin { datatype, note });
        }
    }

    origins
}

/// Returns the note on why a test against a type name is true of a value that does not have
/// the type name.
fn type_name_note(test: &ConditionTest<'_>, referenced: &ReferencedTypes) -> String {
    format!(
        "a type name is not part of a value, so `isType` cannot tell a `{}` from another \
         value of type {}",
        spelled(test.given_names()),
        TypeSyntax::within(&test.named_values(), referenced)
    )
}

/// Returns the `asType` call that gives the tested value of a test the tested type,
/// with `…` for a value that is not a variable.
fn cast_text(context: &ProofContext<'_>, test: &ConditionTest<'_>) -> String {
    let names = context.source.names;
    let variable = test
        .column
        .and_then(|column| names.get(column)?.as_deref())
        .map_or_else(|| String::from("…"), |name| format!("?{name}"));

    format!(
        "asType({variable}, {})",
        TypeSyntax::within(&test.tested, context.referenced)
    )
}

/// Returns the error for each `asType` call of a rule whose value is not shown to lie in its
/// type, at the expression that calls it, or at the rule if that position is not known.
///
/// `columns` contains the types of the rule's columns.
pub(super) fn unshown_casts(
    rule: &CompiledRule,
    context: &ProofContext<'_>,
    columns: &[Type],
) -> Vec<Diagnostic> {
    unproved_casts(rule, columns, context.referenced)
        .into_iter()
        .map(|(cast, span)| {
            let target = TypeSyntax::within(&cast.target, context.referenced);
            cast_not_shown(&cast, context.referenced)
                .at(span.or(context.source.span))
                .with_hint(format!(
                    "add a condition that keeps only these values, as `isType(…, {target})`"
                ))
        })
        .collect()
}

/// Returns how messages name a rule column:
/// by its written name, or as a value if it has none.
pub(super) fn variable_name(source: RuleSourceInfo<'_>, variable: usize) -> String {
    source_name(source, variable).unwrap_or_else(|| String::from("a value"))
}

/// Returns a hint if a type conflict involves a labeled tuple whose label differs from a
/// builtin's name only in case,
/// or is one edit away from a builtin's name and has at least three characters.
///
/// `strlen(?x)` where a number was expected is probably meant to be `STRLEN(?x)`,
/// and `loh(?x)` a misspelled `LOG(?x)`.
/// The hint is given only for a conflict,
/// since without type information a name close to a builtin's is just a name.
pub(crate) fn builtin_hint(written: &Type) -> Option<String> {
    let label = tuple_label(written)?;
    let builtin = Operator::differing_in_case(label).or_else(|| {
        let near = Operator::NAMES
            .iter()
            .find(|builtin| label.len() >= 3 && one_edit_apart(label, builtin))?;
        Operator::from_name(near)
    })?;

    Some(format!(
        "write `{}(…)` to call the builtin, since `{label}(…)` builds a labeled tuple",
        builtin.name()
    ))
}

/// Returns a hint if a predicate's name differs from a builtin's name only in case.
///
/// `isinteger(?x)` in a rule's body reads a predicate,
/// which is probably meant to be a call of `isInteger`.
/// The hint is given only where a problem is reported,
/// since `log` or `sum` may well be the name of a predicate.
///
/// A predicate `not`, as in `not(p(?x))`, is probably meant to negate an atom instead.
pub(crate) fn builtin_predicate_hint(predicate: &str) -> Option<String> {
    if predicate.eq_ignore_ascii_case("not") {
        return Some(format!(
            "write `not p(…)` without parentheses to negate an atom, \
             since `{predicate}(…)` reads a predicate"
        ));
    }

    let builtin = Operator::differing_in_case(predicate)?;

    Some(format!(
        "write `{}(…)` to call the builtin, since `{predicate}` is read as a predicate",
        builtin.name()
    ))
}

/// Returns the first exactly known tuple label in a type, searching nested shapes too.
fn tuple_label(written: &Type) -> Option<&str> {
    written
        .tuple_shapes()?
        .iter()
        .find_map(|shape| match &shape.label {
            LabelBound::Exactly(Some(label)) => Some(&**label),
            _ => shape.elements.iter().find_map(tuple_label),
        })
}

/// Returns whether two names are one edit apart (a substitution, insertion, or deletion),
/// compared case-insensitively.
fn one_edit_apart(written: &str, builtin: &str) -> bool {
    let (written, builtin) = (written.to_ascii_uppercase(), builtin.to_ascii_uppercase());
    let (written, builtin) = (written.as_bytes(), builtin.as_bytes());
    let (short, long) = if written.len() <= builtin.len() {
        (written, builtin)
    } else {
        (builtin, written)
    };
    if long.len() - short.len() > 1 {
        return false;
    }

    let prefix = short
        .iter()
        .zip(long)
        .take_while(|(left, right)| left == right)
        .count();
    if short.len() == long.len() {
        // One substitution: everything past the difference agrees.
        prefix < short.len() && short[prefix + 1..] == long[prefix + 1..]
    } else {
        // One insertion: the suffix realigns past the extra character.
        short[prefix..] == long[prefix + 1..]
    }
}
