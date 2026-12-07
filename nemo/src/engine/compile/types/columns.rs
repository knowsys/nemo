//! The types of a rule's columns, narrowed by the rule's conditions,
//! and the table columns that the rule writes.

use nemo_physical::{
    function::{Inferred, Outcome, StackProgram, UnprovedCast},
    management::TableId,
    value::{DomainSet, Reference, ReferencedTypes, Type, TypeName, ValueDomain},
};

use crate::{
    engine::compile::{
        compiled::{
            AggregateColumn, CompiledAggregate, CompiledRule, ExistentialTerm, FilterOrigin,
            RuleFilter,
        },
        strata::Recursion,
    },
    model::{AggregateKind, Span},
};

/// A rule as the analysis reads it: the rule, and which predicates it reads within its own
/// recursion.
#[derive(Clone, Copy)]
pub(super) struct AnalyzedRule<'a> {
    /// The rule.
    pub(super) rule: &'a CompiledRule,
    /// The index of the rule in the program.
    pub(super) index: usize,
    /// The recursions of the program's rules.
    pub(super) recursion: &'a Recursion,
}

/// Returns the types that each of a rule's columns can hold.
///
/// A variable's type is the intersection of the types of the table columns that it joins,
/// and for a bound column also of what its expression produces.
/// A computed column can hold what its expression produces.
/// The rule's conditions, bindings and computed columns then narrow the columns that they
/// read, since a row is kept only if every condition holds, every binding produces its
/// column's value, and every computed column can be evaluated.
///
/// `types` contains the types of the table columns.
/// A structure that the rule builds from a value of a table column of its own recursion
/// refers to that column in place of a copy of its type.
/// The type of such a structure then stays the same while the recursion builds deeper values.
pub(super) fn rule_columns(rule: AnalyzedRule<'_>, types: &ReferencedTypes) -> Vec<Type> {
    columns_of(rule, types, true)
}

/// Returns the types that each of a rule's columns can hold before its conditions narrow
/// them.
///
/// A proof that the rule cannot fire is told in terms of these types.
pub(super) fn joined_columns(rule: AnalyzedRule<'_>, types: &ReferencedTypes) -> Vec<Type> {
    columns_of(rule, types, false)
}

/// Returns the types that each of a rule's columns can hold,
/// narrowed by its conditions, bindings and computed columns if `narrowing` is set
/// (see [rule_columns]).
fn columns_of(
    analyzed: AnalyzedRule<'_>,
    referenced: &ReferencedTypes,
    narrowing: bool,
) -> Vec<Type> {
    let AnalyzedRule {
        rule,
        index,
        recursion,
    } = analyzed;
    let types = referenced
        .columns()
        .expect("the analysis keeps the column types in the table");
    let mut columns = vec![Type::ANY; rule.variables + rule.computed.len()];

    // The table column that contains every value of a rule column, where one is known.
    let mut origins: Vec<Option<Reference>> = vec![None; columns.len()];
    for atom in &rule.body {
        let table = &types[&atom.table];
        let recursive = recursion.reads_own(index, atom.table);
        for (position, &variable) in atom.variables.iter().enumerate() {
            columns[variable] = columns[variable].intersect_within(&table[position], referenced);
            if recursive && origins[variable].is_none() {
                origins[variable] = Some(Reference::Column(atom.table, position));
            }
        }
    }

    // Expressions read columns that other expressions narrow. The loop ends because the
    // columns only shrink, and a column gets an origin once.
    loop {
        let mut changed = false;
        for binding in &rule.bindings {
            let inputs = read(&columns, &binding.inputs);
            let inferred = binding.program.infer_from(
                &read_with_origins(&columns, &origins, &binding.inputs),
                referenced,
            );
            changed |= refine(
                &mut columns,
                &mut origins,
                binding.target,
                inferred,
                referenced,
            );
            if narrowing {
                let outcome = Outcome::Within(columns[binding.target].clone());
                let narrowed = binding.program.narrow(&inputs, referenced, &outcome);
                changed |= narrow(&mut columns, &binding.inputs, narrowed, referenced);
            }
        }

        if narrowing {
            for filter in &rule.filters {
                let inputs = read(&columns, &filter.inputs);
                let narrowed = filter.program.narrow(&inputs, referenced, &Outcome::Holds);
                changed |= narrow(&mut columns, &filter.inputs, narrowed, referenced);
            }
        }

        for (index, computed) in rule.computed.iter().enumerate() {
            let column = rule.variables + index;
            let inputs = read(&columns, &computed.inputs);
            let inferred = computed.program.infer_from(
                &read_with_origins(&columns, &origins, &computed.inputs),
                referenced,
            );
            changed |= refine(&mut columns, &mut origins, column, inferred, referenced);

            // A row for which a computed column fails is dropped.
            if narrowing {
                let outcome = Outcome::Within(columns[column].clone());
                let narrowed = computed.program.narrow(&inputs, referenced, &outcome);
                changed |= narrow(&mut columns, &computed.inputs, narrowed, referenced);
            }
        }

        if !changed {
            break;
        }
    }

    columns
}

/// Returns the types of the columns that an expression reads, in input order.
pub(super) fn read(columns: &[Type], inputs: &[usize]) -> Vec<Type> {
    inputs.iter().map(|&input| columns[input].clone()).collect()
}

/// Returns what is known of the columns that an expression reads, in input order:
/// the type of each, with its origin if it has one.
fn read_with_origins(
    columns: &[Type],
    origins: &[Option<Reference>],
    inputs: &[usize],
) -> Vec<Inferred> {
    inputs
        .iter()
        .map(|&input| match &origins[input] {
            Some(origin) => Inferred::Referenced(columns[input].clone(), origin.clone()),
            None => Inferred::Bound(columns[input].clone()),
        })
        .collect()
}

/// Narrows a rule column to what its expression is inferred to produce,
/// and returns whether the column or its origin changed.
///
/// The inferred type goes first in the intersection: where the two differ only in that one
/// refers to a table column and the other has a copy of its type, the reference stays.
fn refine(
    columns: &mut [Type],
    origins: &mut [Option<Reference>],
    column: usize,
    inferred: Inferred,
    referenced: &ReferencedTypes,
) -> bool {
    let mut changed = false;
    if origins[column].is_none()
        && let Some(reference) = inferred.reference()
    {
        origins[column] = Some(reference.clone());
        changed = true;
    }

    let refined = inferred
        .into_bound()
        .intersect_within(&columns[column], referenced);
    if refined != columns[column] {
        columns[column] = refined;
        changed = true;
    }

    changed
}

/// Intersects the columns that an expression reads with their narrowed types, in input order,
/// and returns whether any column shrank.
fn narrow(
    columns: &mut [Type],
    inputs: &[usize],
    narrowed: Vec<Type>,
    referenced: &ReferencedTypes,
) -> bool {
    let mut changed = false;
    for (&input, narrowed) in inputs.iter().zip(narrowed) {
        let refined = columns[input].intersect_within(&narrowed, referenced);
        if refined != columns[input] {
            columns[input] = refined;
            changed = true;
        }
    }

    changed
}

/// Calls `action` for every table column that a rule writes,
/// in its head atoms, its aggregate head and its existential inserts.
///
/// `action` receives the table, the position, the type of the written values,
/// and the rule column that the values come from, if there is one.
pub(super) fn each_write(
    rule: &CompiledRule,
    columns: &[Type],
    referenced: &ReferencedTypes,
    mut action: impl FnMut(TableId, usize, &Type, Option<usize>),
) {
    for head in &rule.heads {
        for (position, &column) in head.columns.iter().enumerate() {
            action(head.table, position, &columns[column], Some(column));
        }
    }

    if let Some(aggregate) = &rule.aggregate {
        for (position, written) in aggregate_output(aggregate, columns, referenced)
            .iter()
            .enumerate()
        {
            action(aggregate.table, position, written, None);
        }
    }
    if let Some(existential) = &rule.existential {
        for atom in &existential.inserts {
            for (position, term) in atom.columns.iter().enumerate() {
                let (written, origin) = match term {
                    ExistentialTerm::Frontier(index) => {
                        let column = existential.frontier[*index];
                        (columns[column].clone(), Some(column))
                    }
                    ExistentialTerm::Existential(_) => (Type::of(ValueDomain::Null), None),
                    ExistentialTerm::Constant(value) => (Type::of_value(value.as_ref()), None),
                };
                action(atom.table, position, &written, origin);
            }
        }
    }
}

/// Returns the values that the `asType` calls of a rule take as values of a type without
/// their types showing that they lie in it,
/// each with the position of the expression that calls it, if that is known.
///
/// `columns` contains the types of the rule's columns.
pub(super) fn unproved_casts(
    rule: &CompiledRule,
    columns: &[Type],
    referenced: &ReferencedTypes,
) -> Vec<(UnprovedCast, Option<Span>)> {
    let mut unproved = Vec::new();
    let mut check = |program: &StackProgram, inputs: Vec<Type>, span: Option<Span>| {
        let casts = program.unproved_casts(&inputs, referenced);
        unproved.extend(casts.into_iter().map(|cast| (cast, span)));
    };
    for binding in &rule.bindings {
        check(
            &binding.program,
            read(columns, &binding.inputs),
            binding.span,
        );
    }
    for filter in &rule.filters {
        check(
            &filter.program,
            read(columns, &filter.inputs),
            filter.origin.span(),
        );
    }
    for computed in &rule.computed {
        check(&computed.program, read(columns, &computed.inputs), None);
    }
    if let Some(aggregate) = &rule.aggregate {
        let space = aggregate_space(aggregate, columns);
        for computed in &aggregate.post {
            check(&computed.program, read(&space, &computed.inputs), None);
        }
    }

    unproved
}

/// An `isType` test in a condition that the body of a rule states.
pub(super) struct ConditionTest<'a> {
    /// The condition.
    pub(super) condition: &'a RuleFilter,
    /// The rule column whose values are tested, if the test reads a column as it is.
    pub(super) column: Option<usize>,
    /// The type of the tested values.
    pub(super) value: Type,
    /// The type that the values are tested against.
    pub(super) tested: Type,
}

impl ConditionTest<'_> {
    /// Returns whether the test is against a type name and true of every tested value.
    ///
    /// A value does not contain its type name, so the test reads only what the type name
    /// stands for.
    pub(super) fn always_passes(&self, referenced: &ReferencedTypes) -> bool {
        !self.value.is_empty()
            && !self.named_domains().is_empty()
            && self
                .value
                .is_subset_without_type_names(&self.tested, referenced)
    }

    /// Returns whether the tested values already have the type names that the test is
    /// against, or type names that fit them.
    pub(super) fn is_known(&self, referenced: &ReferencedTypes) -> bool {
        let named = self.named_domains();
        self.value.is_subset(&self.tested, referenced)
            && ValueDomain::ALL
                .iter()
                .filter(|&&domain| named.contains(domain))
                .all(|&domain| self.value.type_names_of(domain).is_some())
    }

    /// Returns the type names that the tested type gives to the tested values.
    pub(super) fn given_names(&self) -> Vec<&TypeName> {
        let named = self.named_domains();
        let mut given: Vec<&TypeName> = Vec::new();
        for (domain, names) in self.tested.type_names() {
            for name in names {
                if named.contains(domain) && !given.contains(&name) {
                    given.push(name);
                }
            }
        }

        given
    }

    /// Returns the values that the tested type gives a type name to, without the type name.
    pub(super) fn named_values(&self) -> Type {
        self.tested
            .without_type_names()
            .intersect(&Type::of_domains(self.named_domains()))
    }

    /// Returns the domains of the tested values to which the tested type gives type names.
    fn named_domains(&self) -> DomainSet {
        let held = self.value.domains();
        self.tested
            .type_names()
            .filter(|&(domain, _)| held.contains(domain))
            .fold(DomainSet::EMPTY, |named, (domain, _)| named.with(domain))
    }
}

/// Returns the `isType` tests in the conditions that the body of a rule states,
/// in the order of the conditions.
///
/// `columns` contains the types of the rule's columns.
pub(super) fn condition_tests<'a>(
    rule: &'a CompiledRule,
    columns: &[Type],
    referenced: &ReferencedTypes,
) -> Vec<ConditionTest<'a>> {
    let mut tests = Vec::new();
    for condition in &rule.filters {
        if !matches!(condition.origin, FilterOrigin::Condition(_)) {
            continue;
        }

        let inputs = read(columns, &condition.inputs);
        for test in condition.program.type_tests(&inputs, referenced) {
            tests.push(ConditionTest {
                condition,
                column: test.input.map(|input| condition.inputs[input]),
                value: test.value,
                tested: test.tested,
            });
        }
    }

    tests
}

/// Returns the types of the row that the post programs of an aggregate head read:
/// the group columns, followed by the aggregates' results.
fn aggregate_space(aggregate: &CompiledAggregate, columns: &[Type]) -> Vec<Type> {
    let results = aggregate.functions.iter().map(|function| {
        // Only a count may have no input, and the count's arm reads none.
        let input = || function.input.expect("only a match count has no input");
        match function.kind {
            AggregateKind::Count => Type::of(ValueDomain::Integer),
            // A sum adds its inputs, and an average divides the sum by the count,
            // so the numbers promote as they do under `+` and `/`:
            // an exact sum of integers is an integer, and an exact average can be any
            // exact number. Durations sum and average to durations of one kind.
            // Extrema return one of their inputs, whatever its type.
            AggregateKind::Sum | AggregateKind::Average => {
                let domains = columns[input()].domains();
                let mut result = domains & DomainSet::NUMERIC;
                if domains.intersects(DomainSet::EXACT) {
                    result |= match function.kind {
                        AggregateKind::Average => DomainSet::EXACT,
                        _ if domains.contains(ValueDomain::Decimal) => DomainSet::EXACT,
                        _ => DomainSet::INTEGER,
                    };
                }
                if domains.intersects(DomainSet::DURATION) {
                    result |= DomainSet::ORDERED_DURATION;
                }

                Type::of_domains(result)
            }
            AggregateKind::Min | AggregateKind::Max => columns[input()].clone(),
            // The lengths and keys of the results depend on the group,
            // so the types record only the domain.
            AggregateKind::Tuple => Type::of(ValueDomain::Tuple),
            AggregateKind::Map => Type::of(ValueDomain::Map),
        }
    });
    aggregate
        .group
        .iter()
        .map(|&group| columns[group].clone())
        .chain(results)
        .collect()
}

/// Returns the types that an aggregate head's columns can hold.
fn aggregate_output(
    aggregate: &CompiledAggregate,
    columns: &[Type],
    referenced: &ReferencedTypes,
) -> Vec<Type> {
    let space = aggregate_space(aggregate, columns);
    let results = &space[aggregate.group.len()..];
    let post: Vec<Type> = aggregate
        .post
        .iter()
        .map(|computed| {
            let inputs = read(&space, &computed.inputs);
            computed.program.infer(&inputs, referenced).into_bound()
        })
        .collect();

    aggregate
        .columns
        .iter()
        .map(|reference| match reference {
            AggregateColumn::Group(index) => columns[aggregate.group[*index]].clone(),
            AggregateColumn::Result(index) => results[*index].clone(),
            AggregateColumn::Post(index) => post[*index].clone(),
        })
        .collect()
}
