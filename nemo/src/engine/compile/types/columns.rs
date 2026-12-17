//! The types of a rule's columns, narrowed by the rule's conditions,
//! and the table columns that the rule writes.

use std::collections::HashMap;

use nemo_physical::{
    function::{Inferred, Outcome, StackProgram, UnprovedCast},
    management::TableId,
    value::{DomainSet, Reference, ReferencedTypes, Type, TypeName, ValueDomain},
};

use crate::{
    engine::compile::compiled::{
        AggregateColumn, CompiledAggregate, CompiledRule, ExistentialTerm, FilterOrigin, RuleFilter,
    },
    model::{AggregateKind, Span},
};

/// An expression of a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Expression {
    /// The binding with this index.
    Binding(usize),
    /// The computed column with this index.
    Computed(usize),
}

/// An instruction of an expression of a rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Instruction {
    /// The expression.
    expression: Expression,
    /// The position of the instruction in the program of the expression.
    position: usize,
}

/// The places where the expressions of one rule make structures.
///
/// An instruction that makes a tuple or a map of its operands has a place, and so has a
/// constant that is one (see [StackProgram::structure_makers]).
/// The type of what the instruction makes is the reference to its place.
/// The place has the shapes of the structures that the instruction makes on the rows that
/// the conditions of the rule keep, with what its operands can be as their components.
#[derive(Debug)]
pub(super) struct RulePlaces {
    /// The place of each instruction that makes structures.
    instructions: HashMap<Instruction, Reference>,
}

impl RulePlaces {
    /// Adds a place for each instruction of a rule that makes structures.
    ///
    /// The place of a constant is that of its type, which constants and facts of the same
    /// type share. It has the structure of the constant,
    /// and each structure inside it has a place of its own.
    pub(super) fn of(rule: &CompiledRule, types: &mut ReferencedTypes) -> Self {
        let mut instructions = HashMap::new();
        for produced in producing(rule) {
            for (position, constant) in produced.program.structure_makers() {
                let of_constant = constant.and_then(|constant| {
                    let placed = types.placed(&Type::of_whole_value(constant.as_ref()));
                    placed.as_reference().cloned()
                });
                let instruction = Instruction {
                    expression: produced.expression,
                    position,
                };
                instructions.insert(
                    instruction,
                    of_constant.unwrap_or_else(|| types.add_place()),
                );
            }
        }

        Self { instructions }
    }

    /// Returns the function that gives the instructions of an expression the reference to
    /// the place where they make their structures.
    ///
    /// The structures that an instruction makes go into `made`, with its place.
    fn place_of<'a>(
        &'a self,
        expression: Expression,
        made: &'a mut Vec<(Reference, Type)>,
    ) -> impl FnMut(usize, &Inferred) -> Option<Type> + 'a {
        move |position, inferred| {
            let instruction = Instruction {
                expression,
                position,
            };
            let place = self.instructions.get(&instruction)?;
            made.push((place.clone(), inferred.bound().into_owned()));

            Some(Type::reference(place.clone()))
        }
    }
}

/// The types of a rule's columns, with the structures that its instructions make.
#[derive(Debug)]
pub(super) struct RuleColumns {
    /// The type of each column on the rows that the body atoms and the bindings give,
    /// before a condition narrows it.
    ///
    /// A proof that the rule cannot fire is told in terms of these types.
    pub(super) joined: Vec<Type>,
    /// The type of each column on the rows that the conditions keep.
    pub(super) columns: Vec<Type>,
    /// The types of the structures that the instructions make on the kept rows,
    /// each with the place of its instruction.
    made: Vec<(Reference, Type)>,
}

impl RuleColumns {
    /// Adds the structures that the instructions make to their places,
    /// and returns whether the type of a place changed.
    pub(super) fn keep_made(&self, types: &mut ReferencedTypes) -> bool {
        let mut changed = false;
        for (place, made) in &self.made {
            changed |= types.add_to_place(place, made);
        }

        changed
    }
}

/// Returns the types that each of a rule's columns can hold.
///
/// A variable's type is met from the types of the table columns that it joins,
/// and for a bound column also from what its expression produces.
/// A computed column can hold what its expression produces.
/// The rule's conditions, bindings and computed columns then narrow the columns that they
/// read, since a row is kept only if every condition holds, every binding produces its
/// column's value, and every computed column can be evaluated.
///
/// `referenced` contains the types of the table columns and of the places,
/// and `places` the places of the rule's instructions.
/// While the columns are narrowed, a structure that an expression builds has its shapes as
/// its type. On the rows that are kept, its type is the reference to the place of the
/// instruction that builds it, and this is what the rule writes.
/// No column is narrowed by the type of a place that the rule itself fills.
pub(super) fn rule_columns(
    rule: &CompiledRule,
    places: &RulePlaces,
    referenced: &ReferencedTypes,
) -> RuleColumns {
    let types = referenced
        .columns()
        .expect("the analysis keeps the column types in the table");

    // The joined rows: every expression gives its column a type, and narrows none.
    let mut joined = vec![Type::ANY; rule.variables + rule.computed.len()];
    for atom in &rule.body {
        let table = &types[&atom.table];
        for (position, &variable) in atom.variables.iter().enumerate() {
            joined[variable] = joined[variable].intersect_within(&table[position], referenced);
        }
    }
    each_state(&mut joined, |joined| {
        for produced in producing(rule) {
            let inferred = produced
                .program
                .infer(&read(joined, produced.inputs), referenced);
            refine(joined, produced.target, inferred, referenced);
        }
    });

    // The kept rows: the conditions, bindings and computed columns narrow what they read.
    let mut columns = joined.clone();
    each_state(&mut columns, |columns| {
        for produced in producing(rule) {
            let Produced {
                target,
                program,
                inputs,
                ..
            } = produced;
            let inferred = program.infer(&read(columns, inputs), referenced);
            refine(columns, target, inferred, referenced);

            // A row for which the expression fails, or gives another value than its
            // column has, is dropped.
            let outcome = Outcome::Within(columns[target].clone());
            let narrowed = program.narrow(&read(columns, inputs), referenced, &outcome);
            narrow(columns, inputs, narrowed, referenced);
        }

        for filter in &rule.filters {
            let known = read(columns, &filter.inputs);
            let narrowed = filter.program.narrow(&known, referenced, &Outcome::Holds);
            narrow(columns, &filter.inputs, narrowed, referenced);
        }
    });

    // What the expressions make on the kept rows, at the places of their instructions.
    let mut made = Vec::new();
    for produced in producing(rule) {
        let Produced {
            expression,
            target,
            program,
            inputs,
        } = produced;
        let mut place_of = places.place_of(expression, &mut made);
        let inferred = program.infer_placed(&read(&columns, inputs), referenced, &mut place_of);
        refine(&mut columns, target, inferred, referenced);
    }

    RuleColumns {
        joined,
        columns,
        made,
    }
}

/// An expression of a rule that gives a column its value.
struct Produced<'a> {
    /// The expression.
    expression: Expression,
    /// The column.
    target: usize,
    /// The program of the expression.
    program: &'a StackProgram,
    /// The columns that the program reads.
    inputs: &'a [usize],
}

/// Returns the expressions of a rule that give a column its value,
/// the bindings and then the computed columns.
fn producing(rule: &CompiledRule) -> impl Iterator<Item = Produced<'_>> {
    let bindings = rule
        .bindings
        .iter()
        .enumerate()
        .map(|(index, binding)| Produced {
            expression: Expression::Binding(index),
            target: binding.target,
            program: &binding.program,
            inputs: &binding.inputs,
        });
    let computed = rule
        .computed
        .iter()
        .enumerate()
        .map(|(index, computed)| Produced {
            expression: Expression::Computed(index),
            target: rule.variables + index,
            program: &computed.program,
            inputs: &computed.inputs,
        });

    bindings.chain(computed)
}

/// Calls `step` on the types of a rule's columns until they are as they were before a
/// call.
///
/// Expressions read columns that other expressions narrow.
/// A type of a column is made of the references and domains of the table columns and of
/// the shapes that the rule's expressions write, so there are finitely many states of the
/// columns, and this ends when one comes again.
fn each_state(columns: &mut Vec<Type>, mut step: impl FnMut(&mut Vec<Type>)) {
    let mut states: Vec<Vec<Type>> = Vec::new();
    while !states.contains(columns) {
        states.push(columns.clone());
        step(columns);
    }
}

/// Returns the types that the conditions and expressions of a rule test values against.
pub(super) fn tested_types(rule: &CompiledRule) -> impl Iterator<Item = &Type> {
    let produced = producing(rule).map(|produced| produced.program);
    let filters = rule.filters.iter().map(|filter| &filter.program);

    produced.chain(filters).flat_map(StackProgram::tested_types)
}

/// Returns the types of the columns that an expression reads, in input order.
pub(super) fn read(columns: &[Type], inputs: &[usize]) -> Vec<Type> {
    inputs.iter().map(|&input| columns[input].clone()).collect()
}

/// Narrows a rule column to what its expression is inferred to produce.
fn refine(columns: &mut [Type], column: usize, inferred: Inferred, referenced: &ReferencedTypes) {
    columns[column] = inferred
        .into_bound()
        .intersect_within(&columns[column], referenced);
}

/// Intersects the columns that an expression reads with their narrowed types, in input order.
fn narrow(
    columns: &mut [Type],
    inputs: &[usize],
    narrowed: Vec<Type>,
    referenced: &ReferencedTypes,
) {
    for (&input, narrowed) in inputs.iter().zip(narrowed) {
        columns[input] = columns[input].intersect_within(&narrowed, referenced);
    }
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
                    ExistentialTerm::Constant(value) => {
                        (Type::of_whole_value(value.as_ref()), None)
                    }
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
