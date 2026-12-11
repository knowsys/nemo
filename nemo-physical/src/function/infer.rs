//! Inference, the evaluation of stack programs on types instead of values.
//!
//! Inference evaluates a program on abstract values.
//! An abstract value, an [Inferred], describes the values that an evaluation yields
//! if it succeeds, either exactly as one value, or by a bound, a [Type] that contains them.
//! The description over-approximates,
//! so an empty bound proves that the evaluation fails on every input.
//! [transfer] infers the result of one instruction.

use std::borrow::Cow;

use crate::{
    function::{EvaluationContext, OpCode, StackProgram, TestedType},
    value::{
        DataValue, DomainSet, LabelBound, MapShape, ReferencedTypes, TupleShape, TupleValue, Type,
        ValueDomain, ValueRef,
    },
};

#[cfg(debug_assertions)]
use crate::function::StackValue;

/// What is known of the values that an evaluation yields if it succeeds.
///
/// The knowledge over-approximates,
/// so an empty bound proves that the evaluation fails on every input.
#[derive(Debug, Clone)]
pub enum Inferred {
    /// The one value that every successful evaluation yields.
    Exact(DataValue),
    /// A type that contains every value that a successful evaluation yields.
    Bound(Type),
}

impl Inferred {
    /// Returns a type that contains every value,
    /// the bound itself or the precise type of the exact value.
    ///
    /// An exact value comes from the constants of a program,
    /// so its type describes it through every level.
    pub fn bound(&self) -> Cow<'_, Type> {
        match self {
            Inferred::Exact(value) => Cow::Owned(Type::of_whole_value(value.as_ref())),
            Inferred::Bound(bound) => Cow::Borrowed(bound),
        }
    }

    /// Returns the type that [bound](Self::bound) returns, without cloning a bound.
    pub fn into_bound(self) -> Type {
        match self {
            Inferred::Exact(value) => Type::of_whole_value(value.as_ref()),
            Inferred::Bound(bound) => bound,
        }
    }

    /// Returns the domains that the values can lie in, as far as the bound itself says:
    /// without the domains of what its references stand for.
    pub fn domains(&self) -> DomainSet {
        match self {
            Inferred::Exact(value) => DomainSet::of(value.domain()),
            Inferred::Bound(bound) => bound.domains(),
        }
    }

    /// Returns the one value that every successful evaluation yields, if it is known.
    pub fn exact(&self) -> Option<&DataValue> {
        match self {
            Inferred::Exact(value) => Some(value),
            Inferred::Bound(_) => None,
        }
    }

    /// Returns whether the knowledge allows a value,
    /// which must be the same term as the exact value or lie within the bound.
    #[cfg(debug_assertions)]
    fn admits(&self, value: ValueRef<'_>) -> bool {
        match self {
            Inferred::Exact(exact) => exact.as_ref() == value,
            Inferred::Bound(bound) => bound.admits(value, &ReferencedTypes::NONE),
        }
    }

    /// Returns the knowledge narrowed to values in the given domains.
    ///
    /// What the references of a bound stand for is not narrowed.
    fn within(self, domains: DomainSet) -> Self {
        match self {
            Inferred::Exact(value) if domains.contains(value.domain()) => Inferred::Exact(value),
            Inferred::Exact(_) => Inferred::Bound(Type::EMPTY),
            Inferred::Bound(bound) => Inferred::Bound(bound.intersect(&Type::of_domains(domains))),
        }
    }

    /// Returns what is known of the value, with the place where it is made in place of its
    /// bound, if `place_of` gives one.
    ///
    /// `place_of` is asked only for the result of an instruction at `position` whose bound
    /// has shapes of tuples or maps. It returns the type of a reference to the place where
    /// the instruction makes its structures, which contains every such result.
    pub(crate) fn placed(
        self,
        position: usize,
        place_of: &mut dyn FnMut(usize, &Inferred) -> Option<Type>,
    ) -> Self {
        let shaped = match &self {
            Inferred::Exact(value) => DomainSet::STRUCTURED.contains(value.domain()),
            Inferred::Bound(bound) => {
                bound.tuple_shapes().is_some() || bound.map_shapes().is_some()
            }
        };
        if !shaped {
            return self;
        }

        match place_of(position, &self) {
            Some(place) => Inferred::Bound(place),
            None => self,
        }
    }
}

/// Returns what is known of the result of an instruction if it succeeds.
///
/// `arguments` is what is known of the operands, in operand order,
/// `referenced` gives what the references of their types stand for,
/// and `types` contains the types that the program's instructions refer to.
///
/// The result is inferred in up to three steps.
/// 1. A deterministic instruction with exact operands is evaluated on them, see [fold].
/// 2. Otherwise, the instruction's [signature](OpCode::signature) bounds the result
///    by the domains that the operands can lie in.
/// 3. The connectives, the identity and domain tests, the concatenation
///    and the structure instructions refine that bound
///    by the shapes and exact values of their operands, see [refined].
pub(crate) fn transfer(
    operation: OpCode,
    arguments: &[Inferred],
    referenced: &ReferencedTypes,
    types: &[TestedType],
) -> Inferred {
    // An instruction that refers to a type of its program is not evaluated apart from it.
    let typed = matches!(operation, OpCode::InType(_) | OpCode::AsType(_));
    if !operation.is_nondeterministic()
        && !typed
        && !arguments.is_empty()
        && let Some(folded) = fold(operation, arguments)
    {
        return folded;
    }

    // The domains of an operand are those of its bound and of what its references stand for.
    let domains: Vec<DomainSet> = arguments
        .iter()
        .map(|argument| match argument {
            Inferred::Exact(value) => DomainSet::of(value.domain()),
            Inferred::Bound(bound) => referenced.domains_of(bound),
        })
        .collect();
    let bound = operation.signature().apply(&domains);
    if bound.is_empty() {
        return Inferred::Bound(Type::EMPTY);
    }

    let operands = Operands {
        known: arguments,
        domains: &domains,
        referenced,
    };
    match refined(operation, operands, types) {
        Some(refined) => refined.within(bound),
        None => Inferred::Bound(Type::of_domains(bound)),
    }
}

/// Returns the result of a deterministic instruction on exact operands,
/// computed by evaluating the instruction on them, which is constant folding.
///
/// An error on these operands is an error on every row, which an empty bound states.
/// Returns `None` if an operand is not exact,
/// or if there are more operands than a program can have constants.
fn fold(operation: OpCode, arguments: &[Inferred]) -> Option<Inferred> {
    let constants: Vec<DataValue> = arguments
        .iter()
        .map(|argument| argument.exact().cloned())
        .collect::<Option<_>>()?;
    let mut operations = Vec::with_capacity(constants.len() + 1);
    for index in 0..constants.len() {
        operations.push(OpCode::Constant(u16::try_from(index).ok()?));
    }
    operations.push(operation);
    // The arguments are the operands the instruction pops, so the program is valid.
    let program = StackProgram::new(operations, constants, 0);

    let mut stack = Vec::new();
    let folded = match program
        .evaluate(EvaluationContext::now(), &mut stack, &[])
        .as_result()
    {
        Ok(value) => Inferred::Exact(value.to_owned()),
        Err(_) => Inferred::Bound(Type::EMPTY),
    };

    Some(folded)
}

/// The operands of an instruction, as inference knows them.
#[derive(Clone, Copy)]
struct Operands<'a> {
    /// What is known of each operand.
    known: &'a [Inferred],
    /// The domains that each operand can lie in, with those of what the references of its
    /// bound stand for.
    domains: &'a [DomainSet],
    /// What the references of the bounds stand for.
    referenced: &'a ReferencedTypes,
}

/// Returns what the shapes and exact values of the operands tell of an instruction's result
/// beyond its signature, or `None` if they tell nothing more.
///
/// The result can be wider than the signature's bound, and [transfer] narrows it to that bound.
fn refined(operation: OpCode, operands: Operands<'_>, types: &[TestedType]) -> Option<Inferred> {
    let Operands {
        known: arguments,
        domains,
        referenced,
    } = operands;
    match operation {
        OpCode::And => connective(arguments, false),
        OpCode::Or => connective(arguments, true),
        OpCode::Same => same_term(domains[0], domains[1]),
        OpCode::Equal => equal_value(domains[0], domains[1]),
        OpCode::InDomains(tested) => domain_test(domains[0], tested),
        OpCode::InType(index) => type_test(
            &arguments[0],
            &referenced.as_placed_written(types[usize::from(index)].datatype()),
            referenced,
        ),
        OpCode::AsType(index) => Some(taken_as(
            &arguments[0],
            types[usize::from(index)].datatype(),
            referenced,
        )),
        OpCode::Tuple(_) => built_tuple(None, arguments),
        OpCode::LabeledTuple(_) => built_tuple(Some(&arguments[0]), &arguments[1..]),
        OpCode::Map(_) => built_map(None, arguments),
        OpCode::LabeledMap(_) => built_map(Some(&arguments[0]), &arguments[1..]),
        OpCode::Get => accessed(operands),
        OpCode::Length => length(operands),
        OpCode::Label => label(operands),
        OpCode::Keys => keys(operands),
        OpCode::HasKey => has_key(operands),
        OpCode::Concat(_) => concatenated(domains),
        _ => None,
    }
}

/// Returns the result of a connective of three-valued logic if one operand decides it.
///
/// `winner` is the value that decides the connective,
/// `false` for a conjunction and `true` for a disjunction.
/// If an operand is exactly a value with that effective boolean value,
/// the result is exactly `winner`, whatever the other operand is.
fn connective(arguments: &[Inferred], winner: bool) -> Option<Inferred> {
    arguments
        .iter()
        .any(|argument| exactly_boolean(argument, winner))
        .then(|| Inferred::Exact(DataValue::boolean(winner)))
}

/// Returns whether an operand is exactly a value with the effective boolean value `wanted`.
///
/// An operand that is not exact, or that has no effective boolean value, gives `false`.
fn exactly_boolean(argument: &Inferred, wanted: bool) -> bool {
    argument
        .exact()
        .is_some_and(|value| value.as_ref().effective_boolean_value() == Ok(wanted))
}

/// Returns that an identity test is exactly false if its operands share no domain,
/// and `None` otherwise.
///
/// The test never fails, so the domains alone decide this.
fn same_term(left: DomainSet, right: DomainSet) -> Option<Inferred> {
    (!left.intersects(right)).then(|| Inferred::Exact(DataValue::boolean(false)))
}

/// Returns that a value equality is exactly false if no value of one operand can equal a
/// value of the other, and `None` otherwise.
///
/// Values of different domains are unequal, except that numbers are compared across their
/// domains, and so are durations.
/// The comparison of a literal of a datatype without native support with another literal
/// fails, so the domains do not decide a result that may be such a comparison.
fn equal_value(left: DomainSet, right: DomainSet) -> Option<Inferred> {
    let both_in = |domains: DomainSet| left.intersects(domains) && right.intersects(domains);
    let may_fail = |one: DomainSet, other: DomainSet| {
        one.intersects(DomainSet::OTHER) && other.intersects(DomainSet::LITERAL)
    };
    let unequal = !left.intersects(right)
        && !both_in(DomainSet::NUMERIC)
        && !both_in(DomainSet::DURATION)
        && !may_fail(left, right)
        && !may_fail(right, left);

    unequal.then(|| Inferred::Exact(DataValue::boolean(false)))
}

/// Returns the result of a domain test if the operand's domains decide it, and `None` otherwise.
///
/// The result is
/// - exactly true if every domain that the operand may lie in is in `domains`;
/// - exactly false if none is.
///
/// The test never fails, so the domains alone decide this.
fn domain_test(kinds: DomainSet, domains: DomainSet) -> Option<Inferred> {
    if kinds.is_subset(domains) {
        Some(Inferred::Exact(DataValue::boolean(true)))
    } else if !kinds.intersects(domains) {
        Some(Inferred::Exact(DataValue::boolean(false)))
    } else {
        None
    }
}

/// Returns the result of a test against a type if the operand's type decides it,
/// and `None` otherwise.
///
/// The result is
/// - exactly true if every value that the operand may be is shown to lie in `tested`;
/// - exactly false if the operand shares no value with `tested`.
///
/// The type names play no role, since the test of a value does not read them.
fn type_test(argument: &Inferred, tested: &Type, referenced: &ReferencedTypes) -> Option<Inferred> {
    let bound = argument.bound();
    if bound.is_subset_without_type_names(tested, referenced) {
        Some(Inferred::Exact(DataValue::boolean(true)))
    } else if !tested.overlaps(&bound, referenced) {
        Some(Inferred::Exact(DataValue::boolean(false)))
    } else {
        None
    }
}

/// Returns what is known of a value that is taken as a value of `target`:
/// the values of the operand, with the type names of `target` in place of their own.
///
/// A target that describes the inside of tuples and maps, by a type name or by shapes,
/// gives them its type names at every level: the tuples and maps of the operand are then
/// known as the target describes them, and no longer as the operand did.
/// Any other target leaves them as they are known, without the written types that they
/// are seen through.
///
/// The instruction tests nothing,
/// so an operand that is not shown to lie in `target` stays what it is known to be.
fn taken_as(argument: &Inferred, target: &Type, referenced: &ReferencedTypes) -> Inferred {
    let held = argument.bound();
    if !held.is_subset_without_type_names(target, referenced) {
        return argument.clone();
    }

    let describes_structures = !target.is_reference_set() || !target.references().is_empty();
    let taken = match describes_structures {
        true => Type::of_domains(referenced.domains_of(&held)),
        false => held.without_written_views(referenced).without_type_names(),
    };
    Inferred::Bound(target.intersect_within(&taken, referenced))
}

/// Returns that a concatenation yields a plain string if every operand is one,
/// and `None` otherwise.
fn concatenated(domains: &[DomainSet]) -> Option<Inferred> {
    domains
        .iter()
        .all(|domains| domains.is_subset(DomainSet::STRING))
        .then(|| Inferred::Bound(Type::of_domains(DomainSet::STRING)))
}

/// Returns what is known of the label of a structure that an instruction builds.
///
/// `label` is the label operand, or `None` for an unlabeled structure.
/// Returns `None` if the label operand is exactly a value that is neither an IRI
/// nor a plain string, which makes the build fail on every row.
fn label_bound(label: Option<&Inferred>) -> Option<LabelBound> {
    let Some(label) = label else {
        return Some(LabelBound::Exactly(None));
    };
    let Some(exact) = label.exact() else {
        return Some(LabelBound::Unknown);
    };

    match exact.as_ref() {
        ValueRef::Iri(iri) => Some(LabelBound::Exactly(Some(iri.to_string().into()))),
        ValueRef::String(text) => Some(LabelBound::Exactly(Some(text.into()))),
        _ => None,
    }
}

/// Returns the type of a tuple built from operands, with the shape that the operands give.
fn built_tuple(label: Option<&Inferred>, elements: &[Inferred]) -> Option<Inferred> {
    let Some(label) = label_bound(label) else {
        return Some(Inferred::Bound(Type::EMPTY));
    };
    let shape = TupleShape {
        label,
        elements: elements
            .iter()
            .map(|element| element.bound().into_owned())
            .collect(),
    };
    Some(Inferred::Bound(Type::tuple(shape)))
}

/// Returns the type of a map built from operands, with the shape that the operands give,
/// or `None` if a key is not exact.
///
/// If two exact keys are the same, the build fails on every row, and the type is empty.
fn built_map(label: Option<&Inferred>, pairs: &[Inferred]) -> Option<Inferred> {
    let Some(label) = label_bound(label) else {
        return Some(Inferred::Bound(Type::EMPTY));
    };
    let mut known = Vec::with_capacity(pairs.len() / 2);
    for pair in pairs.as_chunks::<2>().0 {
        known.push((pair[0].exact()?.clone(), pair[1].bound().into_owned()));
    }

    let Some(shape) = MapShape::new(label, known) else {
        return Some(Inferred::Bound(Type::EMPTY));
    };
    Some(Inferred::Bound(Type::map(shape)))
}

/// Returns the type of the component that [Get](OpCode::Get) reads,
/// the union over the structured domains that the operand may lie in.
///
/// The component has the references that the structures have for it.
fn accessed(operands: Operands<'_>) -> Option<Inferred> {
    let (kinds, key) = (operands.domains[0], &operands.known[1]);
    let bound = operands.known[0].bound();
    let mut possible = Type::EMPTY;
    if kinds.contains(ValueDomain::Tuple) && operands.domains[1].contains(ValueDomain::Integer) {
        possible = possible.union(&tuple_component(&bound, key, operands.referenced));
    }
    if kinds.contains(ValueDomain::Map) {
        let Some(structures) = operands.referenced.standing(&bound) else {
            return Some(Inferred::Bound(Type::ANY));
        };
        possible = possible.union(&map_component(&structures, key));
    }

    Some(Inferred::Bound(possible))
}

/// Returns the shapes of the tuples that the given types have,
/// or `None` if one of them has tuples without shapes, which can be any tuple.
fn tuple_shapes<'a>(structures: &'a [Cow<'_, Type>]) -> Option<Vec<&'a TupleShape>> {
    let mut shapes = Vec::new();
    for structure in structures {
        match structure.tuple_shapes() {
            Some(of_structure) => shapes.extend(of_structure),
            None if structure.domains().contains(ValueDomain::Tuple) => return None,
            None => {}
        }
    }

    Some(shapes)
}

/// Returns the shapes of the maps that the given types have,
/// or `None` if one of them has maps without shapes, which can be any map.
fn map_shapes<'a>(structures: &'a [Cow<'_, Type>]) -> Option<Vec<&'a MapShape>> {
    let mut shapes = Vec::new();
    for structure in structures {
        match structure.map_shapes() {
            Some(of_structure) => shapes.extend(of_structure),
            None if structure.domains().contains(ValueDomain::Map) => return None,
            None => {}
        }
    }

    Some(shapes)
}

/// Returns the type of an element read from a tuple, with the references that it has.
///
/// `structure` is the type of the tuple.
/// If the tuples have shapes, the type is the union over the shapes
/// of the element at an exact index, or of every element if the index is not exact.
/// Without shapes, the element may be any value.
fn tuple_component(structure: &Type, key: &Inferred, referenced: &ReferencedTypes) -> Type {
    // `Some(None)` stands for an exact number that is no valid index, where no element lies.
    let index = match key.exact() {
        Some(exact) => match exact.as_ref() {
            ValueRef::Number(index) => {
                Some(index.to_i64().and_then(|index| usize::try_from(index).ok()))
            }
            _ => return Type::EMPTY,
        },
        None => None,
    };
    let index = match index {
        Some(None) => return Type::EMPTY,
        Some(Some(index)) => Some(index),
        None => None,
    };
    referenced
        .tuple_elements(structure, index)
        .unwrap_or(Type::ANY)
}

/// Returns the type of a value read from a map, with the references that it has.
///
/// `structures` are the types that say which structures the map can be.
/// If the maps have shapes, the type is the union over the shapes
/// of the value at an exact key, or of every value if the key is not exact.
/// A shape adds nothing for a key that it does not have.
/// Without shapes, the value may be any value.
fn map_component(structures: &[Cow<'_, Type>], key: &Inferred) -> Type {
    let Some(shapes) = map_shapes(structures) else {
        return Type::ANY;
    };

    let values = shapes.iter().flat_map(|shape| -> Vec<&Type> {
        match key.exact() {
            Some(exact) => shape.value_at(exact.as_ref()).into_iter().collect(),
            None => shape.pairs().iter().map(|(_, value)| value).collect(),
        }
    });
    Type::union_of(values)
}

/// Returns the exact length that [Length](OpCode::Length) reads,
/// if all structures that the operand may be have the same length.
fn length(operands: Operands<'_>) -> Option<Inferred> {
    let kinds = operands.domains[0];
    let bound = operands.known[0].bound();
    let structures = operands.referenced.standing(&bound)?;
    let mut lengths = Vec::new();
    if kinds.contains(ValueDomain::Tuple) {
        let shapes = tuple_shapes(&structures)?;
        lengths.extend(shapes.iter().map(|shape| shape.elements.len()));
    }
    if kinds.contains(ValueDomain::Map) {
        let shapes = map_shapes(&structures)?;
        lengths.extend(shapes.iter().map(|shape| shape.pairs().len()));
    }

    let (&length, rest) = lengths.split_first()?;
    if rest.iter().any(|&other| other != length) {
        return None;
    }
    let length = i64::try_from(length).ok()?;
    Some(Inferred::Exact(DataValue::integer(length)))
}

/// Returns the exact label that [Label](OpCode::Label) reads,
/// if all structures that the operand may be have the same known label.
fn label(operands: Operands<'_>) -> Option<Inferred> {
    let kinds = operands.domains[0];
    let bound = operands.known[0].bound();
    let structures = operands.referenced.standing(&bound)?;
    let mut bounds: Vec<&LabelBound> = Vec::new();
    if kinds.contains(ValueDomain::Tuple) {
        let shapes = tuple_shapes(&structures)?;
        bounds.extend(shapes.iter().map(|shape| &shape.label));
    }
    if kinds.contains(ValueDomain::Map) {
        let shapes = map_shapes(&structures)?;
        bounds.extend(shapes.iter().map(|shape| &shape.label));
    }

    let (&first, rest) = bounds.split_first()?;
    let LabelBound::Exactly(label) = first else {
        return None;
    };
    if rest.iter().any(|&other| other != first) {
        return None;
    }
    let value = match label {
        Some(label) => DataValue::iri(label.clone()),
        None => DataValue::string(""),
    };
    Some(Inferred::Exact(value))
}

/// Returns the exact keys that [Keys](OpCode::Keys) reads,
/// if all maps that the operand may be have the same keys.
///
/// The keys of a map shape are values, so they can be known exactly.
fn keys(operands: Operands<'_>) -> Option<Inferred> {
    let bound = operands.known[0].bound();
    let structures = operands.referenced.standing(&bound)?;
    let shapes = map_shapes(&structures)?;
    let (first, rest) = shapes.split_first()?;
    let keys_of = |shape: &MapShape| -> Vec<DataValue> {
        shape.pairs().iter().map(|(key, _)| key.clone()).collect()
    };
    let keys = keys_of(first);
    if rest.iter().any(|shape| keys_of(shape) != keys) {
        return None;
    }
    Some(Inferred::Exact(DataValue::tuple(TupleValue::new(keys))))
}

/// Returns the exact result of [HasKey](OpCode::HasKey),
/// if the key is exact and all maps that the operand may be agree on it.
fn has_key(operands: Operands<'_>) -> Option<Inferred> {
    let bound = operands.known[0].bound();
    let structures = operands.referenced.standing(&bound)?;
    let shapes = map_shapes(&structures)?;
    let key = operands.known[1].exact()?;
    let (first, rest) = shapes.split_first()?;
    let held = first.value_at(key.as_ref()).is_some();
    if rest
        .iter()
        .any(|shape| shape.value_at(key.as_ref()).is_some() != held)
    {
        return None;
    }
    Some(Inferred::Exact(DataValue::boolean(held)))
}

/// What inference predicts for the result of one instruction from the operands that it pops.
///
/// Debug builds check the result of every evaluated instruction against it.
#[cfg(debug_assertions)]
#[derive(Debug)]
pub(crate) struct Promise {
    /// The instruction.
    operation: OpCode,
    /// What is known of each operand,
    /// the precise type of its value, or the empty type for an error.
    operands: Vec<Inferred>,
    /// What inference returns for the instruction on these operands.
    result: Inferred,
}

#[cfg(debug_assertions)]
impl Promise {
    /// Creates the promise of an instruction from its operands on top of the stack.
    ///
    /// The operands are given to inference as types, never as exact values.
    /// With exact values, inference would evaluate the instruction itself,
    /// and the check would compare the evaluator with itself.
    pub(crate) fn of(operation: OpCode, stack: &[StackValue<'_>], types: &[TestedType]) -> Self {
        let operands: Vec<Inferred> = stack[stack.len() - operation.pops()..]
            .iter()
            .map(|operand| match operand.as_result() {
                Ok(value) => Inferred::Bound(Type::of_value(value)),
                Err(_) => Inferred::Bound(Type::EMPTY),
            })
            .collect();
        let result = transfer(operation, &operands, &ReferencedTypes::NONE, types);

        Self {
            operation,
            operands,
            result,
        }
    }

    /// Panics if the instruction's result on top of the stack is a value that the promise
    /// excludes.
    ///
    /// An error result is not checked.
    pub(crate) fn check(&self, stack: &[StackValue<'_>]) {
        let Some(Ok(value)) = stack.last().map(StackValue::as_result) else {
            return;
        };

        assert!(
            self.result.admits(value),
            "{:?} over {:?} yielded {value:?}, outside the inferred {:?}",
            self.operation,
            self.operands,
            self.result
        );
    }
}
