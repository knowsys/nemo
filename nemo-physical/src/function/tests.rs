use super::*;

use rand::{RngExt, SeedableRng, rngs::StdRng};

use crate::{
    testing::assert_panics,
    value::{
        DataValue, DecimalRef, DomainSet, EvaluationError, LabelBound, MapValue, NumberRef,
        ReferencedTypes, TupleShape, TupleValue, Type, ValueDomain, ValueRef, number::decimal,
    },
};

/// Returns a validated program, and panics if it is not valid.
fn program(operations: Vec<OpCode>, constants: Vec<DataValue>, inputs: usize) -> StackProgram {
    StackProgram::new(operations, constants, inputs)
}

/// Evaluates a program on a row, and returns its result as an owned value or the error.
fn outcome(program: &StackProgram, inputs: &[ValueRef<'_>]) -> Result<DataValue, EvaluationError> {
    let mut stack = Vec::new();
    let result = program.evaluate(EvaluationContext::now(), &mut stack, inputs);
    result.as_result().map(ValueRef::to_owned)
}

/// Returns the result of one binary instruction on two values.
fn apply(
    operation: OpCode,
    left: &DataValue,
    right: &DataValue,
) -> Result<DataValue, EvaluationError> {
    let compiled = program(
        vec![OpCode::Input(0), OpCode::Input(1), operation],
        vec![],
        2,
    );
    outcome(&compiled, &[left.as_ref(), right.as_ref()])
}

/// Returns an integer value.
fn int(value: i64) -> DataValue {
    DataValue::integer(value)
}

/// Returns the decimal `mantissa * 10^exponent`.
fn dec(mantissa: i128, exponent: i64) -> DataValue {
    DataValue::decimal(mantissa, exponent).expect("value is representable")
}

/// Tuples and maps are built from the operands on the stack,
/// a key given twice is malformed, and an error among the operands is the result.
#[test]
fn structures_are_built_from_the_stack() {
    // (?0, ?1)
    let compiled = program(
        vec![OpCode::Input(0), OpCode::Input(1), OpCode::Tuple(2)],
        vec![],
        2,
    );
    assert_eq!(
        outcome(&compiled, &[int(1).as_ref(), int(2).as_ref()]),
        Ok(DataValue::tuple(TupleValue::new(vec![int(1), int(2)])))
    );

    // point(?0), with the label below the elements on the stack.
    let compiled = program(
        vec![
            OpCode::Constant(0),
            OpCode::Input(0),
            OpCode::LabeledTuple(1),
        ],
        vec![DataValue::iri("point")],
        1,
    );
    assert_eq!(
        outcome(&compiled, &[int(7).as_ref()]),
        Ok(DataValue::tuple(TupleValue::labeled("point", vec![int(7)])))
    );

    // {?0: ?1}
    let compiled = program(
        vec![OpCode::Input(0), OpCode::Input(1), OpCode::Map(1)],
        vec![],
        2,
    );
    assert_eq!(
        outcome(&compiled, &[DataValue::iri("k").as_ref(), int(1).as_ref()]),
        Ok(DataValue::map(
            MapValue::new([(DataValue::iri("k"), int(1))]).expect("the keys differ")
        ))
    );

    // {?0: 1, ?0: 2}: a key given twice describes no map.
    let compiled = program(
        vec![
            OpCode::Input(0),
            OpCode::Constant(0),
            OpCode::Input(0),
            OpCode::Constant(1),
            OpCode::Map(2),
        ],
        vec![int(1), int(2)],
        1,
    );
    assert_eq!(
        outcome(&compiled, &[DataValue::iri("k").as_ref()]),
        Err(EvaluationError::Malformed)
    );

    // An error in an element is the result.
    let compiled = program(
        vec![
            OpCode::Input(0),
            OpCode::Input(1),
            OpCode::Divide,
            OpCode::Tuple(1),
        ],
        vec![],
        2,
    );
    assert_eq!(
        outcome(&compiled, &[int(1).as_ref(), int(0).as_ref()]),
        Err(EvaluationError::DivisionByZero)
    );
}

/// The accessors read the components, the length, the label and the keys of a structure,
/// and fail for a value that is not one.
#[test]
fn accessors_read_components() {
    let tuple = DataValue::tuple(TupleValue::labeled(
        "point",
        vec![int(7), DataValue::string("x")],
    ));
    let map = DataValue::map(
        MapValue::new([(DataValue::iri("b"), int(2)), (DataValue::iri("a"), int(1))])
            .expect("the keys differ"),
    );

    // GET reads the element of a tuple at a 0-based index, and the value of a map at a key.
    // An absent component is missing, and a wrong operand is a type mismatch.
    let get = |structure: &DataValue, key: &DataValue| apply(OpCode::Get, structure, key);
    assert_eq!(get(&tuple, &int(0)), Ok(int(7)));
    assert_eq!(get(&tuple, &int(1)), Ok(DataValue::string("x")));
    assert_eq!(get(&tuple, &int(2)), Err(EvaluationError::Missing));
    assert_eq!(get(&tuple, &int(-1)), Err(EvaluationError::Missing));
    assert_eq!(
        get(&tuple, &DataValue::string("a")),
        Err(EvaluationError::TypeMismatch)
    );
    assert_eq!(get(&map, &DataValue::iri("a")), Ok(int(1)));
    assert_eq!(
        get(&map, &DataValue::iri("c")),
        Err(EvaluationError::Missing)
    );
    assert_eq!(get(&int(5), &int(0)), Err(EvaluationError::TypeMismatch));

    // GET also reads a structure built earlier in the same program,
    // whose component is cloned rather than borrowed.
    let built = program(
        vec![
            OpCode::Input(0),
            OpCode::Input(1),
            OpCode::Tuple(2),
            OpCode::Constant(0),
            OpCode::Get,
        ],
        vec![int(1)],
        2,
    );
    assert_eq!(
        outcome(&built, &[int(4).as_ref(), int(5).as_ref()]),
        Ok(int(5))
    );

    // LENGTH counts elements or pairs.
    let length = program(vec![OpCode::Input(0), OpCode::Length], vec![], 1);
    assert_eq!(outcome(&length, &[tuple.as_ref()]), Ok(int(2)));
    assert_eq!(outcome(&length, &[map.as_ref()]), Ok(int(2)));
    assert_eq!(
        outcome(&length, &[int(5).as_ref()]),
        Err(EvaluationError::TypeMismatch)
    );

    // LABEL gives every structure a result,
    // the label as an IRI, or the empty string if there is none.
    let label = program(vec![OpCode::Input(0), OpCode::Label], vec![], 1);
    assert_eq!(
        outcome(&label, &[tuple.as_ref()]),
        Ok(DataValue::iri("point"))
    );
    assert_eq!(outcome(&label, &[map.as_ref()]), Ok(DataValue::string("")));
    assert_eq!(
        outcome(&label, &[int(5).as_ref()]),
        Err(EvaluationError::TypeMismatch)
    );

    // KEYS lists the keys of a map in term order.
    let keys = program(vec![OpCode::Input(0), OpCode::Keys], vec![], 1);
    assert_eq!(
        outcome(&keys, &[map.as_ref()]),
        Ok(DataValue::tuple(TupleValue::new(vec![
            DataValue::iri("a"),
            DataValue::iri("b"),
        ])))
    );
    assert_eq!(
        outcome(&keys, &[tuple.as_ref()]),
        Err(EvaluationError::TypeMismatch)
    );

    // HASKEY and the domain tests.
    assert_eq!(
        apply(OpCode::HasKey, &map, &DataValue::iri("a")),
        Ok(DataValue::boolean(true))
    );
    assert_eq!(
        apply(OpCode::HasKey, &map, &DataValue::iri("c")),
        Ok(DataValue::boolean(false))
    );
    assert_eq!(
        apply(OpCode::HasKey, &tuple, &int(0)),
        Err(EvaluationError::TypeMismatch)
    );
    let is_tuple = program(
        vec![OpCode::Input(0), OpCode::InDomains(DomainSet::TUPLE)],
        vec![],
        1,
    );
    let is_map = program(
        vec![OpCode::Input(0), OpCode::InDomains(DomainSet::MAP)],
        vec![],
        1,
    );
    assert_eq!(
        outcome(&is_tuple, &[tuple.as_ref()]),
        Ok(DataValue::boolean(true))
    );
    assert_eq!(
        outcome(&is_tuple, &[map.as_ref()]),
        Ok(DataValue::boolean(false))
    );
    assert_eq!(
        outcome(&is_map, &[map.as_ref()]),
        Ok(DataValue::boolean(true))
    );
}

/// Splitting a string gives the tuple of its parts, joining the parts gives the string back,
/// and an empty separator is malformed.
#[test]
fn strings_split_into_tuples_and_join_back() {
    let text = DataValue::string("a, b");
    let separator = DataValue::string(", ");
    let parts = apply(OpCode::SplitString, &text, &separator);
    assert_eq!(
        parts,
        Ok(DataValue::tuple(TupleValue::new(vec![
            DataValue::string("a"),
            DataValue::string("b"),
        ])))
    );
    let parts = parts.expect("the string splits");
    assert_eq!(
        apply(OpCode::JoinStrings, &parts, &separator),
        Ok(text.clone())
    );

    assert_eq!(
        apply(OpCode::SplitString, &text, &DataValue::string("")),
        Err(EvaluationError::Malformed),
        "an empty separator occurs everywhere"
    );
    assert_eq!(
        apply(OpCode::SplitString, &int(5), &separator),
        Err(EvaluationError::TypeMismatch)
    );
}

/// Appending a value gives the tuple with the value after its last element and with the
/// tuple's label, and appending to a value that is not a tuple is a type mismatch.
#[test]
fn appending_adds_a_last_element_and_keeps_the_label() {
    let empty = DataValue::tuple(TupleValue::new(Vec::new()));
    assert_eq!(
        apply(OpCode::Append, &empty, &int(1)),
        Ok(DataValue::tuple(TupleValue::new(vec![int(1)])))
    );

    let point = DataValue::tuple(TupleValue::labeled("point", vec![int(1), int(2)]));
    assert_eq!(
        apply(OpCode::Append, &point, &empty),
        Ok(DataValue::tuple(TupleValue::labeled(
            "point",
            vec![int(1), int(2), empty.clone()]
        )))
    );

    assert_eq!(
        apply(OpCode::Append, &int(5), &int(1)),
        Err(EvaluationError::TypeMismatch)
    );
}

/// A subtuple has the elements of a tuple from a 0-based start, to the end or of a length,
/// and the tuple's label.
/// A subtuple that reaches past the end, or a negative start or length, is missing,
/// and a start that is not an integer is a type mismatch.
#[test]
fn subtuples_take_elements_from_a_start() {
    let tuple = |elements: &[i64]| {
        let elements: Vec<DataValue> = elements.iter().map(|&element| int(element)).collect();
        DataValue::tuple(TupleValue::labeled("point", elements))
    };
    let subtuple_with = |start: i64, length: i64| {
        let compiled = program(
            vec![
                OpCode::Input(0),
                OpCode::Input(1),
                OpCode::Input(2),
                OpCode::SubtupleWith,
            ],
            vec![],
            3,
        );
        let inputs = [tuple(&[1, 2, 3]), int(start), int(length)];
        let inputs: Vec<ValueRef<'_>> = inputs.iter().map(DataValue::as_ref).collect();
        outcome(&compiled, &inputs)
    };

    assert_eq!(
        apply(OpCode::Subtuple, &tuple(&[1, 2, 3]), &int(1)),
        Ok(tuple(&[2, 3]))
    );
    assert_eq!(
        apply(OpCode::Subtuple, &tuple(&[1, 2, 3]), &int(3)),
        Ok(tuple(&[]))
    );
    assert_eq!(subtuple_with(0, 2), Ok(tuple(&[1, 2])));
    assert_eq!(subtuple_with(3, 0), Ok(tuple(&[])));

    assert_eq!(
        apply(OpCode::Subtuple, &tuple(&[1, 2, 3]), &int(4)),
        Err(EvaluationError::Missing)
    );
    assert_eq!(subtuple_with(2, 2), Err(EvaluationError::Missing));
    assert_eq!(subtuple_with(-1, 1), Err(EvaluationError::Missing));
    assert_eq!(subtuple_with(1, -1), Err(EvaluationError::Missing));
    assert_eq!(
        apply(
            OpCode::Subtuple,
            &tuple(&[1, 2, 3]),
            &DataValue::string("1")
        ),
        Err(EvaluationError::TypeMismatch)
    );
    assert_eq!(
        apply(OpCode::Subtuple, &int(5), &int(0)),
        Err(EvaluationError::TypeMismatch)
    );
}

/// Inference of the accessors follows the domains and shapes of the operands,
/// and a known shape makes a length exact.
#[test]
fn accessor_inference_follows_the_operand_types() {
    // A string key never indexes a tuple,
    // and an element of a tuple without shapes may be any value.
    // With a shape, an exact key selects the type of one element.
    let get = |structure: Type, key: Type| {
        program(
            vec![OpCode::Input(0), OpCode::Input(1), OpCode::Get],
            vec![],
            2,
        )
        .infer(&[structure, key], &ReferencedTypes::NONE)
    };
    let tuple = Type::of(ValueDomain::Tuple);
    let string = Type::of(ValueDomain::String);
    let integer = Type::of(ValueDomain::Integer);
    assert!(get(tuple.clone(), string.clone()).bound().is_empty());
    assert_eq!(get(tuple.clone(), integer.clone()).into_bound(), Type::ANY);
    assert!(get(integer.clone(), integer.clone()).bound().is_empty());

    let pair = Type::tuple(TupleShape {
        label: LabelBound::Exactly(None),
        elements: vec![integer.clone(), string.clone()],
    });
    // A shape and a constant key give the element's own type.
    let projected = program(
        vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Get],
        vec![int(1)],
        1,
    )
    .infer(std::slice::from_ref(&pair), &ReferencedTypes::NONE);
    assert_eq!(projected.into_bound(), string);
    // A key that is not exact gives the union of the types of the elements.
    assert_eq!(
        get(pair.clone(), integer.clone()).domains(),
        DomainSet::INTEGER.with(ValueDomain::String)
    );

    // A known shape makes the length exact,
    // which proves false the condition that a pair has length 3.
    let length = program(vec![OpCode::Input(0), OpCode::Length], vec![], 1);
    assert!(
        length
            .infer(std::slice::from_ref(&string), &ReferencedTypes::NONE)
            .bound()
            .is_empty()
    );
    assert_eq!(
        length
            .infer(
                &[Type::of_domains(DomainSet::STRUCTURED)],
                &ReferencedTypes::NONE
            )
            .into_bound(),
        integer
    );
    assert_eq!(
        length
            .infer(std::slice::from_ref(&pair), &ReferencedTypes::NONE)
            .exact()
            .cloned(),
        Some(int(2))
    );
    let dead = program(
        vec![
            OpCode::Input(0),
            OpCode::Length,
            OpCode::Constant(0),
            OpCode::Equal,
        ],
        vec![int(3)],
        1,
    )
    .infer(std::slice::from_ref(&pair), &ReferencedTypes::NONE);
    assert_eq!(dead.exact().cloned(), Some(DataValue::boolean(false)));

    // The conjunction with a domain test that holds is exactly false too.
    let guard = program(
        vec![
            OpCode::Input(0),
            OpCode::InDomains(DomainSet::TUPLE),
            OpCode::Input(0),
            OpCode::Length,
            OpCode::Constant(0),
            OpCode::Equal,
            OpCode::And,
        ],
        vec![int(3)],
        1,
    )
    .infer(&[pair], &ReferencedTypes::NONE);
    assert_eq!(guard.exact().cloned(), Some(DataValue::boolean(false)));
}

/// A domain test is exactly true or false where the operand's domains decide it.
#[test]
fn domain_tests_are_exact_where_the_kinds_decide() {
    let is_numeric = program(
        vec![OpCode::Input(0), OpCode::InDomains(DomainSet::NUMERIC)],
        vec![],
        1,
    );
    let exact = |kinds: DomainSet| {
        is_numeric
            .infer(&[Type::of_domains(kinds)], &ReferencedTypes::NONE)
            .exact()
            .cloned()
    };
    let (integer, double) = (DomainSet::INTEGER, DomainSet::DOUBLE);
    let iri = DomainSet::IRI;
    assert_eq!(exact(integer | double), Some(DataValue::boolean(true)));
    assert_eq!(exact(iri), Some(DataValue::boolean(false)));
    assert_eq!(exact(integer | iri), None);
}

/// A condition that holds narrows its inputs through domain tests, negations, comparisons,
/// connectives and identities.
#[test]
fn a_holding_condition_narrows_its_inputs() {
    let holds = |operations: Vec<OpCode>, constants: Vec<DataValue>, inputs: &[Type]| {
        program(operations, constants, inputs.len()).narrow(
            inputs,
            &ReferencedTypes::NONE,
            &Outcome::Holds,
        )
    };
    let any = || Type::ANY;
    let domains =
        |inputs: Vec<Type>| -> Vec<DomainSet> { inputs.iter().map(Type::domains).collect() };

    // A domain test holds for its domains, and its negation for the others.
    let is_integer = vec![OpCode::Input(0), OpCode::InDomains(DomainSet::INTEGER)];
    assert_eq!(
        domains(holds(is_integer.clone(), vec![], &[any()])),
        [DomainSet::INTEGER]
    );
    let mut is_not_integer = is_integer.clone();
    is_not_integer.push(OpCode::Not);
    let either = Type::of_domains(DomainSet::INTEGER | DomainSet::STRING);
    assert_eq!(
        domains(holds(is_not_integer, vec![], &[either])),
        [DomainSet::STRING]
    );

    // A comparison with a number holds only for numbers, by the signature.
    let greater = vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Greater];
    assert_eq!(
        domains(holds(greater, vec![int(3)], &[any()])),
        [DomainSet::NUMERIC]
    );

    // A conjunction holds where both hold, a disjunction where either does.
    let both = vec![
        OpCode::Input(0),
        OpCode::InDomains(DomainSet::INTEGER),
        OpCode::Input(1),
        OpCode::InDomains(DomainSet::STRING),
        OpCode::And,
    ];
    assert_eq!(
        domains(holds(both, vec![], &[any(), any()])),
        [DomainSet::INTEGER, DomainSet::STRING]
    );
    let either = vec![
        OpCode::Input(0),
        OpCode::InDomains(DomainSet::INTEGER),
        OpCode::Input(0),
        OpCode::InDomains(DomainSet::STRING),
        OpCode::Or,
    ];
    assert_eq!(
        domains(holds(either, vec![], &[any()])),
        [DomainSet::INTEGER | DomainSet::STRING]
    );

    // An identity narrows each side to the other.
    let same = vec![OpCode::Input(0), OpCode::Input(1), OpCode::Same];
    let integer = Type::of_domains(DomainSet::INTEGER);
    assert_eq!(
        domains(holds(same, vec![], &[any(), integer.clone()])),
        [DomainSet::INTEGER, DomainSet::INTEGER]
    );

    // A value equality narrows each side to the values that can equal the other:
    // a number equals numbers of every domain, and a string only strings.
    let equal = vec![OpCode::Input(0), OpCode::Input(1), OpCode::Equal];
    assert_eq!(
        domains(holds(equal.clone(), vec![], &[any(), integer.clone()])),
        [DomainSet::NUMERIC, DomainSet::INTEGER]
    );
    let string = Type::of_domains(DomainSet::STRING);
    assert_eq!(
        domains(holds(equal, vec![], &[integer, string])),
        [DomainSet::EMPTY, DomainSet::EMPTY]
    );
}

/// A value equality is exactly false where the domains of its operands hold no equal values.
/// It is left open where numbers or durations meet, and where the comparison may fail.
#[test]
fn a_value_equality_across_unrelated_domains_is_exactly_false() {
    let equal = program(
        vec![OpCode::Input(0), OpCode::Input(1), OpCode::Equal],
        vec![],
        2,
    );
    let result = |left: DomainSet, right: DomainSet| {
        equal
            .infer(
                &[Type::of_domains(left), Type::of_domains(right)],
                &ReferencedTypes::NONE,
            )
            .exact()
            .cloned()
    };
    let never = Some(DataValue::boolean(false));
    assert_eq!(result(DomainSet::INTEGER, DomainSet::STRING), never);
    assert_eq!(result(DomainSet::TUPLE, DomainSet::INTEGER), never);
    assert_eq!(result(DomainSet::IRI, DomainSet::OTHER), never);

    // Numbers are compared across their domains, and so are durations.
    assert_eq!(result(DomainSet::INTEGER, DomainSet::DOUBLE), None);
    assert_eq!(
        result(DomainSet::DAY_TIME_DURATION, DomainSet::YEAR_MONTH_DURATION),
        None
    );

    // A literal of a datatype without native support fails beside another literal.
    assert_eq!(result(DomainSet::OTHER, DomainSet::INTEGER), None);
}

/// A required result type narrows the inputs of an evaluation.
#[test]
fn an_evaluation_narrows_its_inputs_to_the_result() {
    // A sum that is an integer has exact numbers as operands.
    let add = program(
        vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Add],
        vec![int(1)],
        1,
    );
    let narrowed = add.narrow(
        &[Type::ANY],
        &ReferencedTypes::NONE,
        &Outcome::Within(Type::of_domains(DomainSet::INTEGER)),
    );
    assert_eq!(narrowed[0].domains(), DomainSet::EXACT);
}

/// A required label or length narrows a structure to the shapes that have it.
#[test]
fn structure_reads_narrow_by_label_and_length() {
    let labeled = |label: &str, arity: usize| {
        Type::tuple(TupleShape {
            label: LabelBound::Exactly(Some(label.into())),
            elements: vec![Type::of_domains(DomainSet::INTEGER); arity],
        })
    };
    let label_is = program(
        vec![
            OpCode::Input(0),
            OpCode::Label,
            OpCode::Constant(0),
            OpCode::Same,
        ],
        vec![DataValue::iri("point")],
        1,
    );
    // Of the shapes, the one with the label stays.
    let either = labeled("point", 2).union(&labeled("size", 2));
    let narrowed = label_is.narrow(&[either], &ReferencedTypes::NONE, &Outcome::Holds);
    assert_eq!(narrowed[0], labeled("point", 2));

    // A length gives tuples without shapes a shape of that arity.
    let length_is = program(
        vec![
            OpCode::Input(0),
            OpCode::Length,
            OpCode::Constant(0),
            OpCode::Same,
        ],
        vec![int(2)],
        1,
    );
    let narrowed = length_is.narrow(
        &[Type::of(ValueDomain::Tuple)],
        &ReferencedTypes::NONE,
        &Outcome::Holds,
    );
    let Some([shape]) = narrowed[0].tuple_shapes() else {
        panic!("one shape: {narrowed:?}");
    };
    assert_eq!(shape.elements.len(), 2);
    assert_eq!(shape.label, LabelBound::Unknown);
}

/// The extrema accept only numbers, in evaluation and in inference.
#[test]
fn extrema_are_numeric() {
    let maximum = program(
        vec![OpCode::Input(0), OpCode::Input(1), OpCode::Maximum(2)],
        vec![],
        2,
    );
    assert_eq!(
        outcome(&maximum, &[int(1).as_ref(), dec(15, -1).as_ref()]),
        Ok(dec(15, -1))
    );
    assert_eq!(
        outcome(&maximum, &[ValueRef::String("a"), ValueRef::String("b")]),
        Err(EvaluationError::TypeMismatch)
    );
    // Inference agrees: strings have no extremum,
    // and the extremum of exact numbers is exact.
    let string = Type::of(ValueDomain::String);
    assert!(
        maximum
            .infer(&[string.clone(), string], &ReferencedTypes::NONE)
            .bound()
            .is_empty()
    );
    let integer = Type::of(ValueDomain::Integer);
    let decimal = Type::of(ValueDomain::Decimal);
    assert_eq!(
        maximum
            .infer(&[integer, decimal], &ReferencedTypes::NONE)
            .domains(),
        DomainSet::EXACT
    );
}

/// The extrema promote their operands to the smallest common type,
/// and their result does not depend on the order of the operands.
#[test]
fn extrema_promote_to_the_smallest_common_type() {
    let (maximum, minimum) = (OpCode::Maximum(2), OpCode::Minimum(2));
    let (float, double) = (DataValue::float, DataValue::double);

    // The extreme operand is promoted to the common type, as in `fn:max((1, 0.5e0))`,
    // and exact numbers keep their domain.
    assert_eq!(apply(maximum, &int(1), &double(0.5)), Ok(double(1.0)));
    assert_eq!(apply(maximum, &int(0), &double(-1.5)), Ok(double(0.0)));
    assert_eq!(apply(minimum, &int(1), &float(0.5)), Ok(float(0.5)));
    assert_eq!(apply(maximum, &float(1.0), &double(0.5)), Ok(double(1.0)));
    assert_eq!(apply(maximum, &int(2), &dec(15, -1)), Ok(int(2)));

    // The order of the operands never matters,
    // neither for equal values of two domains nor for the two zeros.
    for (left, right) in [
        (int(1), double(1.0)),
        (int(0), double(-0.0)),
        (double(0.0), double(-0.0)),
    ] {
        for operation in [maximum, minimum] {
            assert_eq!(
                apply(operation, &left, &right),
                apply(operation, &right, &left)
            );
        }
    }
    assert_eq!(apply(maximum, &double(-0.0), &double(0.0)), Ok(double(0.0)));
    assert_eq!(
        apply(minimum, &double(0.0), &double(-0.0)),
        Ok(double(-0.0))
    );

    // Inference follows the promotion order.
    let promoted = |left: DomainSet, right: DomainSet| {
        program(vec![OpCode::Input(0), OpCode::Input(1), maximum], vec![], 2)
            .infer(
                &[Type::of_domains(left), Type::of_domains(right)],
                &ReferencedTypes::NONE,
            )
            .domains()
    };
    let integer = DomainSet::INTEGER;
    let floats = DomainSet::FLOAT;
    let doubles = DomainSet::DOUBLE;
    assert_eq!(promoted(integer, doubles), doubles);
    assert_eq!(promoted(floats, doubles), doubles);
    assert_eq!(promoted(integer, floats | doubles), floats | doubles);
    assert_eq!(promoted(integer | doubles, integer), integer | doubles);
}

/// NaN is both the maximum and the minimum, in the common type of the operands.
#[test]
fn the_nan_is_both_extrema() {
    let nan = DataValue::double(f64::NAN);

    assert_eq!(apply(OpCode::Maximum(2), &int(1), &nan), Ok(nan.clone()));
    assert_eq!(apply(OpCode::Minimum(2), &nan, &int(1)), Ok(nan.clone()));
    // NaN is promoted to the common type too.
    assert_eq!(
        apply(
            OpCode::Minimum(2),
            &DataValue::float(f32::NAN),
            &DataValue::double(1.0)
        ),
        Ok(nan.clone())
    );
    // An operand that is not a number is still an error.
    assert_eq!(
        apply(OpCode::Maximum(2), &nan, &DataValue::string("a")),
        Err(EvaluationError::TypeMismatch)
    );
}

/// Creating a program panics if it underflows the stack, does not leave exactly one result,
/// or refers to a constant or an input that does not exist.
#[test]
fn malformed_programs_are_rejected() {
    assert_panics("underflows", || {
        StackProgram::new(vec![OpCode::Add], vec![], 0)
    });
    assert_panics("exactly one result", || {
        StackProgram::new(vec![OpCode::Input(0), OpCode::Input(1)], vec![], 2)
    });
    assert_panics("constant", || {
        StackProgram::new(vec![OpCode::Constant(0)], vec![], 0)
    });
    assert_panics("input beyond", || {
        StackProgram::new(vec![OpCode::Input(0)], vec![], 0)
    });
    assert_panics("exactly one result", || {
        StackProgram::new(vec![], vec![], 0)
    });
}

/// Integer arithmetic is exact, and a result beyond 64 bits is a wide integer.
#[test]
fn integer_arithmetic_is_exact() {
    assert_eq!(apply(OpCode::Add, &int(2), &int(3)), Ok(int(5)));
    assert_eq!(apply(OpCode::Multiply, &int(-4), &int(3)), Ok(int(-12)));
    assert_eq!(apply(OpCode::Divide, &int(6), &int(3)), Ok(int(2)));
    assert_eq!(apply(OpCode::Divide, &int(7), &int(2)), Ok(dec(35, -1)));

    // A result beyond `i64` becomes a wide integer instead of overflowing.
    let above = apply(OpCode::Add, &int(i64::MAX), &int(1)).expect("no error");
    assert_eq!(
        above,
        DataValue::decimal_from_lexical("9223372036854775808").expect("well-formed")
    );

    let negated = program(vec![OpCode::Input(0), OpCode::Negate], vec![], 1);
    assert_eq!(
        outcome(
            &negated,
            &[ValueRef::Number(NumberRef::Decimal(i64::MIN.into()))]
        ),
        Ok(DataValue::decimal_from_lexical("9223372036854775808").expect("well-formed"))
    );
}

/// The quotient of exact numbers is a decimal, division by an exact zero fails,
/// and floating-point division follows IEEE.
#[test]
fn division_of_exact_numbers_yields_decimals() {
    // A non-terminating quotient is rounded at eighteen digits.
    assert_eq!(
        apply(OpCode::Divide, &int(1), &int(3)),
        Ok(dec(333_333_333_333_333_333, -18))
    );
    assert_eq!(
        apply(OpCode::Divide, &int(1), &int(0)),
        Err(EvaluationError::DivisionByZero)
    );
    // Floating-point numbers divide and overflow as in IEEE 754, without an error.
    assert_eq!(
        apply(
            OpCode::Divide,
            &DataValue::double(1.0),
            &DataValue::double(0.0)
        ),
        Ok(DataValue::double(f64::INFINITY))
    );
    assert_eq!(
        apply(
            OpCode::Divide,
            &DataValue::double(1e300),
            &DataValue::double(1e-300)
        ),
        Ok(DataValue::double(f64::INFINITY))
    );
    assert_eq!(
        apply(
            OpCode::Multiply,
            &DataValue::double(f64::MAX),
            &DataValue::double(2.0)
        ),
        Ok(DataValue::double(f64::INFINITY))
    );
}

/// Arithmetic promotes its operands to their smallest common type.
#[test]
fn promotion_takes_the_smallest_common_type() {
    assert_eq!(apply(OpCode::Add, &int(1), &dec(15, -1)), Ok(dec(25, -1)));
    assert_eq!(
        apply(OpCode::Add, &int(1), &DataValue::double(0.5)),
        Ok(DataValue::double(1.5))
    );
    assert_eq!(
        apply(OpCode::Add, &dec(15, -1), &DataValue::float(1.0)),
        Ok(DataValue::float(2.5))
    );
    assert_eq!(
        apply(
            OpCode::Add,
            &DataValue::float(1.0),
            &DataValue::double(0.25)
        ),
        Ok(DataValue::double(1.25))
    );
}

/// Decimal arithmetic is exact, and an integral result is an integer.
#[test]
fn decimal_arithmetic_stays_exact() {
    assert_eq!(apply(OpCode::Add, &dec(15, -1), &dec(25, -1)), Ok(int(4)));
    assert_eq!(
        apply(OpCode::Multiply, &dec(1, -10), &dec(1, -10)),
        Ok(dec(1, -20))
    );
    // A product that needs more mantissa digits than a compact decimal has
    // becomes a wide decimal, exactly.
    let product = apply(
        OpCode::Multiply,
        &dec(1_234_567_890_123_456, -4),
        &dec(1_000_000_000_000_003, -4),
    )
    .expect("no error");
    assert!(matches!(
        product.as_ref(),
        ValueRef::Number(NumberRef::Decimal(DecimalRef(decimal::ReprRef::Wide(_))))
    ));
}

/// Returns the number of a canonical lexical form, and panics if the number is not wide.
fn big(lexical: &str) -> DataValue {
    let value = DataValue::decimal_from_lexical(lexical).expect("well-formed");
    assert!(
        matches!(
            value.as_ref(),
            ValueRef::Number(NumberRef::Decimal(DecimalRef(decimal::ReprRef::Wide(_))))
        ),
        "{lexical} is compact"
    );
    value
}

/// Returns the result of one unary instruction on a value.
fn apply_unary(operation: OpCode, value: &DataValue) -> Result<DataValue, EvaluationError> {
    let program = program(vec![OpCode::Input(0), operation], vec![], 1);
    outcome(&program, &[value.as_ref()])
}

/// Arithmetic on wide numbers is exact, and a result within 64 bits is a 64-bit integer.
#[test]
fn wide_number_arithmetic_is_exact() {
    let big_int = big("123456789012345678901");
    let big_dec = big("0.0000000000000000000012345678901234567890123");

    assert_eq!(
        apply(OpCode::Add, &big_int, &int(1)),
        Ok(big("123456789012345678902"))
    );
    // A result within 64 bits is a 64-bit integer again.
    assert_eq!(
        apply(OpCode::Subtract, &big_int, &big("123456789012345678900")),
        Ok(int(1))
    );
    assert_eq!(
        apply(OpCode::Multiply, &big_int, &big_int),
        Ok(big("15241578753238836750437433565526596567801"))
    );
    assert_eq!(
        apply(OpCode::Add, &big_int, &big_dec),
        Ok(big(
            "123456789012345678901.0000000000000000000012345678901234567890123"
        ))
    );
    assert_eq!(
        apply(OpCode::Divide, &big_int, &int(100)),
        Ok(big("1234567890123456789.01"))
    );
    // A non-terminating quotient never loses integer digits.
    assert_eq!(
        apply(
            OpCode::Divide,
            &big("1000000000000000000000000000000"),
            &int(3)
        ),
        Ok(big("333333333333333333333333333333.333333333333333333"))
    );
    assert_eq!(
        apply(OpCode::Divide, &int(1), &big_int),
        Ok(dec(810_000_007_290_000_066, -38))
    );
    assert_eq!(
        apply(OpCode::Divide, &big_int, &int(0)),
        Err(EvaluationError::DivisionByZero)
    );
    assert_eq!(apply(OpCode::Remainder, &big_int, &int(1000)), Ok(int(901)));
    assert_eq!(
        apply(OpCode::Remainder, &big_int, &big("100000000000000000000")),
        Ok(big("23456789012345678901"))
    );
    assert_eq!(
        apply(OpCode::Remainder, &big_dec, &int(2)),
        Err(EvaluationError::TypeMismatch)
    );

    // With a floating-point operand, a wide number is approximated, as every exact number is.
    assert_eq!(
        apply(OpCode::Add, &big_int, &DataValue::double(0.5)),
        Ok(DataValue::double(1.2345678901234568e20))
    );
    assert_eq!(
        apply(OpCode::Multiply, &big_int, &DataValue::float(2.0)),
        Ok(DataValue::float(2.469_135_8e20))
    );
    assert_eq!(
        apply_unary(
            OpCode::SquareRoot,
            &big("100000000000000000000000000000000000000000")
        ),
        Ok(DataValue::double(3.1622776601683794e20))
    );
}

/// Exact arithmetic whose intermediate results outgrow `i128` gives exact wide numbers,
/// up to the [length limit of numbers](crate::value::Decimal).
#[test]
fn compact_workspace_overflow_upgrades_to_wide_numbers() {
    // Aligning far-apart decimals outgrows the `i128` intermediate.
    assert_eq!(
        apply(OpCode::Add, &dec(1, -1), &dec(1, -40)),
        Ok(big("0.1000000000000000000000000000000000000001"))
    );
    assert_eq!(
        apply(OpCode::Subtract, &dec(1, -1), &dec(1, -40)),
        Ok(big("0.0999999999999999999999999999999999999999"))
    );
    // So does scaling a numerator to keep the integer digits of the quotient.
    assert_eq!(
        apply(OpCode::Divide, &int(7_000_000_000_000_000_000), &dec(3, -1)),
        Ok(big("23333333333333333333.333333333333333333"))
    );
    assert_eq!(
        apply(OpCode::Divide, &int(1), &dec(3, -50)),
        Ok(big(
            "33333333333333333333333333333333333333333333333333.33333333333333333333333333333333333333333333333333"
        ))
    );
    // So do powers.
    assert_eq!(
        apply(OpCode::Power, &int(2), &int(200)),
        Ok(big(
            "1606938044258990275541962092341162602522202993782792835301376"
        ))
    );
    assert_eq!(
        apply(OpCode::Power, &big("100000000000000000000"), &int(2)),
        Ok(big("10000000000000000000000000000000000000000"))
    );
    // A negative exponent makes the power a double.
    assert_eq!(
        apply(OpCode::Power, &big("100000000000000000000"), &int(-1)),
        Ok(DataValue::double(1e-20))
    );
    // Wide numbers are bounded by the length limit of numbers.
    let huge = apply(OpCode::Power, &int(10), &int(100_000)).expect("within the limit");
    assert_eq!(
        apply(OpCode::Power, &huge, &int(20)),
        Err(EvaluationError::Overflow)
    );
}

/// Wide numbers round, cast and test their domain as compact numbers do.
#[test]
fn wide_numbers_round_and_cast_like_compact_ones() {
    let half = big("123456789012345678901.5");
    assert_eq!(
        apply_unary(OpCode::Round, &half),
        Ok(big("123456789012345678902"))
    );
    assert_eq!(
        apply_unary(OpCode::Round, &big("-123456789012345678901.5")),
        Ok(big("-123456789012345678901"))
    );
    assert_eq!(apply_unary(OpCode::Round, &dec(25, -1)), Ok(int(3)));
    assert_eq!(
        apply_unary(OpCode::Ceiling, &half),
        Ok(big("123456789012345678902"))
    );
    assert_eq!(
        apply_unary(OpCode::Floor, &half),
        Ok(big("123456789012345678901"))
    );
    assert_eq!(
        apply_unary(OpCode::Floor, &big("-123456789012345678901.5")),
        Ok(big("-123456789012345678902"))
    );
    assert_eq!(
        apply_unary(OpCode::Absolute, &big("-123456789012345678901.5")),
        Ok(half.clone())
    );
    assert_eq!(
        apply_unary(OpCode::Negate, &big("9223372036854775808")),
        Ok(int(i64::MIN))
    );

    let big_int = big("123456789012345678901");
    assert_eq!(
        apply_unary(OpCode::CastInteger, &big_int),
        Ok(big_int.clone())
    );
    assert_eq!(
        apply_unary(
            OpCode::CastInteger,
            &DataValue::string("123456789012345678901")
        ),
        Ok(big_int.clone())
    );
    assert_eq!(apply_unary(OpCode::CastInteger, &half), Ok(big_int.clone()));
    assert_eq!(
        apply_unary(OpCode::CastDouble, &big_int),
        Ok(DataValue::double(1.2345678901234568e20))
    );
    assert_eq!(
        apply_unary(OpCode::InDomains(DomainSet::INTEGER), &big_int),
        Ok(DataValue::boolean(true))
    );
    assert_eq!(
        apply_unary(OpCode::InDomains(DomainSet::INTEGER), &half),
        Ok(DataValue::boolean(false))
    );
}

/// Inference folds operations on wide constants into an exact result.
#[test]
fn big_constants_fold() {
    let program = program(
        vec![OpCode::Constant(0), OpCode::Constant(1), OpCode::Add],
        vec![big("123456789012345678901"), int(1)],
        0,
    );
    let inferred = program.infer(&[], &ReferencedTypes::NONE);
    assert_eq!(
        inferred.exact().cloned(),
        Some(big("123456789012345678902"))
    );
}

/// Identity never fails, and values of different domains are distinct terms.
#[test]
fn identity_is_total_and_per_domain() {
    let truth = |result: Result<DataValue, EvaluationError>| {
        result.map(|value| value == DataValue::boolean(true))
    };

    // Numerically equal values of different domains are distinct terms,
    // and only value equality finds them equal.
    assert_eq!(
        truth(apply(OpCode::Same, &int(1), &DataValue::double(1.0))),
        Ok(false)
    );
    assert_eq!(truth(apply(OpCode::Same, &int(1), &int(1))), Ok(true));
    // Identity never fails, and two literals of different domains are distinct,
    // where value equality fails.
    assert_eq!(
        truth(apply(OpCode::Same, &int(1), &DataValue::string("1"))),
        Ok(false)
    );
    // The canonical NaN is one term, identical to itself,
    // though value equality follows IEEE and finds it unequal to itself.
    let nan = DataValue::double(f64::NAN);
    assert_eq!(truth(apply(OpCode::Same, &nan, &nan)), Ok(true));
}

/// Comparisons compare values, numbers across their domains,
/// and fail for values without an order.
#[test]
fn comparisons_follow_value_semantics() {
    let truth = |result: Result<DataValue, EvaluationError>| {
        result.map(|value| value == DataValue::boolean(true))
    };

    assert_eq!(truth(apply(OpCode::Less, &int(1), &dec(15, -1))), Ok(true));
    assert_eq!(
        truth(apply(OpCode::Equal, &int(1), &DataValue::double(1.0))),
        Ok(true)
    );
    assert_eq!(
        truth(apply(
            OpCode::Less,
            &DataValue::string("a"),
            &DataValue::string("b")
        )),
        Ok(true)
    );
    assert_eq!(
        truth(apply(
            OpCode::Less,
            &DataValue::boolean(false),
            &DataValue::boolean(true)
        )),
        Ok(true)
    );

    // NaN compares false under every predicate, including equality.
    let nan = DataValue::double(f64::NAN);
    assert_eq!(truth(apply(OpCode::Equal, &nan, &nan)), Ok(false));
    assert_eq!(
        truth(apply(OpCode::Less, &nan, &DataValue::double(1.0))),
        Ok(false)
    );

    // Wide numbers compare exactly.
    let big = DataValue::decimal_from_lexical("123456789012345678901").expect("well-formed");
    assert_eq!(
        truth(apply(OpCode::Greater, &big, &int(i64::MAX))),
        Ok(true)
    );

    // Values without an order between them are incomparable.
    let iri = DataValue::iri("http://example.org/a");
    assert_eq!(
        apply(OpCode::Less, &iri, &int(1)),
        Err(EvaluationError::Incomparable)
    );
    // Values of different domains are unequal, whether they have an order or not.
    assert_eq!(
        truth(apply(OpCode::Equal, &int(1), &DataValue::string("1"))),
        Ok(false)
    );
    assert_eq!(truth(apply(OpCode::Equal, &iri, &int(1))), Ok(false));

    // Whether a literal of a datatype without native support has the value of another
    // literal cannot be told.
    let other = DataValue::other("http://example.org/t", "1").expect("other");
    assert_eq!(
        apply(OpCode::Equal, &other, &int(1)),
        Err(EvaluationError::Incomparable)
    );
}

/// DateTimes compare by their instant, whatever their timezone offsets.
#[test]
fn datetime_comparison_uses_the_instant_only() {
    // The same instant with different offsets gives equal values, as in XSD,
    // but distinct terms.
    let utc = DataValue::datetime_from_lexical("1970-01-01T00:00:00Z").expect("valid");
    let shifted = DataValue::datetime_from_lexical("1970-01-01T02:00:00+02:00").expect("valid");
    assert_ne!(utc, shifted);
    assert_eq!(
        apply(OpCode::Equal, &utc, &shifted),
        Ok(DataValue::boolean(true))
    );
}

/// Arithmetic on points in time and durations evaluates,
/// and inference gives the domains of its results.
#[test]
fn temporal_arithmetic_evaluates_and_infers_its_kinds() {
    let typed = |datatype: &str, lexical: &str| {
        DataValue::typed_literal(
            &format!("http://www.w3.org/2001/XMLSchema#{datatype}"),
            lexical,
        )
        .expect(lexical)
    };
    let (start, end) = (typed("date", "2024-03-01"), typed("date", "2024-03-15"));
    let two_weeks = typed("dayTimeDuration", "P14D");

    assert_eq!(apply(OpCode::Subtract, &end, &start), Ok(two_weeks.clone()));
    assert_eq!(apply(OpCode::Add, &start, &two_weeks), Ok(end.clone()));
    assert_eq!(
        apply(OpCode::Less, &start, &end),
        Ok(DataValue::boolean(true))
    );
    assert_eq!(
        apply(OpCode::Adjust, &start, &typed("dayTimeDuration", "PT1H")),
        Ok(typed("date", "2024-03-01+01:00"))
    );

    let kinds = |operation, left: ValueDomain, right: ValueDomain| {
        program(
            vec![OpCode::Input(0), OpCode::Input(1), operation],
            vec![],
            2,
        )
        .infer(&[Type::of(left), Type::of(right)], &ReferencedTypes::NONE)
        .domains()
    };
    assert_eq!(
        kinds(OpCode::Subtract, ValueDomain::Date, ValueDomain::Date),
        DomainSet::DAY_TIME_DURATION
    );
    assert_eq!(
        kinds(
            OpCode::Add,
            ValueDomain::YearMonthDuration,
            ValueDomain::DateTime
        ),
        DomainSet::DATE_TIME
    );
    // A scaled dayTimeDuration stays one,
    // and a scaled yearMonthDuration may become the zero duration, a dayTimeDuration.
    assert_eq!(
        kinds(
            OpCode::Multiply,
            ValueDomain::Decimal,
            ValueDomain::DayTimeDuration
        ),
        DomainSet::DAY_TIME_DURATION
    );
    assert_eq!(
        kinds(
            OpCode::Multiply,
            ValueDomain::Decimal,
            ValueDomain::YearMonthDuration
        ),
        DomainSet::ORDERED_DURATION
    );
    assert_eq!(
        kinds(
            OpCode::Divide,
            ValueDomain::DayTimeDuration,
            ValueDomain::DayTimeDuration
        ),
        DomainSet::EXACT
    );
    assert_eq!(
        kinds(
            OpCode::Adjust,
            ValueDomain::Time,
            ValueDomain::DayTimeDuration
        ),
        DomainSet::TIME
    );
    assert!(kinds(OpCode::Add, ValueDomain::String, ValueDomain::Date).is_empty());
    assert!(kinds(OpCode::Less, ValueDomain::Date, ValueDomain::Time).is_empty());
    assert!(
        !kinds(
            OpCode::Less,
            ValueDomain::DayTimeDuration,
            ValueDomain::YearMonthDuration
        )
        .is_empty()
    );
}

/// The connectives are three-valued: a deciding operand wins over an error,
/// and otherwise the error is the result.
#[test]
fn logic_is_three_valued() {
    let filter = |operations: Vec<OpCode>, inputs: &[ValueRef<'_>]| {
        let compiled = program(operations, vec![], inputs.len());
        let mut stack = Vec::new();
        compiled.filter(EvaluationContext::now(), &mut stack, inputs)
    };
    let error_producing = vec![OpCode::Input(0), OpCode::Input(1), OpCode::Less];
    let iri = DataValue::iri("http://example.org/a");

    // Or(true, error) is true, and And(false, error) is false.
    let mut or_program = error_producing.clone();
    or_program.extend([OpCode::Input(2), OpCode::Or]);
    assert_eq!(
        filter(
            or_program,
            &[
                iri.as_ref(),
                ValueRef::Number(NumberRef::Decimal(1.into())),
                ValueRef::Boolean(true)
            ]
        ),
        Ok(true)
    );

    let mut and_program = error_producing.clone();
    and_program.extend([OpCode::Input(2), OpCode::And]);
    assert_eq!(
        filter(
            and_program.clone(),
            &[
                iri.as_ref(),
                ValueRef::Number(NumberRef::Decimal(1.into())),
                ValueRef::Boolean(false)
            ]
        ),
        Ok(false)
    );
    // And(error, true) stays the error.
    assert_eq!(
        filter(
            and_program,
            &[
                iri.as_ref(),
                ValueRef::Number(NumberRef::Decimal(1.into())),
                ValueRef::Boolean(true)
            ]
        ),
        Err(EvaluationError::Incomparable)
    );

    // Not(Equal), SPARQL's `!=`, makes NaN unequal to itself.
    let not_equal = vec![
        OpCode::Input(0),
        OpCode::Input(1),
        OpCode::Equal,
        OpCode::Not,
    ];
    assert_eq!(
        filter(
            not_equal,
            &[
                DataValue::double(f64::NAN).as_ref(),
                DataValue::double(f64::NAN).as_ref()
            ]
        ),
        Ok(true)
    );
}

/// A condition is the effective boolean value of its result, as in SPARQL.
#[test]
fn effective_boolean_values_follow_sparql() {
    let filter_one = |value: ValueRef<'_>| {
        let compiled = program(vec![OpCode::Input(0)], vec![], 1);
        let mut stack = Vec::new();
        compiled.filter(EvaluationContext::now(), &mut stack, &[value])
    };
    assert_eq!(filter_one(ValueRef::Boolean(true)), Ok(true));
    assert_eq!(
        filter_one(ValueRef::Number(NumberRef::Decimal(0.into()))),
        Ok(false)
    );
    assert_eq!(filter_one(DataValue::double(f64::NAN).as_ref()), Ok(false));
    assert_eq!(filter_one(DataValue::double(-0.0).as_ref()), Ok(false));
    assert_eq!(filter_one(ValueRef::String("")), Ok(false));
    assert_eq!(filter_one(ValueRef::String("x")), Ok(true));
    let iri = DataValue::iri("http://example.org/a");
    assert_eq!(filter_one(iri.as_ref()), Err(EvaluationError::TypeMismatch));
}

/// String operations count characters, keep language tags,
/// and require compatible language tags.
#[test]
fn string_operations_work_on_characters() {
    let length = program(vec![OpCode::Input(0), OpCode::StringLength], vec![], 1);
    assert_eq!(outcome(&length, &[ValueRef::String("häuser")]), Ok(int(6)));

    let tagged = DataValue::language_string("hello", "en").expect("tag is nonempty");
    assert_eq!(outcome(&length, &[tagged.as_ref()]), Ok(int(5)));

    let upper = program(vec![OpCode::Input(0), OpCode::UpperCase], vec![], 1);
    assert_eq!(
        outcome(&upper, &[tagged.as_ref()]),
        Ok(DataValue::language_string("HELLO", "en").expect("tag is nonempty"))
    );

    // A plain second string is always compatible,
    // and a tagged one only with the same tag.
    assert_eq!(
        apply(OpCode::Contains, &tagged, &DataValue::string("ell")),
        Ok(DataValue::boolean(true))
    );
    let german = DataValue::language_string("ell", "de").expect("tag is nonempty");
    assert_eq!(
        apply(OpCode::Contains, &tagged, &german),
        Err(EvaluationError::Malformed)
    );

    let concat = program(
        vec![
            OpCode::Input(0),
            OpCode::Constant(0),
            OpCode::Input(1),
            OpCode::Concat(3),
        ],
        vec![DataValue::string(", ")],
        2,
    );
    assert_eq!(
        outcome(&concat, &[ValueRef::String("a"), ValueRef::String("b")]),
        Ok(DataValue::string("a, b"))
    );
    assert_eq!(
        outcome(
            &concat,
            &[
                ValueRef::Number(NumberRef::Decimal(1.into())),
                ValueRef::String("b")
            ]
        ),
        Err(EvaluationError::TypeMismatch)
    );
}

/// Inference accepts the same pairs of strings as evaluation.
#[test]
fn string_pairs_infer_as_the_evaluator_takes_them() {
    let kinds = |operation, left: ValueDomain, right: ValueDomain| {
        program(
            vec![OpCode::Input(0), OpCode::Input(1), operation],
            vec![],
            2,
        )
        .infer(&[Type::of(left), Type::of(right)], &ReferencedTypes::NONE)
        .domains()
    };
    let (plain, tagged) = (ValueDomain::String, ValueDomain::LanguageString);
    let text = DataValue::string("motor car");
    let english = DataValue::language_string("motor car", "en").expect("tag is nonempty");

    // The second string of a pair is plain or has the tag of the first.
    assert_eq!(kinds(OpCode::Contains, tagged, plain), DomainSet::BOOLEAN);
    assert!(kinds(OpCode::Contains, plain, tagged).is_empty());
    assert_eq!(
        apply(OpCode::Contains, &text, &english),
        Err(EvaluationError::TypeMismatch)
    );
    assert!(kinds(OpCode::StringBefore, ValueDomain::Integer, plain).is_empty());
    assert_eq!(
        apply(OpCode::StringBefore, &int(1), &text),
        Err(EvaluationError::TypeMismatch)
    );

    // A part of a tagged string is tagged,
    // and a second string that does not occur gives a plain empty string.
    assert_eq!(
        kinds(OpCode::StringAfter, tagged, tagged),
        DomainSet::STRINGLIKE
    );
    assert_eq!(
        kinds(OpCode::StringAfter, plain, plain),
        DomainSet::of(plain)
    );

    // A tag and a range are plain strings.
    assert!(kinds(OpCode::StringLanguage, tagged, plain).is_empty());
    assert_eq!(
        apply(OpCode::StringLanguage, &english, &DataValue::string("de")),
        Err(EvaluationError::TypeMismatch)
    );
    assert!(kinds(OpCode::LanguageMatches, plain, tagged).is_empty());
}

/// The integer form agrees with the generic interpreter,
/// and falls back where an intermediate result outgrows `i64`.
#[test]
fn integer_specialization_matches_the_generic_interpreter() {
    // ((a + b) * 2 < c) or (a = 5)
    let compiled = program(
        vec![
            OpCode::Input(0),
            OpCode::Input(1),
            OpCode::Add,
            OpCode::Constant(0),
            OpCode::Multiply,
            OpCode::Input(2),
            OpCode::Less,
            OpCode::Input(0),
            OpCode::Constant(1),
            OpCode::Equal,
            OpCode::Or,
        ],
        vec![int(2), int(5)],
        3,
    );
    let specialized = compiled
        .integer_specialization()
        .expect("the program is in the integer fragment");

    let mut stack = Vec::new();
    let mut integer_stack = Vec::new();
    let mut rng = StdRng::seed_from_u64(13);
    for _ in 0..500 {
        let row: Vec<i64> = (0..3).map(|_| rng.random_range(-100..100)).collect();
        let values: Vec<ValueRef<'_>> = row
            .iter()
            .map(|&value| ValueRef::Number(NumberRef::Decimal(value.into())))
            .collect();

        let generic = compiled
            .filter(EvaluationContext::now(), &mut stack, &values)
            .expect("no errors");
        let fast = specialized
            .filter(&mut integer_stack, &row)
            .expect("no overflow in this range");
        assert_eq!(generic, fast, "row {row:?}");
    }

    // If an intermediate result outgrows `i64`, the integer form falls back,
    // and the generic interpreter computes the sum as a wide integer.
    let overflowing = [i64::MAX, 1, 0];
    assert_eq!(specialized.filter(&mut integer_stack, &overflowing), None);
    let values: Vec<ValueRef<'_>> = overflowing
        .iter()
        .map(|&value| ValueRef::Number(NumberRef::Decimal(value.into())))
        .collect();
    assert_eq!(
        compiled.filter(EvaluationContext::now(), &mut stack, &values),
        Ok(false)
    );
}

/// The identity form is recognized for an identity of two inputs, or of an input and a constant,
/// possibly negated, and for nothing else.
#[test]
fn identity_specialization_recognizes_bare_identities() {
    let iri = DataValue::iri("a");
    let recognize = |operations: Vec<OpCode>, inputs: usize| {
        program(operations, vec![iri.clone()], inputs).identity_specialization()
    };

    let between = recognize(vec![OpCode::Input(1), OpCode::Input(0), OpCode::Same], 2)
        .expect("an identity of two inputs");
    assert_eq!(between.input, 1);
    assert!(matches!(between.operand, IdentityOperand::Input(0)));
    assert!(!between.negated);

    let against = recognize(
        vec![
            OpCode::Constant(0),
            OpCode::Input(0),
            OpCode::Same,
            OpCode::Not,
        ],
        1,
    )
    .expect("a negated identity with a constant");
    assert_eq!(against.input, 0);
    assert!(matches!(against.operand, IdentityOperand::Constant(ref value) if *value == iri));
    assert!(against.negated);

    // Value equality, and identity with a computed operand, are no bare identities.
    assert!(recognize(vec![OpCode::Input(0), OpCode::Input(1), OpCode::Equal], 2).is_none());
    let computed = vec![
        OpCode::Input(0),
        OpCode::Input(1),
        OpCode::Concat(1),
        OpCode::Same,
    ];
    assert!(recognize(computed, 2).is_none());
}

/// A program with an instruction or a constant outside the integer fragment has no integer form.
#[test]
fn programs_outside_the_integer_fragment_do_not_specialize() {
    let division = program(
        vec![OpCode::Input(0), OpCode::Input(1), OpCode::Divide],
        vec![],
        2,
    );
    assert!(division.integer_specialization().is_none());

    let stringly = program(
        vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Equal],
        vec![DataValue::string("x")],
        1,
    );
    assert!(stringly.integer_specialization().is_none());
}

/// A binding is recognized with the compared input on either side,
/// and it inverts the shifted equality.
#[test]
fn bindings_are_recognized_on_either_side() {
    // Both c = a + 1 on inputs (c, a) and a + 1 = c on inputs (a, c)
    // bind the compared input to the expression over the other input.
    let increment = |first: u16| vec![OpCode::Input(first), OpCode::Constant(0), OpCode::Add];
    let one = vec![DataValue::integer(1)];

    let mut left = vec![OpCode::Input(0)];
    left.extend(increment(1));
    left.push(OpCode::Same);
    let (compared, expression) = program(left, one.clone(), 2).binding().expect("a binding");
    assert_eq!(compared, 0);
    assert_eq!(expression, program(increment(0), one.clone(), 1));

    let mut right = increment(0);
    right.extend([OpCode::Input(1), OpCode::Same]);
    let (compared, expression) = program(right, one.clone(), 2).binding().expect("a binding");
    assert_eq!(compared, 1);
    assert_eq!(expression, program(increment(0), one.clone(), 1));

    // A binding inverts the shifted equality.
    let shifted = program(increment(0), one.clone(), 1).shifted_equality();
    assert_eq!(shifted.binding().map(|(compared, _)| compared), Some(0));
}

/// A constant binding is recognized with the constant on either side,
/// and only for an identity that is not negated.
#[test]
fn constant_bindings_are_recognized_on_either_side() {
    let one = vec![DataValue::integer(1)];
    let binding = |operations: Vec<OpCode>, inputs: usize| {
        program(operations, one.clone(), inputs).constant_binding()
    };

    let left = binding(vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Same], 1);
    assert_eq!(left, Some((0, DataValue::integer(1))));
    let right = binding(vec![OpCode::Constant(0), OpCode::Input(1), OpCode::Same], 2);
    assert_eq!(right, Some((1, DataValue::integer(1))));

    // A negated identity cannot be decided by a lookup,
    // and neither can value equality or an identity with another input.
    let negated = vec![
        OpCode::Input(0),
        OpCode::Constant(0),
        OpCode::Same,
        OpCode::Not,
    ];
    assert_eq!(binding(negated, 1), None);
    let equal = vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Equal];
    assert_eq!(binding(equal, 1), None);
    let inputs = vec![OpCode::Input(0), OpCode::Input(1), OpCode::Same];
    assert_eq!(binding(inputs, 2), None);
}

/// An identity with a bare input or a constant, an expression that reads the compared input,
/// reads no input or draws a random number, and value equality are no bindings.
#[test]
fn identities_and_draws_are_no_bindings() {
    // A bare input belongs to the identity form, and a constant to a constant binding.
    // Value equality cannot be decided by a lookup.
    let none = |operations: Vec<OpCode>, inputs: usize| {
        assert!(
            program(operations.clone(), vec![DataValue::integer(1)], inputs)
                .binding()
                .is_none(),
            "{operations:?}"
        );
    };
    none(vec![OpCode::Input(0), OpCode::Input(1), OpCode::Same], 2);
    none(vec![OpCode::Input(0), OpCode::Constant(0), OpCode::Same], 1);
    none(
        vec![
            OpCode::Input(0),
            OpCode::Input(0),
            OpCode::Constant(0),
            OpCode::Add,
            OpCode::Same,
        ],
        1,
    );
    none(
        vec![
            OpCode::Input(0),
            OpCode::Constant(0),
            OpCode::Constant(0),
            OpCode::Add,
            OpCode::Same,
        ],
        1,
    );
    none(
        vec![
            OpCode::Input(0),
            OpCode::Input(1),
            OpCode::Random,
            OpCode::Add,
            OpCode::Same,
        ],
        2,
    );
    none(
        vec![
            OpCode::Input(0),
            OpCode::Input(1),
            OpCode::Constant(0),
            OpCode::Add,
            OpCode::Equal,
        ],
        2,
    );
}

/// Returns values of a domain that instructions are applied to when their signatures are checked.
///
/// Among them are values whose effective boolean value is false, a tuple of strings,
/// and the strings and IRIs that a cast, a language tag and a datatype need.
fn samples(domain: ValueDomain) -> Vec<DataValue> {
    let xsd = |name: &str, lexical: &str| {
        DataValue::typed_literal(&format!("http://www.w3.org/2001/XMLSchema#{name}"), lexical)
            .expect("the lexical form is valid")
    };
    let built = |operations: Vec<OpCode>, constants: Vec<DataValue>| {
        outcome(&program(operations, constants, 0), &[]).expect("the structure builds")
    };
    let values = match domain {
        ValueDomain::Null => vec![DataValue::null(0)],
        ValueDomain::Iri => vec![
            DataValue::iri("http://www.w3.org/2001/XMLSchema#integer"),
            DataValue::iri("http://example.org/a"),
        ],
        ValueDomain::String => vec![
            DataValue::string("1"),
            DataValue::string("en"),
            DataValue::string(""),
        ],
        ValueDomain::LanguageString => vec![
            DataValue::language_string("1", "en").expect("the tag is valid"),
            DataValue::language_string("", "en").expect("the tag is valid"),
        ],
        ValueDomain::Boolean => vec![DataValue::boolean(true), DataValue::boolean(false)],
        ValueDomain::Integer => vec![int(2), int(0)],
        ValueDomain::Decimal => vec![dec(15, -1)],
        ValueDomain::Float => vec![DataValue::float(1.5f32), DataValue::float(0f32)],
        ValueDomain::Double => vec![DataValue::double(1.5), DataValue::double(0.0)],
        ValueDomain::DateTime => vec![xsd("dateTime", "2024-01-01T00:00:00Z")],
        ValueDomain::Date => vec![xsd("date", "2024-01-01Z")],
        ValueDomain::Time => vec![xsd("time", "12:00:00Z")],
        ValueDomain::DayTimeDuration => vec![xsd("dayTimeDuration", "PT1H")],
        ValueDomain::YearMonthDuration => vec![xsd("yearMonthDuration", "P1Y")],
        ValueDomain::Duration => vec![xsd("duration", "P1Y1D")],
        ValueDomain::Tuple => vec![
            built(
                vec![OpCode::Constant(0), OpCode::Constant(1), OpCode::Tuple(2)],
                vec![int(1), int(2)],
            ),
            built(
                vec![OpCode::Constant(0), OpCode::Constant(1), OpCode::Tuple(2)],
                vec![DataValue::string("a"), DataValue::string("b")],
            ),
        ],
        ValueDomain::Map => vec![built(
            vec![OpCode::Constant(0), OpCode::Constant(1), OpCode::Map(1)],
            vec![int(1), int(2)],
        )],
        ValueDomain::Other => {
            vec![DataValue::other("http://example.org/t", "x").expect("the datatype is unknown")]
        }
    };
    for value in &values {
        assert_eq!(value.domain(), domain, "{value:?}");
    }
    values
}

/// Returns every instruction that takes operands of fixed domains,
/// with two operands for those that take any number.
///
/// The match fails to compile when an instruction is added,
/// so that the instruction is added here too.
fn instructions_with_operands() -> Vec<OpCode> {
    let every = vec![
        OpCode::Same,
        OpCode::Equal,
        OpCode::Less,
        OpCode::LessOrEqual,
        OpCode::Greater,
        OpCode::GreaterOrEqual,
        OpCode::Compare,
        OpCode::Maximum(2),
        OpCode::Minimum(2),
        OpCode::Add,
        OpCode::Subtract,
        OpCode::Multiply,
        OpCode::Divide,
        OpCode::Negate,
        OpCode::Absolute,
        OpCode::Round,
        OpCode::Ceiling,
        OpCode::Floor,
        OpCode::Power,
        OpCode::Logarithm,
        OpCode::Sine,
        OpCode::Cosine,
        OpCode::Tangent,
        OpCode::SquareRoot,
        OpCode::Remainder,
        OpCode::ShiftLeft,
        OpCode::ShiftRight,
        OpCode::BitAnd(2),
        OpCode::BitOr(2),
        OpCode::BitXor(2),
        OpCode::Lukasiewicz(2),
        OpCode::And,
        OpCode::Or,
        OpCode::Not,
        OpCode::Datatype,
        OpCode::TermSyntax,
        OpCode::Lexical,
        OpCode::Language,
        OpCode::StringLanguage,
        OpCode::LanguageMatches,
        OpCode::TypedLiteral,
        OpCode::CastInteger,
        OpCode::CastFloat,
        OpCode::CastDouble,
        OpCode::CastIri,
        OpCode::CastDateTime,
        OpCode::CastDate,
        OpCode::CastTime,
        OpCode::CastDuration,
        OpCode::CastDayTimeDuration,
        OpCode::CastYearMonthDuration,
        OpCode::StringLength,
        OpCode::UpperCase,
        OpCode::LowerCase,
        OpCode::Reverse,
        OpCode::Trim,
        OpCode::TrimStart,
        OpCode::TrimEnd,
        OpCode::Contains,
        OpCode::StartsWith,
        OpCode::EndsWith,
        OpCode::StringBefore,
        OpCode::StringAfter,
        OpCode::Substring,
        OpCode::SubstringWith,
        OpCode::Concat(2),
        OpCode::Levenshtein,
        OpCode::UriEncode,
        OpCode::UriDecode,
        OpCode::Matches { flags: false },
        OpCode::Matches { flags: true },
        OpCode::Replace { flags: false },
        OpCode::Replace { flags: true },
        OpCode::Md5,
        OpCode::Sha1,
        OpCode::Sha256,
        OpCode::Sha384,
        OpCode::Sha512,
        OpCode::Tuple(2),
        OpCode::LabeledTuple(1),
        OpCode::Map(1),
        OpCode::LabeledMap(1),
        OpCode::Get,
        OpCode::Length,
        OpCode::Label,
        OpCode::Append,
        OpCode::Subtuple,
        OpCode::SubtupleWith,
        OpCode::Keys,
        OpCode::HasKey,
        OpCode::JoinStrings,
        OpCode::SplitString,
        OpCode::Year,
        OpCode::Month,
        OpCode::Day,
        OpCode::Hours,
        OpCode::Minutes,
        OpCode::Seconds,
        OpCode::TimezoneString,
        OpCode::TimezoneDuration,
        OpCode::Adjust,
    ];
    for &operation in &every {
        match operation {
            // These take no operands or test against the program's types.
            OpCode::Constant(_)
            | OpCode::Input(_)
            | OpCode::InDomains(_)
            | OpCode::InType(_)
            | OpCode::AsType(_)
            | OpCode::Random
            | OpCode::UuidIri
            | OpCode::UuidString
            | OpCode::Now => unreachable!("not listed"),
            OpCode::Same
            | OpCode::Equal
            | OpCode::Less
            | OpCode::LessOrEqual
            | OpCode::Greater
            | OpCode::GreaterOrEqual
            | OpCode::Compare
            | OpCode::Maximum(_)
            | OpCode::Minimum(_)
            | OpCode::Add
            | OpCode::Subtract
            | OpCode::Multiply
            | OpCode::Divide
            | OpCode::Negate
            | OpCode::Absolute
            | OpCode::Round
            | OpCode::Ceiling
            | OpCode::Floor
            | OpCode::Power
            | OpCode::Logarithm
            | OpCode::Sine
            | OpCode::Cosine
            | OpCode::Tangent
            | OpCode::SquareRoot
            | OpCode::Remainder
            | OpCode::ShiftLeft
            | OpCode::ShiftRight
            | OpCode::BitAnd(_)
            | OpCode::BitOr(_)
            | OpCode::BitXor(_)
            | OpCode::Lukasiewicz(_)
            | OpCode::And
            | OpCode::Or
            | OpCode::Not
            | OpCode::Datatype
            | OpCode::TermSyntax
            | OpCode::Lexical
            | OpCode::Language
            | OpCode::StringLanguage
            | OpCode::LanguageMatches
            | OpCode::TypedLiteral
            | OpCode::CastInteger
            | OpCode::CastFloat
            | OpCode::CastDouble
            | OpCode::CastIri
            | OpCode::CastDateTime
            | OpCode::CastDate
            | OpCode::CastTime
            | OpCode::CastDuration
            | OpCode::CastDayTimeDuration
            | OpCode::CastYearMonthDuration
            | OpCode::StringLength
            | OpCode::UpperCase
            | OpCode::LowerCase
            | OpCode::Reverse
            | OpCode::Trim
            | OpCode::TrimStart
            | OpCode::TrimEnd
            | OpCode::Contains
            | OpCode::StartsWith
            | OpCode::EndsWith
            | OpCode::StringBefore
            | OpCode::StringAfter
            | OpCode::Substring
            | OpCode::SubstringWith
            | OpCode::Concat(_)
            | OpCode::Levenshtein
            | OpCode::UriEncode
            | OpCode::UriDecode
            | OpCode::Matches { .. }
            | OpCode::Replace { .. }
            | OpCode::Md5
            | OpCode::Sha1
            | OpCode::Sha256
            | OpCode::Sha384
            | OpCode::Sha512
            | OpCode::Tuple(_)
            | OpCode::LabeledTuple(_)
            | OpCode::Map(_)
            | OpCode::LabeledMap(_)
            | OpCode::Get
            | OpCode::Length
            | OpCode::Label
            | OpCode::Append
            | OpCode::Subtuple
            | OpCode::SubtupleWith
            | OpCode::Keys
            | OpCode::HasKey
            | OpCode::JoinStrings
            | OpCode::SplitString
            | OpCode::Year
            | OpCode::Month
            | OpCode::Day
            | OpCode::Hours
            | OpCode::Minutes
            | OpCode::Seconds
            | OpCode::TimezoneString
            | OpCode::TimezoneDuration
            | OpCode::Adjust => {}
        }
    }

    every
}

/// Calls `visit` with every combination of `count` indices below `bound`.
fn for_each_combination(count: usize, bound: usize, mut visit: impl FnMut(&[usize])) {
    let mut combination = vec![0; count];
    loop {
        visit(&combination);
        let Some(position) = combination.iter().position(|&index| index + 1 < bound) else {
            return;
        };
        combination[position] += 1;
        combination[..position].fill(0);
    }
}

/// Every instruction's signature admits what evaluation takes, and little more.
///
/// The operands of each combination of domains are sample values of those domains.
/// A result that evaluation gives lies in the domains that inference gives,
/// and operands that inference admits evaluate to something other than a type mismatch
/// for some of the samples.
///
/// A connective is left out of the second check:
/// whether an operand decides it depends on the operand's value,
/// and a decimal, which is never zero, never makes a conjunction false.
#[test]
fn signatures_admit_what_evaluation_takes() {
    let sampled: Vec<Vec<DataValue>> = ValueDomain::ALL.into_iter().map(samples).collect();
    let mut wrong = Vec::new();
    for operation in instructions_with_operands() {
        let arity = operation.pops();
        let mut operations: Vec<OpCode> = (0..arity)
            .map(|index| OpCode::Input(u16::try_from(index).expect("few operands")))
            .collect();
        operations.push(operation);
        let compiled = program(operations, vec![], arity);

        for_each_combination(arity, ValueDomain::ALL.len(), |domains| {
            let types: Vec<Type> = domains
                .iter()
                .map(|&domain| Type::of(ValueDomain::ALL[domain]))
                .collect();
            let inferred = compiled.infer(&types, &ReferencedTypes::NONE).domains();
            let named: Vec<ValueDomain> = domains.iter().map(|&d| ValueDomain::ALL[d]).collect();

            let mut only_mismatches = true;
            let sizes: Vec<usize> = domains.iter().map(|&d| sampled[d].len()).collect();
            let most = sizes.iter().copied().max().unwrap_or(1);
            for_each_combination(arity, most, |picks| {
                if picks.iter().zip(&sizes).any(|(&pick, &size)| pick >= size) {
                    return;
                }
                let values: Vec<ValueRef<'_>> = picks
                    .iter()
                    .zip(domains)
                    .map(|(&pick, &domain)| sampled[domain][pick].as_ref())
                    .collect();
                match outcome(&compiled, &values) {
                    Ok(result) => {
                        only_mismatches = false;
                        if !inferred.contains(result.domain()) {
                            wrong.push(format!(
                                "{operation:?} of {named:?} gives a {:?}, \
                                 which inference does not admit",
                                result.domain()
                            ));
                        }
                    }
                    Err(EvaluationError::TypeMismatch) => {}
                    Err(_) => only_mismatches = false,
                }
            });

            let connective = matches!(operation, OpCode::And | OpCode::Or);
            if only_mismatches && !inferred.is_empty() && !connective {
                wrong.push(format!(
                    "{operation:?} of {named:?} never evaluates, but inference admits it"
                ));
            }
        });
    }

    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
