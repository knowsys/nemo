//! Tests of types: membership, intersection, union, containment, references and type names.

use crate::value::{
    DataValue, DomainSet, LabelBound, MapShape, MapValue, Reference, ReferencedTypes, TupleShape,
    TupleValue, Type, TypeName, ValueDomain, ValueRef,
};

/// Creates the type of one domain, without shapes.
fn of(domain: ValueDomain) -> Type {
    Type::of(domain)
}

/// Creates the type of the unlabeled tuples with the given element types.
fn tuple(elements: Vec<Type>) -> Type {
    Type::tuple(TupleShape {
        label: LabelBound::Exactly(None),
        elements,
    })
}

/// Creates the type of the tuples with the given label and element types.
fn labeled(label: &str, elements: Vec<Type>) -> Type {
    Type::tuple(TupleShape {
        label: LabelBound::Exactly(Some(label.into())),
        elements,
    })
}

/// Creates a labeled tuple value.
fn value(label: &str, elements: Vec<DataValue>) -> DataValue {
    DataValue::tuple(TupleValue::labeled(label, elements))
}

/// The type of a tuple value has the tuple's label and the domains of its elements.
#[test]
fn values_type_at_depth() {
    let point = value("point", vec![DataValue::integer(1), DataValue::string("x")]);
    assert_eq!(
        Type::of_value(point.as_ref()),
        labeled(
            "point",
            vec![of(ValueDomain::Integer), of(ValueDomain::String)]
        )
    );
}

/// A value belongs to a type by its domain, and a tuple must also fit one of the type's shapes.
#[test]
fn admission_follows_domains_and_refined_shapes() {
    let none = &ReferencedTypes::NONE;
    let pair = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::Integer)]);
    let declared = Type::of(ValueDomain::Integer).union(&pair);
    let point = |elements: Vec<DataValue>| DataValue::tuple(TupleValue::new(elements));

    // An integer belongs by its domain alone, and a tuple must also fit the shape.
    assert!(declared.admits(DataValue::integer(1).as_ref(), none));
    assert!(!declared.admits(DataValue::string("1").as_ref(), none));
    assert!(declared.admits(
        point(vec![DataValue::integer(1), DataValue::integer(2)]).as_ref(),
        none
    ));
    assert!(!declared.admits(point(vec![DataValue::integer(1)]).as_ref(), none));
    assert!(!declared.admits(
        point(vec![DataValue::string("x"), DataValue::integer(2)]).as_ref(),
        none
    ));
    // A shape with an exact label accepts only the tuples with that label.
    let labeled = labeled("p", vec![of(ValueDomain::Integer)]);
    assert!(labeled.admits(value("p", vec![DataValue::integer(1)]).as_ref(), none));
    assert!(!labeled.admits(point(vec![DataValue::integer(1)]).as_ref(), none));
    // A tuple domain without shapes accepts every tuple.
    assert!(of(ValueDomain::Tuple).admits(point(vec![]).as_ref(), none));
    assert!(Type::ANY.admits(DataValue::string("x").as_ref(), none));
    assert!(!Type::EMPTY.admits(DataValue::string("x").as_ref(), none));
}

/// A map fits a map shape if it has exactly the shape's keys and its values fit,
/// and a shape with a key given twice cannot be created.
#[test]
fn map_admission_matches_keys_positionally() {
    let none = &ReferencedTypes::NONE;
    let key = |name: &str| DataValue::string(name);
    let shape = MapShape::new(
        LabelBound::Unknown,
        vec![
            (key("b"), of(ValueDomain::Integer)),
            (key("a"), of(ValueDomain::String)),
        ],
    )
    .expect("keys are unique");
    assert_eq!(shape.pairs()[0].0, key("a"));
    let declared = Type::map(shape);
    let map = |pairs: Vec<(DataValue, DataValue)>| {
        DataValue::map(MapValue::new(pairs).expect("keys are unique"))
    };
    assert!(
        declared.admits(
            map(vec![
                (key("a"), DataValue::string("x")),
                (key("b"), DataValue::integer(1))
            ])
            .as_ref(),
            none
        )
    );
    assert!(!declared.admits(map(vec![(key("a"), DataValue::string("x"))]).as_ref(), none));
    assert!(
        !declared.admits(
            map(vec![
                (key("a"), DataValue::string("x")),
                (key("c"), DataValue::integer(1))
            ])
            .as_ref(),
            none
        )
    );
    assert!(
        !declared.admits(
            map(vec![
                (key("a"), DataValue::integer(1)),
                (key("b"), DataValue::integer(1))
            ])
            .as_ref(),
            none
        )
    );
    assert!(
        MapShape::new(
            LabelBound::Unknown,
            vec![(key("a"), Type::ANY), (key("a"), Type::ANY)]
        )
        .is_none()
    );
}

/// Types with conflicting shapes share no value, and compatible shapes intersect.
#[test]
fn intersection_proves_shape_conflicts() {
    let pair = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::Integer)]);
    let triple = tuple(vec![
        of(ValueDomain::Integer),
        of(ValueDomain::Integer),
        of(ValueDomain::Integer),
    ]);
    // Shapes of different lengths share no tuple.
    assert!(pair.intersect(&triple).is_empty());
    // One conflicting element removes the whole tuple domain.
    let stringy = tuple(vec![of(ValueDomain::String), of(ValueDomain::Integer)]);
    assert!(pair.intersect(&stringy).is_empty());
    // A side without shapes keeps the shapes of the other side.
    assert_eq!(of(ValueDomain::Tuple).intersect(&pair), pair);
    // Compatible shapes intersect element by element.
    let numeric = tuple(vec![
        Type::of_domains(DomainSet::NUMERIC),
        of(ValueDomain::Integer),
    ]);
    assert_eq!(pair.intersect(&numeric), pair);
}

/// A union keeps every shape, and makes one shape of two that differ in one element.
#[test]
fn union_keeps_every_shape() {
    let pair = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::Integer)]);
    let stringy = tuple(vec![of(ValueDomain::String), of(ValueDomain::Integer)]);
    // The two shapes differ in the first element only, so one shape has the union there.
    let both = pair.union(&stringy);
    let [shape] = both.tuple_shapes().expect("refined") else {
        panic!("one shape: {both:?}");
    };
    assert_eq!(
        shape.elements[0].domains(),
        DomainSet::INTEGER.with(ValueDomain::String)
    );
    // Shapes with different lengths or labels stay apart.
    let triple = tuple(vec![of(ValueDomain::Integer); 3]);
    assert_eq!(pair.union(&triple).tuple_shapes().map(<[_]>::len), Some(2));
    let point = labeled("point", vec![of(ValueDomain::Integer); 2]);
    let size = labeled("size", vec![of(ValueDomain::Integer); 2]);
    let either = point.union(&size);
    assert_eq!(either.tuple_shapes().map(<[_]>::len), Some(2));
    // So a tuple with a third label is not in the union.
    let other = labeled("other", vec![of(ValueDomain::Integer); 2]);
    assert!(either.intersect(&other).is_empty());
    assert!(!other.is_subset(&either, &ReferencedTypes::NONE));
    // The order of the union does not matter.
    assert_eq!(either, size.union(&point));
    // A side without the tuple domain leaves the shapes as they are,
    // and a side with the tuple domain but without shapes leaves the union without shapes.
    assert!(
        pair.union(&of(ValueDomain::Integer))
            .tuple_shapes()
            .is_some()
    );
    assert!(pair.union(&of(ValueDomain::Tuple)).tuple_shapes().is_none());
}

/// A union of two shapes that differ in more than one element has the tuples of either,
/// and no tuple with an element of each.
#[test]
fn a_union_has_no_tuple_that_mixes_two_shapes() {
    let none = &ReferencedTypes::NONE;
    let integers = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::Integer)]);
    let strings = tuple(vec![of(ValueDomain::String), of(ValueDomain::String)]);
    let either = integers.union(&strings);
    assert_eq!(either.tuple_shapes().map(<[_]>::len), Some(2));
    assert_eq!(either, strings.union(&integers));

    let pair = |first: DataValue, second: DataValue| {
        DataValue::tuple(TupleValue::new(vec![first, second]))
    };
    let (one, text) = (DataValue::integer(1), DataValue::string("a"));
    assert!(either.admits(pair(one.clone(), one.clone()).as_ref(), none));
    assert!(either.admits(pair(text.clone(), text.clone()).as_ref(), none));
    assert!(!either.admits(pair(one.clone(), text.clone()).as_ref(), none));

    // The type of the mixed tuples shares no value with the union, and is no part of it.
    let mixed = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::String)]);
    assert!(either.intersect(&mixed).is_empty());
    assert!(!mixed.is_subset(&either, none));
    assert!(integers.is_subset(&either, none));
}

/// In a union, a shape with an unknown label takes in a shape of its length whose elements
/// it contains, and stays beside any other.
#[test]
fn an_unknown_label_takes_in_the_shapes_that_it_contains() {
    let none = &ReferencedTypes::NONE;
    let either = of(ValueDomain::Integer).union(&of(ValueDomain::String));
    let anonymous = |element: Type| {
        Type::tuple(TupleShape {
            label: LabelBound::Unknown,
            elements: vec![element],
        })
    };
    let point = labeled("point", vec![of(ValueDomain::String)]);
    assert_eq!(anonymous(either.clone()).union(&point), anonymous(either));

    let united = anonymous(of(ValueDomain::Integer)).union(&point);
    assert_eq!(united.tuple_shapes().map(<[_]>::len), Some(2));
    assert!(united.admits(value("other", vec![DataValue::integer(1)]).as_ref(), none));
    assert!(united.admits(value("point", vec![DataValue::string("a")]).as_ref(), none));
    assert!(!united.admits(value("other", vec![DataValue::string("a")]).as_ref(), none));
}

/// The type of a value is refined down to [Type::DEPTH] levels,
/// and below them it is the bare domain.
#[test]
fn refinement_stops_at_the_depth_cap() {
    let mut value = DataValue::integer(1);
    for _ in 0..Type::DEPTH + 2 {
        value = DataValue::tuple(TupleValue::new(vec![value]));
    }
    let mut typed = Type::of_value(value.as_ref());
    for _ in 0..Type::DEPTH {
        let [shape] = typed.tuple_shapes().expect("refined to the cap") else {
            panic!("one shape: {typed:?}");
        };
        typed = shape.elements[0].clone();
    }
    // Below the cap, the type is the tuple domain without shapes.
    assert_eq!(typed.domains(), DomainSet::TUPLE);
    assert!(typed.tuple_shapes().is_none());
}

/// Containment compares the domains, and the shapes by length, label and elements.
#[test]
fn containment_reads_shapes_and_domains() {
    let none = &ReferencedTypes::NONE;
    let int = of(ValueDomain::Integer);
    let number = Type::of_domains(DomainSet::NUMERIC);
    assert!(int.is_subset(&number, none));
    assert!(!number.is_subset(&int, none));
    assert!(Type::EMPTY.is_subset(&int, none));
    assert!(int.is_subset(&Type::ANY, none));

    let pair = tuple(vec![int.clone(), int.clone()]);
    let wide = tuple(vec![number.clone(), number]);
    assert!(pair.is_subset(&wide, none));
    assert!(!wide.is_subset(&pair, none));
    // Every tuple shape lies within the tuple domain without shapes,
    // which lies within no shape.
    assert!(pair.is_subset(&of(ValueDomain::Tuple), none));
    assert!(!of(ValueDomain::Tuple).is_subset(&pair, none));
    // An exact label lies within an unknown one, but not the other way round.
    let anonymous = Type::tuple(TupleShape {
        label: LabelBound::Unknown,
        elements: vec![int.clone(), int.clone()],
    });
    let point = labeled("point", vec![int.clone(), int]);
    assert!(point.is_subset(&anonymous, none));
    assert!(!anonymous.is_subset(&point, none));
}

/// Several shapes can contain a shape together where none of them contains it alone.
#[test]
fn containment_can_take_several_shapes() {
    let none = &ReferencedTypes::NONE;
    let (int, string) = (of(ValueDomain::Integer), of(ValueDomain::String));
    let either = int.union(&string);
    let outer =
        tuple(vec![int.clone(), either.clone()]).union(&tuple(vec![string.clone(), int.clone()]));
    assert_eq!(outer.tuple_shapes().map(<[_]>::len), Some(2));

    // A pair that ends in an integer starts with an integer or with a string.
    assert!(tuple(vec![either.clone(), int]).is_subset(&outer, none));
    // A pair of two strings is in neither shape.
    assert!(!tuple(vec![either.clone(), either]).is_subset(&outer, none));
    assert!(!tuple(vec![string.clone(), string]).is_subset(&outer, none));
}

/// A containment that fails after assuming that a type contains itself leaves nothing
/// behind that a later attempt takes as shown.
#[test]
fn a_failed_attempt_leaves_no_assumption() {
    let (int, string, boolean) = (
        of(ValueDomain::Integer),
        of(ValueDomain::String),
        of(ValueDomain::Boolean),
    );
    let (reference, types) = place(|itself| cells(int.clone(), itself));
    let list = Type::reference(reference);
    let strings = cells(string.clone(), Type::ANY);
    let booleans = cells(boolean, Type::ANY);
    let pair = |first: &Type, second: &Type| labeled("pair", vec![first.clone(), second.clone()]);

    // The list of integers is no list of strings or booleans, in either shape or in both.
    let outer = pair(&strings, &int).union(&pair(&booleans, &string));
    assert_eq!(outer.tuple_shapes().map(<[_]>::len), Some(2));
    assert!(!pair(&list, &int.union(&string)).is_subset(&outer, &types));
}

/// The part of a type outside another has the domains that the other lacks,
/// and of tuples the shapes and elements that put a tuple outside.
#[test]
fn the_part_outside_keeps_what_does_not_fit() {
    let none = &ReferencedTypes::NONE;
    let (int, string) = (of(ValueDomain::Integer), of(ValueDomain::String));
    let either = int.union(&string);
    assert_eq!(either.part_outside(&int, none), Some(string.clone()));
    assert_eq!(int.part_outside(&either, none), None);

    // The second element decides, so the first stays as it is.
    let integers = tuple(vec![int.clone(), int.clone()]);
    let held = tuple(vec![int.clone(), either.clone()]);
    assert_eq!(
        held.part_outside(&integers, none),
        Some(tuple(vec![int.clone(), string.clone()]))
    );

    // Against two shapes, the part is a pair that neither of them contains.
    let pairs = tuple(vec![either.clone(), either]);
    let same = integers.union(&tuple(vec![string.clone(), string]));
    let part = pairs
        .part_outside(&same, none)
        .expect("a pair of an integer and a string is in neither shape");
    assert!(!part.is_empty());
    assert!(part.is_subset(&pairs, none));
    assert!(part.intersect(&same).is_empty());

    // A tuple of another length is outside as a whole, and so is a tuple without shapes.
    let triple = tuple(vec![int; 3]);
    assert_eq!(
        triple.union(&integers).part_outside(&integers, none),
        Some(triple)
    );
    assert_eq!(
        of(ValueDomain::Tuple).part_outside(&integers, none),
        Some(of(ValueDomain::Tuple))
    );
}

/// The part of a list type outside another is the cell with the element that does not fit,
/// and the rest of the list stays the list.
#[test]
fn the_part_outside_reads_a_type_that_contains_itself_once() {
    let (integer, string) = (of(ValueDomain::Integer), of(ValueDomain::String));
    let either = integer.union(&string);
    let name = TypeName::new("list", []);
    let (reference, mut types) = place(|itself| cells(either.clone(), itself));
    types.define(
        &name,
        cells(
            integer.clone(),
            Type::reference(Reference::Named(name.clone())),
        ),
    );
    let inferred = types
        .referenced(&reference)
        .expect("the place is kept")
        .into_owned();
    let declared = types.defined("list").expect("the type is defined").clone();

    assert_eq!(declared.part_outside(&inferred, &types), None);
    assert_eq!(
        inferred.part_outside(&declared, &types),
        Some(labeled("cons", vec![string, Type::reference(reference)]))
    );
}

/// Returns the type `nil() | cons(element, rest)`.
fn cells(element: Type, rest: Type) -> Type {
    labeled("nil", vec![]).union(&labeled("cons", vec![element, rest]))
}

/// Returns the value of a list of `cons` cells that ends in `nil()`.
fn list_value(elements: Vec<DataValue>) -> DataValue {
    elements
        .into_iter()
        .rev()
        .fold(value("nil", vec![]), |rest, element| {
            value("cons", vec![element, rest])
        })
}

/// Returns a place, and types in which the place has the given type of itself.
fn place(holding: impl Fn(Type) -> Type) -> (Reference, ReferencedTypes) {
    let mut types = ReferencedTypes::default();
    let reference = types.add_place();
    types.add_to_place(&reference, &holding(Type::reference(reference.clone())));
    (reference, types)
}

/// A type that refers to itself contains values of any depth,
/// and excludes a value that is wrong far below the depth of written-out shapes.
#[test]
fn a_reference_admits_through_every_level() {
    let (reference, types) = place(|itself| cells(of(ValueDomain::Integer), itself));
    let list = types.referenced(&reference).expect("the place is kept");

    let long = list_value((0..10).map(DataValue::integer).collect());
    assert!(list.admits(long.as_ref(), &types));

    let mut elements: Vec<DataValue> = (0..10).map(DataValue::integer).collect();
    elements[8] = DataValue::string("x");
    assert!(!list.admits(list_value(elements).as_ref(), &types));

    // Where the reference is not known, it excludes no value.
    assert!(list.admits(long.as_ref(), &ReferencedTypes::NONE));
}

/// A type that contains itself lies within another one exactly if every level does.
#[test]
fn containment_follows_references() {
    let integer = of(ValueDomain::Integer);
    let either = integer.union(&of(ValueDomain::String));
    let name = TypeName::new("list", []);
    let (reference, mut types) = place(|itself| cells(integer.clone(), itself));
    types.define(
        &name,
        cells(
            either.clone(),
            Type::reference(Reference::Named(name.clone())),
        ),
    );
    let inferred = types
        .referenced(&reference)
        .expect("the place is kept")
        .into_owned();
    let declared = types.defined("list").expect("the type is defined").clone();

    // A list of integers is a list of integers or strings, and not the reverse.
    assert!(inferred.is_subset(&declared, &types));
    assert!(!declared.is_subset(&inferred, &types));

    // The cells one level down decide it, not the first level.
    let other = TypeName::new("texts", []);
    types.define(
        &other,
        labeled("nil", vec![]).union(&labeled(
            "cons",
            vec![
                either,
                cells(
                    of(ValueDomain::String),
                    Type::reference(Reference::Named(other.clone())),
                ),
            ],
        )),
    );
    let texts = types.defined("texts").expect("the type is defined");
    assert!(!inferred.is_subset(texts, &types));

    // Without the types that the references stand for, nothing is shown.
    assert!(!inferred.is_subset(&declared, &ReferencedTypes::NONE));
}

/// A component that is a reference is kept by an intersection, which cannot read it,
/// and a place about which nothing is known takes the other side whole.
#[test]
fn an_intersection_keeps_a_reference() {
    let (reference, types) = place(|itself| cells(of(ValueDomain::Integer), itself));
    let list = types
        .referenced(&reference)
        .expect("the place is kept")
        .into_owned();
    let written = cells(of(ValueDomain::Integer), of(ValueDomain::Tuple));

    assert_eq!(list.intersect(&written), list);
    assert_eq!(Type::ANY.intersect(&list), list);
    assert!(!list.intersect(&written).is_empty());
}

/// Defines a type name as the lists of the given elements, written `nil() | cons(…, name)`,
/// and returns the type of those lists.
fn define_list(types: &mut ReferencedTypes, name: &str, element: Type) -> Type {
    let name = TypeName::new(name, []);
    let itself = Type::reference(Reference::Named(name.clone()));
    types.define(&name, cells(element, itself));

    types
        .defined(name.as_str())
        .expect("the type is defined")
        .clone()
}

/// Every tuple of a type gets a place of its own, at its top and inside another,
/// which equal types share, and the placed type has the values of the written one.
#[test]
fn the_structures_of_a_type_get_places() {
    let (int, string) = (of(ValueDomain::Integer), of(ValueDomain::String));
    let inner = tuple(vec![int.clone(), string.clone()]);
    let nested = tuple(vec![
        inner.clone(),
        labeled("box", vec![inner.clone()]).union(&int),
    ])
    .union(&string);

    let mut types = ReferencedTypes::default();
    let placed = types.placed(&nested);
    assert_eq!(types.placed(&nested), placed);
    assert_eq!(types.placed(&placed), placed);

    // The scalars stay, and the tuple is a reference to its place.
    assert_eq!(placed.domains(), DomainSet::STRING);
    assert!(placed.tuple_shapes().is_none());
    let [outer] = placed.references() else {
        panic!("one reference: {placed:?}");
    };
    assert!(!types.is_written(outer));
    let outer_type = types
        .referenced(outer)
        .expect("the place is kept")
        .into_owned();
    assert!(outer_type.is_flat());

    // The pair has one place, whether it stands alone or in the box.
    let [shape] = outer_type.tuple_shapes().expect("one shape") else {
        panic!("one shape: {outer_type:?}");
    };
    let [pair] = shape.elements[0].references() else {
        panic!("one reference: {outer_type:?}");
    };
    let pair_type = types
        .referenced(pair)
        .expect("the place is kept")
        .into_owned();
    assert_eq!(pair_type, inner);
    assert_eq!(types.placed(&inner), Type::reference(pair.clone()));
    assert_eq!(shape.elements[1].domains(), DomainSet::INTEGER);

    // The place of a written type is another one, and is known as such.
    let written = types.placed_written(&inner);
    assert_ne!(written, Type::reference(pair.clone()));
    assert!(types.is_written(written.as_reference().expect("one reference")));

    let pair_value = |first: i64, second: &str| {
        DataValue::tuple(TupleValue::new(vec![
            DataValue::integer(first),
            DataValue::string(second),
        ]))
    };
    let whole =
        |second: DataValue| DataValue::tuple(TupleValue::new(vec![pair_value(1, "a"), second]));
    let boxed = value("box", vec![pair_value(2, "b")]);
    assert!(placed.admits(whole(boxed).as_ref(), &types));
    assert!(placed.admits(whole(DataValue::integer(3)).as_ref(), &types));
    assert!(placed.admits(DataValue::string("a").as_ref(), &types));
    assert!(!placed.admits(whole(pair_value(2, "b")).as_ref(), &types));
    assert!(placed.is_subset_without_type_names(&nested, &types));
    assert!(nested.is_subset_without_type_names(&placed, &types));
}

/// A place keeps a flat type whatever is added to it: a shape inside a shape is left out,
/// and its domain stays.
#[test]
fn a_place_keeps_a_flat_type() {
    let int = of(ValueDomain::Integer);
    let mut types = ReferencedTypes::default();
    let place = types.add_place();
    assert!(
        types
            .referenced(&place)
            .expect("the place is kept")
            .is_empty()
    );

    let nested = tuple(vec![tuple(vec![int.clone()]), int.clone()]);
    assert!(types.add_to_place(&place, &nested));
    assert!(!types.add_to_place(&place, &nested));
    assert_eq!(
        types
            .referenced(&place)
            .expect("the place is kept")
            .into_owned(),
        tuple(vec![of(ValueDomain::Tuple), int])
    );
}

/// The values that two list types share are the lists of the elements that they share,
/// and what they share stays as it is when it is met with one of them again.
#[test]
fn an_intersection_of_lists_reads_both_at_every_level() {
    let (int, string, boolean) = (
        of(ValueDomain::Integer),
        of(ValueDomain::String),
        of(ValueDomain::Boolean),
    );
    let mut types = ReferencedTypes::default();
    let texts = define_list(&mut types, "texts", int.union(&string));
    let flags = define_list(&mut types, "flags", int.union(&boolean));
    let numbers = define_list(&mut types, "numbers", int);

    let shared = texts.intersect_within(&flags, &types);
    assert!(shared.is_flat());
    assert!(shared.is_subset_without_type_names(&numbers, &types));
    assert!(numbers.is_subset_without_type_names(&shared, &types));
    assert_eq!(shared.intersect_within(&flags, &types), shared);
    assert_eq!(shared.intersect_within(&texts, &types), shared);

    let one = DataValue::integer(1);
    assert!(shared.admits(list_value(vec![]).as_ref(), &types));
    assert!(shared.admits(list_value(vec![one.clone(), one.clone()]).as_ref(), &types));
    assert!(!shared.admits(
        list_value(vec![one, DataValue::string("a")]).as_ref(),
        &types
    ));
    assert!(!shared.admits(list_value(vec![DataValue::boolean(true)]).as_ref(), &types));
}

/// Returns whether a value belongs to a type, reading every reference, an intersection
/// too, as the type that it stands for.
fn belongs_by_what_references_stand_for(
    datatype: &Type,
    value: &DataValue,
    types: &ReferencedTypes,
) -> bool {
    let by_reference = datatype.references().iter().any(|reference| {
        let standing = types.referenced(reference).expect("the reference is known");
        belongs_by_what_references_stand_for(&standing, value, types)
    });
    if by_reference {
        return true;
    }
    if !datatype.domains().contains(value.domain()) {
        return false;
    }
    let (ValueRef::Tuple(held), Some(shapes)) = (value.as_ref(), datatype.tuple_shapes()) else {
        return true;
    };

    shapes.iter().any(|shape| {
        shape.label.admits(held.label())
            && shape.elements.len() == held.len()
            && shape
                .elements
                .iter()
                .zip(held.elements())
                .all(|(element, value)| {
                    belongs_by_what_references_stand_for(element, &value.to_owned(), types)
                })
    })
}

/// What the intersection of two references stands for has, at every level, exactly the
/// values that belong to both references.
#[test]
fn an_intersection_stands_for_the_values_of_both_references() {
    let (int, string, boolean) = (
        of(ValueDomain::Integer),
        of(ValueDomain::String),
        of(ValueDomain::Boolean),
    );
    let mut types = ReferencedTypes::default();
    define_list(&mut types, "texts", int.union(&string));
    define_list(&mut types, "flags", int.union(&boolean));
    let texts = Reference::Named(TypeName::new("texts", []));
    let flags = Reference::Named(TypeName::new("flags", []));
    let rows = TypeName::new("rows", []);
    let row = Type::reference(texts.clone()).union(&string);
    types.define(
        &rows,
        cells(row, Type::reference(Reference::Named(rows.clone()))),
    );
    let tables = TypeName::new("tables", []);
    let line = Type::reference(flags.clone()).union(&int);
    types.define(
        &tables,
        cells(line, Type::reference(Reference::Named(tables.clone()))),
    );
    let place = types.add_place();
    types.add_to_place(
        &place,
        &cells(int.union(&boolean), Type::reference(place.clone())),
    );
    let references = [
        texts,
        flags,
        Reference::Named(rows),
        Reference::Named(tables),
        place,
    ];

    // Lists of up to three scalars, and lists of up to two of those lists or scalars.
    let scalars = [
        DataValue::integer(1),
        DataValue::string("a"),
        DataValue::boolean(true),
    ];
    let lists_of = |elements: &[DataValue], longest: usize| -> Vec<DataValue> {
        let mut lists = vec![Vec::new()];
        let mut grown = lists.clone();
        for _ in 0..longest {
            grown = grown
                .iter()
                .flat_map(|list: &Vec<DataValue>| {
                    elements.iter().map(move |element| {
                        let mut longer = list.clone();
                        longer.push(element.clone());
                        longer
                    })
                })
                .collect();
            lists.extend(grown.iter().cloned());
        }

        lists.into_iter().map(list_value).collect()
    };
    let flat = lists_of(&scalars, 3);
    let inner: Vec<DataValue> = lists_of(&scalars, 1)
        .into_iter()
        .chain(scalars.clone())
        .collect();
    let values: Vec<DataValue> = flat
        .into_iter()
        .chain(lists_of(&inner, 2))
        .chain(scalars)
        .collect();

    for left in &references {
        for right in &references {
            let both = Type::reference(left.intersection(right));
            let mut shared = 0;
            for value in &values {
                let in_each = [left, right].into_iter().all(|reference| {
                    Type::reference(reference.clone()).admits(value.as_ref(), &types)
                });
                assert_eq!(
                    belongs_by_what_references_stand_for(&both, value, &types),
                    in_each,
                    "{value:?} in {left:?} and {right:?}"
                );
                assert_eq!(both.admits(value.as_ref(), &types), in_each);
                shared += usize::from(in_each);
            }

            // Whether the two share a value at all is read from the same type.
            assert_eq!(
                both.has_no_value(&types),
                shared == 0,
                "{left:?} and {right:?}"
            );
        }
    }
}

/// Two types that contain themselves share no value if their tuples all need a value that
/// they share.
#[test]
fn an_intersection_without_a_shared_start_has_no_value() {
    let int = of(ValueDomain::Integer);
    let mut types = ReferencedTypes::default();
    let mut define = |name: &str, start: &str| {
        let name = TypeName::new(name, []);
        let itself = Type::reference(Reference::Named(name.clone()));
        let defined = labeled(start, vec![int.clone()]).union(&labeled("node", vec![itself]));
        types.define(&name, defined.clone());
        defined
    };
    let leaves = define("leaves", "leaf");
    let tips = define("tips", "tip");

    assert!(!leaves.has_no_value(&types));
    let shared = leaves.intersect_within(&tips, &types);
    assert!(shared.has_no_value(&types));
    assert!(shared.without_valueless(&types).is_empty());
    assert_eq!(leaves.intersect_within(&leaves, &types), leaves);
}

/// A reference to a written type and a set of scalar domains share the scalars that the
/// written type has. A reference and the domain of all tuples share at most the reference.
#[test]
fn an_intersection_of_a_reference_and_domains_reads_the_scalars() {
    let (int, string) = (of(ValueDomain::Integer), of(ValueDomain::String));
    let mut types = ReferencedTypes::default();
    let mixed = TypeName::new("mixed", []);
    types.define(&mixed, int.union(&string).union(&tuple(vec![int.clone()])));
    let refers = Type::reference(Reference::Named(mixed));
    let boxed = |inside: &Type| labeled("box", vec![inside.clone()]);

    let numbers = Type::of_domains(DomainSet::NUMERIC);
    let met = boxed(&refers).intersect_within(&boxed(&numbers), &types);
    assert!(met.is_subset_without_type_names(&boxed(&int), &types));
    assert!(boxed(&int).is_subset_without_type_names(&met, &types));

    let tuples = of(ValueDomain::Tuple).union(&string);
    let met = boxed(&refers).intersect_within(&boxed(&tuples), &types);
    assert!(met.is_subset(&boxed(&refers), &types));
    assert!(
        boxed(&string.union(&tuple(vec![int.clone()]))).is_subset_without_type_names(&met, &types)
    );
    assert!(
        boxed(&refers)
            .intersect_within(&boxed(&of(ValueDomain::Boolean)), &types)
            .is_empty()
    );
}

/// Returns the type names `city` and `village`, which fit `place`, and `place` and `person`.
fn places() -> [TypeName; 4] {
    [
        TypeName::new("city", ["place".into()]),
        TypeName::new("village", ["place".into()]),
        TypeName::new("place", []),
        TypeName::new("person", []),
    ]
}

/// Type names do not change which values a type contains,
/// and they are kept, joined or dropped as the values of a domain can be told apart.
#[test]
fn unions_keep_the_type_names_that_cover_every_value() {
    let [city, village, place, _] = places();
    let iri = of(ValueDomain::Iri);
    let names = |datatype: &Type| -> Vec<String> {
        datatype
            .type_names_of(ValueDomain::Iri)
            .unwrap_or_default()
            .iter()
            .map(|name| name.as_str().to_owned())
            .collect()
    };

    let cities = iri.clone().named(&city);
    assert!(cities.admits(DataValue::iri("a").as_ref(), &ReferencedTypes::NONE));
    assert_eq!(cities.domains(), DomainSet::IRI);

    // Two type names stay side by side, and one that fits another is covered by it.
    let villages = iri.clone().named(&village);
    assert_eq!(names(&cities.union(&villages)), ["city", "village"]);
    assert_eq!(names(&cities.union(&iri.clone().named(&place))), ["place"]);

    // Unnamed values of the same domain cannot be told from the named ones.
    assert_eq!(names(&cities.union(&iri)), [""; 0]);
    // Values of another domain can.
    assert_eq!(names(&cities.union(&of(ValueDomain::Null))), ["city"]);
}

/// Two type names of which none fits the other clash where they meet,
/// and the domain stays, since equal values can have both.
#[test]
fn an_intersection_reports_type_names_that_do_not_fit() {
    let [city, village, place, person] = places();
    let iri = of(ValueDomain::Iri);
    let named = |name: &TypeName| iri.clone().named(name);

    let clash = named(&city).intersect(&named(&person));
    assert_eq!(clash.domains(), DomainSet::IRI);
    let found = clash.name_clash().expect("the type names clash");
    assert_eq!(found.left[0], city);
    assert_eq!(found.right[0], person);
    assert_eq!(clash.without_name_clashes(), iri);

    // The narrower type name is kept, and an unnamed side takes the other's.
    let met = named(&city).intersect(&named(&place));
    assert_eq!(
        met.type_names_of(ValueDomain::Iri),
        Some(&[city.clone()][..])
    );
    assert_eq!(named(&city).intersect(&iri), named(&city));
    assert!(
        named(&city)
            .intersect(&named(&village))
            .name_clash()
            .is_some()
    );

    // A clash inside a shape is found too.
    let inside = tuple(vec![named(&city)]).intersect(&tuple(vec![named(&person)]));
    assert!(inside.name_clash().is_some());
    assert_eq!(inside.without_name_clashes(), tuple(vec![iri]));
}

/// A named value fits where its type name fits, and an unnamed side passes either way.
#[test]
fn containment_checks_type_names() {
    let [city, _, place, person] = places();
    let none = &ReferencedTypes::NONE;
    let iri = of(ValueDomain::Iri);
    let named = |name: &TypeName| iri.clone().named(name);

    assert!(named(&city).is_subset(&named(&place), none));
    assert!(!named(&place).is_subset(&named(&city), none));
    assert!(!named(&city).is_subset(&named(&person), none));
    assert!(iri.is_subset(&named(&city), none));
    assert!(named(&city).is_subset(&iri, none));

    // A declared place gives its type names, leaves those of the domains that it does not
    // name, and holds only values of its type.
    let written = named(&city).union(&of(ValueDomain::Integer));
    let declared = named(&place).union(&of(ValueDomain::Integer));
    assert_eq!(written.written_into(&declared, none), declared);
    assert_eq!(
        written.written_into(&iri.union(&of(ValueDomain::Integer)), none),
        written
    );
    assert_eq!(written.written_into(&Type::ANY, none), written);
    assert_eq!(written.written_into(&named(&place), none), named(&place));
}
