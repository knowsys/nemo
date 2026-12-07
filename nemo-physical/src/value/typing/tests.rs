//! Tests of types: membership, intersection, union, containment, references and type names.

use crate::{
    management::{TableId, TableManager},
    value::{
        DataValue, DomainSet, LabelBound, MapShape, MapValue, Reference, ReferencedTypes,
        TupleShape, TupleValue, Type, TypeName, ValueDomain,
    },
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

/// A union keeps every shape, and merges the shapes with the same label and length.
#[test]
fn union_keeps_every_shape() {
    let pair = tuple(vec![of(ValueDomain::Integer), of(ValueDomain::Integer)]);
    let stringy = tuple(vec![of(ValueDomain::String), of(ValueDomain::Integer)]);
    // Shapes with the same label and length merge into one, with the union of the elements.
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

/// In a union, a shape with an unknown label absorbs the other shapes of its length.
#[test]
fn an_unknown_label_takes_in_its_arity() {
    let anonymous = Type::tuple(TupleShape {
        label: LabelBound::Unknown,
        elements: vec![of(ValueDomain::Integer)],
    });
    let point = labeled("point", vec![of(ValueDomain::String)]);
    let united = anonymous.union(&point);
    let [shape] = united.tuple_shapes().expect("refined") else {
        panic!("one shape: {united:?}");
    };
    assert_eq!(shape.label, LabelBound::Unknown);
    assert_eq!(
        shape.elements[0].domains(),
        DomainSet::INTEGER.with(ValueDomain::String)
    );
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

/// Cutting a type off at a depth leaves the shapes above it, and the bare domain below.
#[test]
fn a_cut_removes_the_shapes_below_it() {
    let inner = tuple(vec![of(ValueDomain::Integer)]);
    let nested = tuple(vec![inner]);
    assert_eq!(nested.capped(2), nested);
    assert_eq!(nested.capped(1), tuple(vec![of(ValueDomain::Tuple)]));
    assert_eq!(nested.capped(0), of(ValueDomain::Tuple));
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

/// Returns a table with one column, and types in which that column holds the given type.
fn column(holding: impl Fn(Type) -> Type) -> (Reference, ReferencedTypes) {
    let table: TableId = TableManager::new().register("p", 1);
    let reference = Reference::Column(table, 0);
    let mut types = ReferencedTypes::default();
    types
        .columns_mut()
        .insert(table, vec![holding(Type::reference(reference.clone()))]);
    (reference, types)
}

/// A type that refers to itself contains values of any depth,
/// and excludes a value that is wrong far below the depth of written-out shapes.
#[test]
fn a_reference_admits_through_every_level() {
    let (reference, types) = column(|itself| cells(of(ValueDomain::Integer), itself));
    let list = types.referenced(&reference).expect("the column is set");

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
    let (reference, mut types) = column(|itself| cells(integer.clone(), itself));
    types.define(
        &name,
        cells(
            either.clone(),
            Type::reference(Reference::Named(name.clone())),
        ),
    );
    let inferred = types
        .referenced(&reference)
        .expect("the column is set")
        .clone();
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

/// A reference stays below the depth at which written-out shapes are cut.
#[test]
fn a_cut_keeps_references() {
    let (reference, types) = column(|itself| cells(of(ValueDomain::Integer), itself));
    let list = types.referenced(&reference).expect("the column is set");

    assert_eq!(list.capped(1), *list);
    let cut = list.capped(0);
    assert_eq!(cut, of(ValueDomain::Tuple));
    assert!(!cut.is_subset(list, &types));
}

/// A component that is a reference is kept by an intersection, which cannot read it,
/// and a place about which nothing is known takes the other side whole.
#[test]
fn an_intersection_keeps_a_reference() {
    let (reference, types) = column(|itself| cells(of(ValueDomain::Integer), itself));
    let list = types.referenced(&reference).expect("the column is set");
    let written = cells(of(ValueDomain::Integer), of(ValueDomain::Tuple));

    assert_eq!(list.intersect(&written), *list);
    assert_eq!(Type::ANY.intersect(list), *list);
    assert!(!list.intersect(&written).is_empty());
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
    assert_eq!(written.written_into(&declared), declared);
    assert_eq!(
        written.written_into(&iri.union(&of(ValueDomain::Integer))),
        written
    );
    assert_eq!(written.written_into(&Type::ANY), written);
    assert_eq!(written.written_into(&named(&place)), named(&place));
}
