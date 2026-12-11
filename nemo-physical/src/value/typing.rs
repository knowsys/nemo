//! Types: sets of domains, refined by the shapes of tuples and maps.
//!
//! A [Type] is an upper bound on the values that a *place*,
//! such as a column or the result of an expression, can hold.
//! It is a [DomainSet], refined by what is known about the inside of tuples and maps.
//! A structured domain is refined by a set of shapes, each a [TupleShape] or a [MapShape]:
//! every value of that domain that the place can hold fits one of them.
//!
//! A type can also contain the values of a [Reference]:
//! of a defined type, or of a place with a number.
//! A reference stands in place of a written-out type, so a type can contain itself,
//! as the type of a list does.
//! [ReferencedTypes] contains what each reference stands for.
//!
//! A type that an analysis infers has no shapes of its own.
//! Each of its tuples and maps is a reference to a place: the place where a program makes
//! such structures, or the place of a tuple or map in a type that the program writes.
//! A program has finitely many places, so a computation that only adds references to its
//! types ends, however deep the values are that the program builds.
//! [Type::intersect_within] meets two such types without a place that the program lacks,
//! and [Type::overlaps] says whether two types can share a value.
//!
//! A type can give its values [type names](TypeName), per domain.
//! A type name does not change which values the type contains.
//! It records what the values are meant as,
//! so that an analysis can report two meanings that meet in one place.

mod domain_set;
mod label_bound;
mod map_shape;
mod names;
mod reference;
mod referenced_types;
mod shape;
mod tuple_shape;

use std::{
    borrow::Cow,
    cell::RefCell,
    cmp::Ordering,
    collections::BTreeSet,
    hash::{DefaultHasher, Hash, Hasher},
};

use crate::value::{ValueDomain, ValueRef};

use self::{
    names::Names,
    shape::{Assumed, Shape},
};

pub use domain_set::DomainSet;
pub use label_bound::LabelBound;
pub use map_shape::MapShape;
pub use names::NameClash;
pub use reference::{Reference, TypeName};
pub use referenced_types::ReferencedTypes;
pub use tuple_shape::TupleShape;

/// An upper bound on the values that a place,
/// such as a column or the result of an expression, can hold.
///
/// A type consists of the possible domains, and of optional shapes for tuples and maps.
/// Like the domains, the shapes over-approximate:
/// - If there are shapes for tuples, every tuple that the place can hold fits one of them,
///   and likewise for maps.
/// - If there are none, nothing is known beyond the domain.
///
/// A domain that is not possible has no shapes.
/// The empty type describes a place that no value can reach.
///
/// A type can also contain the values of [references](Reference).
/// The type names of the values do not change which values the type contains.
///
/// # Example
///
/// ```
/// use nemo_physical::value::{DataValue, DomainSet, ReferencedTypes, TupleValue, Type, ValueDomain};
///
/// // A place that holds integers or strings.
/// let either = Type::of(ValueDomain::Integer).union(&Type::of(ValueDomain::String));
/// assert!(either.admits(DataValue::integer(7).as_ref(), &ReferencedTypes::NONE));
/// assert!(!either.admits(DataValue::boolean(true).as_ref(), &ReferencedTypes::NONE));
///
/// // Intersected with a numeric place, it keeps the integers.
/// let numeric = Type::of_domains(DomainSet::NUMERIC);
/// assert_eq!(either.intersect(&numeric).domains(), DomainSet::INTEGER);
///
/// // The type of a tuple records its shape, and shares no value with the first place.
/// let point = DataValue::tuple(TupleValue::labeled("point", [DataValue::integer(1)]));
/// let shaped = Type::of_value(point.as_ref());
/// assert!(shaped.tuple_shapes().is_some());
/// assert!(shaped.intersect(&either).is_empty());
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Type {
    /// The possible domains.
    domains: DomainSet,
    /// The shapes of which every possible tuple fits one,
    /// or `None` if nothing is known about the tuples.
    tuples: Option<Box<[TupleShape]>>,
    /// The shapes of which every possible map fits one,
    /// or `None` if nothing is known about the maps.
    maps: Option<Box<[MapShape]>>,
    /// The type names of the values of the domains.
    names: Names,
    /// The references whose values the type contains besides those of its domains, sorted.
    references: Vec<Reference>,
}

impl Type {
    /// The number of levels down to which [of_value](Self::of_value) describes a value.
    pub const DEPTH: usize = 3;

    /// The empty type, which contains no value.
    pub const EMPTY: Self = Self::of_domains(DomainSet::EMPTY);

    /// The type of every value, of a place about which nothing is known.
    pub const ANY: Self = Self::of_domains(DomainSet::ANY);

    /// Creates the type of all values of one domain, without shapes.
    pub const fn of(domain: ValueDomain) -> Self {
        Self::of_domains(DomainSet::of(domain))
    }

    /// Creates the type of all values of a set of domains, without shapes.
    pub const fn of_domains(domains: DomainSet) -> Self {
        Self {
            domains,
            tuples: None,
            maps: None,
            names: Names::NONE,
            references: Vec::new(),
        }
    }

    /// Creates the type of exactly the tuples that fit a shape.
    pub fn tuple(shape: TupleShape) -> Self {
        Self {
            tuples: Some(Box::new([shape])),
            ..Self::of_domains(DomainSet::TUPLE)
        }
    }

    /// Creates the type of exactly the maps that fit a shape.
    pub fn map(shape: MapShape) -> Self {
        Self {
            maps: Some(Box::new([shape])),
            ..Self::of_domains(DomainSet::MAP)
        }
    }

    /// Creates the type of the values that a reference stands for.
    ///
    /// [ReferencedTypes::resolved] replaces the reference by what it stands for.
    pub fn reference(reference: Reference) -> Self {
        Self {
            references: vec![reference],
            ..Self::EMPTY
        }
    }

    /// Returns whether the type has no shapes of its own, only domains and references.
    pub fn is_reference_set(&self) -> bool {
        self.tuples.is_none() && self.maps.is_none()
    }

    /// Creates the type of the values that the given references stand for.
    pub fn of_references(mut references: Vec<Reference>) -> Self {
        references.sort_unstable();
        references.dedup();
        Self {
            references,
            ..Self::EMPTY
        }
    }

    /// Returns this type with the given type name for the values of each of its domains.
    #[must_use]
    pub fn named(mut self, name: &TypeName) -> Self {
        self.names = Names::of(self.domains, name);
        self
    }

    /// Returns the most precise type of one value.
    ///
    /// It is the value's domain, refined by the value's structure down to
    /// [DEPTH](Self::DEPTH) levels.
    pub fn of_value(value: ValueRef<'_>) -> Self {
        Self::of_value_within(value, Self::DEPTH)
    }

    /// Returns the type of one value, refined by the value's structure through every level.
    ///
    /// It is for the values that a program's text contains.
    /// There are finitely many of them, so their types need no cut to keep the types of a
    /// program finite.
    pub fn of_whole_value(value: ValueRef<'_>) -> Self {
        Self::of_value_within(value, usize::MAX)
    }

    /// Returns the type of [of_value](Self::of_value), refined down to `depth` more levels.
    fn of_value_within(value: ValueRef<'_>, depth: usize) -> Self {
        if depth == 0 {
            return Self::of(value.domain());
        }

        match value {
            ValueRef::Tuple(tuple) => Self::tuple(TupleShape {
                label: LabelBound::Exactly(tuple.label().map(Box::from)),
                elements: tuple
                    .elements()
                    .map(|element| Self::of_value_within(element, depth - 1))
                    .collect(),
            }),
            ValueRef::Map(map) => Self::map(
                MapShape::new(
                    LabelBound::Exactly(map.label().map(Box::from)),
                    map.pairs()
                        .map(|(key, value)| {
                            (key.to_owned(), Self::of_value_within(value, depth - 1))
                        })
                        .collect(),
                )
                .expect("a map holds each key once"),
            ),
            other => Self::of(other.domain()),
        }
    }

    /// Returns whether a value belongs to this type.
    ///
    /// A value that is not a tuple or a map belongs to the type if its domain does.
    /// A tuple or a map must also fit one of the shapes of its domain, if there are any,
    /// at every level that the shape describes.
    /// A value also belongs to the type if it belongs to what one of the references stands for
    /// in `referenced`, and a reference that `referenced` does not contain excludes no value.
    /// A value belongs to an intersection if it belongs to each of its references.
    /// The type names play no role.
    pub fn admits(&self, value: ValueRef<'_>, referenced: &ReferencedTypes) -> bool {
        self.admits_by_domain(value, referenced)
            || self.references.iter().any(|reference| {
                reference.parts().iter().all(|part| {
                    referenced
                        .referenced(part)
                        .is_none_or(|standing| standing.admits(value, referenced))
                })
            })
    }

    /// Returns whether a value belongs to the part of this type that its domains describe.
    fn admits_by_domain(&self, value: ValueRef<'_>, referenced: &ReferencedTypes) -> bool {
        if !self.domains.contains(value.domain()) {
            return false;
        }

        match value {
            ValueRef::Tuple(tuple) => self.tuples.as_deref().is_none_or(|shapes| {
                shapes.iter().any(|shape| {
                    shape.label.admits(tuple.label())
                        && shape.elements.len() == tuple.len()
                        && shape
                            .elements
                            .iter()
                            .zip(tuple.elements())
                            .all(|(element, value)| element.admits(value, referenced))
                })
            }),
            ValueRef::Map(map) => self.maps.as_deref().is_none_or(|shapes| {
                shapes.iter().any(|shape| {
                    shape.label.admits(map.label())
                        && shape.pairs().len() == map.len()
                        && shape.pairs().iter().zip(map.pairs()).all(
                            |((key, value), (stored_key, stored_value))| {
                                key.as_ref() == stored_key && value.admits(stored_value, referenced)
                            },
                        )
                })
            }),
            _ => true,
        }
    }

    /// Returns this type without its shapes.
    fn unshaped(&self) -> Self {
        Self {
            domains: self.domains,
            tuples: None,
            maps: None,
            names: self.names.clone(),
            references: self.references.clone(),
        }
    }

    /// Returns the possible domains.
    pub fn domains(&self) -> DomainSet {
        self.domains
    }

    /// Returns the shapes of which every possible tuple fits one,
    /// or `None` if the tuple domain is not possible or has no shapes.
    pub fn tuple_shapes(&self) -> Option<&[TupleShape]> {
        self.tuples.as_deref()
    }

    /// Returns the shapes of which every possible map fits one,
    /// or `None` if the map domain is not possible or has no shapes.
    pub fn map_shapes(&self) -> Option<&[MapShape]> {
        self.maps.as_deref()
    }

    /// Returns the references whose values the type contains besides those of its domains.
    pub fn references(&self) -> &[Reference] {
        &self.references
    }

    /// Returns the reference if the type contains exactly the values of one reference.
    pub fn as_reference(&self) -> Option<&Reference> {
        match &self.references[..] {
            [reference] if self.domains.is_empty() => Some(reference),
            _ => None,
        }
    }

    /// Returns this type without its references.
    #[must_use]
    pub fn without_references(&self) -> Self {
        Self {
            domains: self.domains,
            tuples: self.tuples.clone(),
            maps: self.maps.clone(),
            names: self.names.clone(),
            references: Vec::new(),
        }
    }

    /// Returns each domain whose values have type names, with those type names.
    ///
    /// Every value of the domain has one of them.
    pub fn type_names(&self) -> impl Iterator<Item = (ValueDomain, &[TypeName])> {
        self.names.iter()
    }

    /// Returns the type names of the values of a domain, or `None` if they have none.
    pub fn type_names_of(&self, domain: ValueDomain) -> Option<&[TypeName]> {
        self.names.among(domain)
    }

    /// Returns this type without the type names of its values.
    ///
    /// The type names inside its shapes stay.
    #[must_use]
    pub fn without_type_names(&self) -> Self {
        Self {
            names: Names::NONE,
            ..self.clone()
        }
    }

    /// Returns this type without the type names of the values to which `named` gives type
    /// names, or in which two type names meet.
    ///
    /// The type names inside its shapes stay.
    #[must_use]
    pub fn without_type_names_of(&self, named: &Self) -> Self {
        Self {
            names: self.names.where_unnamed(&named.names),
            ..self.clone()
        }
    }

    /// Returns the type of the values of this type in a place declared with the given type.
    ///
    /// The result contains the values of both types.
    /// A domain to which `declared` gives type names has those type names,
    /// and any other domain keeps the type names of this type.
    #[must_use]
    pub fn written_into(&self, declared: &Self, referenced: &ReferencedTypes) -> Self {
        let mut written = declared.intersect_within(&self.without_type_names(), referenced);
        written.names = self
            .names
            .replaced_by(&written.names)
            .within(written.domains);
        written
    }

    /// Returns a type that contains the values of this type, in which no reference is to
    /// an intersection with a written type: the reference is to the other parts of the
    /// intersection alone. The type names that the written type gives are gone with it.
    ///
    /// A reference to a written type alone says nothing without it,
    /// so the result is then the type of every value.
    #[must_use]
    pub fn without_written_views(&self, referenced: &ReferencedTypes) -> Self {
        let mut references = Vec::with_capacity(self.references.len());
        for reference in &self.references {
            let mut made = reference
                .parts()
                .iter()
                .filter(|part| !referenced.is_written(part));
            let Some(first) = made.next() else {
                return Self::ANY;
            };
            references.push(made.fold(first.clone(), |met, part| met.intersection(part)));
        }

        self.without_references()
            .union(&Self::of_references(references))
    }

    /// Returns the first place where two sets of type names met of which none fits both:
    /// in this type, as [name_clash](Self::name_clash) finds it, or in what its references
    /// stand for, at any level.
    pub fn name_clash_within(&self, referenced: &ReferencedTypes) -> Option<NameClash> {
        let mut read: BTreeSet<Reference> = BTreeSet::new();
        let mut pending: Vec<Cow<'_, Self>> = vec![Cow::Borrowed(self)];
        while let Some(reading) = pending.pop() {
            if let Some(clash) = reading.name_clash() {
                return Some(clash);
            }

            let inside = shape::components(reading.tuples.as_deref())
                .chain(shape::components(reading.maps.as_deref()))
                .flat_map(|component| &component.references);
            let references: Vec<Reference> =
                reading.references.iter().chain(inside).cloned().collect();
            for reference in references {
                if read.insert(reference.clone())
                    && let Some(standing) = referenced.referenced(&reference)
                {
                    pending.push(Cow::Owned(standing.into_owned()));
                }
            }
        }

        None
    }

    /// Returns the first place in this type where two sets of type names met of which none
    /// fits both, at its top or inside its shapes.
    ///
    /// Only [intersect](Self::intersect) creates such a place.
    pub fn name_clash(&self) -> Option<NameClash> {
        self.names
            .clash()
            .or_else(|| shape::name_clash(self.tuples.as_deref()))
            .or_else(|| shape::name_clash(self.maps.as_deref()))
    }

    /// Returns this type with no type name where [name_clash](Self::name_clash) finds a clash.
    #[must_use]
    pub fn without_name_clashes(&self) -> Self {
        if self.name_clash().is_none() {
            return self.clone();
        }

        Self {
            domains: self.domains,
            tuples: shape::without_name_clashes(self.tuples.as_deref()),
            maps: shape::without_name_clashes(self.maps.as_deref()),
            names: self.names.without_clashes(),
            references: self.references.clone(),
        }
    }

    /// Orders two types by how they are written out, so that the shapes of a set have one
    /// order.
    ///
    /// The order says nothing about which values the types contain.
    pub(super) fn cmp_written(&self, other: &Self) -> Ordering {
        self.domains
            .bits()
            .cmp(&other.domains.bits())
            .then_with(|| shape::cmp_sets(self.tuples.as_deref(), other.tuples.as_deref()))
            .then_with(|| shape::cmp_sets(self.maps.as_deref(), other.maps.as_deref()))
            .then_with(|| self.names.cmp(&other.names))
            .then_with(|| self.references.cmp(&other.references))
    }

    /// Returns whether the type contains no value.
    pub fn is_empty(&self) -> bool {
        self.domains.is_empty() && self.references.is_empty()
    }

    /// Returns whether the type is that of a place about which nothing is known.
    fn is_any(&self) -> bool {
        *self == Self::ANY
    }

    /// Returns the type of the values in both types.
    ///
    /// Its domains are the domains of both types,
    /// except a structured domain whose shapes on one side all exclude those on the other.
    /// The values keep the type names of both types.
    /// Where both types name a domain and no type name fits both,
    /// the result records a [NameClash] and keeps the domain.
    ///
    /// If one of the types has references, the result is this type,
    /// which contains the values in both, unless one type is [ANY](Self::ANY).
    /// [intersect_within](Self::intersect_within) reads the references.
    pub fn intersect(&self, other: &Self) -> Self {
        if self.is_any() {
            return other.clone();
        }
        if other.is_any() || !self.references.is_empty() || !other.references.is_empty() {
            return self.clone();
        }

        self.intersect_shapes(other, &Self::intersect)
    }

    /// Returns a type that contains the values in both types, like
    /// [intersect](Self::intersect), with the references of the two types read through
    /// `referenced`.
    ///
    /// The result has no reference that neither type has, except to an intersection with a
    /// written type:
    /// - The domains, and the shapes that both types write out, are intersected.
    /// - A reference of both types stays.
    /// - Any other reference is met with each part of the other type that it
    ///   [overlaps](Self::overlaps). Met with a written type, it gives the reference to the
    ///   [intersection](Reference::intersection) of the two, which has exactly the values
    ///   of both. Met with anything else, it stays as it is, and so contains the values of
    ///   both, and more.
    /// - Where a reference of each type is met with one of the other and neither is to a
    ///   written type, the values of both are described by either.
    ///   The references of this type are taken.
    ///
    /// A reference that `referenced` has no type for may stand for any value,
    /// so the result is then the other type.
    /// The result is flat if the two types are.
    pub fn intersect_within(&self, other: &Self, referenced: &ReferencedTypes) -> Self {
        self.met(other, referenced, true)
    }

    /// Returns a type that contains the values in both types, as
    /// [intersect_within](Self::intersect_within) describes.
    ///
    /// If `tested` is `false`, no two parts are tested for a shared value: each reference
    /// is met with every part of the other type, so the result can have parts without
    /// values. It then reads what a reference stands for only by its domains.
    fn met(&self, other: &Self, referenced: &ReferencedTypes, tested: bool) -> Self {
        if self.is_any() {
            return other.clone();
        }
        if other.is_any() || self == other {
            return self.clone();
        }

        let inside = |left: &Self, right: &Self| left.met(right, referenced, tested);
        if self.references.is_empty() && other.references.is_empty() {
            return self.intersect_shapes(other, &inside);
        }
        if !referenced.knows_references_of(self) {
            return other.clone();
        }
        if !referenced.knows_references_of(other) {
            return self.clone();
        }

        let written = self.without_references();
        let other_written = other.without_references();
        let overlap = tested.then(RefCell::<Overlap>::default);
        let mine = Met::of(self, other, &other_written, referenced, overlap.as_ref());
        let theirs = Met::of(other, &Self::EMPTY, &written, referenced, overlap.as_ref());

        // The references of this type that are met with ones of the other type describe the
        // same values as those of the other type that are met with ones of this type.
        // Those of this type are taken.
        let mut references = mine.kept;
        references.extend(theirs.kept);
        references.extend(mine.with_references);

        // The scalars that a reference stands for are met with those that the other type
        // writes out.
        let scalars = |with_references: &Self, others: &Self| {
            referenced
                .scalars_of_references(with_references)
                .intersect(&others.unshaped())
        };
        written
            .intersect_shapes(&other_written, &inside)
            .union(&scalars(self, &other_written))
            .union(&scalars(other, &written))
            .union(&Self::of_references(references))
    }

    /// Returns the part of the type that its tuples and maps make up, without its
    /// references, or `None` if it has no such part.
    fn structures(&self) -> Option<Cow<'_, Self>> {
        let structured = self.domains & DomainSet::STRUCTURED;
        if structured.is_empty() {
            return None;
        }
        if structured == self.domains && self.references.is_empty() {
            return Some(Cow::Borrowed(self));
        }

        let structures = self
            .without_references()
            .intersect(&Self::of_domains(structured));
        Some(Cow::Owned(structures))
    }

    /// Returns the type of exactly the values in both types,
    /// with the references of the two types read through `referenced`.
    ///
    /// The two types are read as what their references stand for, and their shapes are
    /// intersected component by component. In a component, a reference and a reference to
    /// a written type give a reference to their [intersection](Reference::intersection),
    /// so the result has no shapes inside its shapes if the two types have none.
    /// Whether the two share a value is not read here: the result can have parts without
    /// values.
    ///
    /// This is what an intersection of references stands for.
    pub(super) fn meet(&self, other: &Self, referenced: &ReferencedTypes) -> Self {
        if self.is_any() {
            return other.clone();
        }
        if other.is_any() || self == other {
            return self.clone();
        }
        if !referenced.knows_references_of(self) {
            return other.clone();
        }
        if !referenced.knows_references_of(other) {
            return self.clone();
        }

        let standing = referenced.expanded(self);
        let other_standing = referenced.expanded(other);
        standing.intersect_shapes(&other_standing, &|left, right| {
            left.met(right, referenced, false)
        })
    }

    /// Returns whether the two types may share a value:
    /// `false` only if they are shown to share none.
    ///
    /// The references are read through `referenced`, at every level.
    /// A reference that `referenced` has no type for may stand for any value.
    pub fn overlaps(&self, other: &Self, referenced: &ReferencedTypes) -> bool {
        self.shares_value(other, referenced, &RefCell::new(Overlap::default()))
    }

    /// Returns whether the two types may share a value, as [overlaps](Self::overlaps)
    /// describes, with what was found and is assumed of pairs of references.
    fn shares_value(
        &self,
        other: &Self,
        referenced: &ReferencedTypes,
        overlap: &RefCell<Overlap>,
    ) -> bool {
        if self.is_empty() || other.is_empty() {
            return false;
        }

        // What both write out.
        let scalar = DomainSet::STRUCTURED.complement();
        if (self.domains & other.domains).intersects(scalar) {
            return true;
        }
        let has = |datatype: &Self, domain| datatype.domains.contains(domain);
        let inside = |left: &Self, right: &Self| match left.shares_value(right, referenced, overlap)
        {
            true => Self::ANY,
            false => Self::EMPTY,
        };
        let both_tuples = has(self, ValueDomain::Tuple) && has(other, ValueDomain::Tuple);
        let both_maps = has(self, ValueDomain::Map) && has(other, ValueDomain::Map);
        let (tuples, other_tuples) = (self.tuples.as_deref(), other.tuples.as_deref());
        let (maps, other_maps) = (self.maps.as_deref(), other.maps.as_deref());
        if (both_tuples && shape::overlap(tuples, other_tuples, &inside))
            || (both_maps && shape::overlap(maps, other_maps, &inside))
        {
            return true;
        }

        // What a reference of one stands for, with what the other writes out and with what
        // each reference of the other stands for.
        let written = self.without_references();
        let other_written = other.without_references();
        for (mine, theirs_written) in [(self, &other_written), (other, &written)] {
            if theirs_written.is_empty() {
                continue;
            }
            for reference in &mine.references {
                let Some(standing) = referenced.referenced(reference) else {
                    return true;
                };
                if standing.shares_value(theirs_written, referenced, overlap) {
                    return true;
                }
            }
        }

        self.references.iter().any(|reference| {
            other
                .references
                .iter()
                .any(|other| Self::references_share_value(reference, other, referenced, overlap))
        })
    }

    /// Returns whether what two references stand for may share a value.
    /// A reference shares a value with itself if it has one.
    ///
    /// A pair that is being tested is taken to share none, since a shared value is a
    /// finite tree: it cannot need a shared value of the same pair inside it.
    /// What was concluded from that is taken back once the pair is found to share one.
    fn references_share_value(
        left: &Reference,
        right: &Reference,
        referenced: &ReferencedTypes,
        overlap: &RefCell<Overlap>,
    ) -> bool {
        // A place where structures are made has a structure.
        if left == right && matches!(left, Reference::Place(_)) && !referenced.is_written(left) {
            return true;
        }

        let pair = match left < right {
            true => (left.clone(), right.clone()),
            false => (right.clone(), left.clone()),
        };
        let assumed_before = {
            let mut overlap = overlap.borrow_mut();
            if overlap.shared.contains(&pair) {
                return true;
            }
            if overlap.apart.contains(&pair) {
                return false;
            }
            overlap.apart.push(pair.clone());
            overlap.apart.len() - 1
        };

        let shares = match (referenced.referenced(left), referenced.referenced(right)) {
            (Some(left), Some(right)) => left.shares_value(&right, referenced, overlap),
            _ => true,
        };
        if shares {
            let mut overlap = overlap.borrow_mut();
            overlap.apart.truncate(assumed_before);
            overlap.shared.insert(pair);
        }

        shares
    }

    /// Returns whether the type is shown to contain no value,
    /// with its references read through `referenced`: whether it shares no value with
    /// itself, as [overlaps](Self::overlaps) finds it.
    ///
    /// A type that contains itself has no value if its tuples and maps all need a value of
    /// the type itself.
    pub fn has_no_value(&self, referenced: &ReferencedTypes) -> bool {
        !self.overlaps(self, referenced)
    }

    /// Returns the type without the parts that are shown to contain no value:
    /// a reference that stands for none, at the top or in a component of a shape,
    /// and a shape of which a component has none.
    #[must_use]
    pub fn without_valueless(&self, referenced: &ReferencedTypes) -> Self {
        let overlap = RefCell::new(Overlap::default());
        let has_value = |reference: &&Reference| {
            Self::references_share_value(reference, reference, referenced, &overlap)
        };
        let references: Vec<Reference> =
            self.references.iter().filter(has_value).cloned().collect();
        let mut inside = |component: &Self| component.without_valueless(referenced);

        Self {
            tuples: shape::with_components(self.tuples.as_deref(), &mut inside),
            maps: shape::with_components(self.maps.as_deref(), &mut inside),
            references,
            ..self.clone()
        }
        .with_shapes_of_structures()
    }

    /// Returns whether the type is flat: no component of one of its shapes has shapes of
    /// its own.
    pub fn is_flat(&self) -> bool {
        shape::components(self.tuples.as_deref())
            .chain(shape::components(self.maps.as_deref()))
            .all(|component| component.tuples.is_none() && component.maps.is_none())
    }

    /// Returns a flat type that contains the values of this type:
    /// a shape in a component of a shape is left out, and its domain alone stays.
    #[must_use]
    pub fn flat(&self) -> Self {
        if self.is_flat() {
            return self.clone();
        }

        Self {
            tuples: shape::with_components(self.tuples.as_deref(), &mut Self::without_shapes),
            maps: shape::with_components(self.maps.as_deref(), &mut Self::without_shapes),
            ..self.clone()
        }
    }

    /// Returns this type without its shapes, so that its domains alone describe its tuples
    /// and maps.
    ///
    /// Its references and the type names of its values stay.
    #[must_use]
    pub fn without_shapes(&self) -> Self {
        Self {
            tuples: None,
            maps: None,
            ..self.clone()
        }
    }

    /// Returns a type with the values of this type and no shapes of its own:
    /// its tuples and maps, with their shapes, are replaced by a reference that `place`
    /// returns for their type, in which the components are replaced in the same way.
    ///
    /// The type that `place` gets is flat and has the type names of the tuples and maps.
    pub(super) fn placed_with(&self, place: &mut dyn FnMut(Self) -> Reference) -> Self {
        if self.tuples.is_none() && self.maps.is_none() {
            return self.clone();
        }

        // The domains with shapes move to a place of their own, with their type names.
        let mut shaped = DomainSet::EMPTY;
        if self.tuples.is_some() {
            shaped = shaped.with(ValueDomain::Tuple);
        }
        if self.maps.is_some() {
            shaped = shaped.with(ValueDomain::Map);
        }
        let written = self.without_references();
        let structures = written
            .intersect(&Self::of_domains(shaped))
            .with_components_placed(place);
        let mut rest = written.intersect(&Self::of_domains(shaped.complement()));
        rest.references = self.references.clone();

        rest.union(&Self::reference(place(structures)))
    }

    /// Returns a flat type with the values of this type:
    /// the tuples and maps in a component of a shape, with their shapes, are replaced by a
    /// reference that `place` returns for their type, which is flat in the same way.
    pub(super) fn with_components_placed(&self, place: &mut dyn FnMut(Self) -> Reference) -> Self {
        let mut inside = |component: &Self| component.placed_with(place);

        Self {
            tuples: shape::with_components(self.tuples.as_deref(), &mut inside),
            maps: shape::with_components(self.maps.as_deref(), &mut inside),
            ..self.clone()
        }
    }

    /// Returns the type without the shapes of which a component has no domain and no
    /// reference, and without a domain that has no shape left.
    #[must_use]
    pub(super) fn with_shapes_of_structures(&self) -> Self {
        let tuples = self.tuples.clone().map(shape::with_every_component);
        let maps = self.maps.clone().map(shape::with_every_component);
        let mut domains = self.domains;
        if tuples.as_deref().is_some_and(<[TupleShape]>::is_empty) {
            domains = domains.without(ValueDomain::Tuple);
        }
        if maps.as_deref().is_some_and(<[MapShape]>::is_empty) {
            domains = domains.without(ValueDomain::Map);
        }

        Self {
            domains,
            tuples: tuples.filter(|shapes| !shapes.is_empty()),
            maps: maps.filter(|shapes| !shapes.is_empty()),
            names: self.names.within(domains),
            references: self.references.clone(),
        }
    }

    /// Returns whether the type writes out every shape that the other type writes out.
    pub(super) fn has_shapes_of(&self, other: &Self) -> bool {
        let tuples = other.tuples.as_deref().is_none_or(|shapes| {
            let held = self.tuples.as_deref().unwrap_or_default();
            shapes.iter().all(|shape| held.contains(shape))
        });
        let maps = other.maps.as_deref().is_none_or(|shapes| {
            let held = self.maps.as_deref().unwrap_or_default();
            shapes.iter().all(|shape| held.contains(shape))
        });

        other.domains.is_subset(self.domains) && tuples && maps
    }

    /// Returns the type with the shapes of one outline and label united,
    /// component by component.
    #[must_use]
    pub(super) fn with_one_shape_of_a_kind(&self) -> Self {
        Self {
            tuples: shape::merged(self.tuples.clone()),
            maps: shape::merged(self.maps.clone()),
            ..self.clone()
        }
    }

    /// Returns the type with each reference, at its top and inside its shapes,
    /// replaced by the reference that `replace` returns for it.
    pub(super) fn with_references(&self, replace: &mut dyn FnMut(&Reference) -> Reference) -> Self {
        let mut references: Vec<Reference> = self.references.iter().map(&mut *replace).collect();
        references.sort_unstable();
        references.dedup();
        let mut inside = |component: &Self| component.with_references(replace);

        Self {
            tuples: shape::with_components(self.tuples.as_deref(), &mut inside),
            maps: shape::with_components(self.maps.as_deref(), &mut inside),
            references,
            ..self.clone()
        }
    }

    /// Returns a number that equal types share.
    pub(super) fn shared_number(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        format!("{self:?}").hash(&mut hasher);

        hasher.finish()
    }

    /// Returns the intersection of two types without references,
    /// whose components `component` intersects.
    fn intersect_shapes(&self, other: &Self, component: shape::Component<'_>) -> Self {
        let mut domains = self.domains & other.domains;
        let tuples = shape::intersect(
            &mut domains,
            self.tuples.as_deref(),
            other.tuples.as_deref(),
            component,
        );
        let maps = shape::intersect(
            &mut domains,
            self.maps.as_deref(),
            other.maps.as_deref(),
            component,
        );

        Self {
            domains,
            tuples,
            maps,
            names: self.names.intersect(&other.names, domains),
            references: Vec::new(),
        }
    }

    /// Returns the type of the values in either type.
    ///
    /// Its domains and shapes are those of either type,
    /// except that a structured domain without shapes in one type has no shapes in the result.
    /// A domain keeps its type names if both types name it, or if only one type has the domain.
    pub fn union(&self, other: &Self) -> Self {
        let has = |datatype: &Self, domain| datatype.domains.contains(domain);
        let references = merged_references(&self.references, &other.references);
        Self {
            domains: self.domains | other.domains,
            tuples: shape::union(
                has(self, ValueDomain::Tuple),
                self.tuples.as_deref(),
                has(other, ValueDomain::Tuple),
                other.tuples.as_deref(),
            ),
            maps: shape::union(
                has(self, ValueDomain::Map),
                self.maps.as_deref(),
                has(other, ValueDomain::Map),
                other.maps.as_deref(),
            ),
            names: self.names.union(self.domains, &other.names, other.domains),
            references,
        }
    }

    /// Returns the type of the values in any of the given types.
    pub fn union_of<'a>(types: impl IntoIterator<Item = &'a Self>) -> Self {
        // Many of the types have mostly the same references, so their lists are merged one
        // by one: the merged list stays about as long as one of them.
        let mut references: Vec<Reference> = Vec::new();
        let mut united = Self::EMPTY;
        for datatype in types {
            if datatype.references != references {
                references = merged_references(&references, &datatype.references);
            }
            if !datatype.domains.is_empty() {
                united = united.union(&datatype.without_references());
            }
        }

        Self {
            references,
            ..united
        }
    }

    /// Returns whether the union with the other type is this type,
    /// so that adding the other type changes nothing.
    pub(super) fn takes_in(&self, other: &Self) -> bool {
        let has = |datatype: &Self, domain| datatype.domains.contains(domain);
        other.domains.is_subset(self.domains)
            && other
                .references
                .iter()
                .all(|reference| self.references.contains(reference))
            && self.names.union(self.domains, &other.names, other.domains) == self.names
            && shape::takes_in(
                has(self, ValueDomain::Tuple),
                self.tuples.as_deref(),
                has(other, ValueDomain::Tuple),
                other.tuples.as_deref(),
            )
            && shape::takes_in(
                has(self, ValueDomain::Map),
                self.maps.as_deref(),
                has(other, ValueDomain::Map),
                other.maps.as_deref(),
            )
    }

    /// Returns whether every value of this type is shown to be a value of the other.
    ///
    /// References are read through `referenced`.
    /// The result is conservative: it is `false` wherever the containment cannot be shown,
    /// as for a reference that `referenced` has no type for.
    ///
    /// The type names must allow it too:
    /// where both types name a domain, each type name of this type must fit one of the other.
    /// A domain that only one of the types names passes.
    pub fn is_subset(&self, other: &Self, referenced: &ReferencedTypes) -> bool {
        self.is_within(other, referenced, &mut Assumed::default())
    }

    /// Returns whether every value of this type is shown to be a value of the other,
    /// whatever type names the two types give to their values,
    /// at their top and inside their shapes.
    ///
    /// Apart from the type names, the result is that of [is_subset](Self::is_subset).
    pub fn is_subset_without_type_names(&self, other: &Self, referenced: &ReferencedTypes) -> bool {
        let mut assumed = Assumed {
            names_fit: true,
            ..Assumed::default()
        };
        self.is_within(other, referenced, &mut assumed)
    }

    /// Returns a type of values of this type that are not shown to be values of the other,
    /// or `None` if every value is shown to be one, whatever type names the two types give
    /// to their values.
    ///
    /// The result keeps the domains that the other type lacks.
    /// Of tuples and maps it keeps the shapes with structures outside the other type,
    /// in which the components that put a structure outside are cut down in the same way.
    /// It is this type itself where no smaller part can be told.
    pub fn part_outside(&self, other: &Self, referenced: &ReferencedTypes) -> Option<Self> {
        if self.is_subset_without_type_names(other, referenced) {
            return None;
        }

        let part = self.outside(other, referenced, &mut Vec::new());
        Some(if part.is_empty() { self.clone() } else { part })
    }

    /// Returns the part of this type that [part_outside](Self::part_outside) describes,
    /// which is empty if every value is shown to be a value of the other,
    /// or if no part can be told.
    ///
    /// `read` lists the references of this type that are being read,
    /// so that a type that contains itself is read once.
    fn outside(
        &self,
        other: &Self,
        referenced: &ReferencedTypes,
        read: &mut Vec<Reference>,
    ) -> Self {
        let expanded = referenced.expanded(other);
        let lacking = self.domains & expanded.domains.complement();
        let mut part = self
            .without_references()
            .intersect(&Self::of_domains(lacking));

        let tuples = Shapes {
            inner: self.tuples.as_deref(),
            outer: expanded.tuples.as_deref(),
        };
        let maps = Shapes {
            inner: self.maps.as_deref(),
            outer: expanded.maps.as_deref(),
        };
        part = part.union(&self.structures_outside(tuples, &expanded, referenced, read));
        part = part.union(&self.structures_outside(maps, &expanded, referenced, read));

        for reference in &self.references {
            if other.references.contains(reference) || read.contains(reference) {
                continue;
            }

            let Some(standing) = referenced.referenced(reference) else {
                part = part.union(&Self::reference(reference.clone()));
                continue;
            };
            read.push(reference.clone());
            part = part.union(&standing.outside(other, referenced, read));
            read.pop();
        }

        part
    }

    /// Returns the type of the structures of one domain that this type contains and that
    /// `other` is not shown to contain, given the shapes of the two types for that domain.
    ///
    /// It is empty if one of the types lacks the domain.
    fn structures_outside<S>(
        &self,
        shapes: Shapes<'_, S>,
        other: &Self,
        referenced: &ReferencedTypes,
        read: &mut Vec<Reference>,
    ) -> Self
    where
        S: Shape,
    {
        if !self.domains.contains(S::DOMAIN) || !other.domains.contains(S::DOMAIN) {
            return Self::EMPTY;
        }

        match (shapes.inner, shapes.outer) {
            (_, None) => Self::EMPTY,
            (None, Some(_)) => Self::of(S::DOMAIN),
            (Some(inner), Some(outer)) => {
                let mut component =
                    |inner: &Self, outer: &Self| inner.outside(outer, referenced, read);
                shape::outside(inner, outer, referenced, &mut component)
                    .into_iter()
                    .fold(Self::EMPTY, |part, shape| part.union(&shape.into_type()))
            }
        }
    }

    /// Returns whether every value of this type is shown to be a value of the other,
    /// as [is_subset](Self::is_subset) does.
    ///
    /// `assumed` collects the references that are taken to lie within a type while this is
    /// being shown, and says whether the type names are compared.
    /// A type that contains itself lies within another exactly if assuming so leads to no
    /// contradiction one level down, so meeting an assumption again confirms it.
    fn is_within(&self, other: &Self, referenced: &ReferencedTypes, assumed: &mut Assumed) -> bool {
        for reference in &self.references {
            if other.references.contains(reference)
                || assumed
                    .references
                    .iter()
                    .any(|(inner, outer)| inner == reference && outer == other)
            {
                continue;
            }

            assumed.references.push((reference.clone(), other.clone()));
            let within = referenced
                .referenced(reference)
                .is_some_and(|standing| standing.is_within(other, referenced, assumed));
            if !within {
                return false;
            }
        }
        if self.domains.is_empty() {
            return true;
        }

        let other = referenced.expanded(other);
        self.domains.is_subset(other.domains)
            && (assumed.names_fit || self.names.is_within(&other.names))
            && (!self.domains.contains(ValueDomain::Tuple)
                || shape::within(
                    self.tuples.as_deref(),
                    other.tuples.as_deref(),
                    referenced,
                    assumed,
                ))
            && (!self.domains.contains(ValueDomain::Map)
                || shape::within(
                    self.maps.as_deref(),
                    other.maps.as_deref(),
                    referenced,
                    assumed,
                ))
    }
}

/// Returns the references of two sorted lists without repetitions, as one such list.
fn merged_references(left: &[Reference], right: &[Reference]) -> Vec<Reference> {
    if right.is_empty() {
        return left.to_vec();
    }
    if left.is_empty() {
        return right.to_vec();
    }

    let mut merged = Vec::with_capacity(left.len() + right.len());
    let (mut next_left, mut next_right) = (0, 0);
    while next_left < left.len() && next_right < right.len() {
        match left[next_left].cmp(&right[next_right]) {
            Ordering::Less => {
                merged.push(left[next_left].clone());
                next_left += 1;
            }
            Ordering::Greater => {
                merged.push(right[next_right].clone());
                next_right += 1;
            }
            Ordering::Equal => {
                merged.push(left[next_left].clone());
                next_left += 1;
                next_right += 1;
            }
        }
    }
    merged.extend_from_slice(&left[next_left..]);
    merged.extend_from_slice(&right[next_right..]);

    merged
}

/// What is found and assumed of pairs of references while types are tested for a shared
/// value.
#[derive(Debug, Default)]
struct Overlap {
    /// The pairs that are taken to share no value: those that are being tested,
    /// and those that were shown to share none while the others were taken so.
    apart: Vec<(Reference, Reference)>,
    /// The pairs that were found to share a value.
    shared: BTreeSet<(Reference, Reference)>,
}

/// The references of one type as they are met with another type.
struct Met {
    /// The references that stay whatever describes the rest: those that both types have,
    /// those that overlap what the other type writes out, and the intersections with
    /// written types.
    kept: Vec<Reference>,
    /// The references that overlap a reference of the other type, where neither of the two
    /// is to a written type. With them are the written types that the reference of the
    /// other type is an intersection with.
    with_references: Vec<Reference>,
}

impl Met {
    /// Meets the references of `mine` with `theirs`, and with `theirs_written`, which is
    /// the part of the other type without references.
    ///
    /// Two parts are met if they may share a value, which `overlap` is for.
    /// Without it, every two parts are met that have a domain in common.
    fn of(
        mine: &Type,
        theirs: &Type,
        theirs_written: &Type,
        referenced: &ReferencedTypes,
        overlap: Option<&RefCell<Overlap>>,
    ) -> Self {
        let mut met = Self {
            kept: Vec::new(),
            with_references: Vec::new(),
        };
        let theirs_structures = theirs_written.structures();
        let theirs_structures = theirs_structures.as_deref();
        let theirs_alone: Vec<&Reference> = theirs
            .references
            .iter()
            .filter(|other| mine.references.binary_search(other).is_err())
            .collect();
        let share_value = |reference: &Reference, other: &Reference| {
            overlap.is_none_or(|overlap| {
                Type::references_share_value(reference, other, referenced, overlap)
            })
        };
        for reference in &mine.references {
            if theirs.references.binary_search(reference).is_ok() {
                met.kept.push(reference.clone());
                continue;
            }

            // The scalars of the two are met apart from this, by their domains.
            let overlaps_written = theirs_structures.is_some_and(|structures| match overlap {
                Some(overlap) => referenced.referenced(reference).is_none_or(|standing| {
                    standing
                        .structures()
                        .is_some_and(|mine| mine.shares_value(structures, referenced, overlap))
                }),
                None => referenced
                    .domains_of_reference(reference)
                    .intersects(structures.domains),
            });
            if overlaps_written {
                met.kept.push(reference.clone());
            }

            let is_written = referenced.is_written(reference);
            let mut stays_as_it_is = false;
            for &other in &theirs_alone {
                // A reference that stays as it is contains what it shares with any other
                // place where structures are made.
                let made_only =
                    matches!(other, Reference::Place(_)) && !referenced.is_written(other);
                if (stays_as_it_is && made_only && !is_written) || !share_value(reference, other) {
                    continue;
                }

                // An intersection with a written type has exactly the values of both.
                // Two references of which none is to a written type are not intersected:
                // this one stays, with the written types that the other is seen through.
                if is_written || referenced.is_written(other) {
                    met.kept.push(reference.intersection(other));
                } else {
                    let seen_through = other
                        .parts()
                        .iter()
                        .filter(|part| referenced.is_written(part))
                        .fold(reference.clone(), |met, written| met.intersection(written));
                    stays_as_it_is |= seen_through == *reference;
                    met.with_references.push(seen_through);
                }
            }
        }
        met.kept.sort_unstable();
        met.kept.dedup();
        met.with_references.sort_unstable();
        met.with_references.dedup();

        met
    }
}

/// The shapes by which two types refine one structured domain.
struct Shapes<'a, S> {
    /// The shapes of the type whose values are looked for outside the other type.
    inner: Option<&'a [S]>,
    /// The shapes of the other type.
    outer: Option<&'a [S]>,
}

#[cfg(test)]
mod tests;
