//! Types: sets of domains, refined by the shapes of tuples and maps.
//!
//! A [Type] is an upper bound on the values that a *place*,
//! such as a column or the result of an expression, can hold.
//! It is a [DomainSet], refined by what is known about the inside of tuples and maps.
//! A structured domain is refined by a set of shapes, each a [TupleShape] or a [MapShape]:
//! every value of that domain that the place can hold fits one of them.
//!
//! Shapes nest up to [Type::DEPTH] levels.
//! Below that, a structure is described by its domain alone.
//! This keeps the lattice of types finite,
//! so that a fixpoint computation over types ends even if it builds ever deeper values.
//!
//! A component of a shape can also contain the values of a [Reference]:
//! of a defined type, or of a column of a table.
//! A reference stands in place of a written-out type, so a type can contain itself,
//! as the type of a list does.
//! [ReferencedTypes] contains what each reference stands for.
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

use crate::value::{ValueDomain, ValueRef};

use self::{names::Names, shape::Assumed};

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
/// The type of a component of a shape can also contain the values of [references](Reference).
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
    /// The number of levels to which written-out shapes nest.
    ///
    /// A structure this many levels deep is described by its domain alone.
    /// This keeps the set of types finite.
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
    /// Only a component of a shape has such a type.
    /// [ReferencedTypes::resolved] replaces the reference by what it stands for.
    pub fn reference(reference: Reference) -> Self {
        Self {
            references: vec![reference],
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
    /// The type names play no role.
    pub fn admits(&self, value: ValueRef<'_>, referenced: &ReferencedTypes) -> bool {
        self.admits_by_domain(value, referenced)
            || self.references.iter().any(|reference| {
                referenced
                    .referenced(reference)
                    .is_none_or(|standing| standing.admits(value, referenced))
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

    /// Returns this type with its shapes cut off at the given depth.
    ///
    /// A structure nested `depth` levels deep is described by its domain alone.
    /// A reference stays at any depth.
    pub fn capped(&self, depth: usize) -> Self {
        Self {
            tuples: shape::capped(self.tuples.as_deref(), depth),
            maps: shape::capped(self.maps.as_deref(), depth),
            ..self.unshaped()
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
    ///
    /// Only the type of a component of a shape has references.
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
            references: Vec::new(),
            ..self.clone()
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
    pub fn written_into(&self, declared: &Self) -> Self {
        let mut written = declared.intersect(&self.without_type_names());
        written.names = self
            .names
            .replaced_by(&written.names)
            .within(written.domains);
        written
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

    /// Returns whether the type contains no value.
    pub fn is_empty(&self) -> bool {
        self.domains.is_empty() && self.references.is_empty()
    }

    /// Returns whether the type is that of a place about which nothing is known.
    fn is_any(&self) -> bool {
        *self == Self::ANY
    }

    /// Returns whether the two types may share a value, as [intersect](Self::intersect) finds.
    pub fn intersects(&self, other: &Self) -> bool {
        !self.intersect(other).is_empty()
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

    /// Returns the type of the values in both types, like [intersect](Self::intersect),
    /// with the references of the two types read through `referenced`.
    ///
    /// Where one of two types has references, the result is the one that is shown to be a
    /// subset of the other.
    /// If neither is, it is the one with references, or this type if both have some.
    /// Each of these contains the values in both.
    pub fn intersect_within(&self, other: &Self, referenced: &ReferencedTypes) -> Self {
        if self.is_any() {
            return other.clone();
        }
        if other.is_any() {
            return self.clone();
        }
        if self.references.is_empty() && other.references.is_empty() {
            return self.intersect_shapes(other, &|left, right| {
                left.intersect_within(right, referenced)
            });
        }

        if self.is_subset(other, referenced) {
            self.clone()
        } else if other.is_subset(self, referenced) || self.references.is_empty() {
            other.clone()
        } else {
            self.clone()
        }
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
        let mut references: Vec<Reference> = self
            .references
            .iter()
            .chain(&other.references)
            .cloned()
            .collect();
        references.sort_unstable();
        references.dedup();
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

#[cfg(test)]
mod tests;
