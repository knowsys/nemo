//! The types that references stand for.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex},
};

use crate::{
    management::TableId,
    value::{
        DomainSet, ValueDomain,
        typing::{Reference, Type, TypeName},
    },
};

/// The types that the [references](Reference) in the types of a program stand for.
///
/// A reference stands for the type of a defined type name or of a place with a number.
/// What it stands for has no references at its top, only in the components of its shapes.
/// A place with a number is one of two things:
/// - a place where structures are made, by a fact, a constant or an expression of a rule.
///   Its type has the shapes of these structures;
/// - a place where a written type has a tuple or a map, at its top or inside another.
///   Its type is what was written, and never changes.
///
/// A type that is kept here is *flat*: a component of one of its shapes has no shapes of its
/// own, only domains and references.
/// The places are fixed by the program, which is why a computation that only adds values to
/// the kept types ends, however deep the values are that the program builds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReferencedTypes {
    /// The type of each defined type name, with that type name for its values.
    definitions: BTreeMap<Box<str>, Type>,
    /// The types of the columns of each table, or `None` if no table has any.
    columns: Option<HashMap<TableId, Vec<Type>>>,
    /// The type of each place with a number, by that number.
    places: Vec<Type>,
    /// The numbers of the places of written types.
    written: BTreeSet<u32>,
    /// The places that [placed](Self::placed) and [placed_written](Self::placed_written)
    /// added, by whether the place is of a written type and by a number that equal types
    /// share.
    shared: BTreeMap<(bool, u64), Vec<u32>>,
    /// The number of times that the type of a place with a number changed.
    changes: u64,
    /// For each place with a number, the value of `changes` after its type last changed.
    changed: Vec<u64>,
    /// The elements that were read from sets of places.
    read_elements: ReadElements,
}

/// The elements that [tuple_elements](ReferencedTypes::tuple_elements) read from sets of
/// places with a number, if they are remembered.
///
/// Many rules read the same column in the same way, each several times.
/// What was read stays true while the places of the set stay as they are.
#[derive(Debug, Default)]
struct ReadElements(Option<Arc<Mutex<ElementsOfSets>>>);

/// What was read from each set of places, by the index that was read and by the set.
type ElementsOfSets = BTreeMap<Option<usize>, BTreeMap<Vec<Reference>, ReadFromPlaces>>;

/// What was read from a set of places.
#[derive(Debug)]
struct ReadFromPlaces {
    /// The number of changes to places when it was read.
    after_changes: u64,
    /// The type of the elements, or `None` if an element can be any value.
    elements: Option<Type>,
}

impl Clone for ReadElements {
    /// A copy remembers nothing: its places change apart from those of the original.
    fn clone(&self) -> Self {
        Self(None)
    }
}

impl PartialEq for ReadElements {
    /// What was read is no part of what the references stand for.
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for ReadElements {}

impl ReferencedTypes {
    /// The types in which no reference stands for one.
    pub const NONE: Self = Self {
        definitions: BTreeMap::new(),
        columns: None,
        places: Vec::new(),
        written: BTreeSet::new(),
        shared: BTreeMap::new(),
        changes: 0,
        changed: Vec::new(),
        read_elements: ReadElements(None),
    };

    /// Defines the type of a type name.
    ///
    /// The values of the type get the type name.
    /// `defined` must have no references outside the components of its shapes.
    pub fn define(&mut self, name: &TypeName, defined: Type) {
        debug_assert!(
            defined.references().is_empty(),
            "the type of `{}` refers to another type at its top",
            name.as_str()
        );
        self.definitions
            .insert(name.as_str().into(), defined.named(name));
    }

    /// Returns the type of a defined type name, or `None` if the name is not defined.
    pub fn defined(&self, name: &str) -> Option<&Type> {
        self.definitions.get(name)
    }

    /// Returns the types of the columns of each table, or `None` if no table has any.
    pub fn columns(&self) -> Option<&HashMap<TableId, Vec<Type>>> {
        self.columns.as_ref()
    }

    /// Returns the types of the columns of a table, or `None` if the table has none here.
    pub fn columns_of(&self, table: TableId) -> Option<&[Type]> {
        self.columns.as_ref()?.get(&table).map(Vec::as_slice)
    }

    /// Returns the types of the columns of each table, to change them.
    pub fn columns_mut(&mut self) -> &mut HashMap<TableId, Vec<Type>> {
        self.columns.get_or_insert_default()
    }

    /// Removes the types of all type names.
    ///
    /// The places with a number stay.
    pub fn clear_definitions(&mut self) {
        self.definitions.clear();
    }

    /// Replaces every tuple and map that the type of a type name writes inside another
    /// by a reference to a place of its own, so that the types of the type names are flat.
    pub fn flatten_definitions(&mut self) {
        let names: Vec<Box<str>> = self.definitions.keys().cloned().collect();
        for name in names {
            let defined = self.definitions[&name].clone();
            let flat =
                defined.with_components_placed(&mut |inside| self.shared_place(inside, true));
            self.definitions.insert(name, flat);
        }
    }

    /// Adds a place where structures are made, without any yet,
    /// and returns the reference to it.
    pub fn add_place(&mut self) -> Reference {
        Reference::Place(self.add_numbered_place())
    }

    /// Adds a place without values, and returns its number.
    fn add_numbered_place(&mut self) -> u32 {
        let number = u32::try_from(self.places.len()).expect("a program has fewer places");
        self.places.push(Type::EMPTY);
        self.changed.push(self.changes);

        number
    }

    /// Returns the number of times that the type of a place with a number changed.
    ///
    /// What the references to places stand for is the same while this number is.
    pub fn place_changes(&self) -> u64 {
        self.changes
    }

    /// Sets the type of a place with a number.
    fn set_place(&mut self, number: u32, standing: Type) {
        debug_assert!(
            standing.references().is_empty(),
            "{standing:?} has references at its top"
        );
        self.changes += 1;
        self.changed[number as usize] = self.changes;
        self.places[number as usize] = standing;
    }

    /// Adds the structures of a type to a place where structures are made,
    /// and returns whether that changed the type of the place.
    ///
    /// `values` must have tuples and maps only.
    /// A shape of which a component has no domain and no reference has no structure,
    /// and is not added: every shape of a place has a structure.
    /// The place has one shape for each outline and label: the components of two shapes
    /// of one outline and label are united.
    /// The type of the place stays flat: a shape in a component of `values` is left out,
    /// and its domain alone stays.
    ///
    /// # Panics
    ///
    /// Panics if `place` is no reference to a place with a number that was given out here.
    pub fn add_to_place(&mut self, place: &Reference, values: &Type) -> bool {
        let Reference::Place(number) = place else {
            panic!("{place:?} is no place with a number");
        };
        debug_assert!(
            values.domains().is_subset(DomainSet::STRUCTURED),
            "{values:?} has other values than tuples and maps"
        );
        let held = &self.places[*number as usize];
        let values = values.with_shapes_of_structures();
        if held.has_shapes_of(&values) {
            return false;
        }

        let grown = held.union(&values.flat()).with_one_shape_of_a_kind();
        let changed = grown != *held;
        if changed {
            self.set_place(*number, grown);
        }

        changed
    }

    /// Returns a type with the values of the given one, in which every tuple and map,
    /// at the top and inside a shape, is a reference to a place where structures are made.
    ///
    /// The given type is that of values of a program, such as its facts.
    /// Equal types share one place.
    pub fn placed(&mut self, datatype: &Type) -> Type {
        datatype.placed_with(&mut |inside| self.shared_place(inside, false))
    }

    /// Returns a type with the values of the given one, in which every tuple and map,
    /// at the top and inside a shape, is a reference to a place of a written type.
    ///
    /// Equal types share one place.
    pub fn placed_written(&mut self, datatype: &Type) -> Type {
        datatype.placed_with(&mut |inside| self.shared_place(inside, true))
    }

    /// Returns what [placed_written](Self::placed_written) returns for a type,
    /// if the places of its tuples and maps have been added, and the type itself otherwise.
    ///
    /// A written type that has its places is met exactly with the places where structures
    /// are made, where the type with its shapes can only say whether one of them fits.
    pub fn as_placed_written<'a>(&self, datatype: &'a Type) -> Cow<'a, Type> {
        if datatype.is_reference_set() {
            return Cow::Borrowed(datatype);
        }

        let mut all_placed = true;
        let placed = datatype.placed_with(&mut |inside| {
            let place = self.place_of(&inside, true);
            all_placed &= place.is_some();

            // A missing place makes the result unused, so any reference stands in for it.
            Reference::Place(place.unwrap_or(u32::MAX))
        });

        match all_placed {
            true => Cow::Owned(placed),
            false => Cow::Borrowed(datatype),
        }
    }

    /// Returns the number of the place that [placed](Self::placed) or
    /// [placed_written](Self::placed_written) added for a flat type of structures,
    /// if it added one. `written` says which of the two.
    fn place_of(&self, structures: &Type, written: bool) -> Option<u32> {
        let known = self.shared.get(&(written, structures.shared_number()))?;
        known
            .iter()
            .copied()
            .find(|&number| self.places[number as usize] == *structures)
    }

    /// Returns the reference to the place of a flat type of structures,
    /// which is a new place if no equal type has one.
    ///
    /// `written` says whether the place is of a written type.
    fn shared_place(&mut self, structures: Type, written: bool) -> Reference {
        if let Some(number) = self.place_of(&structures, written) {
            return Reference::Place(number);
        }

        let number = self.add_numbered_place();
        let key = (written, structures.shared_number());
        self.shared.entry(key).or_default().push(number);
        self.places[number as usize] = structures;
        if written {
            self.written.insert(number);
        }

        Reference::Place(number)
    }

    /// Returns whether a reference is to a written type: a type name, a place of a written
    /// type, or an intersection of such.
    pub fn is_written(&self, reference: &Reference) -> bool {
        match reference {
            Reference::Named(_) => true,
            Reference::Place(number) => self.written.contains(number),
            Reference::Intersection(parts) => parts.iter().all(|part| self.is_written(part)),
        }
    }

    /// Returns a type that has here the values that `datatype` has in `from`.
    ///
    /// Each place with a number that the type refers to in `from`, directly or through
    /// others, is copied to a new place here, with the type that it has in `from`.
    /// The type names are referred to as before, so they must stand for the same here.
    pub fn carried(&mut self, datatype: &Type, from: &Self) -> Type {
        let mut copies: BTreeMap<Reference, u32> = BTreeMap::new();
        let mut pending: Vec<Reference> = Vec::new();
        let carried = self.with_copies(datatype, from, &mut copies, &mut pending);
        while let Some(copied) = pending.pop() {
            // A reference that `from` does not know may stand for any value.
            let standing = match from.referenced(&copied) {
                Some(standing) => self.with_copies(&standing, from, &mut copies, &mut pending),
                None => Type::ANY,
            };
            self.set_place(copies[&copied], standing);
        }

        carried
    }

    /// Returns a type with each place with a number replaced by its copy in `copies`.
    ///
    /// One without a copy gets a new place without values as its copy,
    /// and is added to `pending`. The copy of a place of a written type is one too.
    fn with_copies(
        &mut self,
        datatype: &Type,
        from: &Self,
        copies: &mut BTreeMap<Reference, u32>,
        pending: &mut Vec<Reference>,
    ) -> Type {
        let mut copy = |part: &Reference| match part {
            Reference::Place(_) => {
                let copy = *copies.entry(part.clone()).or_insert_with(|| {
                    pending.push(part.clone());
                    let copy = self.add_numbered_place();
                    if from.is_written(part) {
                        self.written.insert(copy);
                    }

                    copy
                });
                Reference::Place(copy)
            }
            other => other.clone(),
        };
        datatype.with_references(&mut |reference| {
            let mut parts = reference.parts().iter().map(&mut copy);
            let first = parts.next().expect("a reference has a part");
            parts.fold(first, |shared, part| shared.intersection(&part))
        })
    }

    /// Returns what a reference stands for, or `None` if it is not known here.
    ///
    /// An intersection stands for exactly the values of all its references that are known
    /// here, since a reference that is not known may stand for any value.
    /// Its type is computed from theirs down to the first tuples and maps,
    /// whose components refer to intersections again.
    pub fn referenced(&self, reference: &Reference) -> Option<Cow<'_, Type>> {
        match reference {
            Reference::Named(name) => self.defined(name.as_str()).map(Cow::Borrowed),
            Reference::Place(number) => self.places.get(*number as usize).map(Cow::Borrowed),
            Reference::Intersection(parts) => {
                let mut known = parts.iter().filter_map(|part| self.referenced(part));
                let first = known.next()?;

                Some(known.fold(first, |met, part| Cow::Owned(met.meet(&part, self))))
            }
        }
    }

    /// Returns whether every reference at the top of a type stands for a type here.
    pub(super) fn knows_references_of(&self, datatype: &Type) -> bool {
        datatype
            .references()
            .iter()
            .all(|reference| self.knows(reference))
    }

    /// Returns whether a reference stands for a type here.
    fn knows(&self, reference: &Reference) -> bool {
        match reference {
            Reference::Named(name) => self.definitions.contains_key(name.as_str()),
            Reference::Place(number) => (*number as usize) < self.places.len(),
            Reference::Intersection(parts) => parts.iter().any(|part| self.knows(part)),
        }
    }

    /// Returns the domains that the values of a type can lie in,
    /// with those of what its references stand for.
    ///
    /// A reference that is not known here may stand for a value of any domain.
    pub fn domains_of(&self, datatype: &Type) -> DomainSet {
        datatype
            .references()
            .iter()
            .fold(datatype.domains(), |domains, reference| {
                domains | self.domains_of_reference(reference)
            })
    }

    /// Returns the domains that the values of a reference can lie in,
    /// which are all domains if the reference is not known here.
    ///
    /// The values of an intersection lie in the domains of all its references.
    pub(super) fn domains_of_reference(&self, reference: &Reference) -> DomainSet {
        reference
            .parts()
            .iter()
            .map(|part| {
                self.referenced(part)
                    .map_or(DomainSet::ANY, |standing| standing.domains())
            })
            .fold(DomainSet::ANY, |shared, part| shared & part)
    }

    /// Returns the types that say which structures the values of a type can be:
    /// the type itself, for the tuples and maps that it writes out, and what each of its
    /// references stands for.
    ///
    /// Returns `None` if a reference is not known here, since it may stand for any value.
    pub fn standing<'a>(&'a self, datatype: &'a Type) -> Option<Vec<Cow<'a, Type>>> {
        let mut standing = Vec::with_capacity(datatype.references().len() + 1);
        standing.push(Cow::Borrowed(datatype));
        for reference in datatype.references() {
            standing.push(self.referenced(reference)?);
        }

        Some(standing)
    }

    /// Returns the type of the element at `index`, or of every element if `index` is
    /// `None`, of the tuples that the values of a type can be: of the tuple shapes that the
    /// type writes out, and of those of what its references stand for.
    ///
    /// A shape adds nothing for an index past its arity.
    /// Returns `None` if a tuple can be any tuple: if the type or what a reference stands
    /// for has tuples without shapes, or a reference is not known here.
    pub fn tuple_elements(&self, datatype: &Type, index: Option<usize>) -> Option<Type> {
        let written = elements_of([datatype], index)?;
        let references = datatype.references();
        if references.is_empty() {
            return Some(written);
        }

        // What a set of places with a number stands for changes only when one of them does.
        let numbers: Option<Vec<usize>> = references
            .iter()
            .map(|reference| match reference {
                Reference::Place(number) => Some(*number as usize),
                _ => None,
            })
            .collect();
        let remembered = self.read_elements.0.as_ref().zip(numbers);
        if let Some((read, numbers)) = &remembered {
            let read = read.lock().expect("no reader panics");
            let known = read.get(&index).and_then(|read| read.get(references));
            if let Some(known) = known
                && numbers
                    .iter()
                    .all(|&number| self.changed[number] <= known.after_changes)
            {
                return Some(written.union(known.elements.as_ref()?));
            }
        }

        let set = Type::of_references(references.to_vec());
        let elements = self
            .standing(&set)
            .and_then(|standing| elements_of(standing[1..].iter().map(|one| &**one), index));
        if let Some((read, _)) = &remembered {
            let mut read = read.lock().expect("no reader panics");
            read.entry(index).or_default().insert(
                references.to_vec(),
                ReadFromPlaces {
                    after_changes: self.changes,
                    elements: elements.clone(),
                },
            );
        }

        Some(written.union(&elements?))
    }

    /// Starts to remember what [tuple_elements](Self::tuple_elements) reads from sets of
    /// places, without what it read so far.
    ///
    /// A computation that changes the sets that it reads calls this for each of its
    /// rounds, so that what was read from sets that are gone is not kept.
    pub fn remember_read_elements(&mut self) {
        self.read_elements = ReadElements(Some(Arc::default()));
    }

    /// Forgets what [tuple_elements](Self::tuple_elements) read, and remembers no more.
    pub fn forget_read_elements(&mut self) {
        self.read_elements = ReadElements(None);
    }

    /// Returns the type of the scalars that the references of a type stand for,
    /// with the type names that a written type gives them.
    ///
    /// Only a written type has scalars: a place where structures are made has none.
    pub(super) fn scalars_of_references(&self, datatype: &Type) -> Type {
        let scalar = Type::of_domains(DomainSet::STRUCTURED.complement());
        datatype
            .references()
            .iter()
            .filter(|reference| self.is_written(reference))
            .fold(Type::EMPTY, |scalars, reference| {
                let written = Type::reference(reference.clone());
                let standing = self.expanded(&written);
                scalars.union(&standing.without_shapes().intersect(&scalar))
            })
    }

    /// Returns a type with its references replaced by what they stand for.
    ///
    /// The references inside the shapes stay.
    /// A reference that is not known here may stand for any value, so the result is then
    /// [ANY](Type::ANY).
    pub fn resolved<'a>(&self, datatype: &'a Type) -> Cow<'a, Type> {
        if datatype.references().is_empty() {
            return Cow::Borrowed(datatype);
        }
        if !self.knows_references_of(datatype) {
            return Cow::Owned(Type::ANY);
        }

        Cow::Owned(self.expanded(datatype).into_owned())
    }

    /// Returns a type with its references replaced by what they stand for,
    /// as [resolved](Self::resolved) does, but with nothing for a reference that is not known
    /// here.
    ///
    /// The result contains only values that the type is known to contain.
    pub(super) fn expanded<'a>(&self, datatype: &'a Type) -> Cow<'a, Type> {
        if datatype.references().is_empty() {
            return Cow::Borrowed(datatype);
        }

        let known = datatype
            .references()
            .iter()
            .filter_map(|reference| self.referenced(reference));
        let expanded = known.fold(datatype.without_references(), |expanded, standing| {
            expanded.union(&standing)
        });

        Cow::Owned(expanded)
    }
}

/// Returns the type of the element at `index`, or of every element if `index` is `None`,
/// of the tuple shapes that the given types write out,
/// or `None` if one of them has tuples without shapes.
fn elements_of<'a>(
    types: impl IntoIterator<Item = &'a Type>,
    index: Option<usize>,
) -> Option<Type> {
    let mut elements: Vec<&Type> = Vec::new();
    for datatype in types {
        match datatype.tuple_shapes() {
            Some(shapes) => elements.extend(shapes.iter().flat_map(|shape| {
                match index {
                    Some(index) => shape
                        .elements
                        .get(index)
                        .map_or(&[][..], std::slice::from_ref),
                    None => &shape.elements[..],
                }
            })),
            None if datatype.domains().contains(ValueDomain::Tuple) => return None,
            None => {}
        }
    }

    Some(Type::union_of(elements))
}
