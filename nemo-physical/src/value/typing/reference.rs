//! References, by which a type stands for a type that is kept elsewhere.

use std::{
    cmp::Ordering,
    hash::{Hash, Hasher},
    sync::Arc,
};

/// A name that a definition gives to a type.
///
/// Only the type analysis reads type names, and no value carries one.
/// A type name *fits* another if every value under the first may stand where the second is
/// expected, as the type names on the right side of a definition fit the defined type name.
///
/// Two type names are equal if they are spelled the same.
#[derive(Debug, Clone)]
pub struct TypeName(Arc<Spelled>);

/// A type name with the type names that it fits.
#[derive(Debug)]
struct Spelled {
    /// The type name.
    name: Box<str>,
    /// The other type names that this one fits, sorted.
    fits: Box<[Box<str>]>,
}

impl TypeName {
    /// Creates a type name that fits itself and the given type names.
    pub fn new(name: &str, fits: impl IntoIterator<Item = Box<str>>) -> Self {
        let mut fits: Vec<Box<str>> = fits.into_iter().filter(|other| **other != *name).collect();
        fits.sort_unstable();
        fits.dedup();
        Self(Arc::new(Spelled {
            name: name.into(),
            fits: fits.into(),
        }))
    }

    /// Returns the type name as it is spelled.
    pub fn as_str(&self) -> &str {
        &self.0.name
    }

    /// Returns whether this type name fits the other, as every type name fits itself.
    pub fn fits(&self, other: &Self) -> bool {
        self == other
            || self
                .0
                .fits
                .binary_search_by(|fitted| (**fitted).cmp(other.as_str()))
                .is_ok()
    }
}

impl PartialEq for TypeName {
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for TypeName {}

impl PartialOrd for TypeName {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TypeName {
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for TypeName {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

/// What a type contains in place of a written-out type.
///
/// A reference lets a type contain itself: the list of integers is the type `nil() | cons(int, T)`
/// whose second component refers to the type itself.
/// [ReferencedTypes](super::ReferencedTypes) contains what each reference stands for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reference {
    /// The values of a defined type, under its type name.
    Named(TypeName),
    /// The values of a place with a number, which
    /// [ReferencedTypes](super::ReferencedTypes) gives out:
    /// a place where a program makes tuples or maps,
    /// or the place of a tuple or map in a type that a program writes.
    Place(u32),
    /// The values that every one of the given references stands for.
    ///
    /// There are at least two references, in order, and none is itself of this kind.
    /// [intersection](Self::intersection) creates such a reference.
    Intersection(Box<[Reference]>),
}

impl Reference {
    /// Returns the reference that stands for the values that both references stand for.
    pub fn intersection(&self, other: &Self) -> Self {
        let mut parts: Vec<Self> = self.parts().iter().chain(other.parts()).cloned().collect();
        parts.sort_unstable();
        parts.dedup();
        match <[Self; 1]>::try_from(parts) {
            Ok([only]) => only,
            Err(parts) => Reference::Intersection(parts.into()),
        }
    }

    /// Returns the references whose values the reference stands for together:
    /// those of an intersection, or the reference itself.
    pub(super) fn parts(&self) -> &[Self] {
        match self {
            Reference::Intersection(parts) => parts,
            single => std::slice::from_ref(single),
        }
    }
}
