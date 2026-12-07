//! Shapes of tuples and maps,
//! and the sets of shapes by which a [Type] refines a structured domain.
//!
//! The *outline* of a shape is its length for tuples, and its keys for maps.
//! A set of shapes is kept in canonical form, so that equal sets compare equal:
//! the shapes are ordered by outline and then by label,
//! shapes with the same outline and label are merged into one,
//! and a shape with an unknown label absorbs the other shapes of its outline,
//! since it accepts every structure that they accept.

use std::cmp::Ordering;

use crate::value::{
    DomainSet, ValueDomain,
    typing::{LabelBound, NameClash, Reference, ReferencedTypes, Type},
};

/// What is taken to hold while a containment of types is being shown.
#[derive(Debug, Default)]
pub(super) struct Assumed {
    /// The references that are taken to lie within a type, each with that type.
    pub(super) references: Vec<(Reference, Type)>,
    /// Whether every type name is taken to fit every other.
    pub(super) names_fit: bool,
}

/// A function that returns the intersection of two component types.
pub(super) type Component<'a> = &'a dyn Fn(&Type, &Type) -> Type;

/// The operations that sets of shapes need from a shape of tuples or maps.
pub(crate) trait Shape: Clone + PartialEq + Sized {
    /// The domain of the structures the shape describes.
    const DOMAIN: ValueDomain;

    /// Returns what is known about the label.
    fn label(&self) -> &LabelBound;

    /// Orders two shapes by outline, ignoring their labels.
    fn cmp_outline(&self, other: &Self) -> Ordering;

    /// Returns a shape that accepts what both shapes accept, with this shape's label.
    ///
    /// Both shapes must have the same outline.
    fn merge(&self, other: &Self) -> Self;

    /// Returns the shape of the structures that both shapes accept,
    /// or `None` if no structure fits both.
    ///
    /// `component` returns the intersection of two component types.
    fn intersect(&self, other: &Self, component: Component<'_>) -> Option<Self>;

    /// Returns whether every component type of this shape is a subset of the other's.
    ///
    /// Both shapes must have the same outline.
    /// `assumed` is as for the containment of types.
    fn components_within(
        &self,
        other: &Self,
        referenced: &ReferencedTypes,
        assumed: &mut Assumed,
    ) -> bool;

    /// Returns the types of the components.
    fn components(&self) -> impl Iterator<Item = &Type>;

    /// Returns the shape with each component replaced by what `change` returns for it.
    fn with_components(&self, change: impl Fn(&Type) -> Type) -> Self;

    /// Returns the shape with its components cut off below the given depth,
    /// which must be at least one.
    fn capped(&self, depth: usize) -> Self;
}

/// Returns the given shapes as a set in canonical form, as the module documentation describes.
pub(super) fn normalized<S: Shape>(shapes: impl IntoIterator<Item = S>) -> Box<[S]> {
    let mut shapes: Vec<S> = shapes.into_iter().collect();
    shapes.sort_by(|left, right| {
        left.cmp_outline(right)
            .then_with(|| left.label().cmp(right.label()))
    });

    let mut merged: Vec<S> = Vec::with_capacity(shapes.len());
    for shape in shapes {
        match merged.last_mut() {
            Some(last)
                if last.cmp_outline(&shape).is_eq()
                    && (*last.label() == LabelBound::Unknown || last.label() == shape.label()) =>
            {
                *last = last.merge(&shape);
            }
            _ => merged.push(shape),
        }
    }

    merged.into()
}

/// Returns the union of the shapes of one domain.
///
/// `left_domain` and `right_domain` say whether each side contains the domain at all.
/// A side without the domain contributes nothing,
/// and a side that contains the domain without shapes leaves the union without shapes.
pub(super) fn union<S: Shape>(
    left_domain: bool,
    left: Option<&[S]>,
    right_domain: bool,
    right: Option<&[S]>,
) -> Option<Box<[S]>> {
    match (left_domain, right_domain) {
        (true, false) => left.map(Box::from),
        (false, true) => right.map(Box::from),
        (true, true) => match (left, right) {
            (Some(left), Some(right)) if left == right => Some(Box::from(left)),
            (Some(left), Some(right)) => Some(normalized(left.iter().chain(right).cloned())),
            _ => None,
        },
        (false, false) => None,
    }
}

/// Returns the intersection of the shapes of one domain.
///
/// `domains` contains the domains of both types,
/// and `component` returns the intersection of two component types.
/// Returns `None` if `domains` lacks the domain, or if neither side has shapes for it.
/// A side without shapes leaves the shapes of the other side as they are.
/// If every shape of one side excludes every shape of the other,
/// the domain is removed from `domains`.
pub(super) fn intersect<S: Shape>(
    domains: &mut DomainSet,
    left: Option<&[S]>,
    right: Option<&[S]>,
    component: Component<'_>,
) -> Option<Box<[S]>> {
    if !domains.contains(S::DOMAIN) {
        return None;
    }

    match (left, right) {
        (None, None) => None,
        (Some(one), None) | (None, Some(one)) => Some(Box::from(one)),
        (Some(left), Some(right)) => {
            let met: Vec<S> = left
                .iter()
                .flat_map(|left| {
                    right
                        .iter()
                        .filter_map(move |right| left.intersect(right, component))
                })
                .collect();
            if met.is_empty() {
                *domains = domains.without(S::DOMAIN);
                return None;
            }
            Some(normalized(met))
        }
    }
}

/// Returns the shapes of one domain, cut off at the given depth.
///
/// At depth zero no shape remains, and the domain alone describes the structures.
pub(super) fn capped<S: Shape>(shapes: Option<&[S]>, depth: usize) -> Option<Box<[S]>> {
    let shapes = shapes?;
    if depth == 0 {
        return None;
    }

    Some(shapes.iter().map(|shape| shape.capped(depth)).collect())
}

/// Returns whether the outer shapes accept every structure that the inner shapes accept.
///
/// `None` stands for no shapes, which accept every structure of the domain.
/// `assumed` is as for the containment of types.
pub(super) fn within<S: Shape>(
    inner: Option<&[S]>,
    outer: Option<&[S]>,
    referenced: &ReferencedTypes,
    assumed: &mut Assumed,
) -> bool {
    match (inner, outer) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some(inner), Some(outer)) => inner.iter().all(|shape| {
            outer
                .iter()
                .any(|outer| shape_within(shape, outer, referenced, assumed))
        }),
    }
}

/// Returns the first clash of type names inside the components of the shapes of one domain.
pub(super) fn name_clash<S: Shape>(shapes: Option<&[S]>) -> Option<NameClash> {
    shapes?
        .iter()
        .find_map(|shape| shape.components().find_map(Type::name_clash))
}

/// Returns the shapes of one domain with no type name where their components have a clash.
pub(super) fn without_name_clashes<S: Shape>(shapes: Option<&[S]>) -> Option<Box<[S]>> {
    Some(
        shapes?
            .iter()
            .map(|shape| shape.with_components(Type::without_name_clashes))
            .collect(),
    )
}

/// Returns whether `outer` accepts every structure that `inner` accepts.
///
/// Each step reads one level further into a shape, so the comparison ends.
fn shape_within<S: Shape>(
    inner: &S,
    outer: &S,
    referenced: &ReferencedTypes,
    assumed: &mut Assumed,
) -> bool {
    inner.label().is_within(outer.label())
        && inner.cmp_outline(outer).is_eq()
        && inner.components_within(outer, referenced, assumed)
}
