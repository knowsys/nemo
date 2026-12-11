//! Shapes of tuples and maps,
//! and the sets of shapes by which a [Type] refines a structured domain.
//!
//! The *outline* of a shape is its length for tuples, and its keys for maps.
//! A set of shapes accepts the structures that one of its shapes accepts.
//! It is kept in order, and a shape is put into it so that
//! no shape accepts only structures that another shape of the set accepts,
//! and two shapes that differ in one component are one shape with the union there.
//! None of this changes which structures the set accepts.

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

impl Assumed {
    /// Returns what `shown` returns, and takes back what it assumed if it returns `false`.
    ///
    /// What is assumed on the way to a containment that does not hold is not shown,
    /// so nothing that is tried afterwards may rest on it.
    fn attempt(&mut self, shown: impl FnOnce(&mut Self) -> bool) -> bool {
        let assumed_before = self.references.len();
        let holds = shown(self);
        if !holds {
            self.references.truncate(assumed_before);
        }

        holds
    }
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

    /// Returns the shape with the component at `position` replaced by the given type.
    fn with_component(&self, position: usize, component: Type) -> Self;

    /// Returns the shape with each component replaced by what `change` returns for it.
    fn with_components(&self, change: &mut dyn FnMut(&Type) -> Type) -> Self;

    /// Returns the type of exactly the structures that fit the shape.
    fn into_type(self) -> Type;
}

/// Orders two shapes by outline, then by label, then by their components in order.
///
/// The order says nothing about which structures the shapes accept.
fn cmp_shapes<S: Shape>(left: &S, right: &S) -> Ordering {
    left.cmp_outline(right)
        .then_with(|| left.label().cmp(right.label()))
        .then_with(|| {
            left.components()
                .zip(right.components())
                .map(|(left, right)| left.cmp_written(right))
                .find(|order| order.is_ne())
                .unwrap_or(Ordering::Equal)
        })
}

/// Orders two sets of shapes as [normalized] returns them, with no shapes first.
///
/// The order says nothing about which structures the sets accept.
pub(super) fn cmp_sets<S: Shape>(left: Option<&[S]>, right: Option<&[S]>) -> Ordering {
    match (left, right) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(left), Some(right)) => left
            .iter()
            .zip(right)
            .map(|(left, right)| cmp_shapes(left, right))
            .find(|order| order.is_ne())
            .unwrap_or_else(|| left.len().cmp(&right.len())),
    }
}

/// Returns the given shapes as a set in the form that the module documentation describes.
pub(super) fn normalized<S: Shape>(shapes: impl IntoIterator<Item = S>) -> Box<[S]> {
    let mut set: Vec<S> = Vec::new();
    for shape in shapes {
        insert(&mut set, shape);
    }

    set.into()
}

/// Puts a shape into a set that has the form that the module documentation describes,
/// and keeps that form.
///
/// The shape is left out if a shape of the set accepts its structures.
/// The shapes of the set whose structures it accepts are removed,
/// and a shape of the set that differs from it in one component becomes one shape with it,
/// which is put into the set in turn.
fn insert<S: Shape>(set: &mut Vec<S>, mut shape: S) {
    loop {
        let same_outline = |held: &S| held.cmp_outline(&shape).is_eq();
        if set
            .iter()
            .any(|held| same_outline(held) && accepts_all_of(held, &shape))
        {
            return;
        }
        set.retain(|held| !(same_outline(held) && accepts_all_of(&shape, held)));

        let joint = set.iter().enumerate().find_map(|(position, held)| {
            let joint = same_outline(held).then(|| joined(held, &shape)).flatten()?;
            Some((position, joint))
        });
        let Some((position, joint)) = joint else {
            break;
        };
        set.remove(position);
        shape = joint;
    }

    let position = set.partition_point(|held| cmp_shapes(held, &shape).is_lt());
    set.insert(position, shape);
}

/// Returns whether `outer` accepts every structure that `inner` accepts,
/// judged by each component alone: the component of `outer` must
/// [take in](Type::takes_in) that of `inner`.
///
/// Both shapes must have the same outline.
fn accepts_all_of<S: Shape>(outer: &S, inner: &S) -> bool {
    inner.label().is_within(outer.label())
        && outer
            .components()
            .zip(inner.components())
            .all(|(outer, inner)| outer.takes_in(inner))
}

/// Returns whether the union of the shapes of one domain is the left side,
/// with the arguments of [union].
pub(super) fn takes_in<S: Shape>(
    left_domain: bool,
    left: Option<&[S]>,
    right_domain: bool,
    right: Option<&[S]>,
) -> bool {
    match (left_domain, right_domain) {
        (_, false) => true,
        (false, true) => false,
        (true, true) => match (left, right) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(left), Some(right)) => right.iter().all(|shape| {
                left.iter()
                    .any(|held| held.cmp_outline(shape).is_eq() && accepts_all_of(held, shape))
            }),
        },
    }
}

/// Returns the one shape that accepts what either shape accepts,
/// if the two have the same label and differ in exactly one component.
///
/// Both shapes must have the same outline.
fn joined<S: Shape>(left: &S, right: &S) -> Option<S> {
    if left.label() != right.label() {
        return None;
    }

    let mut differing = left
        .components()
        .zip(right.components())
        .enumerate()
        .filter(|(_, (left, right))| left != right);
    let (position, (left_component, right_component)) = differing.next()?;
    if differing.next().is_some() {
        return None;
    }

    Some(left.with_component(position, left_component.union(right_component)))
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
            (Some(left), Some(right)) => {
                let mut set = left.to_vec();
                for shape in right {
                    insert(&mut set, shape.clone());
                }

                Some(set.into())
            }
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
            // A shape of both sides stays as it is. What it shares with another shape lies
            // within it, so only the shapes of one side alone are met with each other.
            let (mut met, left_alone): (Vec<&S>, Vec<&S>) =
                left.iter().partition(|shape| right.contains(shape));
            let right_alone = right.iter().filter(|shape| !met.contains(shape));
            let met_alone: Vec<S> = right_alone
                .flat_map(|right| {
                    left_alone
                        .iter()
                        .filter_map(move |left| left.intersect(right, component))
                })
                .collect();
            let met: Vec<S> = met.drain(..).cloned().chain(met_alone).collect();
            if met.is_empty() {
                *domains = domains.without(S::DOMAIN);
                return None;
            }
            Some(normalized(met))
        }
    }
}

/// Returns the component types of the shapes of one domain.
pub(super) fn components<S: Shape>(shapes: Option<&[S]>) -> impl Iterator<Item = &Type> {
    shapes.into_iter().flatten().flat_map(S::components)
}

/// Returns the shapes of one domain with each component replaced by what `change` returns
/// for it.
pub(super) fn with_components<S: Shape>(
    shapes: Option<&[S]>,
    change: &mut dyn FnMut(&Type) -> Type,
) -> Option<Box<[S]>> {
    Some(normalized(
        shapes?
            .iter()
            .map(|shape| shape.with_components(&mut *change)),
    ))
}

/// Returns whether the structures of one domain in two types may share a structure,
/// given the shapes of the two types for that domain, of which both have the domain.
///
/// `component` returns the empty type for two component types that share no value.
/// A side without shapes has every structure of the domain, and the other side is then
/// taken to have one, without a look into its shapes.
pub(super) fn overlap<S: Shape>(
    left: Option<&[S]>,
    right: Option<&[S]>,
    component: Component<'_>,
) -> bool {
    match (left, right) {
        (None, _) | (_, None) => true,
        (Some(left), Some(right)) => left.iter().any(|left| {
            right
                .iter()
                .any(|right| left.intersect(right, component).is_some())
        }),
    }
}

/// Returns the shapes of one domain with the shapes of one outline and label united,
/// component by component.
pub(super) fn merged<S: Shape>(shapes: Option<Box<[S]>>) -> Option<Box<[S]>> {
    let shapes = shapes?;
    let mut merged: Vec<S> = Vec::new();
    for shape in shapes.iter() {
        let same = merged
            .iter_mut()
            .find(|other| other.cmp_outline(shape).is_eq() && other.label() == shape.label());
        match same {
            Some(other) => {
                let united: Vec<Type> = other
                    .components()
                    .zip(shape.components())
                    .map(|(left, right)| left.union(right))
                    .collect();
                for (position, component) in united.into_iter().enumerate() {
                    *other = other.with_component(position, component);
                }
            }
            None => merged.push(shape.clone()),
        }
    }

    Some(normalized(merged))
}

/// Returns the shapes of which every component has a domain or a reference.
pub(super) fn with_every_component<S: Shape>(shapes: Box<[S]>) -> Box<[S]> {
    shapes
        .into_iter()
        .filter(|shape| !shape.components().any(Type::is_empty))
        .collect()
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
        (Some(inner), Some(outer)) => inner
            .iter()
            .all(|shape| covered(shape, outer, referenced, assumed)),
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
    with_components(shapes, &mut Type::without_name_clashes)
}

/// Returns whether the outer shapes accept every structure that `inner` accepts.
///
/// One of the shapes that [can accept](able_to_accept) its structures may accept every one
/// of them by itself.
/// Otherwise they must do so together, see [uncovered_pick].
fn covered<S: Shape>(
    inner: &S,
    outer: &[S],
    referenced: &ReferencedTypes,
    assumed: &mut Assumed,
) -> bool {
    let able = able_to_accept(inner, outer);
    if able
        .iter()
        .any(|outer| assumed.attempt(|assumed| inner.components_within(outer, referenced, assumed)))
    {
        return true;
    }

    // A shape with a component that has no value accepts no structure.
    let components: Vec<&Type> = inner.components().collect();
    let has_none = |component: &&Type| {
        assumed.attempt(|assumed| component.is_within(&Type::EMPTY, referenced, assumed))
    };
    if components.iter().any(has_none) {
        return true;
    }
    if able.len() < 2 {
        return false;
    }

    let able: Vec<Vec<&Type>> = able
        .iter()
        .map(|outer| outer.components().collect())
        .collect();
    let covering = Covering {
        components: &components,
        able: &able,
        referenced,
    };

    assumed.attempt(|assumed| covering.uncovered_pick(assumed).is_none())
}

/// Returns the outer shapes that can accept a structure of `inner`:
/// those with its outline and a label bound that contains its label bound.
///
/// A structure with a label that only some outer shapes allow is one that the others must
/// accept too, since an unknown label stands for more labels than any number of shapes name.
fn able_to_accept<'a, S: Shape>(inner: &S, outer: &'a [S]) -> Vec<&'a S> {
    outer
        .iter()
        .filter(|outer| inner.cmp_outline(outer).is_eq() && inner.label().is_within(outer.label()))
        .collect()
}

/// Returns, for each inner shape with structures that the outer shapes are not shown to
/// accept, a shape of such structures.
///
/// Type names play no role.
/// `outside` returns the part of a component type that is not shown to lie in another type,
/// which is empty if it cannot tell such a part.
pub(super) fn outside<S: Shape>(
    inner: &[S],
    outer: &[S],
    referenced: &ReferencedTypes,
    outside: &mut dyn FnMut(&Type, &Type) -> Type,
) -> Vec<S> {
    let unnamed = || Assumed {
        names_fit: true,
        ..Assumed::default()
    };
    let mut parts = Vec::new();
    for shape in inner {
        if covered(shape, outer, referenced, &mut unnamed()) {
            continue;
        }

        let components: Vec<&Type> = shape.components().collect();
        let able: Vec<Vec<&Type>> = able_to_accept(shape, outer)
            .iter()
            .map(|outer| outer.components().collect())
            .collect();
        let covering = Covering {
            components: &components,
            able: &able,
            referenced,
        };

        // Each component with shapes picked for it keeps only what lies outside them,
        // which puts the structure outside every one of these shapes.
        let mut part = shape.clone();
        let picked = covering.uncovered_pick(&mut unnamed()).unwrap_or_default();
        for (component, shapes) in picked.iter().enumerate() {
            if shapes.is_empty() {
                continue;
            }

            let apart = outside(components[component], &covering.united(component, shapes));
            if !apart.is_empty() {
                part = part.with_component(component, apart);
            }
        }
        parts.push(part);
    }

    parts
}

/// The components of a shape, and of the shapes that are to accept its structures together.
struct Covering<'a> {
    /// The component types of the shape.
    components: &'a [&'a Type],
    /// The component types of each shape that is to accept its structures.
    able: &'a [Vec<&'a Type>],
    /// What the references of the types stand for.
    referenced: &'a ReferencedTypes,
}

impl Covering<'_> {
    /// Returns a pick of one component for each of the shapes under which no component of
    /// the covered shape lies within the union of that component over the shapes it was
    /// picked for, or `None` if there is no such pick.
    ///
    /// A structure outside all of the shapes differs from each in some component.
    /// So the shapes accept every structure of the covered shape exactly if there is no such
    /// pick.
    /// The pick lists, per component, the shapes that the component was picked for.
    fn uncovered_pick(&self, assumed: &mut Assumed) -> Option<Vec<Vec<usize>>> {
        self.uncovered_from(&mut vec![Vec::new(); self.components.len()], 0, assumed)
    }

    /// Returns a pick as [uncovered_pick](Self::uncovered_pick) describes that extends
    /// `picked` by a component for each shape from `next` on.
    ///
    /// `picked` holds a component for each shape before `next`,
    /// and none of its components lies within the union over the shapes picked for it.
    fn uncovered_from(
        &self,
        picked: &mut Vec<Vec<usize>>,
        next: usize,
        assumed: &mut Assumed,
    ) -> Option<Vec<Vec<usize>>> {
        if next == self.able.len() {
            return Some(picked.clone());
        }

        (0..self.components.len()).find_map(|component| {
            picked[component].push(next);
            let united = self.united(component, &picked[component]);
            let within = assumed.attempt(|assumed| {
                self.components[component].is_within(&united, self.referenced, assumed)
            });
            let found = if within {
                None
            } else {
                self.uncovered_from(picked, next + 1, assumed)
            };
            picked[component].pop();

            found
        })
    }

    /// Returns the union of one component over the given shapes.
    fn united(&self, component: usize, shapes: &[usize]) -> Type {
        shapes.iter().fold(Type::EMPTY, |united, &shape| {
            united.union(self.able[shape][component])
        })
    }
}
