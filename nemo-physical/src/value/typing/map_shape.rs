//! The shape of maps.

use std::cmp::Ordering;

use crate::value::{
    DataValue, ValueDomain, ValueRef,
    typing::{
        LabelBound, ReferencedTypes, Type,
        shape::{Assumed, Component, Shape},
    },
};

/// A shape of maps: a bound on their label, and a value type for each of their keys.
///
/// The maps of the shape have exactly the keys of the shape.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MapShape {
    /// What is known about the label.
    pub label: LabelBound,
    /// The value type for each key, sorted by key in term order, as the pairs of a map are.
    pairs: Vec<(DataValue, Type)>,
}

impl MapShape {
    /// Creates the shape of maps with the given label bound and a value type for each key,
    /// or `None` if two pairs have the same key.
    pub fn new(label: LabelBound, pairs: Vec<(DataValue, Type)>) -> Option<Self> {
        let mut pairs = pairs;
        pairs.sort_by(|(left, _), (right, _)| left.cmp(right));
        if pairs.windows(2).any(|window| window[0].0 == window[1].0) {
            return None;
        }
        Some(Self { label, pairs })
    }

    /// Returns the value type for each key, sorted by key in term order.
    pub fn pairs(&self) -> &[(DataValue, Type)] {
        &self.pairs
    }

    /// Returns the value type for a key, or `None` if the shape has no such key.
    pub fn value_at(&self, key: ValueRef<'_>) -> Option<&Type> {
        self.pairs
            .binary_search_by(|(stored, _)| stored.as_ref().cmp(&key))
            .ok()
            .map(|index| &self.pairs[index].1)
    }

    /// Returns whether both shapes have exactly the same keys.
    ///
    /// The pairs are sorted by key, so the keys are compared position by position.
    fn same_keys(&self, other: &Self) -> bool {
        self.cmp_outline(other).is_eq()
    }
}

impl Shape for MapShape {
    const DOMAIN: ValueDomain = ValueDomain::Map;

    fn label(&self) -> &LabelBound {
        &self.label
    }

    fn cmp_outline(&self, other: &Self) -> Ordering {
        self.pairs
            .iter()
            .map(|(key, _)| key)
            .cmp(other.pairs.iter().map(|(key, _)| key))
    }

    fn merge(&self, other: &Self) -> Self {
        Self {
            label: self.label.clone(),
            pairs: self
                .pairs
                .iter()
                .zip(&other.pairs)
                .map(|((key, left), (_, right))| (key.clone(), left.union(right)))
                .collect(),
        }
    }

    fn intersect(&self, other: &Self, component: Component<'_>) -> Option<Self> {
        if !self.same_keys(other) {
            return None;
        }

        let label = self.label.intersect(&other.label)?;
        let mut pairs = Vec::with_capacity(self.pairs.len());
        for ((key, left), (_, right)) in self.pairs.iter().zip(&other.pairs) {
            let value = component(left, right);
            if value.is_empty() {
                return None;
            }
            pairs.push((key.clone(), value));
        }

        Some(Self { label, pairs })
    }

    fn components_within(
        &self,
        other: &Self,
        referenced: &ReferencedTypes,
        assumed: &mut Assumed,
    ) -> bool {
        self.pairs
            .iter()
            .zip(&other.pairs)
            .all(|((_, inner), (_, outer))| inner.is_within(outer, referenced, assumed))
    }

    fn components(&self) -> impl Iterator<Item = &Type> {
        self.pairs.iter().map(|(_, value)| value)
    }

    fn with_components(&self, change: impl Fn(&Type) -> Type) -> Self {
        Self {
            label: self.label.clone(),
            pairs: self
                .pairs
                .iter()
                .map(|(key, value)| (key.clone(), change(value)))
                .collect(),
        }
    }

    fn capped(&self, depth: usize) -> Self {
        Self {
            label: self.label.clone(),
            pairs: self
                .pairs
                .iter()
                .map(|(key, value)| (key.clone(), value.capped(depth - 1)))
                .collect(),
        }
    }
}
