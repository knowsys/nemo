//! The shape of tuples.

use std::cmp::Ordering;

use crate::value::{
    ValueDomain,
    typing::{
        LabelBound, ReferencedTypes, Type,
        shape::{Assumed, Component, Shape},
    },
};

/// A shape of tuples: a bound on their label and the types of their elements.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleShape {
    /// What is known about the label.
    pub label: LabelBound,
    /// The types of the elements, whose number fixes the length of the tuples.
    pub elements: Vec<Type>,
}

impl Shape for TupleShape {
    const DOMAIN: ValueDomain = ValueDomain::Tuple;

    fn label(&self) -> &LabelBound {
        &self.label
    }

    fn cmp_outline(&self, other: &Self) -> Ordering {
        self.elements.len().cmp(&other.elements.len())
    }

    fn merge(&self, other: &Self) -> Self {
        Self {
            label: self.label.clone(),
            elements: self
                .elements
                .iter()
                .zip(&other.elements)
                .map(|(left, right)| left.union(right))
                .collect(),
        }
    }

    fn intersect(&self, other: &Self, component: Component<'_>) -> Option<Self> {
        if self.elements.len() != other.elements.len() {
            return None;
        }

        let label = self.label.intersect(&other.label)?;
        let mut elements = Vec::with_capacity(self.elements.len());
        for (left, right) in self.elements.iter().zip(&other.elements) {
            let element = component(left, right);
            if element.is_empty() {
                return None;
            }
            elements.push(element);
        }

        Some(Self { label, elements })
    }

    fn components_within(
        &self,
        other: &Self,
        referenced: &ReferencedTypes,
        assumed: &mut Assumed,
    ) -> bool {
        self.elements
            .iter()
            .zip(&other.elements)
            .all(|(inner, outer)| inner.is_within(outer, referenced, assumed))
    }

    fn components(&self) -> impl Iterator<Item = &Type> {
        self.elements.iter()
    }

    fn with_components(&self, change: impl Fn(&Type) -> Type) -> Self {
        Self {
            label: self.label.clone(),
            elements: self.elements.iter().map(change).collect(),
        }
    }

    fn capped(&self, depth: usize) -> Self {
        Self {
            label: self.label.clone(),
            elements: self
                .elements
                .iter()
                .map(|element| element.capped(depth - 1))
                .collect(),
        }
    }
}
