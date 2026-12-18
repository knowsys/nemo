//! The declared columns of a predicate, and the placement of named arguments at them.

use std::collections::HashMap;

use nemo_physical::value::Type;

use crate::{
    analysis::{NameScope, arguments::placed_arguments},
    model::{Atom, Span, Term},
};

/// A predicate's declared columns:
/// the types that a `@declare` states, and the names by which atoms can fill the columns.
#[derive(Debug, Clone)]
pub(crate) struct PredicateDeclaration {
    /// The declared types, one per kept column, refined up to the analysis's depth.
    pub(crate) types: Vec<Type>,
    /// The declared column names, matching [types](Self::types) by index.
    pub(crate) names: Vec<Option<String>>,
    /// The declaration's source position.
    pub(crate) span: Option<Span>,
}

impl PredicateDeclaration {
    /// Returns the position of the column with the given name.
    pub(crate) fn position(&self, label: &str) -> Option<usize> {
        self.names
            .iter()
            .position(|declared| declared.as_deref() == Some(label))
    }
}

/// Returns the terms of an atom in declaration order.
///
/// A named argument is placed at its declared column,
/// and a column that the atom leaves out becomes an anonymous variable
/// (see [placed_arguments]).
/// An atom without named arguments, or one that the declaration in `declarations` cannot
/// place, keeps its terms.
/// The predicate is resolved in `scope`, and `declarations` are by resolved name.
pub(crate) fn positional(
    atom: &Atom,
    scope: &NameScope,
    declarations: &HashMap<String, PredicateDeclaration>,
) -> Vec<Term> {
    let declaration = scope
        .lookup(&atom.predicate)
        .and_then(|name| declarations.get(&name));

    placed_arguments(
        atom,
        declaration.map(|declaration| declaration.names.as_slice()),
    )
    .unwrap_or_else(|| atom.terms.clone())
}
