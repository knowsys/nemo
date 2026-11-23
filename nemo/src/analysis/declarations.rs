//! The declared columns of a predicate, and the placement of named arguments at them.

use std::collections::HashMap;

use nemo_physical::value::Type;

use crate::{
    analysis::NameScope,
    model::{Atom, Span, Term, Variable},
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
/// and a column that the atom leaves out becomes an anonymous variable.
/// An atom without named arguments, or of a predicate without a declaration in
/// `declarations`, keeps its terms.
/// The predicate is resolved in `scope`, and `declarations` are by resolved name.
pub(crate) fn positional(
    atom: &Atom,
    scope: &NameScope,
    declarations: &HashMap<String, PredicateDeclaration>,
) -> Vec<Term> {
    let Some(labels) = &atom.labels else {
        return atom.terms.clone();
    };
    let Some(declaration) = scope
        .lookup(&atom.predicate)
        .and_then(|name| declarations.get(&name))
    else {
        return atom.terms.clone();
    };

    let mut placed = vec![Term::variable(Variable::anonymous()); declaration.names.len()];
    for (label, term) in labels.iter().zip(&atom.terms) {
        if let Some(position) = declaration.position(label) {
            placed[position] = term.clone();
        }
    }

    placed
}
