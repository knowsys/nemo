//! The declared columns of a predicate, the placement of named arguments at them,
//! and the columns that an import keeps of its source.

use std::collections::HashMap;

use nemo_physical::value::Type;

use crate::{
    analysis::NameScope,
    model::{Atom, Identifier, ImportDirective, Span, Term, TermKind, Variable},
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

/// Returns, per column of an import's source, whether the import keeps the column,
/// or `None` if that cannot be read off the directive.
///
/// The import's variables name the columns of its source, and so do the names of its `format`
/// option, of which `skip` leaves a column out.
/// An import with neither has `unnamed` columns, and keeps them all.
pub(crate) fn kept_source_columns(import: &ImportDirective, unnamed: usize) -> Option<Vec<bool>> {
    let format = import.options.iter().find_map(|(key, value)| {
        matches!(&key.kind, TermKind::Constant(Identifier::Bare(name)) if name == "format")
            .then_some(value)
    });
    let Some(format) = format else {
        let width = match import.variables.len() {
            0 => unnamed,
            named => named,
        };
        return Some(vec![true; width]);
    };

    let names: Vec<&Term> = match &format.kind {
        TermKind::Tuple(terms) => terms.iter().collect(),
        _ => vec![format],
    };
    if !import.variables.is_empty() && import.variables.len() != names.len() {
        return None;
    }

    names
        .into_iter()
        .map(|name| match &name.kind {
            TermKind::Constant(Identifier::Bare(name)) => Some(name != "skip"),
            _ => None,
        })
        .collect()
}
