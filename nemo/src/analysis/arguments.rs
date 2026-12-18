//! The arguments of a program's predicates as its statements fix them:
//! how many arguments each predicate has, the columns that a declaration states for them,
//! and the source columns of an import.
//!
//! The functions read the statements of one program, as one revision of the pipeline holds
//! them. A transformation may change what the statements fix,
//! so whoever needs the arguments of a revision collects them from that revision.

use std::collections::{HashMap, HashSet};

use crate::model::{
    ArgumentDeclaration, Atom, Directive, Identifier, ImportDirective, Literal, Statement, Term,
    Variable,
};

/// The arguments of the predicates of one program, by resolved predicate name.
#[derive(Debug, Default, Clone)]
pub(crate) struct PredicateArguments {
    /// The number of arguments of each predicate on which the statements that fix it agree.
    arities: HashMap<String, usize>,
    /// The predicates whose statements fix different numbers of arguments.
    conflicting: HashSet<String>,
    /// The columns that the first declaration of each predicate states,
    /// by a `@declare` or by an `@input` with columns.
    declared: HashMap<String, Vec<ArgumentDeclaration>>,
}

impl PredicateArguments {
    /// Collects the arguments of the predicates of `statements`,
    /// whose names `resolve` resolves. A name that does not resolve is left out.
    ///
    /// A statement fixes the number of arguments of a predicate if it gives them all:
    /// a fact or an atom whose arguments are given by position, a declaration,
    /// and an import whose directive names its columns (see [import_arity]).
    /// A fact or an atom with named arguments fixes nothing of its own,
    /// since the predicate's declaration places them.
    pub(crate) fn of<'a>(
        statements: impl IntoIterator<Item = &'a Statement>,
        resolve: impl Fn(&Identifier) -> Option<String>,
    ) -> Self {
        let mut arguments = Self::default();
        let by_position = |arguments: &mut Self, atom: &Atom| {
            if atom.labels.is_none() {
                arguments.fix(resolve(&atom.predicate), atom.terms.len());
            }
        };

        for statement in statements {
            match statement {
                Statement::Fact(fact) => {
                    if fact.labels.is_none() {
                        arguments.fix(resolve(&fact.predicate), fact.terms.len());
                    }
                }
                Statement::Rule(rule) => {
                    let body = rule.body.iter().filter_map(Literal::atom);
                    for atom in rule.head.iter().chain(body) {
                        by_position(&mut arguments, atom);
                    }
                }
                Statement::Directive(Directive::Declare(declare)) => {
                    arguments.declare(resolve(&declare.predicate), &declare.columns);
                }
                Statement::Directive(Directive::Input(input)) => {
                    if let Some(columns) = &input.columns {
                        arguments.declare(resolve(&input.predicate), columns);
                    }
                }
                Statement::Directive(Directive::Import(import)) => {
                    if let Some(arity) = import_arity(import) {
                        arguments.fix(resolve(&import.predicate), arity);
                    }
                    for atom in &import.bindings {
                        by_position(&mut arguments, atom);
                    }
                }
                Statement::Directive(_) | Statement::Module(_) => {}
            }
        }

        arguments
    }

    /// Returns the number of arguments of a predicate,
    /// or `None` if no statement fixes it or the statements disagree.
    pub(crate) fn arity(&self, predicate: &str) -> Option<usize> {
        self.arities.get(predicate).copied()
    }

    /// Returns the columns that the declaration of a predicate states,
    /// or `None` if it has no declaration.
    pub(crate) fn declared(&self, predicate: &str) -> Option<&[ArgumentDeclaration]> {
        self.declared.get(predicate).map(Vec::as_slice)
    }

    /// Returns the terms of an atom of a predicate, given by its resolved name,
    /// in the order of the predicate's arguments
    /// (see [placed_arguments]).
    pub(crate) fn placed(&self, atom: &Atom, predicate: &str) -> Option<Vec<Term>> {
        let names: Option<Vec<Option<String>>> = self
            .declared(predicate)
            .map(|columns| columns.iter().map(|column| column.name.clone()).collect());
        placed_arguments(atom, names.as_deref())
    }

    /// Notes that a statement fixes the number of arguments of a predicate,
    /// given by its resolved name or `None` if it did not resolve.
    fn fix(&mut self, predicate: Option<String>, arity: usize) {
        let Some(predicate) = predicate else {
            return;
        };
        if self.conflicting.contains(&predicate) {
            return;
        }

        match self.arities.get(&predicate) {
            Some(&fixed) if fixed != arity => {
                self.arities.remove(&predicate);
                self.conflicting.insert(predicate);
            }
            Some(_) => {}
            None => {
                self.arities.insert(predicate, arity);
            }
        }
    }

    /// Notes a declaration of a predicate, which fixes its number of arguments.
    /// A second declaration is an error of the program, and only the first one is kept.
    fn declare(&mut self, predicate: Option<String>, columns: &[ArgumentDeclaration]) {
        self.fix(predicate.clone(), columns.len());
        if let Some(predicate) = predicate {
            self.declared
                .entry(predicate)
                .or_insert_with(|| columns.to_vec());
        }
    }
}

/// Returns the terms of an atom in the order of its predicate's arguments,
/// whose declared names are `names`,
/// or `None` if the atom has named arguments that `names` cannot place:
/// a name that `names` does not have, a name given twice,
/// or arguments of which only some are named.
///
/// A named argument is placed at the column of its name,
/// and a column that the atom leaves out becomes an anonymous variable.
/// An atom without named arguments keeps its terms.
pub(crate) fn placed_arguments(atom: &Atom, names: Option<&[Option<String>]>) -> Option<Vec<Term>> {
    let Some(labels) = &atom.labels else {
        return Some(atom.terms.clone());
    };
    let names = names?;
    if labels.len() != atom.terms.len() {
        return None;
    }

    let mut placed: Vec<Option<Term>> = vec![None; names.len()];
    for (label, term) in labels.iter().zip(&atom.terms) {
        let position = names
            .iter()
            .position(|name| name.as_deref() == Some(label.as_str()))?;
        if placed[position].replace(term.clone()).is_some() {
            return None;
        }
    }

    Some(
        placed
            .into_iter()
            .map(|term| term.unwrap_or_else(|| Term::variable(Variable::anonymous())))
            .collect(),
    )
}

/// Returns, per column of an import's source, whether the import keeps the column,
/// or `None` if that cannot be known.
///
/// The import's column variables name the columns of its source,
/// and so do the names of its `format` option, of which `skip` leaves a column out.
/// An import with neither keeps every column of its source,
/// whose number follows from `arity`, the number of arguments of the import's predicate
/// (see [unnamed_source_width]); without it, the columns of such an import are not known.
pub(crate) fn kept_source_columns(
    import: &ImportDirective,
    arity: Option<usize>,
) -> Option<Vec<bool>> {
    let Some(format) = import.option("format") else {
        let width = match import.variables.len() {
            0 => unnamed_source_width(arity?, &import.checked_only),
            named => named,
        };
        return Some(vec![true; width]);
    };

    let names = format.keywords()?;
    if !import.variables.is_empty() && import.variables.len() != names.len() {
        return None;
    }

    Some(names.iter().map(|name| !name.is("skip")).collect())
}

/// Returns the number of source columns of an import whose directive names none:
/// one per argument of its predicate, of which there are `arity`,
/// and one per column that the import only checks, as `checked_only` marks them
/// (see [ImportDirective::checked_only]).
pub(crate) fn unnamed_source_width(arity: usize, checked_only: &[bool]) -> usize {
    arity + checked_columns(checked_only)
}

/// Returns the number of arguments of an import's predicate,
/// if the import's directive names the columns of its source:
/// one per column that it keeps and does not only check.
fn import_arity(import: &ImportDirective) -> Option<usize> {
    let kept = kept_source_columns(import, None)?;
    let kept = kept.iter().filter(|&&kept| kept).count();
    kept.checked_sub(checked_columns(&import.checked_only))
}

/// Returns the number of columns that an import only checks, as `checked_only` marks them.
fn checked_columns(checked_only: &[bool]) -> usize {
    checked_only.iter().filter(|&&checked| checked).count()
}
