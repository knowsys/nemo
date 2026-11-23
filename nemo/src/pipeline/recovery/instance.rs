//! The parts of a statement instance: the rule that a statement applies,
//! the cells of written terms under an assignment, and the order of an assignment.

use std::collections::{HashMap, HashSet};

use crate::{
    model::{
        Atom, Directive, ImportDirective, Literal, Rule, Statement, Substitution, Term, TermKind,
        Variable, VariableKind, Walk,
    },
    pipeline::{CellContent, ProofBinding, ProofCell},
};

/// Returns the rule whose instances derive the facts of a statement:
/// the statement's own rule, or the rule that the binding atoms of an import form.
pub(crate) fn applied_rule(statement: &Statement) -> Rule {
    match statement {
        Statement::Rule(rule) => rule.clone(),
        Statement::Directive(Directive::Import(import)) => binding_rule(import),
        other => unreachable!("only rules and imports derive facts: {other}"),
    }
}

/// Returns the rule that a bound import's fetch applies,
/// which derives the import's atom from its binding atoms.
pub(super) fn binding_rule(import: &ImportDirective) -> Rule {
    let atom = Atom::new(
        import.predicate.clone(),
        import
            .variables
            .iter()
            .map(|name| Term::variable(Variable::universal(name))),
    );

    Rule::new(
        vec![atom],
        import
            .bindings
            .iter()
            .cloned()
            .map(Literal::Positive)
            .collect(),
    )
}

/// Returns the cells of written terms under an assignment.
///
/// A variable becomes its value if the evaluation computed one, and stays as written otherwise.
/// A compound term, such as `STRLANG(?org, "en")`, gets the values of its variables
/// if the evaluation computed all of them, so that it can be evaluated.
pub(crate) fn instantiate(
    terms: &[Term],
    assignment: &HashMap<Variable, ProofCell>,
) -> Vec<ProofCell> {
    terms
        .iter()
        .map(|term| match &term.kind {
            TermKind::Variable(variable) => assignment
                .get(variable)
                .cloned()
                .unwrap_or_else(|| ProofCell::written(term.clone())),
            _ => ProofCell::written(substituted(term, assignment)),
        })
        .collect()
}

/// Returns a written term with the values of its variables in their place if that makes it
/// ground, and the term as written otherwise.
fn substituted(term: &Term, assignment: &HashMap<Variable, ProofCell>) -> Term {
    if term.is_ground() {
        return term.clone();
    }

    let substitution: Substitution = assignment
        .iter()
        .filter_map(|(variable, cell)| {
            let term = match cell.content() {
                CellContent::Value(value) => Term::value(value)?,
                CellContent::Term(term) => term.clone(),
            };
            Some((variable.clone(), term))
        })
        .collect();
    let mut instance = term.clone();
    substitution.apply(&mut instance);
    if instance.is_ground() {
        instance
    } else {
        term.clone()
    }
}

/// Returns the known part of an assignment,
/// in the order in which the rule mentions its universal variables.
///
/// The variables of the positive literals come first, then those of the rest of the body,
/// then those of the head.
pub(crate) fn ordered(rule: &Rule, assignment: &HashMap<Variable, ProofCell>) -> Vec<ProofBinding> {
    let positives = rule
        .body
        .iter()
        .filter(|literal| matches!(literal, Literal::Positive(_)));
    let others = rule
        .body
        .iter()
        .filter(|literal| !matches!(literal, Literal::Positive(_)));
    let mut seen = HashSet::new();
    let mut ordered = Vec::new();
    let variables = positives
        .flat_map(|literal| literal.variables())
        .chain(others.flat_map(|literal| literal.variables()))
        .chain(rule.head.iter().flat_map(|atom| atom.variables()));
    for variable in variables {
        if variable.kind == VariableKind::Universal
            && seen.insert(variable.clone())
            && let Some(cell) = assignment.get(variable)
        {
            ordered.push(ProofBinding {
                variable: variable.clone(),
                cell: cell.clone(),
            });
        }
    }

    ordered
}
