//! Projection pushdown: the pass that prunes the columns of imported predicates that no rule
//! reads.

use std::collections::{HashMap, HashSet};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::terms::{counts_matches, variables_used_outside},
    engine::{
        compile::import_plan::ImportPlan, compile::optimize::ImportSurvey,
        compile::translation::Validator,
    },
    model::{Atom, Term, TermKind, VariableKind, Walk},
};

/// Returns the plan that prunes the columns of imported predicates that no rule reads.
///
/// The pass applies to a predicate that only rule bodies read,
/// and not facts, rule heads, exports or `@input`.
/// It prunes the positions that, in every body atom of the predicate,
/// have an anonymous variable or a universal variable that occurs nowhere else in the rule.
/// A rule with `#count()` reads every position, even an anonymous one,
/// since it counts the body matches.
/// Rows that differ only in pruned columns become one stored row, which no rule can observe,
/// so the load leaves these columns out before their values are interned or stored.
/// A predicate whose rules read none of its columns is stored whole.
pub(crate) fn prune_unread_columns(
    survey: &ImportSurvey,
    validator: &Validator<'_>,
) -> Result<ImportPlan, Diagnostic> {
    let mut plan = ImportPlan::default();

    // Per predicate, whether some rule reads each position,
    // or `None` if its atoms disagree on its arity, which is an error of its own.
    let mut read: HashMap<String, Option<Vec<bool>>> = HashMap::new();
    for rule in &survey.rules {
        let counted = counts_matches(rule);
        for (position, literal) in rule.body.iter().enumerate() {
            let Some(atom) = literal.atom() else {
                continue;
            };

            let name = validator.resolve(&atom.predicate, atom.span)?;
            if !survey.optimizable(&name) {
                continue;
            }

            let entry = read
                .entry(name)
                .or_insert_with(|| Some(vec![false; atom.terms.len()]));
            let Some(flags) = entry else { continue };
            if flags.len() != atom.terms.len() {
                *entry = None;
                continue;
            }

            let reads = AtomReads {
                outside: variables_used_outside(rule, &[position]),
                within: occurrences_within(atom),
                counted,
            };
            for (flag, term) in flags.iter_mut().zip(&atom.terms) {
                *flag |= !reads.unread(term);
            }
        }
    }

    // The columns that an import's `where` clause reads are read whatever the rules read:
    // its atoms bind them as the keys that its fetch sends, and its conditions test them.
    for (name, bound) in &survey.bound {
        if let Some(Some(flags)) = read.get_mut(name)
            && flags.len() == bound.len()
        {
            for (flag, &bound) in flags.iter_mut().zip(bound) {
                *flag |= bound;
            }
        }
    }

    for (name, flags) in read {
        let Some(flags) = flags else { continue };

        // An import whose conditions the survey could not place among
        // the kept columns has its predicate stored whole.
        if survey.conditioned.contains(&name) {
            continue;
        }

        // Rules that read no column only ask whether a row exists.
        // Such an import is stored whole, since pruning every column would need each
        // import format to deliver rows without columns.
        if !flags.contains(&true) {
            continue;
        }

        let pruned: Vec<bool> = flags.iter().map(|&read| !read).collect();
        if pruned.contains(&true) {
            plan.prune(name, pruned);
        }
    }

    tracing::debug!(entries = plan.len(), "projection pushdown ran");
    Ok(plan)
}

/// What a rule reads of one of its body atoms.
struct AtomReads<'a> {
    /// The universal variables that the rule uses outside the atom.
    outside: HashSet<String>,
    /// How often each universal variable occurs within the atom.
    within: HashMap<&'a str, usize>,
    /// Whether the rule has `#count()`, which reads every position.
    counted: bool,
}

impl AtomReads<'_> {
    /// Returns whether a term at a position of the atom reads nothing.
    ///
    /// In a rule without `#count()`, this is the case for an anonymous variable,
    /// and for a universal variable that occurs nowhere else in the rule:
    /// not outside the atom, and only once within it.
    fn unread(&self, term: &Term) -> bool {
        !self.counted
            && match &term.kind {
                TermKind::Variable(variable) => match variable.kind {
                    VariableKind::Anonymous => true,
                    VariableKind::Universal => {
                        !self.outside.contains(&variable.name)
                            && self.within.get(variable.name.as_str()) == Some(&1)
                    }
                    _ => false,
                },
                _ => false,
            }
    }
}

/// Returns how often each universal variable occurs within an atom, inside its terms too.
fn occurrences_within(atom: &Atom) -> HashMap<&str, usize> {
    let mut within = HashMap::new();
    for variable in atom.variables() {
        if variable.kind == VariableKind::Universal {
            *within.entry(variable.name.as_str()).or_default() += 1;
        }
    }

    within
}
