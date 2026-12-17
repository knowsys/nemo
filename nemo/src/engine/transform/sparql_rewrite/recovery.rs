//! What one application of the transformation records,
//! and how it maps proofs back onto the rules as
//! the application read them.
//!
//! A rewritten rule keeps the written rule's local literals as they were written,
//! and reads a bound import in place of each group of remote atoms.
//! So a node derived by a rewritten rule becomes a node of the written rule with the same
//! assignment:
//! each local literal has the premise that it had in the rewritten rule,
//! and each remote atom becomes a fact of the input, which the endpoint returned.
//! The binding rules and the bound imports are left behind.
//! A rule that the transformation folded into its import is recovered from the import's rows in the
//! same way, with every positive literal a remote atom.

use std::collections::{HashMap, HashSet};

use crate::{
    model::{Literal, Rule, Statement, TermKind},
    pipeline::{
        Justification, ProofDag, ProofNode, ProofNodeId, RecoveredNodes, RecoveryContext,
        RuleInstance, StatementId,
    },
};

/// What one application of the transformation did: which written rule each statement that it wrote
/// stands for, and which plain imports it removed.
#[derive(Debug, Default)]
pub(crate) struct SparqlRewriteRecord {
    /// The rewritten rules, by statement.
    rewritten: HashMap<StatementId, RewrittenRule>,
    /// The written rules folded into their imports, by the resolved name of their head
    /// predicate.
    folded: HashMap<String, StatementId>,
    /// The predicates of the plain imports that the transformation removed, by resolved name.
    removed: HashSet<String>,
}

/// The written rule that a rewritten rule stands for.
#[derive(Debug)]
struct RewrittenRule {
    /// The written rule.
    written: StatementId,
    /// For each positive literal of the written rule, in order, where its premise is.
    premises: Vec<WrittenPremise>,
}

/// Where the premise of a positive literal of a written rule is.
#[derive(Debug, Clone, Copy)]
enum WrittenPremise {
    /// The literal is local: its premise is the rewritten rule's premise with this index.
    Kept(usize),
    /// The literal is a remote atom at this position of the written rule's body,
    /// which an import replaced: its premise is a fact that the endpoint returned.
    Remote(usize),
}

impl SparqlRewriteRecord {
    /// Records that the transformation removed the plain import of a predicate.
    pub(super) fn removed(&mut self, predicate: String) {
        self.removed.insert(predicate);
    }

    /// Returns whether the transformation removed the plain import of a predicate.
    pub(super) fn has_removed(&self, predicate: &str) -> bool {
        self.removed.contains(predicate)
    }

    /// Records that `rewritten` replaces the written rule `written`.
    ///
    /// `kept_at` gives the position in the rewritten rule of each literal of the written
    /// rule, or `None` for a remote atom that an import replaced.
    pub(super) fn rewritten(
        &mut self,
        written: StatementId,
        rule: &Rule,
        rewritten: StatementId,
        rewritten_rule: &Rule,
        kept_at: &[Option<usize>],
    ) {
        let premises = rule
            .body
            .iter()
            .zip(kept_at)
            .enumerate()
            .filter(|(_, (literal, _))| matches!(literal, Literal::Positive(_)))
            .map(|(position, (_, at))| match at {
                Some(at) => WrittenPremise::Kept(positive_before(rewritten_rule, *at)),
                None => WrittenPremise::Remote(position),
            })
            .collect();

        self.rewritten
            .insert(rewritten, RewrittenRule { written, premises });
    }

    /// Records that the written rule `written`, whose head predicate has the resolved name
    /// `predicate`, was folded into an import.
    pub(super) fn folded(&mut self, written: StatementId, predicate: String) {
        self.folded.insert(predicate, written);
    }

    /// Returns a proof over the program that the application wrote as a proof over the
    /// program that it read.
    pub(super) fn recover(&self, proof: &ProofDag, context: &RecoveryContext<'_>) -> ProofDag {
        context.recover_node_by_node(proof, |id, recovered| {
            let node = recovered.original().node(id);
            match &node.justification {
                Justification::Derived(instance) => {
                    let rewritten = self.rewritten.get(&instance.statement)?;
                    Some(recover_rewritten(
                        node, instance, rewritten, recovered, context,
                    ))
                }
                // A folded rule's import has no binding atoms, since the rule has no local
                // atoms, so its rows are facts of the input.
                Justification::Input => {
                    let &written = self.folded.get(&node.predicate)?;
                    Some(recover_folded(node, written, recovered, context))
                }
                Justification::LeftOut => None,
            }
        })
    }
}

/// Returns the number of positive literals before a position of a rule's body,
/// which is the index of the premise of a positive literal at that position.
fn positive_before(rule: &Rule, position: usize) -> usize {
    rule.body[..position]
        .iter()
        .filter(|literal| matches!(literal, Literal::Positive(_)))
        .count()
}

/// Returns the node of a written rule that a node derived by a rewritten rule stands for.
fn recover_rewritten(
    node: &ProofNode,
    instance: &RuleInstance,
    rewritten: &RewrittenRule,
    recovered: &mut RecoveredNodes<'_>,
    context: &RecoveryContext<'_>,
) -> ProofNode {
    let assignment = instance.assignment_by_variable();
    let Statement::Rule(rule) = context.statement(rewritten.written) else {
        unreachable!("the transformation rewrites rules only")
    };

    // A summarized aggregate lists no premises, and neither does the written rule's instance.
    let premises = if instance.premises.is_empty() {
        Vec::new()
    } else {
        rewritten
            .premises
            .iter()
            .map(|premise| match *premise {
                WrittenPremise::Kept(index) => recovered.image(instance.premises[index]),
                WrittenPremise::Remote(position) => {
                    let atom = rule.body[position]
                        .atom()
                        .expect("a remote atom is an atom");
                    recovered.add(context.input_fact(atom, &assignment))
                }
            })
            .collect()
    };

    ProofNode {
        predicate: node.predicate.clone(),
        cells: node.cells.clone(),
        justification: Justification::Derived(context.statement_instance(
            rewritten.written,
            &assignment,
            premises,
            Some(instance),
        )),
    }
}

/// Returns the node of a written rule that a row of the import it was folded into stands for.
///
/// The rule's head is the import's atom of distinct variables,
/// so the row gives each of them its value.
fn recover_folded(
    node: &ProofNode,
    written: StatementId,
    recovered: &mut RecoveredNodes<'_>,
    context: &RecoveryContext<'_>,
) -> ProofNode {
    let Statement::Rule(rule) = context.statement(written) else {
        unreachable!("the transformation folds rules only")
    };

    let assignment = rule.head[0]
        .terms
        .iter()
        .zip(&node.cells)
        .filter_map(|(term, cell)| match &term.kind {
            TermKind::Variable(variable) => Some((variable.clone(), cell.clone())),
            _ => None,
        })
        .collect();
    let premises: Vec<ProofNodeId> = rule
        .body
        .iter()
        .filter_map(|literal| match literal {
            Literal::Positive(atom) => Some(recovered.add(context.input_fact(atom, &assignment))),
            _ => None,
        })
        .collect();

    ProofNode {
        predicate: node.predicate.clone(),
        cells: node.cells.clone(),
        justification: Justification::Derived(context.statement_instance(
            written,
            &assignment,
            premises,
            None,
        )),
    }
}
