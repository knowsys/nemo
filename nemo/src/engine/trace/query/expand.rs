//! Server-side expansion of a `treeForTable` request.
//!
//! The tree takes its shape from the derivations of the selected facts,
//! as a [trace](crate::engine::Engine::trace) finds them:
//! one derivation per fact, whose premises were all derived before the fact.
//! They are followed for as many levels as the tree may have.
//! A node is expanded if one written rule derived all of its facts through one head atom.
//! The rule's positive literals become its children,
//! and the premises of these derivations decide how each child is expanded in turn.
//! So the shape ends at facts that the program states or imports,
//! at a node whose facts were derived by different rules,
//! and at the bounds on depth and size.
//! It also ends below a head atom with an aggregate:
//! a derivation has one match of the aggregate's group, and the children list every match.
//!
//! The derivations give the shape only.
//! The facts of the nodes are those that the shaped tree has as a shaped request,
//! so a node can have facts of other derivations that fit the same shape.
//!
//! The root's facts are those that it selects, or every fact of its predicate.
//! A root with more than [MAX_TRACED] of them is not expanded, since each is traced.
//! Neither is a root with a fact that has no derivation to follow:
//! one of a predicate that is not kept in full, or one whose trace finds none.

use std::{collections::VecDeque, ops::ControlFlow};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
};

use crate::{
    engine::{
        Engine,
        trace::{
            proof::{WrittenProof, proof_of_rows},
            query::{
                MAX_DEPTH, MAX_NODES,
                request::{QueryTree, WrittenHead, positive_literals},
            },
        },
    },
    model::{Rule, Statement, TermKind, VariableKind, Walk},
    pipeline::{Justification, ProofDag, ProofNode, ProofNodeId, RuleInstance},
};

/// The largest number of facts of a root whose derivations shape its tree.
///
/// Every one of them is traced, which takes time and memory for each.
const MAX_TRACED: usize = 10_000;

/// A node of the tree that is still to be expanded.
struct PendingNode {
    /// The node's index in the tree.
    node: usize,
    /// The facts whose derivations decide the node's expansion.
    facts: Vec<ProofNodeId>,
}

/// The written rule that derived the facts of a node.
struct DerivingRule {
    /// The rule's statement and the head atom that the facts are instances of.
    head: WrittenHead,
    /// The rule.
    rule: Rule,
}

/// Expands a tree that has its root only, by the derivations of the root's facts.
pub(super) fn grow(engine: &mut Engine, tree: &mut QueryTree) -> Result<(), Diagnostic> {
    let root = &tree.nodes[0];
    let Ok(registered) = engine.whole_predicate(&root.predicate) else {
        return Ok(());
    };

    let mut rows = match &root.selection {
        Some(selection) => selection.clone(),
        None => first_rows(engine, registered.table, MAX_TRACED + 1),
    };
    rows.retain(|row| {
        let stored = engine.stores.manager.revision_of(registered.table, row);
        stored.is_some()
    });
    if rows.len() > MAX_TRACED {
        return Ok(());
    }

    let WrittenProof { proof, requested } =
        proof_of_rows(engine, registered.table, &rows, MAX_DEPTH)?;
    let Some(facts) = requested.into_iter().collect::<Option<Vec<ProofNodeId>>>() else {
        return Ok(());
    };

    // The nodes are expanded level by level, so that the bound on the size leaves out the
    // deepest ones.
    let mut pending = VecDeque::from([PendingNode { node: 0, facts }]);
    while let Some(PendingNode { node, mut facts }) = pending.pop_front() {
        if tree.nodes.len() >= MAX_NODES {
            break;
        }
        if tree.nodes[node].address.len() >= MAX_DEPTH {
            continue;
        }

        facts.sort_unstable();
        facts.dedup();
        let predicate = &tree.nodes[node].predicate;
        let Some(DerivingRule { head, rule }) = deriving_rule(engine, predicate, &proof, &facts)
        else {
            continue;
        };

        let children = tree.expand(engine, node, head, &rule, &[])?;
        if rule.head[head.head].any_term(|term| matches!(term.kind, TermKind::Aggregate(_))) {
            continue;
        }

        let positives = positive_literals(&rule).len();
        for (position, child) in children.into_iter().take(positives).enumerate() {
            let premises = facts
                .iter()
                .filter_map(|&fact| premise(&proof, fact, position))
                .collect();
            pending.push_back(PendingNode {
                node: child,
                facts: premises,
            });
        }
    }

    Ok(())
}

/// Returns the first `limit` stored rows of a table, or all of them if it has fewer.
fn first_rows(engine: &mut Engine, table: TableId, limit: usize) -> Vec<Vec<StorageValue>> {
    let manager = &mut engine.stores.manager;
    let identity = ColumnOrder::identity(manager.arity(table));
    let range = Revision(0)..Revision(engine.run.step.max(1));
    manager.ensure_order(table, range.clone(), &identity);

    let mut rows = Vec::new();
    manager.for_each_row_from(table, range, &identity, 0, |row| {
        rows.push(row.to_vec());
        if rows.len() < limit {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    });

    rows
}

/// Returns the written rule that derived all the given facts of a predicate through one
/// head atom, or `None` if no single rule and head atom derived them.
///
/// There is none for facts that the program states or imports,
/// and for facts that an import with a `where` clause fetched.
fn deriving_rule(
    engine: &Engine,
    predicate: &str,
    proof: &ProofDag,
    facts: &[ProofNodeId],
) -> Option<DerivingRule> {
    let mut derived_by: Option<DerivingRule> = None;
    for &fact in facts {
        let fact = proof.node(fact);
        let Justification::Derived(instance) = &fact.justification else {
            return None;
        };
        let Statement::Rule(rule) = engine.pipeline().statement(instance.statement) else {
            return None;
        };

        let head = WrittenHead {
            statement: instance.statement,
            head: head_atom(engine, rule, predicate, fact, instance)?,
        };
        match &derived_by {
            Some(known) if known.head != head => return None,
            Some(_) => {}
            None => {
                derived_by = Some(DerivingRule {
                    head,
                    rule: rule.clone(),
                });
            }
        }
    }

    derived_by
}

/// Returns the index of the head atom over a predicate that a fact is an instance of
/// under the instance that derived it.
///
/// A head atom fits if each of its terms that is a variable of the body has the fact's value.
fn head_atom(
    engine: &Engine,
    rule: &Rule,
    predicate: &str,
    fact: &ProofNode,
    instance: &RuleInstance,
) -> Option<usize> {
    let assignment = instance.assignment_by_variable();
    rule.head.iter().position(|atom| {
        if engine.translation.resolve(&atom.predicate).as_deref() != Some(predicate) {
            return false;
        }

        let terms = engine.translation.positional(atom);
        terms
            .iter()
            .zip(&fact.cells)
            .all(|(term, cell)| match &term.kind {
                TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                    assignment.get(variable).is_none_or(|value| value == cell)
                }
                _ => true,
            })
    })
}

/// Returns the premise of a derived fact at the positive literal with the given index.
fn premise(proof: &ProofDag, fact: ProofNodeId, position: usize) -> Option<ProofNodeId> {
    match &proof.node(fact).justification {
        Justification::Derived(instance) => instance.premises.get(position).copied(),
        Justification::Input | Justification::LeftOut => None,
    }
}
