//! Server-side expansion of a `treeForTable` request.
//!
//! The tree follows the derivations of the selected facts.
//! A fact has the one derivation that a [trace](crate::engine::Engine::trace) finds for it,
//! whose premises were all derived before the fact.
//! A fact of a head atom with an aggregate has one derivation for each match of its group.
//! A node is expanded if one written rule derived all of its facts through one head atom.
//! The rule's positive literals become its children, which have the premises of these
//! derivations as their facts, and are expanded in turn.
//! So the tree ends at facts that the program states or imports,
//! at a node whose facts were derived by different rules,
//! and at the bounds on depth and size.

use std::collections::VecDeque;

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    engine::{
        Engine,
        trace::query::{
            MAX_DEPTH, MAX_NODES, MAX_TRACED,
            derivations::{Derivations, ProvenFact},
            facts::{NodeFacts, StoredFacts},
            request::{QueryTree, WrittenHead},
        },
    },
    model::Statement,
};

/// A node of the tree that is still to be expanded.
struct PendingNode {
    /// The node's index in the tree.
    node: usize,
    /// The node's facts, whose derivations decide its expansion.
    facts: Vec<ProvenFact>,
    /// Whether the engine can hold facts of the node that `facts` lacks.
    cut: bool,
}

/// Expands a tree that has its root only, by the derivations of the root's facts,
/// and returns the facts of each node, by node.
///
/// The root's facts are those that it selects, or every fact of its predicate.
/// The root is not expanded if it has more than [MAX_TRACED] facts, since each is traced,
/// if the run did not store the facts of its predicate with every argument,
/// or if one of its facts has no proof.
/// The result is `None` for the root and for a node that lists a negated literal's predicate:
/// the facts of both are the stored ones of their predicates.
pub(super) fn grow(
    engine: &mut Engine,
    tree: &mut QueryTree,
) -> Result<Vec<Option<NodeFacts>>, Diagnostic> {
    let mut node_facts: Vec<Option<NodeFacts>> = vec![None];
    let root = &tree.nodes[0];
    let Some(stored) = StoredFacts::of(engine, &root.predicate) else {
        return Ok(node_facts);
    };
    let rows = match &root.selection {
        Some(selection) => stored.selected(engine, selection),
        None => stored.rows(engine, 0, MAX_TRACED + 1),
    };
    if rows.len() > MAX_TRACED {
        return Ok(node_facts);
    }

    let mut derivations = Derivations::default();
    let traced = derivations.trace(engine, stored.table(), &rows)?;
    let Some(facts) = traced.into_iter().collect::<Option<Vec<ProvenFact>>>() else {
        return Ok(node_facts);
    };

    // The nodes are expanded level by level, so that the bound on the size leaves out the
    // deepest ones.
    let mut pending = VecDeque::from([PendingNode {
        node: 0,
        facts,
        cut: false,
    }]);
    while let Some(PendingNode { node, facts, cut }) = pending.pop_front() {
        if tree.nodes.len() >= MAX_NODES {
            break;
        }
        if tree.nodes[node].address.len() >= MAX_DEPTH {
            continue;
        }

        let Some(head) = deriving_head(engine, &derivations, &facts) else {
            continue;
        };
        let Statement::Rule(rule) = engine.pipeline().statement(head.statement).clone() else {
            unreachable!("a rule derives the facts of a head atom")
        };

        let mut derived = Vec::new();
        let mut cut = cut;
        for &fact in &facts {
            let fact_derivations = derivations.of(engine, fact, head)?;
            derived.extend(fact_derivations.per_derivation);
            cut |= fact_derivations.cut;
        }

        tree.expand(engine, node, head, &rule, &[])?;
        node_facts.resize_with(tree.nodes.len(), || None);
        for (position, &child) in tree.premise_children(node).iter().enumerate() {
            let mut listed = NodeFacts::default();
            let premises: Vec<ProvenFact> = derived
                .iter()
                .filter_map(|&fact| derivations.premise(fact, position))
                .filter(|&premise| listed.add(derivations.cells(engine, premise)))
                .collect();
            if cut {
                listed.cut();
            }

            node_facts[child] = Some(listed);
            pending.push_back(PendingNode {
                node: child,
                facts: premises,
                cut,
            });
        }
    }

    Ok(node_facts)
}

/// Returns the written rule and the head atom that derived all the given facts,
/// or `None` if no single rule and head atom derived them.
///
/// There is none for facts that the program states or imports,
/// and for facts that an import with a `where` clause fetched.
fn deriving_head(
    engine: &Engine,
    derivations: &Derivations,
    facts: &[ProvenFact],
) -> Option<WrittenHead> {
    let mut heads = facts
        .iter()
        .map(|&fact| derivations.deriving_head(engine, fact));
    let first = heads.next()??;

    heads.all(|head| head == Some(first)).then_some(first)
}
