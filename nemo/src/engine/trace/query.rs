//! The evaluation of the derivation-structure queries of [trace::query](crate::trace::query).
//!
//! A query describes a tree over the written program,
//! and its answer is the part of the run's derivations that fits the tree.
//! The engine finds the derivations with the proof search of a [trace](Engine::trace)
//! (see [derivations]), so a query reads only the facts that the run stored.
//!
//! A *shaped* request (`tableEntriesForTreeNodes`) gives the tree,
//! and the derivations are compared with its shape (see [fitting]).
//! An *expanded* request (`treeForTable`) gets its tree from the server,
//! which shapes it after the derivations of the selected facts (see [expand]).
//!
//! The submodules:
//!
//! - [request] validates the request into a tree over the written program.
//! - [derivations] traces facts.
//! - [fitting] answers a shaped request.
//! - [expand] shapes the tree of an expanded request.
//! - [facts] holds the facts of a node, and reads the stored facts of a predicate.
//! - [response] assembles the protocol types.

mod derivations;
mod expand;
mod facts;
mod fitting;
mod request;
mod response;

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision},
};

use crate::{
    engine::{
        Engine,
        trace::query::{
            facts::{FactPage, NodeFacts, stored_page},
            request::{QueryTree, neighborhoods},
            response::ResponseAssembly,
        },
    },
    trace::query::{
        NodeResponse, Pagination, TableEntriesForTreeNodesQuery, TreeForTableQuery,
        TreeForTableResponse,
    },
};

/// The largest depth of a server-side expansion.
///
/// The derivations of a recursive program can be arbitrarily deep.
const MAX_DEPTH: usize = 32;

/// The largest number of nodes of a server-side expansion.
///
/// A node with two recursive premises doubles the tree on every level,
/// so the depth bound alone allows exponentially many nodes.
const MAX_NODES: usize = 1024;

/// The largest number of facts of a root that a query traces,
/// counted from the start of the root's slice for a shaped request.
///
/// Every one of them takes time and memory.
const MAX_TRACED: usize = 1_000;

/// Answers a `treeForTable` query against an engine at the fixpoint.
pub(crate) fn tree_for_table(
    engine: &mut Engine,
    query: TreeForTableQuery,
) -> Result<TreeForTableResponse, Diagnostic> {
    let TreeForTableQuery {
        predicate,
        table_entries,
    } = query;

    let mut tree = QueryTree::root(engine, predicate, table_entries.as_ref())?;
    let facts = expand::grow(engine, &mut tree)?;
    let pages = pages(engine, &tree, &facts);
    let neighborhoods = neighborhoods(engine);
    Ok(ResponseAssembly::new(engine, &tree, &pages, &neighborhoods).tree(0))
}

/// Answers a `tableEntriesForTreeNodes` query against an engine at the fixpoint.
pub(crate) fn table_entries_for_tree_nodes(
    engine: &mut Engine,
    query: TableEntriesForTreeNodesQuery,
) -> Result<Vec<NodeResponse>, Diagnostic> {
    let TableEntriesForTreeNodesQuery {
        predicate,
        table_entries,
        child_information,
    } = query;

    let mut tree = QueryTree::root(engine, predicate, table_entries.as_ref())?;
    if let Some(expansion) = &child_information {
        tree.shape(engine, 0, expansion)?;
    }
    let facts = fitting::fitting_facts(engine, &tree)?;
    let pages = pages(engine, &tree, &facts);
    let neighborhoods = neighborhoods(engine);
    Ok(ResponseAssembly::new(engine, &tree, &pages, &neighborhoods).flat())
}

/// Returns the requested slice of each node's facts, by node.
///
/// `facts` has the facts that the derivations give a node,
/// or `None` for a node whose facts are the stored ones of its predicate.
/// The tables of the nodes' predicates are arranged for the entry ids of the facts
/// (see [arrange_for_entry_ids]).
fn pages(engine: &mut Engine, tree: &QueryTree, facts: &[Option<NodeFacts>]) -> Vec<FactPage> {
    let pages = tree
        .nodes
        .iter()
        .zip(facts)
        .enumerate()
        .map(|(index, (node, facts))| {
            let page = page(tree, index);
            match facts {
                Some(facts) => facts.page(page),
                None => stored_page(engine, &node.predicate, node.selection.as_deref(), page),
            }
        })
        .collect();

    arrange_for_entry_ids(engine, tree);
    pages
}

/// Returns the slice of its facts that a node asks for, which is all of them by default.
fn page(tree: &QueryTree, node: usize) -> Pagination {
    tree.nodes[node].page.unwrap_or(Pagination {
        start: 0,
        count: usize::MAX,
    })
}

/// Arranges the tables of the stored predicates of a tree's nodes in the order that entry ids
/// count in, so that the response finds the entry ids of the nodes' facts.
fn arrange_for_entry_ids(engine: &mut Engine, tree: &QueryTree) {
    let now = Revision(engine.run.step.max(1));
    for node in &tree.nodes {
        if let Some(registered) = engine.entry_id_table(&node.predicate) {
            engine.stores.manager.ensure_order(
                registered.table,
                Revision(0)..now,
                &ColumnOrder::identity(registered.width),
            );
        }
    }
}
