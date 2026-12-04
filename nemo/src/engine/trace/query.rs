//! The evaluation of the derivation-structure queries of [trace::query](crate::trace::query).
//!
//! A query describes a tree over the written program,
//! and its answer is every instance of the written rules that fits the tree,
//! over the facts that the written program derives.
//! The engine answers it with a program of its own (see [program]),
//! which it runs on its stores in place of the loaded program and undoes afterwards
//! ([run_query_program](Engine::run_query_program)).
//! The query program reads the predicates that the engine stores whole from the store,
//! and derives every other predicate again.
//!
//! A *shaped* request (`tableEntriesForTreeNodes`) gives the tree,
//! and one program computes the facts of all its nodes.
//! An *expanded* request (`treeForTable`) is grown by the server, one rule per node,
//! as long as a single rule derives the node's whole fact set.
//! The growth finds the nodes' facts, and one more program those of the listings.
//!
//! The submodules:
//!
//! - [request] validates the request into a tree over the written program.
//! - [program] writes the query program.
//! - [expand] grows the tree of an expanded request.
//! - [response] assembles the protocol types.

mod expand;
mod program;
mod request;
mod response;

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision},
    storage::StorageValue,
};

use crate::{
    engine::{
        Engine,
        staging::{PredicateReading, ReadRequest, Reading},
        trace::query::{
            expand::name,
            program::{listing_program, tree_program},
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
    let neighborhoods = neighborhoods(engine);
    let found = expand::grow(engine, &mut tree, &neighborhoods)?;

    // The growth found the facts of every node but the listings.
    let listings: Vec<usize> = (0..tree.nodes.len())
        .filter(|&node| found[node].is_none())
        .collect();
    let written = listing_program(engine, &tree, &listings);
    let reads: Vec<ReadRequest> = listings
        .iter()
        .zip(&written.facts)
        .map(|(&node, facts)| ReadRequest {
            predicate: name(facts),
            reading: Reading::Page(page(&tree, node)),
        })
        .collect();
    let mut listed = engine
        .run_query_program(written.program, &reads)?
        .into_iter();
    let readings: Vec<PredicateReading> = found
        .into_iter()
        .enumerate()
        .map(|(node, rows)| match rows {
            Some(rows) => sliced(rows, page(&tree, node)),
            None => listed.next().expect("every listing was read"),
        })
        .collect();

    arrange_for_entry_ids(engine, &tree);
    Ok(ResponseAssembly::new(engine, &tree, &readings, &neighborhoods).tree(0))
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
    let neighborhoods = neighborhoods(engine);
    let readings = answer(engine, &tree)?;
    Ok(ResponseAssembly::new(engine, &tree, &readings, &neighborhoods).flat())
}

/// Computes the facts of a tree's nodes, and returns what the response needs of them:
/// each node's number of facts and its requested slice.
fn answer(engine: &mut Engine, tree: &QueryTree) -> Result<Vec<PredicateReading>, Diagnostic> {
    let written = tree_program(engine, tree);
    let reads: Vec<ReadRequest> = written
        .facts
        .iter()
        .enumerate()
        .map(|(node, facts)| ReadRequest {
            predicate: name(facts),
            reading: Reading::Page(page(tree, node)),
        })
        .collect();
    let readings = engine.run_query_program(written.program, &reads)?;

    arrange_for_entry_ids(engine, tree);
    Ok(readings)
}

/// Returns the slice of its facts that a node asks for, which is all of them by default.
fn page(tree: &QueryTree, node: usize) -> Pagination {
    tree.nodes[node].page.unwrap_or(Pagination {
        start: 0,
        count: usize::MAX,
    })
}

/// Returns the number of facts and the slice `page` of them.
fn sliced(rows: Vec<Vec<StorageValue>>, page: Pagination) -> PredicateReading {
    let total = rows.len();
    let rows = rows.into_iter().skip(page.start).take(page.count).collect();
    PredicateReading { total, rows }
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
