//! The facts of a query's nodes: those that its derivations give a node,
//! and those that the engine stores of a predicate.

use std::{collections::HashSet, ops::ControlFlow};

use nemo_physical::{
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
    value::DataValue,
};

use crate::{
    engine::{Engine, stores::decode_stored},
    pipeline::ProofCell,
    trace::query::Pagination,
};

/// The slice of a node's facts that a query asks for.
#[derive(Debug, Default)]
pub(super) struct FactPage {
    /// The position of the first fact among the node's facts.
    pub(super) start: usize,
    /// The facts, each with its columns.
    pub(super) facts: Vec<Vec<ProofCell>>,
    /// Whether the engine can hold facts of the node that `facts` does not show (see
    /// [PageInfo::more_entries_exist](crate::trace::query::PageInfo::more_entries_exist)).
    pub(super) more: bool,
}

/// The facts of a node, in the order in which they were found.
#[derive(Debug, Clone, Default)]
pub(super) struct NodeFacts {
    /// The facts, each once.
    facts: Vec<Vec<ProofCell>>,
    /// The same facts as a set, by which `add` tells whether the node has a fact.
    known: HashSet<Vec<ProofCell>>,
    /// Whether the engine can hold facts of the node that were not added:
    /// the query reached a bound, or found no proof for a fact or a match.
    cut: bool,
}

impl NodeFacts {
    /// Adds a fact, and returns whether the node did not have it.
    pub(super) fn add(&mut self, fact: Vec<ProofCell>) -> bool {
        let new = self.known.insert(fact.clone());
        if new {
            self.facts.push(fact);
        }

        new
    }

    /// Notes that the engine can hold facts of the node that were not added.
    pub(super) fn cut(&mut self) {
        self.cut = true;
    }

    /// Returns whether the engine can hold facts of the node that were not added.
    pub(super) fn is_cut(&self) -> bool {
        self.cut
    }

    /// Returns whether the node has facts beyond a slice.
    pub(super) fn exceeds(&self, page: Pagination) -> bool {
        self.facts.len() > page.start.saturating_add(page.count)
    }

    /// Returns a slice of the facts.
    pub(super) fn page(&self, page: Pagination) -> FactPage {
        let facts = self.facts.iter().skip(page.start).take(page.count);

        FactPage {
            start: page.start,
            facts: facts.cloned().collect(),
            more: self.cut || self.exceeds(page),
        }
    }
}

/// The stored rows of a predicate, in their table's order.
#[derive(Debug, Clone, Copy)]
pub(super) struct StoredFacts {
    /// The table.
    table: TableId,
    /// The predicate's number of columns.
    width: usize,
}

impl StoredFacts {
    /// Returns the stored rows of a predicate, given by its resolved name,
    /// or `None` if the engine has no table with every argument of the predicate
    /// (see [stored_facts_table](Engine::stored_facts_table)).
    ///
    /// It arranges the table in the order in which the rows are read.
    pub(super) fn of(engine: &mut Engine, predicate: &str) -> Option<Self> {
        let registered = engine.stored_facts_table(predicate)?;
        let stored = Self {
            table: registered.table,
            width: registered.width,
        };
        let manager = &mut engine.stores.manager;
        let now = Revision(engine.run.step.max(1));
        manager.ensure_order(stored.table, Revision(0)..now, &stored.order());

        Some(stored)
    }

    /// Returns the table.
    pub(super) fn table(&self) -> TableId {
        self.table
    }

    /// Returns at most `count` rows, from the one at position `start` on.
    pub(super) fn rows(
        &self,
        engine: &Engine,
        start: usize,
        count: usize,
    ) -> Vec<Vec<StorageValue>> {
        let mut rows = Vec::new();
        if count == 0 {
            return rows;
        }

        let now = Revision(engine.run.step.max(1));
        let range = Revision(0)..now;
        engine
            .stores
            .manager
            .for_each_row_from(self.table, range, &self.order(), start, |row| {
                rows.push(row.to_vec());
                if rows.len() < count {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            });
        rows
    }

    /// Returns the rows among `selected` that the table stores, each once,
    /// in the order of their stored values.
    pub(super) fn selected(
        &self,
        engine: &Engine,
        selected: &[Vec<DataValue>],
    ) -> Vec<Vec<StorageValue>> {
        let mut rows: Vec<Vec<StorageValue>> = selected
            .iter()
            .filter_map(|fact| {
                fact.iter()
                    .map(|value| engine.stores.dictionary.probe(value.as_ref()))
                    .collect()
            })
            .filter(|row: &Vec<StorageValue>| {
                let manager = &engine.stores.manager;
                manager.revision_of(self.table, row).is_some()
            })
            .collect();
        rows.sort_unstable();
        rows.dedup();

        rows
    }

    /// Returns the number of rows.
    fn count(&self, engine: &Engine) -> usize {
        let now = Revision(engine.run.step.max(1));
        engine
            .stores
            .manager
            .row_count(self.table, Revision(0)..now)
    }

    /// Returns the order of the table's columns in which its rows are read.
    fn order(&self) -> ColumnOrder {
        ColumnOrder::identity(self.width)
    }
}

/// Returns a slice of the stored facts of a predicate, given by its resolved name,
/// restricted to the `selected` ones if given.
///
/// The slice has no facts of a predicate whose facts the engine stores without one of their
/// arguments, and says that the predicate can have more.
pub(super) fn stored_page(
    engine: &mut Engine,
    predicate: &str,
    selected: Option<&[Vec<DataValue>]>,
    page: Pagination,
) -> FactPage {
    let Some(stored) = StoredFacts::of(engine, predicate) else {
        return FactPage {
            start: page.start,
            facts: Vec::new(),
            more: engine.stores_without_an_argument(predicate),
        };
    };

    let (rows, total) = match selected {
        Some(selected) => {
            let rows = stored.selected(engine, selected);
            let total = rows.len();
            let slice = rows.into_iter().skip(page.start).take(page.count);
            (slice.collect(), total)
        }
        None => (
            stored.rows(engine, page.start, page.count),
            stored.count(engine),
        ),
    };
    let more = page.start.saturating_add(rows.len()) < total;
    let facts = rows.iter().map(|row| decoded(engine, row)).collect();

    FactPage {
        start: page.start,
        facts,
        more,
    }
}

/// Returns a stored row with its values decoded.
fn decoded(engine: &Engine, row: &[StorageValue]) -> Vec<ProofCell> {
    row.iter()
        .map(|&value| ProofCell::value(decode_stored(&engine.stores.dictionary, value).to_owned()))
        .collect()
}
