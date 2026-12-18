//! The table manager, which stores the tables of one database instance.
//!
//! A table contains rows of one arity, which are added in batches.
//! Each batch is added at a [Revision] of the table.
//! A table keeps its rows in *subtables*,
//! each of which contains the rows of one range of revisions, its *block*.
//!
//! A subtable stores its rows in *arrangements*, one [trie](Trie) per [ColumnOrder].
//! Its first arrangement is in the order in which its rows arrived,
//! which is the same for all batches of a table.
//! Arrangements in other orders are built on request, each from the closest stored one.
//! The arrangements serve as the indexes of the table.
//! A subtable also records the revision at which each of its rows was added.
//!
//! A read names a range of revisions and a column order.
//! It reads the union of the arrangements in that order of the subtables whose blocks lie
//! within the range.
//! A range must *align* with the blocks, so that no block straddles one of its ends.
//!
//! *Consolidation* merges adjacent subtables into one, so that reads cover fewer arrangements.
//! A *wall* is a revision that no merge crosses, so that a read can still start or end there.
//! The walls divide a table into *compartments*,
//! and within each compartment, a [MergePolicy] chooses the subtables to merge.

mod column_order;
mod policy;
mod revision;
mod row_revisions;
mod subtable;
mod table;

pub use column_order::ColumnOrder;
pub use policy::MergePolicy;
pub use revision::Revision;
pub use table::TableId;

use std::ops::{ControlFlow, Range};

use crate::{
    management::table::Table,
    storage::StorageValue,
    trie::{RowBuffer, Trie},
};

/// The tables of one database instance.
///
/// A table is identified by the [TableId] that [register](Self::register) returns,
/// and the id of a dropped table is not reused.
/// Every method that takes a table id panics if the id is unknown or dropped,
/// that is, if this manager did not register it or has dropped the table since.
///
/// # Example
///
/// ```
/// use nemo_physical::{
///     management::{MergePolicy, ColumnOrder, Revision, TableManager},
///     storage::StorageValue,
///     trie::RowBuffer,
/// };
///
/// let mut manager = TableManager::new();
/// let edge = manager.register("edge", 2);
///
/// // Two batches of rows, stored at revisions 1 and 2.
/// for (revision, batch) in [(1, [(1, 2), (2, 3)]), (2, [(3, 1), (2, 3)])] {
///     let mut rows = RowBuffer::new(2);
///     for (from, to) in batch {
///         rows.push_row(&[StorageValue::integer(from), StorageValue::integer(to)]);
///     }
///     manager.add_rows(edge, Revision(revision), ColumnOrder::identity(2), rows);
/// }
///
/// // A read with the second column first needs an arrangement in that order,
/// // which each of the two subtables builds.
/// let swapped = ColumnOrder::new(&[1, 0]).expect("a permutation");
/// let all = Revision(0)..Revision(3);
/// assert_eq!(manager.ensure_order(edge, all.clone(), &swapped).arrangements, 2);
/// assert_eq!(manager.tries(edge, all.clone(), &swapped).len(), 2);
///
/// // Consolidation merges the subtables into one, which keeps both orders.
/// manager.consolidate_with(edge, &[], MergePolicy::Whole);
/// assert_eq!(manager.blocks(edge), vec![Revision(1)..Revision(3)]);
/// assert_eq!(manager.row_count(edge, all.clone()), 3);
/// assert_eq!(manager.tries(edge, all, &swapped).len(), 1);
/// ```
#[derive(Debug, Default)]
pub struct TableManager {
    /// The tables, indexed by their ids, with `None` for a dropped table.
    tables: Vec<Option<Table>>,
}

/// The work of building arrangements.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ArrangementWork {
    /// The number of arrangements built.
    pub arrangements: usize,
    /// The number of rows written to build them.
    pub rows: usize,
}

impl TableManager {
    /// Creates a manager without tables.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table without rows, and returns its id.
    ///
    /// The name identifies the table in reports and diagnostics.
    pub fn register(&mut self, name: impl Into<String>, arity: usize) -> TableId {
        let id = TableId::new(self.tables.len());
        self.tables.push(Some(Table::new(name.into(), arity)));

        id
    }

    /// Returns a manager with the same tables under the same ids, without their rows.
    ///
    /// A table registered with the copy gets an id after the copied ones,
    /// the same id that this manager would give next.
    pub fn without_rows(&self) -> Self {
        let tables = self
            .tables
            .iter()
            .map(|table| {
                table
                    .as_ref()
                    .map(|table| Table::new(table.name.clone(), table.arity))
            })
            .collect();
        Self { tables }
    }

    /// Returns the table's name.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn name(&self, table: TableId) -> &str {
        &self.table(table).name
    }

    /// Returns the table's arity, its number of columns.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn arity(&self, table: TableId) -> usize {
        self.table(table).arity
    }

    /// Stores a batch of rows as a new subtable at the given revision,
    /// and returns the number of distinct rows stored.
    ///
    /// `order` is the column order of the rows.
    /// The rows need not be sorted or distinct.
    ///
    /// # Panics
    ///
    /// Panics as [add_trie](Self::add_trie) does.
    pub fn add_rows(
        &mut self,
        table: TableId,
        revision: Revision,
        order: ColumnOrder,
        rows: RowBuffer,
    ) -> usize {
        self.add_trie(table, revision, order, Trie::from_buffer(rows))
    }

    /// Stores a trie as a new subtable at the given revision,
    /// and returns the number of rows stored.
    ///
    /// `order` is the column order of the trie.
    /// An empty trie stores nothing.
    /// A batch becomes one subtable at one revision,
    /// so the tries of one batch must be [merged](Trie::merge) before they are added.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// if the order or the trie does not match the table's arity,
    /// or if the trie is nonempty and either its revision is below the end of the table's last
    /// block, or its order differs from the order of the table's earlier batches.
    pub fn add_trie(
        &mut self,
        table: TableId,
        revision: Revision,
        order: ColumnOrder,
        trie: Trie,
    ) -> usize {
        self.table_mut(table).add(revision, order, trie)
    }

    /// Builds the arrangements in the given column order
    /// that the subtables within a range lack,
    /// and returns the work done.
    ///
    /// Each arrangement is built from the closest arrangement that its subtable stores.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// if the order does not match the table's arity,
    /// or if the range does not align with the table's blocks.
    pub fn ensure_order(
        &mut self,
        table: TableId,
        range: Range<Revision>,
        order: &ColumnOrder,
    ) -> ArrangementWork {
        let work = self.table_mut(table).ensure_order(range, order);
        if work.arrangements > 0 {
            tracing::debug!(
                table = table.index(),
                arrangements = work.arrangements,
                rows = work.rows,
                "built a column order"
            );
        }

        work
    }

    /// Returns the number of distinct column orders that the table's subtables store.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn stored_orders(&self, table: TableId) -> usize {
        self.table(table).stored_orders()
    }

    /// Returns the tries in the given column order of the subtables within a range,
    /// in ascending revision order.
    ///
    /// The rows within the range are the union of the rows of the tries.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// if the range does not align with the table's blocks,
    /// or if the order was not [ensured](Self::ensure_order) over it.
    pub fn tries(&self, table: TableId, range: Range<Revision>, order: &ColumnOrder) -> Vec<&Trie> {
        let mut tries = Vec::new();
        self.tries_into(table, range, order, &mut tries);

        tries
    }

    /// Appends the tries that [tries](Self::tries) returns to `into`, and panics as it does.
    ///
    /// This lets the tries of several tables be gathered in one list.
    pub(crate) fn tries_into<'s>(
        &'s self,
        table: TableId,
        range: Range<Revision>,
        order: &ColumnOrder,
        into: &mut impl Extend<&'s Trie>,
    ) {
        self.table(table).tries_into(range, order, into);
    }

    /// Visits the rows of the tries that [tries](Self::tries) returns,
    /// starting at a position, until `visit` breaks or the rows end.
    ///
    /// `start` counts the rows of the tries one after the other,
    /// so a read in chunks can resume where it stopped.
    ///
    /// # Panics
    ///
    /// Panics as [tries](Self::tries) does.
    pub fn for_each_row_from(
        &self,
        table: TableId,
        range: Range<Revision>,
        order: &ColumnOrder,
        start: usize,
        mut visit: impl FnMut(&[StorageValue]) -> ControlFlow<()>,
    ) {
        let mut skip = start;

        for trie in self.tries(table, range, order) {
            if skip >= trie.row_count() {
                skip -= trie.row_count();
                continue;
            }

            let mut flow = ControlFlow::Continue(());
            trie.for_each_row_from(skip, |row| {
                flow = visit(row);
                flow
            });

            if flow.is_break() {
                break;
            }

            skip = 0;
        }
    }

    /// Returns the number of rows of the subtables within a range.
    ///
    /// A row that several subtables contain is counted once for each.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// or if the range does not align with the table's blocks.
    pub fn row_count(&self, table: TableId, range: Range<Revision>) -> usize {
        self.table(table).row_count(range)
    }

    /// Returns the revision at which the row was added,
    /// or `None` if the table does not contain it.
    ///
    /// If several batches added the row, the earliest revision is returned.
    /// The row's columns must be in the order in which the table's batches arrive.
    /// Consolidation keeps the revisions of the rows that it merges.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// or if the row does not match the table's arity.
    pub fn revision_of(&self, table: TableId, row: &[StorageValue]) -> Option<Revision> {
        self.table(table).revision_of(row)
    }

    /// Returns the blocks of the table's subtables, in ascending order.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn blocks(&self, table: TableId) -> Vec<Range<Revision>> {
        self.table(table).blocks().collect()
    }

    /// Returns the nearest revision at or below the given one that aligns with the table's
    /// blocks.
    ///
    /// That is the revision itself, unless it lies strictly inside a block,
    /// and the start of that block otherwise.
    /// A read that may see some rows twice can start its range there,
    /// so that its exact start need not be a wall.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn aligned_floor(&self, table: TableId, revision: Revision) -> Revision {
        self.table(table).aligned_floor(revision)
    }

    /// Returns the revision of the latest batch in the table,
    /// or `None` if the table has no rows.
    ///
    /// Consolidation leaves it unchanged,
    /// so comparing it with an earlier result tells whether rows were added since.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn last_added(&self, table: TableId) -> Option<Revision> {
        self.table(table).last_added()
    }

    /// Returns the next merge that the policy proposes,
    /// as a range of revisions for [consolidate](Self::consolidate),
    /// or `None` if it proposes none.
    ///
    /// No proposal crosses a wall.
    /// If the policy would merge in several places, the newest merge comes first.
    /// A merge changes what the policy proposes next,
    /// so each proposal is consolidated before the next one is planned,
    /// as [consolidate_with](Self::consolidate_with) does.
    /// This ends, since a proposal covers at least two subtables and merges them into one.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn plan_consolidation(
        &self,
        table: TableId,
        walls: &[Revision],
        policy: MergePolicy,
    ) -> Option<Range<Revision>> {
        self.table(table).plan_consolidation(walls, policy)
    }

    /// Merges the subtables within a range into one,
    /// and returns the number of rows of the merged subtable.
    ///
    /// The merged subtable stores every column order that all the merged subtables store,
    /// so a read finds the orders that it needed before the merge.
    /// The merge writes its rows once for each such order.
    /// The merged subtables are dropped.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// or if the range does not align with the table's blocks or contains none of them.
    pub fn consolidate(&mut self, table: TableId, range: Range<Revision>) -> usize {
        tracing::trace!(
            table = table.index(),
            from = range.start.0,
            to = range.end.0,
            "consolidating"
        );

        self.table_mut(table).consolidate(range)
    }

    /// Merges the subtables of a table as the policy proposes, until it proposes nothing,
    /// and returns the total number of rows of the subtables that the merges produced.
    ///
    /// No merge crosses a wall.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped. See [TableManager].
    pub fn consolidate_with(
        &mut self,
        table: TableId,
        walls: &[Revision],
        policy: MergePolicy,
    ) -> usize {
        let mut rewritten = 0;
        while let Some(range) = self.plan_consolidation(table, walls, policy) {
            rewritten += self.consolidate(table, range);
        }

        rewritten
    }

    /// Drops the subtables within a range,
    /// and returns the number of rows that they contained.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or dropped (see [TableManager]),
    /// or if the range does not align with the table's blocks.
    pub fn drop_rows(&mut self, table: TableId, range: Range<Revision>) -> usize {
        self.table_mut(table).drop_rows(range)
    }

    /// Drops a table with its rows.
    ///
    /// # Panics
    ///
    /// Panics if the table is unknown or already dropped. See [TableManager].
    pub fn drop_table(&mut self, table: TableId) {
        let slot = self.tables.get_mut(table.index()).and_then(Option::take);

        assert!(slot.is_some(), "unknown or dropped table id");
    }

    /// Returns the allocated bytes of the arrangements and row revisions of all tables.
    pub fn memory_bytes(&self) -> usize {
        self.tables.iter().flatten().map(Table::memory_bytes).sum()
    }

    /// Returns the table with the given id.
    ///
    /// Panics if the id is unknown or dropped.
    fn table(&self, table: TableId) -> &Table {
        self.tables
            .get(table.index())
            .and_then(Option::as_ref)
            .expect("unknown or dropped table id")
    }

    /// Returns the table with the given id, for changing it.
    ///
    /// Panics if the id is unknown or dropped.
    fn table_mut(&mut self, table: TableId) -> &mut Table {
        self.tables
            .get_mut(table.index())
            .and_then(Option::as_mut)
            .expect("unknown or dropped table id")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        storage::PayloadEncoding,
        testing::{assert_panics, int_buffer},
    };

    /// Returns the integer rows a table holds within a range, in the given order.
    fn read(
        manager: &TableManager,
        table: TableId,
        range: Range<Revision>,
        order: &ColumnOrder,
    ) -> Vec<Vec<i64>> {
        let mut rows = Vec::new();
        manager.for_each_row_from(table, range, order, 0, |row| {
            rows.push(
                row.iter()
                    .map(|value| i64::from_payload(value.payload))
                    .collect(),
            );
            ControlFlow::Continue(())
        });
        rows
    }

    /// Added rows are stored without repeats, and an empty batch stores nothing.
    #[test]
    fn added_rows_deduplicate() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 2);
        let order = ColumnOrder::identity(2);
        let range = Revision(0)..Revision(10);

        let stored = manager.add_rows(
            table,
            Revision(1),
            order.clone(),
            int_buffer(2, &[&[2, 1], &[1, 2], &[2, 1]]),
        );
        assert_eq!(stored, 2);
        assert_eq!(
            read(&manager, table, range.clone(), &order),
            vec![vec![1, 2], vec![2, 1]]
        );

        // An empty batch stores nothing.
        let stored = manager.add_rows(table, Revision(2), order, RowBuffer::new(2));
        assert_eq!(stored, 0);
        assert_eq!(manager.row_count(table, range), 2);
    }

    /// Adding rows panics for the wrong arity, an earlier revision, or another column order.
    #[test]
    fn added_rows_need_the_arity_and_a_later_revision() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 2);
        let order = ColumnOrder::identity(2);
        manager.add_rows(table, Revision(1), order.clone(), int_buffer(2, &[&[1, 2]]));

        assert_panics("arity", || {
            manager.add_rows(
                table,
                Revision(3),
                ColumnOrder::identity(1),
                int_buffer(1, &[&[9]]),
            )
        });
        assert_panics("ascending revision order", || {
            manager.add_rows(table, Revision(0), order, int_buffer(2, &[&[9, 9]]))
        });
        assert_panics("one column order", || {
            manager.add_rows(
                table,
                Revision(3),
                ColumnOrder::new(&[1, 0]).expect("a permutation"),
                int_buffer(2, &[&[9, 9]]),
            )
        });
    }

    /// Every row reports the revision at which it was first added, before and after a merge.
    #[test]
    fn rows_keep_their_revisions_through_consolidation() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 2);
        let order = ColumnOrder::identity(2);
        let batches: [&[&[i64]]; 3] = [&[&[1, 2], &[5, 5]], &[&[1, 3], &[1, 2]], &[&[0, 7]]];
        for (revision, rows) in (2..).zip(batches) {
            manager.add_rows(
                table,
                Revision(revision),
                order.clone(),
                int_buffer(2, rows),
            );
        }
        let revision_of = |manager: &TableManager, row: [i64; 2]| {
            manager.revision_of(table, &row.map(StorageValue::integer))
        };
        let expected = [
            ([1, 2], Some(Revision(2))),
            ([5, 5], Some(Revision(2))),
            ([1, 3], Some(Revision(3))),
            ([0, 7], Some(Revision(4))),
            ([7, 0], None),
        ];
        for (row, revision) in expected {
            assert_eq!(revision_of(&manager, row), revision);
        }

        // A merge keeps the revisions, and a row added twice keeps the earlier one,
        // whatever other orders the subtables store.
        let swapped = ColumnOrder::new(&[1, 0]).expect("a permutation");
        manager.ensure_order(table, Revision(0)..Revision(5), &swapped);
        manager.consolidate_with(table, &[], MergePolicy::Whole);
        assert_eq!(manager.blocks(table), vec![Revision(2)..Revision(5)]);
        for (row, revision) in expected {
            assert_eq!(revision_of(&manager, row), revision);
        }
    }

    /// Looking up a row of the wrong arity panics.
    #[test]
    fn a_looked_up_row_needs_the_tables_arity() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 2);
        manager.add_rows(
            table,
            Revision(1),
            ColumnOrder::identity(2),
            int_buffer(2, &[&[1, 2]]),
        );
        for row in [&[1][..], &[1, 2, 3]] {
            let row: Vec<StorageValue> = row.iter().copied().map(StorageValue::integer).collect();
            assert_panics("arity", || manager.revision_of(table, &row));
        }
    }

    /// A read that starts at a position inside one subtable continues into the next one.
    #[test]
    fn chunked_reads_resume_across_subtables() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 1);
        let order = ColumnOrder::identity(1);
        let blocks: [&[&[i64]]; 2] = [&[&[1], &[2]], &[&[3], &[4]]];
        for (index, rows) in blocks.iter().enumerate() {
            manager.add_rows(
                table,
                Revision(index as u64 + 1),
                order.clone(),
                int_buffer(1, rows),
            );
        }

        let mut page = Vec::new();
        manager.for_each_row_from(table, Revision(0)..Revision(3), &order, 1, |row| {
            page.push(i64::from_payload(row[0].payload));
            if page.len() == 2 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        });
        assert_eq!(page, vec![2, 3]);
    }

    /// [consolidate_with](TableManager::consolidate_with) merges until the policy proposes
    /// nothing, and no merge crosses a wall.
    #[test]
    fn consolidation_runs_until_the_policy_proposes_nothing() {
        let mut manager = TableManager::new();
        let table = manager.register("edge", 1);
        let order = ColumnOrder::identity(1);
        for (revision, value) in (1..=4).zip(1..) {
            manager.add_rows(
                table,
                Revision(revision),
                order.clone(),
                int_buffer(1, &[&[value]]),
            );
        }

        // The wall at revision 3 leaves two compartments of two rows each,
        // and each compartment is merged once.
        let rewritten = manager.consolidate_with(table, &[Revision(3)], MergePolicy::Whole);
        assert_eq!(rewritten, 4);
        assert_eq!(
            manager.blocks(table),
            vec![Revision(1)..Revision(3), Revision(3)..Revision(5)]
        );

        // Nothing is left to merge.
        let rewritten = manager.consolidate_with(table, &[Revision(3)], MergePolicy::Whole);
        assert_eq!(rewritten, 0);
    }

    /// A dropped table's id stays unknown, while the other tables keep their ids.
    #[test]
    fn dropped_tables_keep_their_ids() {
        let mut manager = TableManager::new();
        let first = manager.register("a", 1);
        let second = manager.register("b", 1);
        manager.add_rows(
            first,
            Revision(1),
            ColumnOrder::identity(1),
            int_buffer(1, &[&[1]]),
        );
        assert!(manager.memory_bytes() > 0);

        manager.drop_table(first);
        assert_panics("dropped", || manager.name(first).len());
        assert_panics("dropped", || manager.drop_table(first));
        assert_eq!(manager.name(second), "b");
        assert_eq!(manager.memory_bytes(), 0);
    }

    /// A copy without rows keeps the ids, names and arities of the tables, but not their rows.
    #[test]
    fn a_copy_without_rows_keeps_the_ids() {
        let mut manager = TableManager::new();
        let first = manager.register("a", 1);
        let second = manager.register("b", 2);
        manager.add_rows(
            second,
            Revision(1),
            ColumnOrder::identity(2),
            int_buffer(2, &[&[1, 2]]),
        );
        manager.drop_table(first);

        let mut copy = manager.without_rows();
        assert_panics("dropped", || copy.name(first).len());
        assert_eq!((copy.name(second), copy.arity(second)), ("b", 2));
        assert_eq!(copy.row_count(second, Revision(0)..Revision(2)), 0);
        // A table registered with the copy gets the id that the original would give next.
        assert_eq!(copy.register("c", 1), manager.register("c", 1));
    }
}
