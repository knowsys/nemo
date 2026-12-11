//! The extensional blocks of a table: the revision ranges that hold input facts rather than
//! derived ones.
//!
//! Consolidation never merges these blocks with derived rows,
//! so that exactly the derived rows can be dropped,
//! when new input facts or a change of the program invalidate them
//! ([drop_invalidated](Engine::drop_invalidated)),
//! or when [discard_derived_facts](Engine::discard_derived_facts) drops them all.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    ops::Range,
};

use nemo_physical::{
    management::{Revision, TableId},
    trie::RowBuffer,
};

use crate::{
    engine::{
        Engine,
        compile::compiled::{self, CompiledProgram},
    },
    telemetry::EngineEvent,
};

/// The origin of a block of extensional rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ExtensionalOrigin {
    /// The program's own facts and imports, which a rebuild of their predicate reproduces from
    /// the statements.
    Load,
    /// The rows added through [add_rows](Engine::add_rows),
    /// which a rebuild of their predicate takes from the old table.
    AddRows,
}

/// The input rows that a table holds for both origins, in a block of one of them,
/// since a table holds each row once.
///
/// A table records the rows that it holds for the other origin too,
/// so that dropping the blocks of one origin keeps the rows that the other has.
#[derive(Debug, Default)]
pub(crate) struct SharedRows {
    /// Per table, the rows added through [add_rows](Engine::add_rows) that the table held
    /// already as rows of the program's facts or imports.
    ///
    /// A rebuild of the table's predicate stores them anew with the other rows added to it.
    pub(crate) added: HashMap<TableId, RowBuffer>,
    /// Per table, the rows of the program's facts and imports that the table held already as
    /// rows added through [add_rows](Engine::add_rows).
    ///
    /// [discard_added_rows](Engine::discard_added_rows) stores them anew when it drops the rows
    /// added to the predicate.
    pub(crate) program: HashMap<TableId, RowBuffer>,
}

impl SharedRows {
    /// Records rows of `origin` that a table held already as rows of the other origin.
    pub(crate) fn record(&mut self, table: TableId, origin: ExtensionalOrigin, rows: RowBuffer) {
        let record = match origin {
            ExtensionalOrigin::Load => &mut self.program,
            ExtensionalOrigin::AddRows => &mut self.added,
        };
        match record.entry(table) {
            Entry::Vacant(entry) => {
                entry.insert(rows);
            }
            Entry::Occupied(mut entry) => {
                let held = entry.get_mut();
                for index in 0..rows.len() {
                    held.push_row(rows.row(index));
                }
            }
        }
    }

    /// Forgets the records of a table that is dropped.
    pub(crate) fn forget(&mut self, table: TableId) {
        self.added.remove(&table);
        self.program.remove(&table);
    }
}

/// One block of extensional rows among a table's revisions.
///
/// The boundaries of these blocks are walls of every consolidation
/// (revisions that no merge crosses),
/// so extensional rows never merge with derived ones,
/// and dropping the derived rows of a table drops whole revision ranges.
#[derive(Debug, Clone)]
pub(crate) struct ExtensionalBlock {
    /// The revisions it covers.
    pub(crate) range: Range<Revision>,
    /// Where the rows came from.
    pub(crate) origin: ExtensionalOrigin,
}

/// Where the new rows of a growing table come from,
/// as [drop_invalidated](Engine::drop_invalidated) finds them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GrowthSource {
    /// The new matches of one rule alone, by its index.
    Rule(usize),
    /// Input facts, a new rule, or several rules.
    Mixed,
}

impl GrowthSource {
    /// Records that the rule at `index` derives new rows into `table`,
    /// and returns whether this changes where the table's new rows come from.
    fn record(grown: &mut HashMap<TableId, Self>, table: TableId, index: usize) -> bool {
        match grown.entry(table) {
            Entry::Vacant(entry) => {
                entry.insert(Self::Rule(index));
                true
            }
            Entry::Occupied(mut entry) => match *entry.get() {
                Self::Rule(other) if other != index => {
                    entry.insert(Self::Mixed);
                    true
                }
                Self::Rule(_) | Self::Mixed => false,
            },
        }
    }
}

impl Engine {
    /// Drops the derived rows that new input facts may invalidate, before a run continues.
    ///
    /// After input facts are added,
    /// derived facts that depend on them through negation, aggregation or the test of an
    /// existential head may no longer be derivable, so they are dropped and derived again.
    /// The tables that gained input facts are those the engine marked since the last run,
    /// and this clears the marks.
    /// So does a loading method that changed the rules deriving a table:
    /// the table is dropped from the start, and so are its derived rows.
    /// The rules to reset are found by a fixpoint over the rules:
    ///
    /// - A table *grows* if it gained input facts,
    ///   or if a positive body atom of a rule with the table as head reads a growing table,
    ///   since reasoning will derive new rows into it.
    /// - A rule is *reset* if a negated atom, or any body atom of an aggregating rule,
    ///   reads a growing or dropped table
    ///   (exactly the dependencies that stratification calls negative).
    ///   A rule with an existential head that was applied before is reset
    ///   if a table of that head grows through input facts, a new rule or another rule,
    ///   since the new rows may satisfy the head for a match that the rule gave nulls.
    ///   The rule's own new matches do not reset it.
    ///   It is also reset if any body atom reads a dropped table
    ///   (its old conclusions may depend on removed rows),
    ///   or if one of its head tables was dropped (its rows must be derived again).
    /// - Resetting a rule whose conclusions may be invalid drops the derived rows of its head
    ///   tables.
    ///   A rule reset only to derive a dropped head again keeps the rows of its head tables,
    ///   since deriving the same rows twice is harmless.
    ///   A rule that calls a nondeterministic function (such as `RAND()`) is an exception,
    ///   and so is a rule with an existential variable, whose test can find dropped rows
    ///   of its existential head missing and make new nulls.
    ///   Running such a rule again would add new values beside the old rows,
    ///   so the derived rows of its head tables are dropped too.
    ///
    /// The warnings about the fetches that gave a dropped table rows go with them.
    /// A reset rule starts over, as if it had never been applied.
    /// The application log loses the applications of each rule whose head tables were all
    /// dropped, since none of the rows that they wrote is stored any more.
    /// New input facts alone drop no row of a program without negation, aggregation or
    /// existential heads.
    pub(super) fn drop_invalidated(&mut self, program: &CompiledProgram) {
        if self.run.dirty.is_empty() && self.run.invalidated.is_empty() {
            return;
        }

        let mut grown: HashMap<TableId, GrowthSource> = std::mem::take(&mut self.run.dirty)
            .into_iter()
            .map(|table| (table, GrowthSource::Mixed))
            .collect();
        let mut reset = vec![false; program.rules.len()];
        let mut dropped: HashSet<TableId> = std::mem::take(&mut self.run.invalidated);
        let last_applied = &self.run.last_applied;
        loop {
            let mut changed = false;
            for (index, rule) in program.rules.iter().enumerate() {
                if rule.body.iter().any(|atom| grown.contains_key(&atom.table)) {
                    for table in Self::head_tables(rule) {
                        changed |= GrowthSource::record(&mut grown, table, index);
                    }
                }
                if reset[index] {
                    continue;
                }

                let restrained = rule.existential.as_ref().is_some_and(|existential| {
                    last_applied.get(index).is_some_and(|&step| step > 0)
                        && existential.inserts.iter().any(|insert| {
                            grown
                                .get(&insert.table)
                                .is_some_and(|&source| source != GrowthSource::Rule(index))
                        })
                });

                let grows_or_dropped =
                    |table: &TableId| grown.contains_key(table) || dropped.contains(table);
                let invalidated = rule
                    .negated
                    .iter()
                    .any(|atom| grows_or_dropped(&atom.table))
                    || (rule.aggregate.is_some()
                        && rule.body.iter().any(|atom| grows_or_dropped(&atom.table)))
                    || rule.body.iter().any(|atom| dropped.contains(&atom.table))
                    || restrained;
                let owes = Self::head_tables(rule).any(|table| dropped.contains(&table));
                if !invalidated && !owes {
                    continue;
                }

                reset[index] = true;
                changed = true;
                if invalidated || rule.nondeterministic || rule.existential.is_some() {
                    for table in Self::head_tables(rule) {
                        dropped.insert(table);
                    }
                }
            }

            if !changed {
                break;
            }
        }

        if dropped.is_empty() && !reset.contains(&true) {
            return;
        }

        let mut removed = 0usize;
        for &table in &dropped {
            removed += self.drop_derived(table);
        }
        self.reports
            .drop_run_reports(|table| dropped.contains(&table));

        for (last_applied, flag) in self.run.last_applied.iter_mut().zip(&reset) {
            if *flag {
                *last_applied = 0;
            }
        }

        // A rule that keeps the rows of one head table keeps its applications,
        // which may have written them.
        self.run.applications.retain(|logged| {
            program
                .rules
                .get(logged.rule as usize)
                .is_none_or(|rule| !Self::head_tables(rule).all(|table| dropped.contains(&table)))
        });

        if self.settings.telemetry.enabled() {
            self.settings.telemetry.record(&EngineEvent::Invalidated {
                tables: dropped.len() as u64,
                rows: removed as u64,
            });
        }

        tracing::debug!(
            tables = dropped.len(),
            rows = removed,
            "invalidated derived rows"
        );
    }

    /// Drops a table's derived rows, which are the rows of every revision outside its
    /// extensional blocks, and returns the number of rows removed.
    ///
    /// The blocks' boundaries were walls of every consolidation,
    /// so no stored block crosses them.
    pub(crate) fn drop_derived(&mut self, table: TableId) -> usize {
        let end = Revision(self.run.step.max(1));
        let mut removed = 0;
        let mut cursor = Revision(0);
        let blocks: Vec<Range<Revision>> = self
            .stores
            .extensional
            .get(&table)
            .into_iter()
            .flatten()
            .map(|block| block.range.clone())
            .collect();
        for block in blocks {
            if block.start > cursor {
                removed += self.stores.manager.drop_rows(table, cursor..block.start);
            }

            cursor = block.end;
        }

        if end > cursor {
            removed += self.stores.manager.drop_rows(table, cursor..end);
        }

        removed
    }

    /// Drops the derived rows of every registered predicate with the warnings about the fetches
    /// that gave rows, and forgets what the runs derived,
    /// so that the next run applies every rule from the start.
    pub(in crate::engine) fn drop_every_derived(&mut self) {
        let tables: Vec<TableId> = self
            .stores
            .predicates
            .values()
            .map(|registered| registered.table)
            .collect();
        let mut removed = 0usize;
        for &table in &tables {
            removed += self.drop_derived(table);
        }
        self.reports.drop_run_reports(|_| true);

        let rules = self.run.last_applied.len();
        self.run.forget_derivations();
        self.run.last_applied.resize(rules, 0);

        tracing::debug!(
            tables = tables.len(),
            rows = removed,
            "discarded derived rows"
        );
    }

    /// Records that the given revision of a table contains input rows of the given origin.
    ///
    /// The revision joins the table's last block if it directly follows that block and has
    /// the same origin.
    pub(crate) fn record_extensional(
        &mut self,
        table: TableId,
        revision: Revision,
        origin: ExtensionalOrigin,
    ) {
        let next = Revision(revision.0 + 1);
        let blocks = self.stores.extensional.entry(table).or_default();
        if let Some(last) = blocks.last_mut()
            && last.range.end == revision
            && last.origin == origin
        {
            last.range.end = next;
            return;
        }

        blocks.push(ExtensionalBlock {
            range: revision..next,
            origin,
        });
    }

    /// Returns the tables of a rule's heads:
    /// the ordinary heads, the aggregate head, and the atoms that the existential heads insert.
    pub(crate) fn head_tables(rule: &compiled::CompiledRule) -> impl Iterator<Item = TableId> + '_ {
        rule.heads
            .iter()
            .map(|head| head.table)
            .chain(rule.aggregate.iter().map(|aggregate| aggregate.table))
            .chain(
                rule.existential
                    .iter()
                    .flat_map(|existential| existential.inserts.iter().map(|insert| insert.table)),
            )
    }

    /// Returns the tables that a rule reads: those of its positive and its negated body atoms.
    pub(crate) fn read_tables(rule: &compiled::CompiledRule) -> impl Iterator<Item = TableId> + '_ {
        let positive = rule.body.iter().map(|atom| atom.table);
        positive.chain(rule.negated.iter().map(|atom| atom.table))
    }
}
