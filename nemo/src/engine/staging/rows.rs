//! Adding rows through [add_rows](crate::engine::Engine::add_rows),
//! and reading them back for a rebuild of their predicate.

use std::{collections::HashMap, ops::ControlFlow, ops::Range};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
    value::{DataValue, Type},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::translation::{InputReader, ValidationPurpose, Validator},
        evaluate::extensional::ExtensionalOrigin,
        imported_rows::RowBlock,
        stores::{Registered, decode_stored},
    },
};

impl Engine {
    /// Adds rows given through [add_rows](Engine::add_rows) to a predicate:
    /// as a block for the first program before one is set, and as a new revision after.
    ///
    /// The predicate is an `@input` of the engine's program,
    /// whose columns the program was analyzed with as holding any value that the
    /// declaration allows, so the rows leave that analysis as it is.
    /// An `@input` that no rule reads gets its table with its first rows.
    pub(in crate::engine) fn admit_rows(
        &mut self,
        predicate: &str,
        rows: impl IntoIterator<Item = Vec<DataValue>>,
    ) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            let arity = self.unloaded_rows.arity(predicate);
            if let Some(block) = RowBlock::read(predicate, rows, arity)? {
                self.unloaded_rows.add(block)?;
            }

            return Ok(());
        }

        if !self.translation.inputs.contains(predicate) {
            return Err(EngineError::FactsWithoutInput {
                predicate: predicate.to_owned(),
            }
            .diagnostic());
        }
        let known = self
            .stores
            .predicates
            .get(predicate)
            .map(|known| known.table);

        // The translation checks the block's number of values against the program.
        let Some(block) = RowBlock::read(predicate, rows, self.arity_of(predicate))? else {
            return Ok(());
        };

        // The rows are checked as facts of the program are (declarations, the element types
        // that `@type` declares, encoding), against the kept translation state,
        // which registers the predicate if it has no table yet.
        // A refused call leaves the seeds and the registered predicates as they were.
        let seeds_before = known.and_then(|table| self.translation.seeds.get(&table).cloned());
        let state = std::mem::take(&mut self.translation);
        let (stores, setup, reading) = self.translation_parts(ValidationPurpose::Validate);
        let mut validator = Validator::new(stores, setup, state, Vec::new());
        let (outcome, state) = match validator.register_imported_rows(&block) {
            Ok(()) => {
                let mut reader = InputReader::new(validator, reading, HashMap::new());
                let encoded = reader.encode_imported_rows(&block);
                (encoded, reader.finish().0)
            }
            Err(problem) => (Err(problem), validator.finish().0),
        };
        self.translation = state;
        let (table, rows) = match outcome {
            Ok(encoded) => encoded,
            Err(problem) => {
                match known {
                    Some(table) => self.restore_seeds(table, seeds_before),
                    None => self.unregister_new(predicate),
                }
                return Err(problem);
            }
        };
        if let Some(loaded) = &self.loaded {
            self.assert_stored_types(&loaded.compiled.column_types, table, &rows);
        }

        let revision = Revision(self.run.step);
        self.run.step += 1;
        let grown = self.store_input([(table, rows)], revision, ExtensionalOrigin::AddRows);
        if !grown.is_empty() {
            self.run.dirty.insert(table);
            self.run.fixpoint = false;
        }

        Ok(())
    }

    /// Returns the rows added through [add_rows](Engine::add_rows) that the engine's program
    /// holds, as one block per predicate that holds any (see [added_rows_of](Self::added_rows_of)).
    pub(in crate::engine) fn held_added_rows(&mut self) -> Vec<RowBlock> {
        let stores = &self.stores;
        let mut predicates: Vec<String> = stores
            .predicates
            .iter()
            .filter(|(_, registered)| {
                stores.shared.added.contains_key(&registered.table)
                    || stores
                        .extensional
                        .get(&registered.table)
                        .into_iter()
                        .flatten()
                        .any(|block| block.origin == ExtensionalOrigin::AddRows)
            })
            .map(|(name, _)| name.clone())
            .collect();
        predicates.sort();

        self.added_rows_of(&predicates)
    }

    /// Returns the rows added through [add_rows](Engine::add_rows) that the given predicates
    /// hold, as one block per predicate that holds any:
    /// the rows of the table's blocks of added rows,
    /// and those that the table held already as rows of the program's facts or imports.
    pub(in crate::engine) fn added_rows_of(&mut self, predicates: &[String]) -> Vec<RowBlock> {
        let mut blocks = Vec::new();
        for name in predicates {
            let Some(&Registered { table, width }) = self.stores.predicates.get(name) else {
                continue;
            };
            let ranges: Vec<Range<Revision>> = self
                .stores
                .extensional
                .get(&table)
                .into_iter()
                .flatten()
                .filter(|block| block.origin == ExtensionalOrigin::AddRows)
                .map(|block| block.range.clone())
                .collect();

            let order = ColumnOrder::identity(width);
            for range in &ranges {
                self.stores
                    .manager
                    .ensure_order(table, range.clone(), &order);
            }
            let dictionary = &self.stores.dictionary;
            let decode = |row: &[StorageValue]| -> Vec<DataValue> {
                row.iter()
                    .map(|&value| decode_stored(dictionary, value).to_owned())
                    .collect()
            };
            let mut rows = Vec::new();
            for range in ranges {
                self.stores
                    .manager
                    .for_each_row_from(table, range, &order, 0, |row| {
                        rows.push(decode(row));
                        ControlFlow::Continue(())
                    });
            }
            if let Some(shared) = self.stores.shared.added.get(&table) {
                rows.extend((0..shared.len()).map(|index| decode(shared.row(index))));
            }

            let block = RowBlock::read(name, rows, None)
                .expect("added rows were read once, and read again the same way");
            blocks.extend(block);
        }

        blocks
    }

    /// Drops the rows added through [add_rows](Engine::add_rows) that a predicate holds,
    /// and returns whether it held any.
    ///
    /// The rows of the program's facts and imports that the table held only as added rows are
    /// stored anew, so no import is read again.
    /// The table is invalidated, so that the next run drops the facts derived from the rows and
    /// derives what still follows.
    pub(in crate::engine) fn drop_added_rows(&mut self, predicate: &str) -> bool {
        let Some(&Registered { table, .. }) = self.stores.predicates.get(predicate) else {
            return false;
        };

        let blocks = self.stores.extensional.remove(&table).unwrap_or_default();
        let (added, kept): (Vec<_>, Vec<_>) = blocks
            .into_iter()
            .partition(|block| block.origin == ExtensionalOrigin::AddRows);
        if !kept.is_empty() {
            self.stores.extensional.insert(table, kept);
        }
        let mut dropped = self.stores.shared.added.remove(&table).is_some();
        for block in added {
            dropped |= self.stores.manager.drop_rows(table, block.range) > 0;
        }
        if !dropped {
            return false;
        }

        if let Some(rows) = self.stores.shared.program.remove(&table) {
            let revision = Revision(self.run.step);
            let grown = self.store_input([(table, rows)], revision, ExtensionalOrigin::Load);
            if !grown.is_empty() {
                self.run.step += 1;
            }
        }
        self.run.invalidated.insert(table);
        self.run.fixpoint = false;

        true
    }

    /// Removes a predicate that a refused call registered, with its table and seeds.
    fn unregister_new(&mut self, predicate: &str) {
        if let Some(Registered { table, .. }) = self.stores.predicates.remove(predicate) {
            self.translation.seeds.remove(&table);
            self.stores.manager.drop_table(table);
        }
    }

    /// Restores a table's seeds to what they were before a refused call.
    fn restore_seeds(&mut self, table: TableId, seeds: Option<Vec<Type>>) {
        match seeds {
            Some(seeds) => {
                self.translation.seeds.insert(table, seeds);
            }
            None => {
                self.translation.seeds.remove(&table);
            }
        }
    }
}
