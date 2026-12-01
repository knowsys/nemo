//! Adding rows through [import_rows](crate::engine::Engine::import_rows).

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
    value::{DataValue, Type},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::translation::{InputReader, ValidationPurpose, Validator},
        evaluate::extensional::ExtensionalOrigin,
        imported_rows::RowBlock,
        stores::Registered,
    },
};

impl Engine {
    /// Adds rows given through [import_rows](Engine::import_rows) to a predicate:
    /// as a block for the first load before one, and as a new revision after one.
    ///
    /// The predicate is an `@input` of the loaded program,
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
        let context = self.loading_context();
        let (stores, setup, reading) = self.translation_parts(ValidationPurpose::Validate, context);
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
        let grown = self.store_input([(table, rows)], revision, ExtensionalOrigin::ImportRows);
        if !grown.is_empty() {
            self.run.dirty.insert(table);
            self.run.fixpoint = false;
        }

        Ok(())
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
