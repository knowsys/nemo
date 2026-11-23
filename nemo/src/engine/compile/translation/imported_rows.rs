//! Imported rows: checking a block of rows given through
//! [import_rows](crate::engine::Engine::import_rows) against the program,
//! and encoding it for its predicate's table.

use nemo_physical::{diagnostics::Diagnostic, management::TableId, trie::RowBuffer};

use crate::engine::{
    compile::translation::{InputReader, Validator},
    imported_rows::{RowBlock, row_note},
};

impl<'a> Validator<'a> {
    /// Registers the predicate of a block of imported rows,
    /// and seeds the type analysis with the block's column types.
    ///
    /// Fails for a block with another number of columns than its predicate has.
    pub(crate) fn register_imported_rows(&mut self, block: &RowBlock) -> Result<(), Diagnostic> {
        let name = block.predicate();
        let first = |problem: Diagnostic| problem.with_note(row_note(name, block.first_row()));
        let layout = self.row_layout(name, block.arity(), None).map_err(first)?;
        let table = self
            .table_named(name.to_owned(), layout.delivered(), None)
            .map_err(first)?;
        self.seed(table, &layout.deliver(block.column_types().to_vec()));

        Ok(())
    }
}

impl InputReader<'_> {
    /// Checks the values of a block of imported rows whose predicate is
    /// [registered](Validator::register_imported_rows),
    /// and returns the predicate's table with the rows encoded for it.
    pub(crate) fn encode_imported_rows(
        &mut self,
        block: &RowBlock,
    ) -> Result<(TableId, RowBuffer), Diagnostic> {
        let name = block.predicate();
        let layout = self.validator.row_layout(name, block.arity(), None)?;
        let table = self
            .validator
            .stores
            .predicates
            .get(name)
            .expect("the block's predicate is registered")
            .table;
        self.check_imported_rows(block)?;

        let mut rows = RowBuffer::new(layout.delivered());
        let mut encoded = Vec::with_capacity(layout.delivered());
        for row in block.rows() {
            encoded.clear();
            for (kept, value) in row.iter().enumerate() {
                if layout.is_pruned(kept) {
                    continue;
                }

                let value = self
                    .validator
                    .encode_value(value.as_ref(), None)
                    .map_err(|problem| problem.with_note(row_note(name, row)))?;
                encoded.push(value);
            }

            rows.push_row(&encoded);
        }

        Ok((table, rows))
    }

    /// Checks the values of a block as the values of facts are checked.
    ///
    /// Only the columns whose type the check does not accept whole are read value by value.
    /// The first refused value in row order is reported, as for facts.
    fn check_imported_rows(&self, block: &RowBlock) -> Result<(), Diagnostic> {
        let name = block.predicate();
        let read: Vec<bool> = block
            .column_types()
            .iter()
            .enumerate()
            .map(|(column, column_type)| !self.validator.accepts_column(name, column, column_type))
            .collect();
        if !read.contains(&true) {
            return Ok(());
        }

        for row in block.rows() {
            for (position, value) in row.iter().enumerate() {
                if read[position] {
                    self.validator
                        .check_value(name, position, value.as_ref(), None)
                        .map_err(|problem| problem.with_note(row_note(name, row)))?;
                }
            }
        }

        Ok(())
    }
}
