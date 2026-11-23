//! Imported rows: checking a block of rows given through
//! [import_rows](crate::engine::Engine::import_rows) against the program,
//! and encoding it for its predicate's table.

use nemo_physical::{diagnostics::Diagnostic, management::TableId, trie::RowBuffer};

use crate::{
    diagnostics::EngineError,
    engine::{
        compile::translation::{InputReader, Validator},
        imported_rows::{RowBlock, row_note},
    },
};

impl<'a> Validator<'a> {
    /// Registers the predicate of a block of imported rows,
    /// and seeds the type analysis with the block's column types.
    ///
    /// Fails for a predicate that the program does not declare with `@input`,
    /// and for a block with another number of columns than its predicate has.
    pub(crate) fn register_imported_rows(&mut self, block: &RowBlock) -> Result<(), Diagnostic> {
        let name = block.predicate();
        if !self.state.inputs.contains(name) {
            return Err(EngineError::RowsWithoutInput {
                predicate: name.to_owned(),
            }
            .diagnostic());
        }

        let table = self
            .table_named(name.to_owned(), block.arity(), None)
            .map_err(|problem| problem.with_note(row_note(name, block.first_row())))?;
        self.seed(table, block.column_types());

        Ok(())
    }
}

impl InputReader<'_> {
    /// Checks the values of a block of imported rows whose predicate is
    /// [registered](Validator::register_imported_rows),
    /// and returns the predicate's table with the rows encoded for it.
    ///
    /// The predicate is an `@input`, which the import passes store with every column.
    pub(crate) fn encode_imported_rows(
        &mut self,
        block: &RowBlock,
    ) -> Result<(TableId, RowBuffer), Diagnostic> {
        let name = block.predicate();
        let table = self
            .validator
            .stores
            .predicates
            .get(name)
            .expect("the block's predicate is registered")
            .table;
        self.check_imported_rows(block)?;

        let mut rows = RowBuffer::new(block.arity());
        let mut encoded = Vec::with_capacity(block.arity());
        for row in block.rows() {
            encoded.clear();
            for value in row {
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
