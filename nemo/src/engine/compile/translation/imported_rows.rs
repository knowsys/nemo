//! Imported rows: checking a block of rows given through
//! [add_rows](crate::engine::Engine::add_rows) against the program,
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
            let problem = EngineError::FactsWithoutInput {
                predicate: name.to_owned(),
            }
            .diagnostic();
            return Err(self.state.scope.missing(problem));
        }

        let table = self
            .table_named(name.to_owned(), block.arity(), None)
            .map_err(|problem| problem.with_note(row_note(name, block.first_row())))?;
        self.seed(table, block.column_types());

        Ok(())
    }

    /// Reports, in a check, the first value of each block of given rows that the program does
    /// not allow.
    ///
    /// A block that the program refuses as a whole was reported when it was registered.
    pub(crate) fn report_imported_values(&mut self) {
        for block in self.setup.imported {
            if !self.is_registered(block) {
                continue;
            }

            if let Err(problem) = self.check_imported_rows(block) {
                self.stores.report(problem);
            }
        }
    }

    /// Returns whether a block of given rows was [registered](Self::register_imported_rows),
    /// which the program refuses as a whole otherwise.
    pub(crate) fn is_registered(&self, block: &RowBlock) -> bool {
        let name = block.predicate();
        self.state.inputs.contains(name)
            && self
                .stores
                .predicates
                .get(name)
                .is_some_and(|registered| registered.width == block.arity())
    }

    /// Checks the values of a block whose predicate is
    /// [registered](Self::register_imported_rows) as the values of facts are checked.
    ///
    /// Only the columns whose type the check does not accept whole are read value by value.
    /// The first refused value in row order is reported, as for facts.
    pub(super) fn check_imported_rows(&self, block: &RowBlock) -> Result<(), Diagnostic> {
        let name = block.predicate();
        let read: Vec<bool> = block
            .column_types()
            .iter()
            .enumerate()
            .map(|(column, column_type)| !self.accepts_column(name, column, column_type))
            .collect();
        if !read.contains(&true) {
            return Ok(());
        }

        for row in block.rows() {
            for (position, value) in row.iter().enumerate() {
                if read[position] {
                    self.check_value(name, position, value.as_ref(), None)
                        .map_err(|problem| problem.with_note(row_note(name, row)))?;
                }
            }
        }

        Ok(())
    }
}

impl InputReader<'_> {
    /// Checks the values of a block of imported rows whose predicate is
    /// [registered](Validator::register_imported_rows),
    /// and returns the predicate's table with the rows encoded for it.
    ///
    /// The predicate is an `@input`, which is stored with every column.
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
        self.validator.check_imported_rows(block)?;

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
}
