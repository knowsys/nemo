//! Reading a predicate's stored rows through a cursor.

use std::ops::ControlFlow;

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine, PredicateCursor, RowChunk,
        stores::{Registered, decode_stored},
    },
};

impl Engine {
    /// Opens a cursor over a predicate's stored rows, for [read_chunk](Self::read_chunk) to read.
    ///
    /// A predicate whose number of arguments only its imports give has no rows
    /// until a run reads a row of them.
    ///
    /// # Errors
    ///
    /// Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    /// [UNKNOWN_PREDICATE](crate::codes::UNKNOWN_PREDICATE) for a predicate the program does not
    /// have, and [NOT_KEPT_IN_FULL](crate::codes::NOT_KEPT_IN_FULL) for one that is not
    /// [kept in full](Self::keep_predicates), naming what is left out.
    pub fn cursor(&self, predicate: &str) -> Result<PredicateCursor, Diagnostic> {
        if self.is_unsized(predicate) {
            return Ok(PredicateCursor {
                predicate: predicate.to_owned(),
                table: None,
                range: Revision(0)..Revision(0),
                arity: 0,
                position: 0,
                rows: 0,
                blocks: Vec::new(),
            });
        }

        // A predicate kept in full has a table column for each argument.
        let Registered { table, width } = self.whole_predicate(predicate)?;
        let range = Revision(0)..Revision(self.run.step.max(1));
        let rows = self.stores.manager.row_count(table, range.clone());
        let blocks = self.stores.manager.blocks(table);

        Ok(PredicateCursor {
            predicate: predicate.to_owned(),
            table: Some(table),
            range,
            arity: width,
            position: 0,
            rows,
            blocks,
        })
    }

    /// Returns the next rows of a cursor, at most `budget` of them, as a [RowChunk].
    ///
    /// The chunk is empty once the cursor has delivered every row, and for a `budget` of 0.
    /// The cursor holds no borrow of the engine, and each read borrows the engine only while it
    /// runs.
    ///
    /// # Errors
    ///
    /// Returns [CURSOR_INVALIDATED](crate::codes::CURSOR_INVALIDATED) for a cursor whose
    /// predicate's stored rows changed after the cursor was opened,
    /// since its remaining rows would no longer match them.
    /// [is_cursor_valid](Self::is_cursor_valid) checks for this beforehand.
    pub fn read_chunk(
        &mut self,
        cursor: &mut PredicateCursor,
        budget: usize,
    ) -> Result<RowChunk, Diagnostic> {
        let mut chunk = RowChunk::new(cursor.arity);
        if cursor.is_done() || budget == 0 {
            return Ok(chunk);
        }
        if !self.is_cursor_valid(cursor) {
            return Err(EngineError::CursorInvalidated.diagnostic());
        }
        // A cursor with rows to deliver reads a table.
        let Some(table) = cursor.table else {
            return Ok(chunk);
        };

        let order = ColumnOrder::identity(cursor.arity);
        self.stores
            .manager
            .ensure_order(table, cursor.range.clone(), &order);

        // The walk enters at the cursor's position and decoding stops
        // at the budget.
        let mut decoded = Vec::with_capacity(cursor.arity);
        self.stores.manager.for_each_row_from(
            table,
            cursor.range.clone(),
            &order,
            cursor.position,
            |row| {
                decoded.clear();
                decoded.extend(
                    row.iter()
                        .map(|&value| decode_stored(&self.stores.dictionary, value).to_owned()),
                );
                chunk.push(&decoded);
                cursor.position += 1;
                if chunk.len() < budget {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            },
        );
        Ok(chunk)
    }
}
