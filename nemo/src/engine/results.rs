//! Reading stored facts back: the program's [predicates], and paged access to their stored rows.
//!
//! [cursor](crate::engine::Engine::cursor) opens a [PredicateCursor],
//! and [read_rows](crate::engine::Engine::read_rows) advances it
//! by one bounded, owned [RowChunk] at a time.
//! The cursor holds no borrow of the engine, since each read borrows the engine only while it
//! runs.
//! So the cursor can be kept as plain data where Rust borrows cannot be held,
//! such as in bindings to other languages,
//! and memory stays bounded by the limit of a read rather than the predicate's size.

pub(super) mod export;
pub(super) mod predicates;
pub(super) mod rows;

use std::ops::Range;

use nemo_physical::{
    management::{Revision, TableId},
    value::DataValue,
};

/// A cursor over one predicate's stored rows, in storage order.
///
/// A cursor is plain data, which holds no borrow of the engine.
/// The rows that a cursor reads are fixed when it is opened.
/// A read fails for a cursor whose predicate changed after the cursor was opened,
/// since its remaining rows would no longer match the predicate's rows.
///
/// # Example
///
/// ```
/// use nemo::{engine::Engine, model::Program};
///
/// let (program, _) = Program::parse("n(1) . n(2) . n(3) . n(4) . n(5) .");
/// let mut engine = Engine::new();
/// engine.set_program(program).expect("the program is set");
/// engine.reason()?;
///
/// let mut cursor = engine.cursor("n")?;
/// let mut read = 0;
/// while !cursor.is_done() {
///     let chunk = engine.read_rows(&mut cursor, 2)?;
///     assert!(chunk.len() <= 2);
///     read += chunk.len();
/// }
/// assert_eq!(read, 5);
/// # Ok::<(), nemo::diagnostics::Diagnostic>(())
/// ```
#[derive(Debug, Clone)]
pub struct PredicateCursor {
    /// The predicate read, by resolved name.
    pub(crate) predicate: String,
    /// The table read, or `None` for a predicate whose number of arguments only its imports
    /// give, which has no table until a run reads a row of them.
    pub(crate) table: Option<TableId>,
    /// The revision range, fixed when the cursor is opened.
    pub(crate) range: Range<Revision>,
    /// The number of columns per row.
    pub(crate) arity: usize,
    /// The number of rows that the cursor has passed: those delivered and those skipped.
    pub(crate) position: usize,
    /// The number of rows when the cursor was opened, which detects a change of the table.
    pub(crate) rows: usize,
    /// The table's revision blocks when the cursor was opened,
    /// which also detect a change of the table.
    ///
    /// A position counts rows block by block,
    /// and a consolidation or a drop can number them anew without changing the count.
    pub(crate) blocks: Vec<Range<Revision>>,
}

impl PredicateCursor {
    /// The default number of rows per read.
    pub const DEFAULT_LIMIT: usize = 1 << 16;

    /// Returns the number of rows that the cursor has passed: those delivered and those skipped.
    pub fn position(&self) -> usize {
        self.position
    }

    /// Returns the number of rows that the cursor has not passed yet.
    pub fn remaining(&self) -> usize {
        self.rows - self.position
    }

    /// Returns whether the cursor has passed every row.
    pub fn is_done(&self) -> bool {
        self.position >= self.rows
    }

    /// Moves the cursor past the next `rows` rows without reading them,
    /// or past all that are left if they are fewer.
    ///
    /// The next [read_rows](crate::engine::Engine::read_rows) goes straight to the row after
    /// them, however many rows were skipped, so a caller can read any range of the rows.
    pub fn skip(&mut self, rows: usize) {
        self.position = self.position.saturating_add(rows).min(self.rows);
    }
}

/// One bounded portion of a predicate's rows, as owned values stored column-major.
///
/// Columnar formats such as Arrow and dataframes expect rows this way.
///
/// # Example
///
/// ```
/// use nemo::{engine::Engine, model::Program, values::DataValue};
///
/// let (program, _) = Program::parse("pair(1, 2) . pair(3, 4) .");
/// let mut engine = Engine::new();
/// engine.set_program(program).expect("the program is set");
/// engine.reason()?;
///
/// let mut cursor = engine.cursor("pair")?;
/// let chunk = engine.read_rows(&mut cursor, 100)?;
/// assert_eq!((chunk.len(), chunk.arity()), (2, 2));
/// assert!(chunk.column(0).contains(&DataValue::integer(3)));
/// assert!(chunk.rows().all(|row| row.len() == 2));
/// # Ok::<(), nemo::diagnostics::Diagnostic>(())
/// ```
#[derive(Debug, Clone)]
pub struct RowChunk {
    /// The columns, each with one value per row.
    columns: Vec<Vec<DataValue>>,
    /// The number of rows, stored apart from the columns so that a chunk of a nullary
    /// predicate (without columns) counts its row.
    rows: usize,
}

impl RowChunk {
    /// Creates an empty chunk of the given arity.
    pub(crate) fn new(arity: usize) -> Self {
        Self {
            columns: vec![Vec::new(); arity],
            rows: 0,
        }
    }

    /// Appends one decoded row, with one value per column.
    pub(crate) fn push(&mut self, values: &[DataValue]) {
        for (column, value) in self.columns.iter_mut().zip(values) {
            column.push(value.clone());
        }

        self.rows += 1;
    }

    /// Returns the number of rows.
    pub fn len(&self) -> usize {
        self.rows
    }

    /// Returns whether the chunk has no rows.
    pub fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Returns the number of columns.
    pub fn arity(&self) -> usize {
        self.columns.len()
    }

    /// Returns the values of one column, one per row.
    ///
    /// # Panics
    ///
    /// Panics if `index` is not below the [arity](Self::arity).
    pub fn column(&self, index: usize) -> &[DataValue] {
        &self.columns[index]
    }

    /// Returns one row, gathered across the columns.
    ///
    /// # Panics
    ///
    /// Panics if `index` is not below the number of rows ([len](Self::len)),
    /// unless the chunk has no columns.
    pub fn row(&self, index: usize) -> Vec<DataValue> {
        self.columns
            .iter()
            .map(|column| column[index].clone())
            .collect()
    }

    /// Returns the rows in order.
    ///
    /// Each row is gathered across the columns,
    /// so code that works with columns should use [column](Self::column) instead.
    pub fn rows(&self) -> impl Iterator<Item = Vec<DataValue>> + '_ {
        (0..self.rows).map(|index| self.row(index))
    }
}
