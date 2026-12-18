//! The check, in debug builds, that every value stored in a table lies within the types that
//! the type analysis inferred for its columns.
//!
//! The engine relies on the analysis's proof that every write fits the declarations,
//! so a stored value outside the inferred types is a bug in the analysis.
//! Debug builds check every stored block against the inferred types,
//! so that every test that stores rows also tests the analysis.

use nemo_physical::{
    management::TableId,
    storage::StorageValue,
    trie::{RowBuffer, Trie},
    value::ReferencedTypes,
};

use crate::engine::Engine;

impl Engine {
    /// Panics, in a debug build, if a block of rows about to be stored in a table contains a
    /// value outside the table's column types.
    ///
    /// `types` contains the inferred column types, and what they refer to.
    /// A table without column types, such as a scratch table, is not checked.
    /// A release build checks nothing.
    pub(in crate::engine) fn assert_stored_types(
        &self,
        types: &ReferencedTypes,
        table: TableId,
        rows: &RowBuffer,
    ) {
        if !cfg!(debug_assertions) {
            return;
        }

        for index in 0..rows.len() {
            self.assert_stored_row(types, table, rows.row(index));
        }
    }

    /// Panics as [assert_stored_types](Self::assert_stored_types) does, for the rows of a trie.
    pub(in crate::engine) fn assert_stored_trie(
        &self,
        types: &ReferencedTypes,
        table: TableId,
        trie: &Trie,
    ) {
        if !cfg!(debug_assertions) {
            return;
        }

        trie.for_each_row(|row| self.assert_stored_row(types, table, row));
    }

    /// Panics if one row about to be stored in a table contains a value outside its column
    /// types.
    fn assert_stored_row(
        &self,
        referenced: &ReferencedTypes,
        table: TableId,
        row: &[StorageValue],
    ) {
        let Some(types) = referenced.columns_of(table) else {
            return;
        };

        for (column, (&stored, inferred)) in row.iter().zip(types).enumerate() {
            let value = self
                .stores
                .dictionary
                .decode(stored)
                .expect("a stored value decodes");
            assert!(
                inferred.admits(value, referenced),
                "the analysis inferred {inferred:?} for column {column} of {table:?}, \
                 but {value:?} is stored there"
            );
        }
    }
}
