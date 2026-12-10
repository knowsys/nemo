//! The stores of an engine: the data that it holds for the predicates.

use std::collections::HashMap;

use nemo_physical::{
    dictionary::Dictionary,
    management::{TableId, TableManager},
    storage::StorageValue,
    value::ValueRef,
};

use crate::engine::evaluate::extensional::{ExtensionalBlock, SharedRows};

/// Returns the value that a value stored in the engine's tables stands for.
///
/// # Panics
///
/// Panics if the dictionary did not encode the value, which a stored value it always did.
pub(crate) fn decode_stored(dictionary: &Dictionary, value: StorageValue) -> ValueRef<'_> {
    dictionary
        .decode(value)
        .expect("stored values decode against their dictionary")
}

/// A registered predicate: the table that stores it, and the table's width.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Registered {
    /// The table that stores the predicate's rows.
    pub(crate) table: TableId,
    /// The table's number of columns, which are the delivered columns of the predicate
    /// (see [ColumnLayout](crate::engine::compile::layout::ColumnLayout)).
    ///
    /// It is less than the predicate's arity if the load prunes columns.
    pub(crate) width: usize,
}

/// Returns the resolved name of the predicate that is registered with a table, if one is.
pub(crate) fn predicate_of(
    predicates: &HashMap<String, Registered>,
    table: TableId,
) -> Option<&str> {
    predicates
        .iter()
        .find(|(_, registered)| registered.table == table)
        .map(|(name, _)| name.as_str())
}

/// The stores of an engine.
#[derive(Debug, Default)]
pub(in crate::engine) struct Stores {
    /// The table manager, which stores the tables of the predicates.
    pub(in crate::engine) manager: TableManager,
    /// The dictionary, which encodes the stored values.
    pub(in crate::engine) dictionary: Dictionary,
    /// The registered predicates by resolved name, each with its table
    /// and its number of columns.
    pub(in crate::engine) predicates: HashMap<String, Registered>,
    /// Per table, its extensional blocks in ascending order.
    pub(in crate::engine) extensional: HashMap<TableId, Vec<ExtensionalBlock>>,
    /// The input rows that a table holds for both origins.
    pub(in crate::engine) shared: SharedRows,
}
