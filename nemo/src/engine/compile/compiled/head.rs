//! Compiled head atoms, and the existential head of a rule with existential variables.

use nemo_physical::{management::TableId, value::DataValue};

use crate::engine::compile::compiled::VariableId;

/// One head atom: the table that receives the rule's rows, and the column of each position.
#[derive(Debug)]
pub(crate) struct HeadAtom {
    /// The predicate's table.
    pub(crate) table: TableId,
    /// The rule column at each position.
    ///
    /// The columns are distinct, since a variable written again becomes a computed copy.
    pub(crate) columns: Vec<VariableId>,
}

/// The existential head of a rule with `!`-variables: its head atoms that have one,
/// evaluated by the restricted chase.
///
/// The *frontier tuple* of a body match is its values for the universal variables of these
/// atoms.
/// A frontier tuple is *satisfied* if some values for the existential variables make every
/// one of the atoms hold in the stored tables.
/// For an unsatisfied tuple, each existential variable gets a fresh null,
/// and the [inserts](Self::inserts) are instantiated with these nulls.
///
/// The head atoms without existential variables are no part of it.
/// They are ordinary [HeadAtom]s of the rule, which receive a row for every new body match,
/// whether its frontier tuple is satisfied or not.
/// A frontier tuple is tested against the tables as stored before the application,
/// so the rows that these atoms receive in the same application do not satisfy it.
#[derive(Debug)]
pub(crate) struct ExistentialHead {
    /// The rule columns of the universal variables of the [inserts](Self::inserts),
    /// in order of first mention.
    pub(crate) frontier: Vec<VariableId>,
    /// The number of distinct existential variables,
    /// which are numbered in order of first mention.
    pub(crate) existentials: usize,
    /// The head atoms with existential variables.
    /// They are tested together for whether a frontier tuple is satisfied,
    /// and instantiated for each unsatisfied one.
    pub(crate) inserts: Vec<ExistentialAtom>,
}

/// One atom of the existential head, over frontier columns, existential variables and
/// constants.
#[derive(Debug, Clone)]
pub(crate) struct ExistentialAtom {
    /// The predicate's table.
    pub(crate) table: TableId,
    /// The term at each column.
    pub(crate) columns: Vec<ExistentialTerm>,
}

/// One column of an existential head atom.
#[derive(Debug, Clone)]
pub(crate) enum ExistentialTerm {
    /// A frontier column, by its index in [frontier](ExistentialHead::frontier).
    Frontier(usize),
    /// An existential variable, by its number.
    Existential(usize),
    /// A constant.
    Constant(DataValue),
}
