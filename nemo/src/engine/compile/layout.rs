//! How a predicate's columns map from an import source to its table.
//!
//! A column has a position among the source columns, among the kept columns,
//! and among the delivered columns (see [ColumnLayout]).
//! Each of the three positions has a type of its own,
//! so that a position of one list is never taken for a position of another.

/// Declares the type of a column position among one list of a [ColumnLayout].
macro_rules! column_position {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub(crate) struct $name(usize);

        impl $name {
            /// Returns the position as an index, counted from 0.
            pub(crate) fn index(self) -> usize {
                self.0
            }
        }
    };
}

column_position! {
    /// The position of a column among the source columns of an import, counted from 0.
    SourceColumn
}

column_position! {
    /// The position of a column among the kept columns of a predicate, counted from 0.
    ///
    /// It is the position of an argument of the predicate in the program.
    /// Only a layout gives one ([kept_columns](ColumnLayout::kept_columns)).
    KeptColumn
}

column_position! {
    /// The position of a column among the delivered columns of a predicate, counted from 0.
    ///
    /// It is the position of a column of the predicate's table.
    DeliveredColumn
}

impl SourceColumn {
    /// Returns the source column at `index`, counted from 0,
    /// such as the column that an import's column variable names.
    pub(crate) fn new(index: usize) -> Self {
        Self(index)
    }
}

impl DeliveredColumn {
    /// Returns the delivered column at `index`, counted from 0, which is a column of the
    /// predicate's table.
    pub(crate) fn new(index: usize) -> Self {
        Self(index)
    }
}

/// How the columns of an import source map to a predicate's table.
///
/// - The *source columns* are all columns of the import.
/// - A directive *keeps* the source columns whose format is not `skip`.
///   The kept columns are the predicate's columns as the program sees them,
///   the ones its rules, facts and declaration refer to.
///   Their number is the predicate's arity.
/// - The [import plan](super::import_plan::ImportPlan) *prunes* the kept columns that no rule
///   reads, and the rest are *delivered* to the table.
///   Their number is the table's width.
///
/// Positions are mapped between these lists only through a layout,
/// so that no two parts of the compilation can disagree on what a position means.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnLayout {
    /// Per source column, whether the directive keeps it.
    kept: Vec<bool>,
    /// Per kept column, whether the plan prunes it.
    pruned: Vec<bool>,
}

impl ColumnLayout {
    /// Creates a layout from the source columns that the directive keeps,
    /// and the kept columns that the plan prunes.
    ///
    /// `kept` has one flag per source column, and `pruned` one per kept column.
    /// The pruning applies only if its length is the number of kept columns.
    /// Otherwise nothing is pruned, since the predicate is used at another arity,
    /// which is an error of its own.
    pub(super) fn new(kept: Vec<bool>, pruned: Option<&[bool]>) -> Self {
        let arity = kept.iter().filter(|&&keep| keep).count();
        let pruned = match pruned {
            Some(pruned) if pruned.len() == arity => pruned.to_vec(),
            _ => vec![false; arity],
        };

        Self { kept, pruned }
    }

    /// Creates a layout of `width` source columns, all of them kept,
    /// with `pruned` as for [new](Self::new).
    pub(super) fn whole(width: usize, pruned: Option<&[bool]>) -> Self {
        Self::new(vec![true; width], pruned)
    }

    /// Returns the number of source columns.
    pub(crate) fn source_width(&self) -> usize {
        self.kept.len()
    }

    /// Returns the number of kept columns, which is the predicate's arity.
    pub(crate) fn arity(&self) -> usize {
        self.pruned.len()
    }

    /// Returns the number of delivered columns, which is the width of the predicate's table.
    pub(crate) fn delivered_width(&self) -> usize {
        self.pruned.iter().filter(|&&pruned| !pruned).count()
    }

    /// Returns the positions of the source columns, in order.
    pub(crate) fn source_columns(&self) -> impl Iterator<Item = SourceColumn> + use<> {
        (0..self.source_width()).map(SourceColumn)
    }

    /// Returns the positions of the kept columns, in order.
    pub(crate) fn kept_columns(&self) -> impl Iterator<Item = KeptColumn> + use<> {
        (0..self.arity()).map(KeptColumn)
    }

    /// Returns whether the plan prunes any column.
    pub(crate) fn prunes(&self) -> bool {
        self.pruned.contains(&true)
    }

    /// Returns whether a kept column is pruned.
    pub(crate) fn is_pruned(&self, column: KeptColumn) -> bool {
        self.pruned.get(column.0).copied().unwrap_or(false)
    }

    /// Returns the position among the delivered columns of a kept column,
    /// or `None` if it is pruned.
    pub(crate) fn delivered_position(&self, column: KeptColumn) -> Option<DeliveredColumn> {
        if self.is_pruned(column) {
            return None;
        }

        let delivered = self
            .pruned
            .iter()
            .take(column.0)
            .filter(|&&pruned| !pruned)
            .count();
        Some(DeliveredColumn(delivered))
    }

    /// Returns the position among the kept columns of a delivered column,
    /// or `None` if fewer columns are delivered.
    pub(crate) fn kept_position(&self, column: DeliveredColumn) -> Option<KeptColumn> {
        self.pruned
            .iter()
            .enumerate()
            .filter(|&(_, &pruned)| !pruned)
            .nth(column.0)
            .map(|(kept, _)| KeptColumn(kept))
    }

    /// Returns whether a source column is delivered, which means kept and not pruned.
    pub(crate) fn delivers(&self, column: SourceColumn) -> bool {
        self.delivered_source(column).is_some()
    }

    /// Returns whether the directive skips a source column.
    pub(crate) fn skips(&self, column: SourceColumn) -> bool {
        !self.kept.get(column.0).copied().unwrap_or(false)
    }

    /// Returns the position among the delivered columns of a source column,
    /// or `None` if the directive skips it or the plan prunes it.
    pub(crate) fn delivered_source(&self, column: SourceColumn) -> Option<DeliveredColumn> {
        if self.skips(column) {
            return None;
        }

        let kept = self.kept[..column.0].iter().filter(|&&keep| keep).count();
        self.delivered_position(KeptColumn(kept))
    }

    /// Returns the source columns that are delivered, in order:
    /// the source column of each delivered column.
    pub(crate) fn delivered_sources(&self) -> impl Iterator<Item = SourceColumn> + use<'_> {
        self.source_columns()
            .filter(|&column| self.delivers(column))
    }

    /// Returns, per source column, whether it is delivered.
    pub(crate) fn delivered_columns(&self) -> Vec<bool> {
        self.source_columns()
            .map(|column| self.delivers(column))
            .collect()
    }

    /// Returns a list with one item per kept column, reduced to the items of the delivered
    /// columns.
    ///
    /// A list of another length is returned unchanged,
    /// since it belongs to a use of the predicate at another arity, which is an error of its own.
    pub(crate) fn deliver<T>(&self, kept: Vec<T>) -> Vec<T> {
        if kept.len() != self.arity() {
            return kept;
        }

        kept.into_iter()
            .zip(&self.pruned)
            .filter(|(_, pruned)| !**pruned)
            .map(|(item, _)| item)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A directive's skipped columns and the plan's pruned columns combine,
    /// and positions map correctly between source, kept and delivered columns.
    #[test]
    fn skips_and_pruning_compose_over_the_source_columns() {
        // Four source columns: the directive skips the second, and the
        // plan prunes the first of the three kept.
        let layout = ColumnLayout::new(vec![true, false, true, true], Some(&[true, false, false]));
        assert_eq!(layout.source_width(), 4);
        assert_eq!(layout.arity(), 3);
        assert_eq!(layout.delivered_width(), 2);
        assert_eq!(layout.delivered_columns(), [false, false, true, true]);
        assert_eq!(layout.delivered_position(KeptColumn(0)), None);
        assert_eq!(
            layout.delivered_position(KeptColumn(2)),
            Some(DeliveredColumn(1))
        );
        assert_eq!(
            layout.kept_position(DeliveredColumn(0)),
            Some(KeptColumn(1))
        );
        assert_eq!(
            layout.kept_position(DeliveredColumn(1)),
            Some(KeptColumn(2))
        );
        assert_eq!(layout.kept_position(DeliveredColumn(2)), None);
        assert_eq!(
            layout.delivered_source(SourceColumn(3)),
            Some(DeliveredColumn(1))
        );
        assert_eq!(layout.delivered_source(SourceColumn(1)), None);
        assert_eq!(layout.deliver(vec!['a', 'b', 'c']), ['b', 'c']);
    }

    /// A pruning whose length is not the number of kept columns prunes nothing.
    #[test]
    fn pruning_at_another_width_does_not_apply() {
        let layout = ColumnLayout::whole(2, Some(&[true, false, false]));
        assert!(!layout.prunes());
        assert_eq!(layout.delivered_width(), 2);
        assert_eq!(layout.deliver(vec![1, 2, 3]), [1, 2, 3]);
    }
}
