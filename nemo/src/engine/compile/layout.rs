//! How the columns of an import source map to its predicate's table.
//!
//! A column has a position among the source columns, among the kept columns,
//! and among the delivered columns (see [ColumnLayout]).
//! The positions among the source and the delivered columns have a type each,
//! so that a position of one list is never taken for a position of the other.

use nemo_io::selection::RowSelection;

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

/// How the columns of an import source map to its predicate's table.
///
/// - The *source columns* are all columns of the import.
/// - A directive *keeps* the source columns whose format is not `skip`.
///   The kept columns are the columns of the written import's predicate.
///   Their number is the layout's arity.
/// - The import may only check some of the kept columns, which it then *prunes*
///   (see [ImportDirective::checked_only](crate::model::ImportDirective::checked_only)),
///   and the rest are *delivered* to the table.
///   Their number is the table's width,
///   which is the number of arguments of the predicate that the import loads into.
///
/// Positions are mapped between these lists only through a layout,
/// so that no two parts of the compilation can disagree on what a position means.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ColumnLayout {
    /// Per source column, whether the directive keeps it.
    kept: Vec<bool>,
    /// Per kept column, whether the import prunes it.
    pruned: Vec<bool>,
}

impl ColumnLayout {
    /// Creates a layout from the source columns that the directive keeps,
    /// and the kept columns that the import prunes.
    ///
    /// `kept` has one flag per source column, and `pruned` one per kept column.
    /// The pruning applies only if its length is the number of kept columns.
    /// Otherwise nothing is pruned, since the import has another number of columns than the
    /// one that the pruning was made for, which is an error of its own.
    pub(super) fn new(kept: Vec<bool>, pruned: Option<&[bool]>) -> Self {
        let arity = kept.iter().filter(|&&keep| keep).count();
        let pruned = match pruned {
            Some(pruned) if pruned.len() == arity => pruned.to_vec(),
            _ => vec![false; arity],
        };

        Self { kept, pruned }
    }

    /// Returns the number of source columns.
    pub(crate) fn source_width(&self) -> usize {
        self.kept.len()
    }

    /// Returns the number of kept columns.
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

    /// Returns the selection of a load under the layout: its delivered columns,
    /// or `None` for them if every source column is delivered, and no condition.
    pub(crate) fn selection(&self) -> RowSelection {
        RowSelection {
            columns: (self.delivered_width() != self.source_width())
                .then(|| self.delivered_columns()),
            condition: None,
        }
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
    /// or `None` if the directive skips it or the import prunes it.
    pub(crate) fn delivered_source(&self, column: SourceColumn) -> Option<DeliveredColumn> {
        if self.skips(column) {
            return None;
        }

        // The position among the kept columns, which is delivered unless it is pruned.
        let kept = self.kept[..column.0].iter().filter(|&&keep| keep).count();
        if self.pruned.get(kept).copied().unwrap_or(false) {
            return None;
        }

        let delivered = self.pruned[..kept]
            .iter()
            .filter(|&&pruned| !pruned)
            .count();
        Some(DeliveredColumn(delivered))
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
    /// since it belongs to another number of columns, which is an error of its own.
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

    /// A directive's skipped columns and the import's pruned columns combine,
    /// and positions map correctly between source, kept and delivered columns.
    #[test]
    fn skips_and_pruning_compose_over_the_source_columns() {
        // Four source columns: the directive skips the second, and the
        // import prunes the first of the three kept.
        let layout = ColumnLayout::new(vec![true, false, true, true], Some(&[true, false, false]));
        assert_eq!(layout.source_width(), 4);
        assert_eq!(layout.arity(), 3);
        assert_eq!(layout.delivered_width(), 2);
        assert_eq!(layout.delivered_columns(), [false, false, true, true]);
        assert_eq!(layout.delivered_source(SourceColumn(0)), None);
        assert_eq!(layout.delivered_source(SourceColumn(1)), None);
        assert_eq!(
            layout.delivered_source(SourceColumn(2)),
            Some(DeliveredColumn(0))
        );
        assert_eq!(
            layout.delivered_source(SourceColumn(3)),
            Some(DeliveredColumn(1))
        );
        assert_eq!(
            layout.delivered_sources().collect::<Vec<_>>(),
            [SourceColumn(2), SourceColumn(3)]
        );
        assert_eq!(layout.deliver(vec!['a', 'b', 'c']), ['b', 'c']);
    }

    /// A pruning whose length is not the number of kept columns prunes nothing.
    #[test]
    fn pruning_at_another_width_does_not_apply() {
        let layout = ColumnLayout::new(vec![true; 2], Some(&[true, false, false]));
        assert_eq!(layout.delivered_columns(), [true, true]);
        assert_eq!(layout.delivered_width(), 2);
        assert_eq!(layout.deliver(vec![1, 2, 3]), [1, 2, 3]);
    }
}
