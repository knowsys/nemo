//! The optimization passes, which reduce the work of loading and evaluating a program
//! without changing what its rules derive.
//!
//! Since what the rules derive stays the same, tracing does not need to reverse the passes.
//! There are two passes:
//! - *Projection pushdown* ([prune_unread_columns]) runs over the resolved statements before
//!   any rule is compiled or any import is executed.
//!   It computes the [ImportPlan](crate::engine::compile::import_plan::ImportPlan): the columns
//!   that the load of each imported predicate may leave out because no rule can observe them.
//! - *Constant folding* ([fold_constants]) runs over the compiled rules after their join
//!   orders are chosen and before stratification.
//!
//! A pruned column is still read, and still decides whether a row is well-formed,
//! so a load drops and reports the same malformed rows with pruning as without.
//! Rows that differ only in pruned columns are stored as one,
//! so a load with pruning may store fewer rows, though the rules read the same.
//!
//! [retain_import_columns](crate::engine::Engine::retain_import_columns) turns projection
//! pushdown off, so that every import keeps the columns of its source.
//! Constant folding always runs.

mod fold;
mod projection;
mod survey;

pub(crate) use self::{
    fold::fold_constants, projection::prune_unread_columns, survey::ImportSurvey,
};
