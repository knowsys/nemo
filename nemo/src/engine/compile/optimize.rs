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
//! What is left out is never read.
//! A pruned column's cells are never parsed or checked against the declaration.
//! A row whose only malformed or undeclared value is in a pruned column is therefore stored
//! (and derived from), where a load without pruning would have dropped and reported it.
//! The rows the rules read are the same, but error counts and warnings may differ.
//!
//! [retain_imports](crate::engine::Engine::retain_imports) turns projection pushdown off,
//! for tables that must be stored as their files contain them.
//! Constant folding always runs.

mod fold;
mod projection;
mod survey;

pub(crate) use self::{
    fold::fold_constants, projection::prune_unread_columns, survey::ImportSurvey,
};
