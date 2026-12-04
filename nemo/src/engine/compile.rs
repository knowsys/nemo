//! Compilation: turning a program's statements into the [compiled program](compiled).
//!
//! - [translation] turns the statements into stored rows and compiled rules.
//! - [layout] describes how an import's source columns map to its predicate's table.
//! - [optimize] has the optimization pass, and [types] the type analysis.
//! - [order] and [strata] choose the rules' join orders and strata.
//! - [hidden] names what the engine adds to a program.

pub(super) mod compiled;
pub(super) mod layout;
pub(super) mod optimize;
pub(super) mod order;
pub(super) mod strata;
pub(super) mod translation;
pub(super) mod types;
