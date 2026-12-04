//! Program transformations: the engine's own pipeline stages,
//! which a loaded program passes through before compilation.
//!
//! The parameter stage (`parameters`) runs first, before the registered stages,
//! and replaces the program's parameters by their values.
//! Constant folding (`fold`) follows it, also before the registered stages.
//! The registered stages are, by default, the removal of what no output needs (`unused`),
//! the SPARQL rewrite (`sparql_rewrite`), and the filter pushdown (`filter_pushdown`).

pub(super) mod filter_pushdown;
pub(super) mod fold;
pub(super) mod parameters;
pub(super) mod sparql_rewrite;
pub(super) mod unused;
pub(super) mod uses;
