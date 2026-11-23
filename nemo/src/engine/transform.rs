//! Program transformations: the engine's own pipeline stages,
//! which a loaded program passes through before compilation.
//!
//! The parameter stage (`parameters`) runs first, before the registered stages,
//! and replaces the program's parameters by their values.
//! The SPARQL rewrite (`sparql_rewrite`) and then the filter pushdown (`filter_pushdown`) are
//! registered by default.

pub(super) mod filter_pushdown;
pub(super) mod parameters;
pub(super) mod sparql_rewrite;
