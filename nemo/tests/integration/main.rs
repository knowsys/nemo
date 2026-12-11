//! The engine through its public API: one module per subject, sharing
//! the helpers of [common].
//!
//! The tests that read the engine's private parts are unit tests,
//! in `src/engine/tests` under the same module names.
//!
//! The corpus of test programs runs in a binary of its own
//! (`testcases.rs`), whose harness registers one test per program.

mod common;

mod aggregates;
mod checking;
mod consolidation;
mod diagnostics;
mod documentation;
mod errors;
mod grammar;
mod imported_rows;
mod imports;
mod io;
mod keep;
mod large_programs;
mod methods;
mod modules;
mod multistage;
mod parameters;
mod recursive_types;
mod rules;
mod settings;
mod sparql;
mod structures;
mod term_syntax;
mod tracing;
mod transformations;
mod type_names;
mod types;
mod values;
mod written_types;
