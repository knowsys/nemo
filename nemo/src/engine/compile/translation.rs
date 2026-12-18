//! Translation: turning a program's statements into a compiled program and its input rows,
//! in two steps.
//!
//! The [Validator] checks the statements, resolves names, registers tables, encodes facts,
//! resolves imports and exports, and compiles rules. It reads no data.
//! What it establishes is a [ValidatedProgram].
//! The [InputReader] then reads the program's input by what the validation resolved:
//! the rows given through [add_rows](crate::engine::Engine::add_rows) before the program,
//! and, in the first phase of a run, the rows of the imports.
//! It checks no statement, so only the validator finds a problem in the program.
//!
//! A program is validated as it is written, in stores apart from the engine's,
//! before the transformations run over it.
//! The program that the transformations make of it is validated in the engine's stores.
//!
//! The [TermEvaluator] evaluates terms of the engine's program outside a translation,
//! as tracing does.
//!
//! The validator is in [validator], and the reader in [input].
//! The other submodules split the work by statement kind,
//! and each of them adds an `impl` block to the validator, or to the reader, or to both.

mod bindings;
mod compiler;
mod declarations;
mod evaluator;
pub(crate) mod exports;
mod facts;
mod imported_rows;
pub(crate) mod imports;
mod input;
mod options;
mod parameters;
mod rules;
mod state;
mod unvalued;
mod validator;

use nemo_physical::diagnostics::Diagnostic;

pub(crate) use self::{
    evaluator::TermEvaluator,
    input::{ImportRows, ImportsRead, InputReader, ReadingSetup, ReadingStop},
    state::TranslationState,
    validator::{ValidationPurpose, ValidationSetup, ValidationStores, Validator},
};

use crate::{
    diagnostics::TranslationError,
    engine::{
        compile::compiled::CompiledProgram,
        compile::translation::{exports::ResolvedExport, imports::ResolvedImport},
    },
    model::Span,
};

/// Returns a diagnostic for an unsupported feature, labeled if a span is given.
fn unsupported(what: &str, span: Option<Span>) -> Diagnostic {
    TranslationError::Unsupported {
        what: what.to_owned(),
    }
    .at(span)
}

/// What the validation of a program established: the compiled program,
/// and what reading the program's input takes.
///
/// Only a [validation](Validator::validate) creates one.
pub(crate) struct ValidatedProgram {
    /// The compiled program.
    pub(crate) compiled: CompiledProgram,
    /// The imports, resolved, in directive order.
    pub(crate) imports: Vec<ResolvedImport>,
    /// The exports, resolved, in directive order.
    ///
    /// A predicate that an import sizes when it is read must fit them.
    pub(crate) exports: Vec<ResolvedExport>,
}
