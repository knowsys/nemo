//! Translation: turning a program's statements into a compiled program and its input rows,
//! in two steps.
//!
//! The [Validator] checks the statements, resolves names, registers tables, encodes facts,
//! resolves imports and exports, and compiles rules. It reads no data.
//! What it establishes is a [ValidatedProgram].
//! The [InputReader] then takes over from the validator, and reads the program's input by
//! the validated program: the rows of its imports.
//! It checks no statement, so only the validator finds a problem in the program.
//!
//! A program is validated as it is written, in stores apart from the engine's,
//! before the pipeline stages run over it.
//! The program that the stages make of it is validated in the engine's stores,
//! and its input is read.
//!
//! The [TermEvaluator] evaluates terms of the loaded program outside a translation,
//! as tracing does.
//!
//! The validator is in [validator], and the reader in [input].
//! The other submodules split the work by statement kind,
//! and each of them adds an `impl` block to the validator, or to the reader, or to both.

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
    input::{InputReader, ReadingSetup},
    state::TranslationState,
    validator::{ValidationPurpose, ValidationSetup, ValidationStores, Validator},
};

use crate::{
    diagnostics::TranslationError,
    engine::{
        compile::compiled::CompiledProgram, compile::import_plan::Instability,
        compile::translation::imports::ResolvedImport, remote::ResourceRequest,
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

/// How the validation of a program ended, if it found no error.
pub(crate) enum Validation {
    /// The program is valid.
    Valid(Box<ValidatedProgram>),
    /// The program cannot be stored beside what is stored:
    /// these stored imports do not cover what it reads of them.
    ///
    /// The import plan finds them before any statement is translated.
    Unstable(Vec<Instability>),
}

/// What the validation of a program established: the compiled program,
/// and what reading the program's input takes.
///
/// Only a [validation](Validator::validate) creates one, and an [InputReader] reads by it.
pub(crate) struct ValidatedProgram {
    /// The compiled program.
    pub(crate) compiled: CompiledProgram,
    /// The imports, resolved, in directive order.
    imports: Vec<ResolvedImport>,
    /// The predicates of the unsized imports that the validation marked open.
    opened: Vec<String>,
}

impl ValidatedProgram {
    /// Returns the requests for the remote resources that the program's imports read,
    /// in directive order.
    pub(crate) fn requests(&self) -> Vec<ResourceRequest> {
        self.imports
            .iter()
            .filter_map(|import| import.request.clone())
            .collect()
    }
}
