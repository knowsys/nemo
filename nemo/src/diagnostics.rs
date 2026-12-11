//! The diagnostics that the engine's public API reports.
//!
//! The diagnostic types of [`nemo_physical`] and [`nemo_io`] are re-exported here,
//! so that a dependency on this crate suffices to handle them.
//! The codes are constants in [codes](crate::codes),
//! and [codes::REGISTRY](crate::codes::REGISTRY) documents every code an engine reports.
//! [render] renders diagnostics as text for people,
//! and [Utf16Lines] gives the place of a span by line and UTF-16 code unit.
//!
//! ```
//! use nemo::diagnostics::{Diagnostic, SourceId, Severity, Span};
//!
//! let here = Span { file: SourceId::new(0), start: 3, end: 4 };
//! let report = Diagnostic::error(nemo::codes::EXPECTED, "expected a term")
//!     .with_label(here, "here");
//! assert_eq!(report.severity(), Severity::Error);
//! ```
//!
//! Many diagnostics have one of two fields:
//! - the [resource](AboutResource) that a problem of an import or export is about;
//! - the [predicate](AboutPredicate) that a problem is about.

// Within the crate, problems are declared as kinds.
// Each stage has one enum of kinds,
// and each variant is a kind with the data that its message needs.
// Every diagnostic is built from a kind.

pub(crate) mod engine;
pub(crate) mod modules;
pub(crate) mod parse;
pub mod render;
pub(crate) mod trace;
pub(crate) mod translation;
pub(crate) mod types;
mod utf16_lines;

pub use nemo_io::AboutResource;
pub use nemo_physical::diagnostics::{
    Code, CodeEntry, Diagnostic, DiagnosticKind, Field, Label, Location, Registry, Severity,
    SourceId, Span,
};

pub use self::utf16_lines::Utf16Lines;

pub(crate) use self::{
    engine::EngineError, modules::ModuleError, parse::ParseError, trace::TraceError,
    translation::TranslationError, types::TypeError,
};

/// Returns `problem`, which says that a program is missing something that a statement could
/// give it, such as the definition of a name, the facts without which a rule can never fire,
/// or the declaration that shows that a value fits.
///
/// In an [incomplete](crate::model::Program::incomplete) program,
/// a statement that did not parse may give it, and the parse reported that statement.
/// The problem is then marked as one that a reported problem may cause,
/// and does not become a report.
/// A problem that is known to hold whichever statements the program gets is not passed here.
pub(crate) fn missing(problem: Diagnostic, incomplete: bool) -> Diagnostic {
    if incomplete {
        problem.with_reported_cause()
    } else {
        problem
    }
}

/// The name of the diagnostic field that names the predicate a problem is about.
const PREDICATE: &str = "predicate";

/// Diagnostics that name the predicate they are about.
///
/// The predicate is the diagnostic's field `predicate`.
/// Either the diagnostic's kind declares that field,
/// or [with_predicate](Self::with_predicate) adds it, for example to a diagnostic of a lower
/// layer.
pub trait AboutPredicate: Sized {
    /// Names the predicate the problem is about.
    fn with_predicate(self, predicate: impl Into<String>) -> Self;

    /// Returns the predicate the problem is about, or `None` if none is named.
    fn predicate(&self) -> Option<&str>;
}

impl AboutPredicate for Diagnostic {
    fn with_predicate(self, predicate: impl Into<String>) -> Self {
        self.with_field(PREDICATE, predicate)
    }

    fn predicate(&self) -> Option<&str> {
        self.field(PREDICATE)
    }
}
