//! What a check reports.

use nemo_physical::diagnostics::Diagnostic;

use super::InferredTypes;

/// What [check_program](crate::engine::Engine::check_program) reports for a program:
/// the problems it found, and the types that the type analysis inferred.
#[derive(Debug, Clone, Default)]
pub struct CheckReport {
    /// What the check reported, warnings included.
    diagnostics: Vec<Diagnostic>,
    /// The types that the type analysis inferred, if the check got that far.
    types: Option<InferredTypes>,
}

impl CheckReport {
    /// Creates a report.
    pub(crate) fn new(diagnostics: Vec<Diagnostic>, types: Option<InferredTypes>) -> Self {
        Self { diagnostics, types }
    }

    /// Returns what the check reported, warnings included.
    pub fn diagnostics(&self) -> &[Diagnostic] {
        &self.diagnostics
    }

    /// Returns what the check reported, warnings included, without the types.
    pub fn into_diagnostics(self) -> Vec<Diagnostic> {
        self.diagnostics
    }

    /// Returns the types that the type analysis inferred,
    /// or `None` if the check ended before the analysis ran.
    ///
    /// A check continues past a statement with an error,
    /// so the types are those of the statements without one.
    pub fn types(&self) -> Option<&InferredTypes> {
        self.types.as_ref()
    }

    /// Splits the report into its diagnostics and its types.
    pub(crate) fn into_parts(self) -> (Vec<Diagnostic>, Option<InferredTypes>) {
        (self.diagnostics, self.types)
    }
}
