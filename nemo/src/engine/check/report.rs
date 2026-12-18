//! What a check reports.

use nemo_physical::diagnostics::Diagnostic;

use super::InferredTypes;
use crate::engine::ModuleLookups;

/// What [check_program](crate::engine::Engine::check_program) reports for a program:
/// the problems it found, the types that the type analysis inferred,
/// and where it looked for module files.
#[derive(Debug, Clone, Default)]
pub struct CheckReport {
    /// What the check reported, warnings included.
    diagnostics: Vec<Diagnostic>,
    /// The types that the type analysis inferred, if the check got that far.
    types: Option<InferredTypes>,
    /// Where the check looked for module files.
    lookups: ModuleLookups,
}

impl CheckReport {
    /// Creates a report of a check that looked for no module file.
    pub(crate) fn new(diagnostics: Vec<Diagnostic>, types: Option<InferredTypes>) -> Self {
        Self {
            diagnostics,
            types,
            lookups: ModuleLookups::default(),
        }
    }

    /// Returns the report of a check that looked for module files at the given places.
    pub(crate) fn with_module_lookups(mut self, lookups: ModuleLookups) -> Self {
        self.lookups = lookups;
        self
    }

    /// Returns the report with the given diagnostics before its own.
    pub(crate) fn after(mut self, mut earlier: Vec<Diagnostic>) -> Self {
        earlier.append(&mut self.diagnostics);
        self.diagnostics = earlier;
        self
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

    /// Returns where the check looked for module files, for the program's `@use`s and for
    /// those of the modules that it uses.
    ///
    /// The report of a check stays valid until a file at one of these places appears,
    /// changes or goes, as far as it depends on module files.
    pub fn module_lookups(&self) -> &ModuleLookups {
        &self.lookups
    }
}
