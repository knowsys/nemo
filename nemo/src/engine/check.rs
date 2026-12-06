//! Checking a program without setting it, and what a
//! [check_program](crate::engine::Engine::check_program) reports:
//! its diagnostics, and the types that its analysis inferred.

mod inferred_types;
mod report;
mod rule_types;

pub use self::{inferred_types::InferredTypes, report::CheckReport, rule_types::RuleTypes};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    diagnostics::EngineError,
    engine::{Engine, staging::LoadKind, written::WrittenProgram},
    model::Program,
};

impl Engine {
    /// Registers a program text and checks it without setting it.
    ///
    /// The report contains what parsing and [check_program](Self::check_program) reported,
    /// warnings included, or the error of a failed registration.
    /// The engine's [reports](Self::reports) stay as they were.
    pub fn check_program_text(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> CheckReport {
        let file = match self.add_transient_source(name, text) {
            Ok(file) => file,
            Err(refused) => return CheckReport::new(vec![refused], None),
        };
        let (program, mut diagnostics) = self.parse_source(file);
        let (checked, types) = self.check_program(program).into_parts();
        diagnostics.extend(checked);

        CheckReport::new(diagnostics, types)
    }

    /// Runs a check: links the program, and validates the written program in stores apart
    /// from the engine's, with every problem reported.
    ///
    /// Returns the types that the validation's type analysis inferred.
    /// Fails for a problem that ends the check early:
    /// the engine holds a program, or the program does not link.
    pub(in crate::engine) fn check_inner(
        &mut self,
        program: Program,
    ) -> Result<InferredTypes, Diagnostic> {
        if self.loaded.is_some() {
            return Err(EngineError::AlreadyLoaded.diagnostic());
        }

        tracing::debug!(statements = program.statements.len(), "checking a program");
        let linked = self.link_program(program)?;
        let pipeline = self.write(LoadKind::Load, linked)?;

        // The sources that only earlier calls needed go, now that this call's program is written.
        self.sweep_sources(Some(&pipeline));

        let (compiled, tables) = self.check_written(&pipeline)?;

        let program = WrittenProgram::new(&pipeline);
        let texts = pipeline
            .statements(pipeline.written())
            .map(|(_, statement)| statement);

        Ok(InferredTypes::of_check(
            NameScope::of(texts),
            program.predicates(),
            &tables,
            &compiled,
        ))
    }
}
