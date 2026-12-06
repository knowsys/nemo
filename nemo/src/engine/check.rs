//! Checking a program without loading it, and what a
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
    engine::{Engine, remote::LoadKind, written::WrittenProgram},
    model::Program,
};

impl Engine {
    /// Registers a program text and checks it without loading it.
    ///
    /// The report contains what parsing, linking and [check_program](Self::check_program) reported,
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
        let mark = self.reports.mark();
        let linked = self.link(program);
        diagnostics.extend(self.reports.take_since(mark));
        let types = match linked {
            Ok(linked) => {
                let (checked, types) = self.check_program(linked).into_parts();
                diagnostics.extend(checked);
                types
            }
            Err(problem) => {
                diagnostics.push(problem);
                None
            }
        };

        CheckReport::new(diagnostics, types)
    }

    /// Runs a check: validates the written program in stores apart from the engine's,
    /// with every problem reported.
    ///
    /// Returns the types that the validation's type analysis inferred.
    /// Fails for a problem that ends the check early:
    /// the engine holds a program, or the program is not linked.
    pub(in crate::engine) fn check_inner(
        &mut self,
        program: Program,
    ) -> Result<InferredTypes, Diagnostic> {
        if self.loaded.is_some() {
            return Err(EngineError::AlreadyLoaded.diagnostic());
        }

        tracing::debug!(statements = program.statements.len(), "checking a program");
        let pipeline = self.write(LoadKind::Load, program)?;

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
