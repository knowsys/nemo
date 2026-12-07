//! Checking a program without setting it, and what a
//! [check_program](crate::engine::Engine::check_program) reports:
//! its diagnostics, and the types that its analysis inferred.

mod inferred_types;
mod report;
mod rule_types;

pub use self::{inferred_types::InferredTypes, report::CheckReport, rule_types::RuleTypes};

use std::collections::HashSet;

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    engine::{Engine, staging::LoadKind, written::WrittenProgram},
    model::Program,
};

/// What a check validates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Checked {
    /// The program that the check was given,
    /// with the values set for its parameters and the rows given to its inputs.
    Program,
    /// A `@module` block of it, checked as a program of its own,
    /// to which neither those values nor those rows belong.
    Block,
}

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
    /// Returns the types that the validation's type analysis inferred,
    /// and adds to `reached` the paths of the program's blocks that the check covers:
    /// those that a `@use` copies, or, if the program does not link,
    /// those of the copies that the failure lies in.
    /// Fails for a problem that ends the check early, such as a program that does not link.
    pub(in crate::engine) fn check_inner(
        &mut self,
        program: &Program,
        reached: &mut HashSet<Vec<String>>,
    ) -> Result<InferredTypes, Diagnostic> {
        tracing::debug!(statements = program.statements.len(), "checking a program");
        let linked = self.link_reaching(program.clone(), reached)?;
        self.check_linked(linked, program, Checked::Program)
    }

    /// Checks each `@module` block of a program that is not in `covered`,
    /// the blocks that the check of the program copied,
    /// as a program of its own (see [link_block](Self::link_block)),
    /// and adds the problems that each check finds to the reports.
    ///
    /// A block that another of these blocks uses is checked in that block's copy of it,
    /// unless that block's link fails after the copy is complete,
    /// so that each block is checked once.
    /// Of blocks that only use each other, the first in the program is checked.
    pub(in crate::engine) fn check_blocks(
        &mut self,
        program: &Program,
        paths: Vec<Vec<String>>,
        mut covered: HashSet<Vec<String>>,
    ) {
        let unreached: Vec<Vec<String>> = paths
            .into_iter()
            .filter(|path| !covered.contains(path))
            .collect();

        // What each block's check covers, found by linking it alone, without keeping its
        // reports.
        let reaches: Vec<HashSet<Vec<String>>> = unreached
            .iter()
            .map(|path| {
                let mark = self.reports.mark();
                let mut reached = HashSet::new();
                let _ = self.link_block(program, path, &mut reached);
                self.reports.take_since(mark);
                reached
            })
            .collect();
        let used_by_another = |index: usize| {
            reaches
                .iter()
                .enumerate()
                .any(|(other, reached)| other != index && reached.contains(&unreached[index]))
        };
        let unused: Vec<usize> = (0..unreached.len())
            .filter(|&index| !used_by_another(index))
            .collect();

        for index in unused.into_iter().chain(0..unreached.len()) {
            if !covered.insert(unreached[index].clone()) {
                continue;
            }
            covered.extend(reaches[index].iter().cloned());

            let checked = self
                .link_block(program, &unreached[index], &mut HashSet::new())
                .and_then(|linked| self.check_linked(linked, program, Checked::Block));
            if let Err(problem) = checked {
                self.reports.add(problem, &self.sources);
            }
        }
    }

    /// Validates a linked program in stores apart from the engine's,
    /// with every problem reported, and returns the types that the type analysis inferred.
    ///
    /// `given` is the program that the check was given, which `linked` is or is a block of.
    fn check_linked(
        &mut self,
        mut linked: Program,
        given: &Program,
        checked: Checked,
    ) -> Result<InferredTypes, Diagnostic> {
        if checked == Checked::Program {
            self.supply_parameters(&mut linked, false)?;
        }
        let pipeline = self.write(LoadKind::Load, linked)?;

        // The sources that only earlier calls needed go, now that this call's program is written.
        // Those of the given program stay for the checks of its blocks.
        self.sweep_sources(&pipeline, std::slice::from_ref(given));

        let (compiled, tables) = self.check_written(&pipeline, checked)?;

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
