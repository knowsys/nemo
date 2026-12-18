//! Checking a program without setting it, and what a
//! [check_program](crate::engine::Engine::check_program) reports:
//! its diagnostics, and the types that its analysis inferred.

mod inferred_types;
mod report;
mod rule_types;

pub use self::{inferred_types::InferredTypes, report::CheckReport, rule_types::RuleTypes};

use std::collections::{HashMap, HashSet};

use nemo_physical::diagnostics::{Code, Diagnostic, Severity};

use crate::{
    analysis::NameScope,
    engine::{
        Engine,
        link::{Linked, ModuleDefinition, ModuleFiles, is_instance_parameter},
        written::WrittenProgram,
    },
    model::{Directive, Program, Span, Statement},
};

/// What a check validates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::engine) enum Checked {
    /// The program that the check was given,
    /// with the values set for its parameters and the rows given to its inputs.
    Program,
    /// A `@module` block of it or a module that it uses, checked as a program of its own,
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
        match self.parse_program_text(name, text) {
            Ok((program, diagnostics)) => self.check_program(program).after(diagnostics),
            Err(refused) => CheckReport::new(vec![refused], None),
        }
    }

    /// Runs a check: links the program, and validates the written program in stores apart
    /// from the engine's, going on after each problem.
    ///
    /// Returns the types that the validation's type analysis inferred,
    /// adds to `reached` the paths of the program's blocks that the check covers:
    /// those that a `@use` copies, the copies that a problem lies in included,
    /// and adds to `modules` the modules that the program instantiates.
    /// After a `@use` that does not link, the rest of the program is checked.
    /// Fails for a problem that ends the check early.
    /// `files` are the module files of the check, which each of its linkings reads through.
    pub(in crate::engine) fn check_inner(
        &mut self,
        program: &Program,
        reached: &mut HashSet<Vec<String>>,
        modules: &mut Vec<ModuleDefinition>,
        files: &mut ModuleFiles,
    ) -> Result<InferredTypes, Diagnostic> {
        tracing::debug!(statements = program.statements.len(), "checking a program");
        let linked = self.link_reaching(program.clone(), reached, files);
        modules.extend(linked.modules.iter().cloned());
        self.check_linked(linked, program, Checked::Program, files)
    }

    /// Checks each `@module` block of a program that is not in `covered`,
    /// the blocks that the check of the program copied,
    /// as a program of its own (see [link_block](Self::link_block)),
    /// and adds the problems that each check finds to the reports.
    ///
    /// A block that another of these blocks uses is checked in that block's copy of it,
    /// unless the `@use` that copies it does not link,
    /// so that each block is checked once.
    /// Of blocks that only use each other, the first in the program is checked.
    /// The modules that the checked blocks instantiate are added to `modules`.
    /// `files` are the module files of the check, which each of its linkings reads through.
    pub(in crate::engine) fn check_blocks(
        &mut self,
        program: &Program,
        paths: Vec<Vec<String>>,
        mut covered: HashSet<Vec<String>>,
        modules: &mut Vec<ModuleDefinition>,
        files: &mut ModuleFiles,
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
                self.link_block(program, path, &mut reached, files);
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

            let linked = self.link_block(program, &unreached[index], &mut HashSet::new(), files);
            modules.extend(linked.modules.iter().cloned());
            if let Err(problem) = self.check_linked(linked, program, Checked::Block, files) {
                self.reports.add(problem, &self.sources);
            }
        }
    }

    /// Checks each of the modules that a program instantiates on its own,
    /// and adds the errors that the checks find to the reports
    /// (see [module_errors](Self::module_errors)).
    ///
    /// A module that `modules` lists twice is checked once.
    /// `files` are the module files of the linkings that instantiated the modules.
    pub(in crate::engine) fn check_modules(
        &mut self,
        program: &Program,
        modules: Vec<ModuleDefinition>,
        files: &mut ModuleFiles,
    ) {
        let mut checked: Vec<ModuleDefinition> = Vec::new();
        for module in modules {
            if checked.contains(&module) {
                continue;
            }

            for problem in self.module_errors(program, &module, files) {
                self.reports.add(problem, &self.sources);
            }
            checked.push(module);
        }
    }

    /// Checks a module that a program instantiates on its own,
    /// and returns the errors that the check finds in the module.
    ///
    /// The module is linked as a program of its own (see [link_module](Self::link_module))
    /// and validated as a check validates a program, in stores apart from the engine's.
    /// The check reads each input as any value of its declared columns,
    /// and each parameter of the module as any value of its declared type,
    /// default or not, since a `@use` may give it another value.
    /// A module whose rules and facts pass for these values passes in every program
    /// whose `@use`s bind predicates that fit its inputs.
    ///
    /// The errors in the modules that it uses belong to the checks of those modules,
    /// and are left out, and so are the warnings, which the copies of the module in the
    /// program report with the program's data.
    /// The errors are located in the module's text, whichever program uses the module.
    pub(in crate::engine) fn module_errors(
        &mut self,
        program: &Program,
        module: &ModuleDefinition,
        files: &mut ModuleFiles,
    ) -> Vec<Diagnostic> {
        let mark = self.reports.mark();
        let checked = self.link_module(program, module, files).and_then(|linked| {
            let mut statements = linked.program;
            for statement in &mut statements.statements {
                if let Statement::Directive(Directive::Parameter(parameter)) = statement
                    && !is_instance_parameter(&parameter.variable.name)
                {
                    parameter.value = None;
                }
            }

            // A module that a program instantiates is complete: a module file that does not
            // parse and a block of an incomplete program are not instantiated.
            let pipeline = self.write(statements);
            self.check_written(
                &pipeline,
                Checked::Block,
                &linked.bindings,
                &linked.prefixes_around,
                false,
            )
            .map(|_| ())
            .map_err(|problem| vec![problem])
        });
        let mut problems = self.reports.take_since(mark);
        if let Err(failed) = checked {
            problems.extend(
                failed
                    .into_iter()
                    .map(|problem| self.sources.locate(problem)),
            );
        }

        let in_module = |problem: &Diagnostic| {
            problem
                .labels()
                .first()
                .is_none_or(|label| self.sources.instances(label.span.file).is_empty())
        };
        problems
            .into_iter()
            .filter(|problem| problem.severity() == Severity::Error && in_module(problem))
            .collect()
    }

    /// Validates a linked program in stores apart from the engine's,
    /// going on after each problem, and returns the types that the type analysis inferred.
    ///
    /// `given` is the program that the check was given, which `linked` is or is a block of,
    /// and `files` the module files of the check, whose sources its later linkings need.
    fn check_linked(
        &mut self,
        linked: Linked,
        given: &Program,
        checked: Checked,
        files: &ModuleFiles,
    ) -> Result<InferredTypes, Diagnostic> {
        let mut program = linked.program;
        let incomplete = program.incomplete;
        if checked == Checked::Program {
            self.supply_parameters(&mut program);
        }
        let pipeline = self.write(program);

        // The sources that only earlier calls needed go, now that this call's program is written.
        // Those of the given program stay for the checks of its blocks,
        // and those of the module files for the linkings that follow.
        self.sweep_sources(&pipeline, given, files);

        let (compiled, tables) = self.check_written(
            &pipeline,
            checked,
            &linked.bindings,
            &linked.prefixes_around,
            incomplete,
        )?;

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

/// Returns the problems that a check or a program method found:
/// its reports without repeats, followed by the errors that the checks of the program's
/// modules found (see [module_errors](Engine::module_errors)).
pub(in crate::engine) fn with_module_errors(
    reports: Vec<Diagnostic>,
    module_errors: Vec<Diagnostic>,
) -> Vec<Diagnostic> {
    let mut problems = without_repeats(reports, &module_errors);
    problems.extend(module_errors);
    problems
}

/// Returns the reports of a check or of a program method without repeats.
///
/// A report repeats an error of a module's own check if it has the same code at the same
/// place: the check of the program found it in a copy of the module.
/// A report repeats an earlier one if the two are equal:
/// several `@use`s of one module file found the same problem of the file.
fn without_repeats(reports: Vec<Diagnostic>, module_errors: &[Diagnostic]) -> Vec<Diagnostic> {
    // The kept reports by their code and the place of their first label,
    // so that a report is compared with the few that could equal it.
    let mut alike: HashMap<(Code, Option<Span>), Vec<usize>> = HashMap::new();
    let mut kept: Vec<Diagnostic> = Vec::with_capacity(reports.len());
    for report in reports {
        let repeats_module_error = module_errors
            .iter()
            .any(|error| error.code() == report.code() && error.location() == report.location());
        if repeats_module_error {
            continue;
        }

        let place = report.labels().first().map(|label| label.span);
        let alike = alike.entry((report.code(), place)).or_default();
        if alike.iter().all(|&index| kept[index] != report) {
            alike.push(kept.len());
            kept.push(report);
        }
    }

    kept
}
