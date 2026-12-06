//! Extending the loaded program with new statements.
//!
//! The extension is appended to the written program in a pipeline of its own,
//! and the pipeline stages run over the whole of it,
//! so that the loaded statements are rewritten with the extension in view.
//! The program that the stages make is compared with the loaded one, statement by statement:
//!
//! - A rule that both have keeps its progress: it continues its semi-naive evaluation where it
//!   left off, and the application log keeps its entries.
//! - A rule that only the loaded program has may have derived rows that no longer follow,
//!   so its head tables are *invalidated*: the next run drops their derived rows,
//!   and every rule that reads them starts over.
//! - A fact or an import that only the loaded program has makes its predicate rebuilt,
//!   as a reload does: its table is dropped, and the new program loads it anew.
//! - A fact or an import that both have is not read again.
//!
//! Since the stages are deterministic, a program that only gains statements usually keeps
//! everything that it stored.

use std::collections::HashSet;

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::compiled::CompiledProgram,
        evaluate::extensional::ExtensionalOrigin,
        remote::{LoadKind, Progress, SuspendedLoad},
        staging::{
            Loaded,
            rebuild::{Pairing, input_predicate, unregister_from},
            translate::{StagedProgram, Translated, staged_statements},
        },
    },
    model::{Directive, Program, Statement},
    pipeline::Pipeline,
};

/// Returns the statement of each rule of a compiled program, in rule order.
fn rule_statements<'a>(
    pipeline: &'a Pipeline,
    program: &'a CompiledProgram,
) -> impl Iterator<Item = &'a Statement> {
    program
        .sources
        .iter()
        .map(|source| pipeline.statement(source.statement))
}

impl Engine {
    /// Runs the pipeline stages over an extension and loads it.
    pub(in crate::engine) fn extend_program(
        &mut self,
        program: Program,
    ) -> Result<Progress, Diagnostic> {
        tracing::info!(
            statements = program.statements.len(),
            "extending the program"
        );
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram
                .diagnostic()
                .with_hint("load a program first; an extension adds to a loaded program"));
        }

        self.start_loading(LoadKind::Extend, program)
    }

    /// Checks that an extension changes no `@base`, prefix, or parameter of the loaded
    /// program, which would change the meaning of the loaded statements or the stored values.
    ///
    /// Returns an error for the first directive that would change one.
    pub(super) fn check_extension(&self, extension: &Program) -> Result<(), Diagnostic> {
        for statement in &extension.statements {
            let Statement::Directive(directive) = statement else {
                continue;
            };

            let refusal = match directive {
                Directive::Base(base)
                    if self.translation.scope.base() != Some(base.iri.as_str()) =>
                {
                    Some((EngineError::ExtensionDeclaresBase, directive.span()))
                }
                Directive::Prefix(prefix)
                    if self
                        .translation
                        .scope
                        .prefixes()
                        .get(&prefix.prefix)
                        .is_some_and(|iri| iri != &prefix.iri) =>
                {
                    Some((EngineError::ExtensionRebindsPrefix, directive.span()))
                }
                Directive::Parameter(parameter)
                    if self
                        .translation
                        .globals
                        .contains_key(&parameter.variable.name) =>
                {
                    Some((
                        EngineError::ExtensionRedefinesParameter {
                            name: parameter.variable.name.clone(),
                        },
                        directive.span(),
                    ))
                }
                _ => None,
            };
            if let Some((kind, span)) = refusal {
                let mut problem = kind.diagnostic();
                if let Some(span) = span {
                    problem = problem.with_label(span, "declared here");
                }

                return Err(problem);
            }
        }

        Ok(())
    }

    /// Translates a staged extension and stores its data,
    /// keeping what the loaded program stored as far as the new program has the same
    /// statements (see the module documentation).
    ///
    /// A [keep](Engine::keep) of a loaded program is translated the same way.
    pub(super) fn extend_staged(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
    ) -> Result<Loaded, Diagnostic> {
        let held = self.held();
        let loaded_program = std::sync::Arc::clone(&held.compiled);
        let loaded = staged_statements(&held.pipeline);
        let new = staged_statements(&load.pipeline);
        let pairing = Pairing::of(loaded.iter().copied(), new.iter().copied());

        // A predicate that lost a fact or an import is rebuilt, and so not read from the store.
        let mut rebuilt: Vec<String> = pairing
            .dropped(loaded)
            .filter_map(input_predicate)
            .filter_map(|predicate| self.translation.resolve(predicate))
            .collect();
        rebuilt.sort_unstable();
        rebuilt.dedup();
        let preloaded = new
            .iter()
            .zip(&pairing.paired)
            .map(|(statement, &kept)| {
                kept && !input_predicate(statement)
                    .and_then(|predicate| self.translation.resolve(predicate))
                    .is_some_and(|name| rebuilt.contains(&name))
            })
            .collect();

        let checkpoint = self.checkpoint();
        let replaced =
            unregister_from(&mut self.translation, &mut self.stores.predicates, &rebuilt);
        let translated = match self.translate(load, program, preloaded, checkpoint)? {
            Translated::Done(translated) => *translated,
            Translated::Missing(missing) => return Ok(Loaded::Missing(missing)),
        };
        let compiled = translated.compiled;

        let replaced_tables: HashSet<TableId> =
            replaced.iter().map(|replaced| replaced.table).collect();
        self.drop_replaced(replaced);

        // The extension's rows go into one new revision.
        self.assert_stored_types_of(&compiled, &translated.facts);
        let revision = Revision(self.run.step);
        let grown = self.store_input(translated.facts, revision, ExtensionalOrigin::Load);
        if !grown.is_empty() {
            self.run.step += 1;
        }

        self.run.dirty.extend(grown);
        self.carry_progress(
            &loaded_program,
            &compiled,
            &load.pipeline,
            &replaced_tables,
            &rebuilt,
        );
        self.run.fixpoint = false;

        Ok(Loaded::Done(compiled))
    }

    /// Carries the progress of the loaded program's rules over to the new program's.
    ///
    /// A rule of the new program whose statement is [paired](Pairing) with that of a loaded
    /// rule continues where that rule left off, and the application log names it in place of
    /// that rule.
    /// `staged` is the pipeline of the new program.
    /// A new rule starts over, and its head tables are marked as gaining rows,
    /// so that the derived rows that depend on them through negation or aggregation are
    /// derived again.
    /// The head tables of a loaded rule that the new program lacks are invalidated,
    /// unless they are among `replaced`, the tables that are dropped already,
    /// and so are the new tables of the `rebuilt` predicates.
    fn carry_progress(
        &mut self,
        loaded: &CompiledProgram,
        new: &CompiledProgram,
        staged: &Pipeline,
        replaced: &HashSet<TableId>,
        rebuilt: &[String],
    ) {
        let Pairing {
            new: moved,
            paired: continued,
        } = Pairing::of(
            rule_statements(&self.held().pipeline, loaded),
            rule_statements(staged, new),
        );

        let mut last_applied = vec![0; new.rules.len()];
        for (index, target) in moved.iter().enumerate() {
            if let Some(target) = *target {
                last_applied[target] = self.run.last_applied.get(index).copied().unwrap_or(0);
            }
        }
        self.run.last_applied = last_applied;
        self.run.applications.retain_mut(|logged| {
            let Some(target) = moved.get(logged.rule as usize).copied().flatten() else {
                return false;
            };

            logged.rule = u32::try_from(target).expect("rule counts stay below u32");
            true
        });

        let lost = moved
            .iter()
            .enumerate()
            .filter(|(_, target)| target.is_none())
            .flat_map(|(index, _)| Self::head_tables(&loaded.rules[index]))
            .filter(|table| !replaced.contains(table));
        let renewed = rebuilt
            .iter()
            .filter_map(|name| self.stores.predicates.get(name))
            .map(|registered| registered.table);
        let invalidated: Vec<TableId> = lost.chain(renewed).collect();
        self.run.invalidated.extend(invalidated);

        let added: Vec<TableId> = new
            .rules
            .iter()
            .zip(&continued)
            .filter(|(_, continued)| !**continued)
            .flat_map(|(rule, _)| Self::head_tables(rule))
            .collect();
        self.run.dirty.extend(added);
    }
}
