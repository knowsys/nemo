//! Extending the loaded program with new statements.
//!
//! The extension is appended to the written program,
//! and the pipeline stages run over the whole of it again,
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

use std::collections::{HashMap, HashSet, VecDeque};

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
            Loaded, expect_linked,
            rebuild::{input_predicate, unregister_from},
            refuse_unstable,
            translate::{StagedProgram, Translated},
        },
    },
    model::{Directive, Program, Statement},
    pipeline::{Pipeline, RevisionId, StatementId},
};

/// The statements that a loaded program and the program that replaces it have in common.
///
/// A statement version that both programs have is common to them.
/// The other statements are compared by their rendering:
/// two statements that render the same are the same, apart from their spans.
/// A statement that one program has more often than the other counts as missing from the other
/// as often.
struct CommonStatements {
    /// Per statement of the new program, whether the loaded program has it too.
    kept: Vec<bool>,
    /// The statements of the loaded program that the new program lacks.
    dropped: Vec<Statement>,
}

impl CommonStatements {
    /// Compares the statements of the loaded program's revision with those of the new one's.
    ///
    /// Only the statements whose version the other revision lacks are rendered,
    /// which are few if the stages kept most statements of an extended program as they were.
    fn between(pipeline: &Pipeline, loaded: RevisionId, new: RevisionId) -> Self {
        let versions = |revision| -> HashSet<StatementId> {
            pipeline
                .revision_statements(revision)
                .iter()
                .copied()
                .collect()
        };
        let (loaded_versions, new_versions) = (versions(loaded), versions(new));
        let only_loaded: Vec<&Statement> = pipeline
            .statements(loaded)
            .filter(|(id, _)| !new_versions.contains(id))
            .map(|(_, statement)| statement)
            .collect();

        let mut unmatched: HashMap<String, usize> = HashMap::new();
        for statement in &only_loaded {
            *unmatched.entry(statement.to_string()).or_default() += 1;
        }

        let kept = pipeline
            .statements(new)
            .map(|(id, statement)| {
                loaded_versions.contains(&id)
                    || match unmatched.get_mut(&statement.to_string()) {
                        Some(count) if *count > 0 => {
                            *count -= 1;
                            true
                        }
                        _ => false,
                    }
            })
            .collect();
        let mut dropped = Vec::new();
        for statement in only_loaded.into_iter().rev() {
            if let Some(count) = unmatched.get_mut(&statement.to_string())
                && *count > 0
            {
                *count -= 1;
                dropped.push(statement.clone());
            }
        }
        dropped.reverse();

        Self { kept, dropped }
    }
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

    /// Checks an extension, and adds the written program with the extension appended to the
    /// pipeline as a written revision.
    ///
    /// The extension's parameters first get the values set through
    /// [set_parameter](Engine::set_parameter).
    /// The check fails for an extension that is not linked,
    /// or that changes the `@base`, a prefix or a parameter of the loaded program.
    pub(super) fn write_extension(
        &mut self,
        mut program: Program,
    ) -> Result<RevisionId, Diagnostic> {
        expect_linked(&program)?;
        self.supply_parameters(&mut program, true)?;
        let addition = self.pipeline.load(program);
        self.check_extension(addition)?;
        let held_written = self.held().written.revision();
        let merged = self.pipeline.merge(held_written, addition);
        self.keep_in(merged);
        Ok(merged)
    }

    /// Checks that an extension changes no `@base`, prefix, or parameter of the loaded
    /// program, which would change the meaning of the loaded statements or the stored values.
    ///
    /// `addition` is the revision that contains the extension alone.
    /// Returns an error for the first directive that would change one.
    fn check_extension(&self, addition: RevisionId) -> Result<(), Diagnostic> {
        for (_, statement) in self.pipeline.statements(addition) {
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
    /// An import of a predicate that it keeps may be stored without columns that no rule
    /// reads.
    /// The translation then lists these imports, and is repeated with their predicates
    /// rebuilt as well, as a reload's is.
    /// `load` keeps them, for a `keep` that is suspended before its input is read.
    /// An extension is refused instead, since it asked for no import to be read again.
    pub(super) fn extend_staged(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
    ) -> Result<Loaded, Diagnostic> {
        let held = self.held();
        let loaded_program = std::sync::Arc::clone(&held.compiled);
        let common = CommonStatements::between(&self.pipeline, held.revision, program.revision);

        let (translated, replaced, rebuilt) = loop {
            // A predicate that lost a fact or an import is rebuilt, and so not read from the
            // store.
            let mut rebuilt: Vec<String> = common
                .dropped
                .iter()
                .filter_map(input_predicate)
                .filter_map(|predicate| self.translation.resolve(predicate))
                .chain(load.unstable.iter().cloned())
                .collect();
            rebuilt.sort_unstable();
            rebuilt.dedup();
            let preloaded = program
                .statements
                .iter()
                .zip(&common.kept)
                .map(|(statement, &kept)| {
                    kept && !input_predicate(statement)
                        .and_then(|predicate| self.translation.resolve(predicate))
                        .is_some_and(|name| rebuilt.contains(&name))
                })
                .collect();

            let checkpoint = self.checkpoint();
            let replaced =
                unregister_from(&mut self.translation, &mut self.stores.predicates, &rebuilt);
            match self.translate(load, program, preloaded, checkpoint)? {
                Translated::Done(translated) => break (*translated, replaced, rebuilt),
                Translated::Missing(missing) => return Ok(Loaded::Missing(missing)),
                Translated::Unstable(unstable) => {
                    // A rebuilt predicate has no stored import,
                    // so each repetition rebuilds more predicates than the one before.
                    let before = load.unstable.len();
                    if load.kind == LoadKind::Keep {
                        let names = unstable.iter().map(|import| import.predicate.clone());
                        load.unstable.extend(names);
                    }
                    if load.unstable.len() == before {
                        return Err(refuse_unstable(&unstable));
                    }
                }
            }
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
        self.carry_progress(&loaded_program, &compiled, &replaced_tables, &rebuilt);
        self.run.fixpoint = false;

        Ok(Loaded::Done(compiled))
    }

    /// Carries the progress of the loaded program's rules over to the new program's.
    ///
    /// A rule of the new program whose statement renders as that of a loaded rule continues
    /// where that rule left off, and the application log names it in place of that rule.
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
        replaced: &HashSet<TableId>,
        rebuilt: &[String],
    ) {
        let text = |program: &CompiledProgram, index: usize| {
            self.pipeline
                .statement(program.sources[index].statement)
                .to_string()
        };
        let mut unmatched: HashMap<String, VecDeque<usize>> = HashMap::new();
        for index in 0..new.rules.len() {
            unmatched
                .entry(text(new, index))
                .or_default()
                .push_back(index);
        }
        let moved: Vec<Option<usize>> = (0..loaded.rules.len())
            .map(|index| unmatched.get_mut(&text(loaded, index))?.pop_front())
            .collect();

        let mut last_applied = vec![0; new.rules.len()];
        let mut continued = vec![false; new.rules.len()];
        for (index, target) in moved.iter().enumerate() {
            if let Some(target) = *target {
                last_applied[target] = self.run.last_applied.get(index).copied().unwrap_or(0);
                continued[target] = true;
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
