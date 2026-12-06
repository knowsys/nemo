//! Changing the loaded program: extending it, replacing it, and keeping more of its predicates.
//!
//! Each of these methods stages a whole program.
//! An extension and a `keep_predicates` append to the written program,
//! and a replacement brings a new one.
//! The pipeline stages run over the whole of it,
//! so that the loaded statements are rewritten with the change in view.
//! The program that the stages make is compared with the loaded one, statement by statement,
//! and the engine keeps what the statements of both programs stored:
//!
//! - A rule that both have keeps its progress: it continues its semi-naive evaluation where it
//!   left off, and the application log keeps its entries.
//! - A rule that only the loaded program has may have derived rows that no longer follow,
//!   so its head tables are *invalidated*: the next run drops their derived rows,
//!   and every rule that reads them starts over.
//! - A fact or an import that both have is not read again.
//! - A fact or an import that only the new program has adds its rows to its predicate.
//! - A fact, an import or an `@input` that only the loaded program has makes its predicate
//!   *rebuilt*: its table is dropped, and the new program loads it anew.
//! - A predicate that no statement of both programs gives rows, derives or reads is rebuilt
//!   too, so that the new program can use its name with another number of columns.
//!
//! Since the stages are deterministic, a program that only gains statements usually keeps
//! everything that it stored.
//!
//! A replacement accepts two changes that an extension cannot make:
//!
//! - A `@declare` that only one of the programs has makes its predicate rebuilt.
//!   An extension checks a new declaration against the stored rows.
//! - Any other directive that only one of them has, apart from `@output` and `@export`,
//!   can change the meaning of any name or value.
//!   Every predicate is then rebuilt, and no derived row is kept.

use std::{collections::HashSet, sync::Arc};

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
    model::{Directive, Identifier, Program, Statement},
    pipeline::{Pipeline, StatementId},
};

/// The registered predicates that a change of the loaded program rebuilds.
struct Rebuilt {
    /// Whether these are all registered predicates, so that nothing stored is kept.
    all: bool,
    /// The predicates, by resolved name, in ascending order.
    predicates: Vec<String>,
    /// The predicates, by resolved name, that lost a statement that gave them rows,
    /// or whose declaration changed, whether they are registered or not.
    ///
    /// A rule of both programs may have read the rows that such a predicate loses.
    changed: Vec<String>,
}

impl Rebuilt {
    /// Returns whether the predicate with the given resolved name is rebuilt.
    fn contains(&self, name: &String) -> bool {
        self.predicates.binary_search(name).is_ok()
    }
}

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
    pub(in crate::engine) fn begin_extension(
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

    /// Runs the pipeline stages over a replacement program and loads it.
    pub(in crate::engine) fn begin_replacement(
        &mut self,
        program: Program,
    ) -> Result<Progress, Diagnostic> {
        tracing::info!(
            statements = program.statements.len(),
            "replacing the program"
        );
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram
                .diagnostic()
                .with_hint("load a program first; only a loaded program can be replaced"));
        }

        self.start_loading(LoadKind::Replace, program)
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

    /// Translates the staged program of a method that changes the loaded program,
    /// and stores its data, keeping what the loaded program stored as far as the new program
    /// has the same statements (see the module documentation).
    pub(super) fn change_staged(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
    ) -> Result<Loaded, Diagnostic> {
        let held = self.held();
        let loaded_program = Arc::clone(&held.compiled);
        let loaded = staged_statements(&held.pipeline);
        let new = staged_statements(&load.pipeline);
        let pairing = Pairing::of(loaded.iter().copied(), new.iter().copied());
        let rebuilt = self.rebuilt_by(load.kind, &pairing, &loaded, &new);

        // A fact or an import of both programs is read from the store,
        // unless its predicate is rebuilt.
        let preloaded = new
            .iter()
            .zip(&pairing.paired)
            .map(|(statement, &kept)| {
                kept && !input_predicate(statement)
                    .and_then(|predicate| self.translation.resolve(predicate))
                    .is_some_and(|name| rebuilt.contains(&name))
            })
            .collect();

        // The rebuilt predicates are unregistered, so that the new program registers
        // them anew. Their tables are dropped only once the translation is done.
        let checkpoint = self.checkpoint();
        let replaced = unregister_from(
            &mut self.translation,
            &mut self.stores.predicates,
            &rebuilt.predicates,
        );
        let translated = match self.translate(load, program, preloaded, checkpoint)? {
            Translated::Done(translated) => *translated,
            Translated::Missing(missing) => return Ok(Loaded::Missing(missing)),
        };
        let compiled = translated.compiled;

        let replaced_tables: HashSet<TableId> =
            replaced.iter().map(|replaced| replaced.table).collect();
        self.drop_replaced(replaced);

        // The new rows go into one new revision.
        self.assert_stored_types_of(&compiled, &translated.facts);
        let revision = Revision(self.run.step);
        let grown = self.store_input(translated.facts, revision, ExtensionalOrigin::Load);
        if !grown.is_empty() {
            self.run.step += 1;
        }

        if rebuilt.all {
            self.run.forget_derivations();
        } else {
            self.run.dirty.extend(grown);
            self.carry_progress(
                &loaded_program,
                &compiled,
                &load.pipeline,
                &replaced_tables,
                &rebuilt.changed,
            );
            self.run.fixpoint = false;
        }

        Ok(Loaded::Done(compiled))
    }

    /// Returns the registered predicates that a loading method of the given kind rebuilds,
    /// from how the `loaded` statements pair with the `new` ones
    /// (see the module documentation).
    ///
    /// The names are resolved against the `@base` and the prefixes of the loaded program,
    /// which the new program shares unless every predicate is rebuilt.
    /// Every predicate is rebuilt too if a changed statement names a predicate that cannot be
    /// resolved.
    fn rebuilt_by(
        &self,
        kind: LoadKind,
        pairing: &Pairing,
        loaded: &[&Statement],
        new: &[&Statement],
    ) -> Rebuilt {
        let dropped = || pairing.dropped(loaded.iter().copied());
        let added = || pairing.added(new.iter().copied());

        let mut all = false;
        let mut named: Vec<&Identifier> = dropped().filter_map(input_predicate).collect();
        if kind == LoadKind::Replace {
            for statement in dropped().chain(added()) {
                let Statement::Directive(directive) = statement else {
                    continue;
                };

                match directive {
                    Directive::Declare(declare) => named.push(&declare.predicate),
                    // A dropped import or `@input` is named already, an added one only
                    // adds rows, and the other two store none.
                    Directive::Import(_)
                    | Directive::Input(_)
                    | Directive::Output(_)
                    | Directive::Export(_) => {}
                    _ => all = true,
                }
            }
        }

        let mut changed: HashSet<String> = HashSet::new();
        for predicate in named {
            match self.translation.resolve(predicate) {
                Some(name) => {
                    changed.insert(name);
                }
                None => all = true,
            }
        }

        // A statement of both programs pins the predicates that it gives rows, derives or
        // reads: they have the columns that it uses them with.
        let held = self.held();
        let unchanged: HashSet<StatementId> = held
            .pipeline
            .revision_statements(held.pipeline.latest())
            .iter()
            .zip(&pairing.new)
            .filter(|(_, new)| new.is_some())
            .map(|(&id, _)| id)
            .collect();
        let in_rules: HashSet<TableId> = held
            .compiled
            .rules
            .iter()
            .zip(&held.compiled.sources)
            .filter(|(_, source)| unchanged.contains(&source.statement))
            .flat_map(|(rule, _)| Self::head_tables(rule).chain(Self::read_tables(rule)))
            .collect();
        let given: HashSet<String> = loaded
            .iter()
            .zip(&pairing.new)
            .filter(|(_, new)| new.is_some())
            .filter_map(|(statement, _)| input_predicate(statement))
            .filter_map(|predicate| self.translation.resolve(predicate))
            .collect();

        let mut predicates: Vec<String> = self
            .stores
            .predicates
            .iter()
            .filter(|(name, registered)| {
                all || changed.contains(*name)
                    || !(given.contains(*name) || in_rules.contains(&registered.table))
            })
            .map(|(name, _)| name.clone())
            .collect();
        predicates.sort_unstable();

        Rebuilt {
            all,
            predicates,
            changed: changed.into_iter().collect(),
        }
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
    /// and so are the new tables of the `changed` predicates (see [Rebuilt]).
    fn carry_progress(
        &mut self,
        loaded: &CompiledProgram,
        new: &CompiledProgram,
        staged: &Pipeline,
        replaced: &HashSet<TableId>,
        changed: &[String],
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
        let renewed = changed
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
