//! Reloading: replacing the loaded program by a changed one, keeping the stored data that the
//! change does not affect.
//!
//! The new statements are compared with the loaded ones.
//! The predicates whose defining statements changed are *rebuilt*:
//! their tables are dropped, and the new program loads them anew.
//! So is every predicate without input facts to keep,
//! which the new program may then use with another number of columns,
//! and every imported predicate that was stored without something the new program reads.
//! Every other predicate keeps its input facts and loses its derived facts.

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::translation::TranslationState,
        evaluate::extensional::ExtensionalOrigin,
        remote::{LoadKind, Progress, SuspendedLoad},
        staging::{
            Loaded,
            rebuild::{Pairing, ReplacedTable, input_predicate, unregister_from},
            translate::{StagedProgram, Translated, staged_statements},
        },
        stores::Registered,
    },
    model::{Directive, Identifier, Program, Statement},
};

/// What a reload must rebuild, according to its comparison of the statements.
struct RebuildScope {
    /// Whether every predicate is rebuilt, since a changed directive can change the meaning
    /// of any value.
    all: bool,
    /// Otherwise, the predicates whose defining statements changed.
    predicates: HashSet<String>,
}

/// Returns, per statement, whether its data is already stored,
/// which holds for a fact or an import of a predicate that stays registered.
///
/// The predicate names are resolved by `state`, the translation state from before the reload.
fn preloaded(
    statements: &[&Statement],
    state: &TranslationState,
    predicates: &HashMap<String, Registered>,
) -> Vec<bool> {
    statements
        .iter()
        .map(|statement| {
            input_predicate(statement)
                .and_then(|predicate| state.resolve(predicate))
                .is_some_and(|name| predicates.contains_key(&name))
        })
        .collect()
}

impl Engine {
    /// Runs the pipeline stages over a replacement program and rebuilds the stored data for it.
    pub(in crate::engine) fn reload_program(
        &mut self,
        program: Program,
    ) -> Result<Progress, Diagnostic> {
        tracing::info!(
            statements = program.statements.len(),
            "reloading the program"
        );
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram
                .diagnostic()
                .with_hint("load a program first; a reload replaces a loaded program"));
        }

        self.start_loading(LoadKind::Reload, program)
    }

    /// Translates a staged replacement and rebuilds the stored data.
    ///
    /// The new program is translated against the kept predicates,
    /// whose facts and imports are preloaded:
    /// their rows are kept, and their resources are not read again.
    pub(super) fn reload_staged(
        &mut self,
        load: &mut SuspendedLoad,
        program: &StagedProgram,
    ) -> Result<Loaded, Diagnostic> {
        let loaded = staged_statements(&self.held().pipeline);
        let new = staged_statements(&load.pipeline);
        let rebuild = self.rebuild_by_diff(&loaded, &new);
        let rebuilt = self.rebuilt_predicates(&rebuild, &new);

        // The rebuilt predicates are unregistered, so that the new program registers
        // them anew. Their tables are dropped only once the translation is done.
        let checkpoint = self.checkpoint();
        let replaced =
            unregister_from(&mut self.translation, &mut self.stores.predicates, &rebuilt);
        let preloaded = preloaded(&new, &checkpoint.translation, &self.stores.predicates);
        let translated = match self.translate(load, program, preloaded, checkpoint)? {
            Translated::Done(translated) => *translated,
            Translated::Missing(missing) => return Ok(Loaded::Missing(missing)),
        };

        self.replace_store(replaced);
        self.assert_stored_types_of(&translated.compiled, &translated.facts);

        // The new rows go into one new revision, after the revision of the first load.
        self.run.step = self.run.step.max(1);
        let revision = Revision(self.run.step);
        let grown = self.store_input(translated.facts, revision, ExtensionalOrigin::Load);
        if !grown.is_empty() {
            self.run.step += 1;
        }

        self.run.forget_derivations();

        Ok(Loaded::Done(translated.compiled))
    }

    /// Returns what a reload rebuilds, by comparing the old and the new statements.
    ///
    /// A statement is unchanged if it is [paired](Pairing) with a statement of the other
    /// program, and changed otherwise.
    /// A predicate is rebuilt if a statement defining it changed,
    /// and every predicate is rebuilt if a changed directive can change the meaning of any
    /// value, or if a changed statement names a predicate that cannot be resolved.
    fn rebuild_by_diff(
        &self,
        old_statements: &[&Statement],
        new_statements: &[&Statement],
    ) -> RebuildScope {
        let (old, new) = (
            || old_statements.iter().copied(),
            || new_statements.iter().copied(),
        );
        let pairing = Pairing::of(old(), new());
        let changed = pairing.dropped(old()).chain(pairing.added(new()));

        let mut rebuild = RebuildScope {
            all: false,
            predicates: HashSet::new(),
        };
        let touch = |predicate: &Identifier, rebuild: &mut RebuildScope| match self
            .translation
            .resolve(predicate)
        {
            Some(name) => {
                rebuild.predicates.insert(name);
            }
            None => rebuild.all = true,
        };
        for statement in changed {
            match statement {
                Statement::Fact(fact) => touch(&fact.predicate, &mut rebuild),
                // Rules are compiled from the new program anyway.
                Statement::Rule(_) => {}
                Statement::Directive(directive) => match directive {
                    Directive::Import(import) => touch(&import.predicate, &mut rebuild),
                    Directive::Declare(declare) => touch(&declare.predicate, &mut rebuild),
                    Directive::Input(input) => touch(&input.predicate, &mut rebuild),
                    // These store no rows.
                    Directive::Output(_) | Directive::Export(_) => {}
                    _ => rebuild.all = true,
                },
            }
        }

        rebuild
    }

    /// Returns the registered predicates that a reload rebuilds.
    ///
    /// They are every registered predicate if `rebuild` says so.
    /// Otherwise, they are:
    /// - the changed predicates;
    /// - every predicate without input rows to keep, which is one that no fact, import or
    ///   `@input` among `statements`, the new program's, names.
    ///
    /// A predicate of the last kind holds only derived rows, which a reload drops.
    /// The new program registers it anew if it uses it, with the number of columns that it
    /// uses it with.
    fn rebuilt_predicates(&self, rebuild: &RebuildScope, statements: &[&Statement]) -> Vec<String> {
        if rebuild.all {
            return self.stores.predicates.keys().cloned().collect();
        }

        let with_input_statements: HashSet<String> = statements
            .iter()
            .copied()
            .filter_map(input_predicate)
            .filter_map(|predicate| self.translation.resolve(predicate))
            .collect();

        self.stores
            .predicates
            .keys()
            .filter(|name| {
                rebuild.predicates.contains(*name) || !with_input_statements.contains(*name)
            })
            .cloned()
            .collect()
    }

    /// Drops the replaced tables with their extensional blocks,
    /// and the derived rows of every kept table.
    fn replace_store(&mut self, replaced: Vec<ReplacedTable>) {
        self.drop_replaced(replaced);

        let tables: Vec<TableId> = self
            .stores
            .predicates
            .values()
            .map(|&Registered { table, .. }| table)
            .collect();
        for table in tables {
            self.drop_derived(table);
        }
    }
}
