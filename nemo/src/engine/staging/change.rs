//! Changing the engine's program: extending it, replacing it, and staging it again after a
//! change of a setting.
//!
//! Each of these methods stages a whole program.
//! An extension appends to the written program, a replacement brings a new one,
//! and a change of a setting writes the given programs again,
//! as an extension does after a module of the engine's program changed.
//! The pipeline stages run over the whole of it,
//! so that the statements of the engine's program are rewritten with the change in view.
//! The program that the stages make is compared with the engine's, statement by statement,
//! and the engine keeps what the statements of both programs stored:
//!
//! - A rule that both have keeps its progress: it continues its semi-naive evaluation where it
//!   left off, and the application log keeps its entries.
//! - A rule that only the engine's program has may have derived rows that no longer follow,
//!   so its head tables are *invalidated*: the next run drops their derived rows,
//!   and every rule that reads them starts over.
//! - A fact that both have is not stored again, and an import that both have is not read
//!   again if a run read it.
//! - A fact that only the new program has adds its rows to its predicate,
//!   and an import that only the new program has is read by the next run.
//! - A fact, an import or an `@input` that only the engine's program has makes its predicate
//!   *rebuilt*: its table is dropped, the new program's facts are stored anew,
//!   and its imports are read by the next run.
//! - A predicate that no statement of both programs gives rows, derives or reads is rebuilt
//!   too, so that the new program can use its name with another number of columns.
//!
//! Since the stages are deterministic, a program that only gains statements usually keeps
//! everything that it stored.
//!
//! A replacement and a method that writes the given programs again accept changes of directives
//! that an extension that appends cannot make:
//!
//! - A `@prefix` or a `@type` that only one of the programs has leaves the statements of both
//!   as they are, since none of them can use a prefix or a type name that one program does not
//!   declare. A `@define` and an `@extern` have no effect.
//! - A `@declare` that only one of the programs has is a check of the new program,
//!   and changes no fact of its predicate.
//!   The predicate is rebuilt in three cases:
//!   the two programs name its columns differently,
//!   which places the named arguments of a statement of both anew;
//!   they fix different numbers of arguments for it;
//!   or it is an `@input`, whose added rows are checked against the declaration as they are
//!   stored again.
//!   An extension that appends checks a new declaration against the stored rows.
//! - A prefix that the two programs bind to different IRIs, a type name that they define
//!   differently, and a `@base` that only one of them has can change the meaning of any name
//!   or value.
//!   Every predicate is then rebuilt, and no derived row is kept.

use std::{collections::HashSet, hash::Hash, sync::Arc};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
};

use crate::{
    analysis::{NameScope, PredicateArguments},
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::compiled::CompiledProgram,
        evaluate::extensional::ExtensionalOrigin,
        staging::{
            LoadKind, StagedLoad,
            rebuild::{Pairing, input_predicate, unregister_from},
            translate::{StagedProgram, staged_statements},
        },
    },
    model::{ColumnDeclaration, Directive, Identifier, Program, Statement},
    pipeline::{Pipeline, StatementId},
};

/// The registered predicates that a change of the engine's program rebuilds.
struct Rebuilt {
    /// Whether these are all registered predicates, so that nothing stored is kept.
    all: bool,
    /// The predicates, by resolved name, in ascending order.
    predicates: Vec<String>,
    /// The predicates, by resolved name, that lost a statement that gave them rows,
    /// or that a change of their declaration rebuilds, whether they are registered or not.
    ///
    /// A rule of both programs may have read the rows that such a predicate loses.
    changed: Vec<String>,
}

impl Rebuilt {
    /// Returns whether the predicate with the given resolved name is rebuilt.
    fn contains(&self, name: &String) -> bool {
        self.predicates.binary_search(name).is_ok()
    }

    /// Returns whether the statements that give rows to the predicate with the given resolved
    /// name store them again: those of a rebuilt predicate,
    /// and those of a changed predicate that has no table,
    /// such as one whose imports read no row.
    fn stores_again(&self, name: &String) -> bool {
        self.contains(name) || self.changed.contains(name)
    }
}

/// Returns the prefix that a statement binds, if it is a `@prefix`.
fn bound_prefix(statement: &Statement) -> Option<&str> {
    match statement {
        Statement::Directive(Directive::Prefix(directive)) => Some(&directive.prefix),
        _ => None,
    }
}

/// Returns the type name that a statement defines, if it is a `@type`.
fn defined_type(statement: &Statement) -> Option<&Identifier> {
    match statement {
        Statement::Directive(Directive::Type(directive)) => Some(&directive.name),
        _ => None,
    }
}

/// Returns whether two lists of names have a name in common.
fn share_a_name<N>(one: impl Iterator<Item = N>, mut other: impl Iterator<Item = N>) -> bool
where
    N: Eq + Hash,
{
    let one: HashSet<N> = one.collect();

    other.any(|name| one.contains(&name))
}

/// Returns the names of the columns that a declaration of a predicate states,
/// or `None` if there is no declaration or it names no column.
fn column_names(columns: Option<&[ColumnDeclaration]>) -> Option<Vec<Option<&str>>> {
    let names: Vec<Option<&str>> = columns?
        .iter()
        .map(|column| column.name.as_deref())
        .collect();

    names.iter().any(Option::is_some).then_some(names)
}

/// Returns whether two declarations of a predicate name its columns differently,
/// so that the one places the named arguments of a statement differently than the other.
///
/// A program that declares no name for the columns has no statement with named arguments of
/// the predicate.
fn name_columns_differently(
    one: Option<&[ColumnDeclaration]>,
    other: Option<&[ColumnDeclaration]>,
) -> bool {
    matches!(
        (column_names(one), column_names(other)),
        (Some(one), Some(other)) if one != other
    )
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
    /// Extends the engine's program.
    pub(in crate::engine) fn begin_extension(
        &mut self,
        program: Program,
    ) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram
                .diagnostic()
                .with_hint("set a program first; an extension adds to the engine's program"));
        }

        self.start_loading(LoadKind::Extend, program, Vec::new())
    }

    /// Checks that an extension changes no `@base`, prefix, or parameter of the engine's
    /// program, which would change the meaning of its statements or the stored values.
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

    /// Translates the staged program of a method that changes the engine's program,
    /// and stores the rows of its facts, keeping what the engine's program stored as far as the
    /// new program has the same statements (see the module documentation).
    pub(super) fn change_staged(
        &mut self,
        load: &StagedLoad,
        program: &StagedProgram,
    ) -> Result<CompiledProgram, Diagnostic> {
        let held = self.held();
        let loaded_program = Arc::clone(&held.compiled);
        let loaded = staged_statements(&held.pipeline);
        let new = staged_statements(&load.pipeline);
        let pairing = Pairing::of(loaded.iter().copied(), new.iter().copied());
        let rebuilt = self.rebuilt_by(load, &pairing, &loaded, &new);

        // A fact of both programs is stored, and so is an import of both that a run read,
        // unless the statements of its predicate store their rows again.
        let unread: HashSet<usize> = self
            .unread
            .statements()
            .into_iter()
            .filter_map(|statement| pairing.new[statement])
            .collect();
        let preloaded: Vec<bool> = new
            .iter()
            .zip(&pairing.paired)
            .enumerate()
            .map(|(position, (statement, &kept))| {
                kept && !unread.contains(&position)
                    && !input_predicate(statement)
                        .and_then(|predicate| self.translation.resolve(predicate))
                        .is_some_and(|name| rebuilt.stores_again(&name))
            })
            .collect();

        // The rebuilt predicates are unregistered, so that the new program registers
        // them anew, and the translation checks the rows added to them against it.
        // Their tables are dropped only once the translation is done.
        let added = self.added_rows_of(&rebuilt.predicates);
        let checkpoint = self.checkpoint();
        let replaced = unregister_from(
            &mut self.translation,
            &mut self.stores.predicates,
            &rebuilt.predicates,
        );
        let translated = self.translate(load, program, preloaded.clone(), &added, checkpoint)?;
        let compiled = translated.compiled;
        self.unread = translated.unread;

        // What the engine records about a read import, and the reports about it,
        // stay while its rows do.
        let kept = |statement: usize| {
            let position = pairing.new.get(statement).copied().flatten()?;
            preloaded[position].then_some(position)
        };
        self.read_imports
            .retain_mut(|read| match kept(read.statement) {
                Some(position) => {
                    read.statement = position;
                    true
                }
                None => false,
            });
        self.reports.move_owners(kept);

        let replaced_tables: HashSet<TableId> = replaced.iter().copied().collect();
        self.drop_replaced(replaced);

        // The new rows of the program go into one new revision,
        // and the rows added to the rebuilt predicates into the next,
        // so that each forms a block of its own origin.
        self.assert_stored_types_of(&compiled, &translated.facts);
        let revision = Revision(self.run.step);
        let mut grown = self.store_input(translated.facts, revision, ExtensionalOrigin::Load);
        if !grown.is_empty() {
            self.run.step += 1;
        }
        let imported = translated
            .imported
            .iter()
            .map(|(table, rows)| (table, rows));
        self.assert_stored_types_of(&compiled, imported);
        let revision = Revision(self.run.step);
        let regained = self.store_input(translated.imported, revision, ExtensionalOrigin::AddRows);
        if !regained.is_empty() {
            self.run.step += 1;
            grown.extend(regained);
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

            // A change that leaves nothing to read or derive keeps the fixpoint.
            let settled = self.run.dirty.is_empty()
                && self.run.invalidated.is_empty()
                && self.unread.imports.is_empty();
            self.run.fixpoint &= settled;
        }

        Ok(compiled)
    }

    /// Returns the registered predicates that a program method rebuilds,
    /// from how the `loaded` statements pair with the `new` ones
    /// (see the module documentation),
    /// and the predicates whose imports the method reads again.
    ///
    /// The names of the engine's statements are resolved against its `@base` and prefixes,
    /// under which a statement of both programs means what it means in the new program,
    /// unless every predicate is rebuilt.
    /// Every predicate is rebuilt too if a changed statement names a predicate that cannot be
    /// resolved.
    fn rebuilt_by(
        &self,
        load: &StagedLoad,
        pairing: &Pairing,
        loaded: &[&Statement],
        new: &[&Statement],
    ) -> Rebuilt {
        let dropped = || pairing.dropped(loaded.iter().copied());

        let mut all = false;
        let mut changed: HashSet<String> = load.reread.iter().cloned().collect();
        if load.kind != LoadKind::Extend {
            match self.rebuilt_by_directives(pairing, loaded, new) {
                Some(redeclared) => changed.extend(redeclared),
                None => all = true,
            }
        }
        for predicate in dropped().filter_map(input_predicate) {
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

    /// Returns the predicates, by resolved name, that are rebuilt for the directives that only
    /// one of two programs has, or `None` if every predicate is rebuilt for them
    /// (see the module documentation).
    ///
    /// The names of a directive of the engine's program are resolved against its `@base` and
    /// prefixes, and those of a directive of the new program against the new program's.
    /// Every predicate is rebuilt too if a declared predicate cannot be resolved.
    fn rebuilt_by_directives(
        &self,
        pairing: &Pairing,
        loaded: &[&Statement],
        new: &[&Statement],
    ) -> Option<HashSet<String>> {
        let dropped = || pairing.dropped(loaded.iter().copied());
        let added = || pairing.added(new.iter().copied());
        let scope = NameScope::of(new.iter().copied());
        let held_name = |name: &Identifier| self.translation.resolve(name);
        let new_name = |name: &Identifier| scope.lookup(name);

        let rebinds = share_a_name(
            dropped().filter_map(bound_prefix),
            added().filter_map(bound_prefix),
        );
        let held_type = |name: &Identifier| self.translation.scope.type_name(name);
        let new_type = |name: &Identifier| scope.type_name(name);
        let redefines = share_a_name(
            dropped().filter_map(defined_type).filter_map(held_type),
            added().filter_map(defined_type).filter_map(new_type),
        );
        if rebinds || redefines {
            return None;
        }

        let mut redeclared = HashSet::new();
        let held = dropped().map(|statement| (statement, true));
        let replacing = added().map(|statement| (statement, false));
        for (statement, is_held) in held.chain(replacing) {
            let Statement::Directive(directive) = statement else {
                continue;
            };

            match directive {
                Directive::Declare(declare) if is_held => {
                    redeclared.insert(held_name(&declare.predicate)?);
                }
                Directive::Declare(declare) => {
                    redeclared.insert(new_name(&declare.predicate)?);
                }
                // A dropped import or `@input` is rebuilt for the rows that it gave,
                // an added one only adds rows, and the other two store none.
                Directive::Import(_)
                | Directive::Input(_)
                | Directive::Output(_)
                | Directive::Export(_) => {}
                // No statement of both programs uses a prefix or a type name that only one of
                // them declares, and the engine ignores the other two.
                Directive::Prefix(_)
                | Directive::Type(_)
                | Directive::Define(_)
                | Directive::Extern(_) => {}
                Directive::Base(_) | Directive::Parameter(_) | Directive::Use(_) => return None,
            }
        }
        if redeclared.is_empty() {
            return Some(redeclared);
        }

        let held = PredicateArguments::of(loaded.iter().copied(), held_name);
        let replacing = PredicateArguments::of(new.iter().copied(), new_name);
        redeclared.retain(|name| {
            self.translation.inputs.contains(name)
                || held.arity(name) != replacing.arity(name)
                || name_columns_differently(held.declared(name), replacing.declared(name))
        });

        Some(redeclared)
    }

    /// Carries the progress of the engine's rules over to the new program's.
    ///
    /// A rule of the new program whose statement is [paired](Pairing) with that of a rule of
    /// the engine's program continues where that rule left off, and the application log names it
    /// in place of that rule.
    /// `staged` is the pipeline of the new program.
    /// A new rule starts over, and its head tables are marked as gaining rows,
    /// so that the derived rows that depend on them through negation, aggregation or the test
    /// of an existential head are derived again.
    /// The head tables of a rule that the new program lacks are invalidated,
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
