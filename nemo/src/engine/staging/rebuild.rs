//! Rebuilding predicates: a loading method that changes the statements that give a predicate
//! its input rows unregisters the predicate before it translates the new program,
//! which registers it anew, and drops the old tables once the translation is done.

use std::collections::HashMap;

use nemo_physical::management::TableId;

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine, compile::translation::TranslationState, evaluate::extensional::ExtensionalOrigin,
        stores::Registered,
    },
    model::{Directive, Identifier, Statement},
    pipeline::RevisionId,
};

/// A table that a loading method replaces: the old table of a rebuilt predicate,
/// or the scratch table of its bound import.
pub(super) struct ReplacedTable {
    /// The resolved name of the predicate.
    pub(super) predicate: String,
    /// The table.
    pub(super) table: TableId,
}

/// Removes the predicates named in `names` from a translation state and the registered
/// predicates, and returns their tables, including the scratch tables of bound imports.
pub(super) fn unregister_from(
    state: &mut TranslationState,
    predicates: &mut HashMap<String, Registered>,
    names: &[String],
) -> Vec<ReplacedTable> {
    let mut replaced: Vec<ReplacedTable> = Vec::new();
    for name in names {
        if let Some(Registered { table, .. }) = predicates.remove(name) {
            state.seeds.remove(&table);
            state.plan.remove(name);
            state.open.remove(name);
            replaced.push(ReplacedTable {
                predicate: name.clone(),
                table,
            });
        }
        if let Some(scratch) = state.scratch.remove(name) {
            replaced.push(ReplacedTable {
                predicate: name.clone(),
                table: scratch,
            });
        }
    }

    replaced
}

/// Returns the predicate that a statement gives input rows, which is that of a fact, of an
/// import, or of an `@input`, whose rows come through
/// [import_rows](crate::engine::Engine::import_rows), or `None` for any other statement.
pub(super) fn input_predicate(statement: &Statement) -> Option<&Identifier> {
    match statement {
        Statement::Fact(fact) => Some(&fact.predicate),
        Statement::Directive(Directive::Import(import)) => Some(&import.predicate),
        Statement::Directive(Directive::Input(input)) => Some(&input.predicate),
        _ => None,
    }
}

impl Engine {
    /// Returns the statements of a revision.
    pub(super) fn statements_of(&self, revision: RevisionId) -> Vec<Statement> {
        self.pipeline
            .statements(revision)
            .map(|(_, statement)| statement.clone())
            .collect()
    }

    /// Drops the replaced tables with their extensional blocks,
    /// and forgets what the run state notes about them.
    ///
    /// The rows that were added through [import_rows](crate::engine::Engine::import_rows) to a
    /// replaced table cannot be reproduced from statements,
    /// so dropping them is reported with a warning.
    pub(super) fn drop_replaced(&mut self, replaced: Vec<ReplacedTable>) {
        for ReplacedTable { predicate, table } in replaced {
            let blocks = self.stores.extensional.remove(&table).unwrap_or_default();
            if blocks
                .iter()
                .any(|block| block.origin == ExtensionalOrigin::ImportRows)
            {
                self.pipeline
                    .report(EngineError::ImportedRowsDropped { predicate }.diagnostic());
            }

            self.run.forget_table(table);
            self.stores.manager.drop_table(table);
        }
    }
}
