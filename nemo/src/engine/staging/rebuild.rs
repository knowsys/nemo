//! Rebuilding predicates: a loading method that changes the statements that give a predicate
//! its input rows unregisters the predicate before it translates the new program,
//! which registers it anew, and drops the old tables once the translation is done.
//!
//! Which statements changed is read off a [Pairing] of the loaded program's statements with
//! the new program's.

use std::collections::{HashMap, VecDeque};

use nemo_physical::management::TableId;

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine, compile::translation::TranslationState, evaluate::extensional::ExtensionalOrigin,
        stores::Registered,
    },
    model::{Directive, Identifier, Statement},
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

/// How the statements of a loaded program pair with those of the program that replaces it.
///
/// Two statements pair if they are equal apart from their spans,
/// which includes the columns that an import
/// [only checks](crate::model::ImportDirective::checked_only).
/// Equal statements pair in program order,
/// so a statement that one program has more often than the other is unpaired as often.
pub(super) struct Pairing {
    /// Per statement of the loaded program, the position of the new program's statement
    /// that it is paired with, or `None` if the new program lacks it.
    pub(super) new: Vec<Option<usize>>,
    /// Per statement of the new program, whether a statement of the loaded program is
    /// paired with it.
    pub(super) paired: Vec<bool>,
}

impl Pairing {
    /// Pairs the statements of a loaded program with those of a new one.
    pub(super) fn of<'a>(
        loaded: impl IntoIterator<Item = &'a Statement>,
        new: impl IntoIterator<Item = &'a Statement>,
    ) -> Self {
        let mut unpaired: HashMap<&Statement, VecDeque<usize>> = HashMap::new();
        let mut count = 0;
        for (position, statement) in new.into_iter().enumerate() {
            unpaired.entry(statement).or_default().push_back(position);
            count = position + 1;
        }

        let new: Vec<Option<usize>> = loaded
            .into_iter()
            .map(|statement| unpaired.get_mut(statement)?.pop_front())
            .collect();
        let mut paired = vec![false; count];
        for &position in new.iter().flatten() {
            paired[position] = true;
        }

        Self { new, paired }
    }

    /// Returns the statements among `loaded`, the loaded program's, that the new program
    /// lacks.
    pub(super) fn dropped<'a>(
        &'a self,
        loaded: impl IntoIterator<Item = &'a Statement> + 'a,
    ) -> impl Iterator<Item = &'a Statement> + 'a {
        loaded
            .into_iter()
            .zip(&self.new)
            .filter(|(_, new)| new.is_none())
            .map(|(statement, _)| statement)
    }

    /// Returns the statements among `new`, the new program's, that the loaded program
    /// lacks.
    pub(super) fn added<'a>(
        &'a self,
        new: impl IntoIterator<Item = &'a Statement> + 'a,
    ) -> impl Iterator<Item = &'a Statement> + 'a {
        new.into_iter()
            .zip(&self.paired)
            .filter(|(_, paired)| !**paired)
            .map(|(statement, _)| statement)
    }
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
                self.reports.add(
                    EngineError::GivenFactsRemoved { predicate }.diagnostic(),
                    &self.sources,
                );
            }

            self.run.forget_table(table);
            self.stores.manager.drop_table(table);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::Program;

    /// Returns the statements of a program text.
    fn statements(text: &str) -> Vec<Statement> {
        let (program, problems) = Program::parse(text);
        assert!(problems.is_empty(), "{text}: {problems:?}");
        program.statements
    }

    /// Equal statements pair once each, in program order, wherever they stand in their texts:
    /// a statement that one program has more often than the other is unpaired as often.
    #[test]
    fn equal_statements_pair_once_each() {
        let loaded = statements("p(1) . p(1) . q(2) .");
        let new = statements("q(2) .\n  p(1) . r(3) . r(3) .");
        let pairing = Pairing::of(&loaded, &new);
        assert_eq!(pairing.new, [Some(1), None, Some(0)]);
        assert_eq!(pairing.paired, [true, true, false, false]);

        let texts = |statements: Vec<&Statement>| -> Vec<String> {
            statements.into_iter().map(ToString::to_string).collect()
        };
        assert_eq!(texts(pairing.dropped(&loaded).collect()), ["p(1) ."]);
        assert_eq!(texts(pairing.added(&new).collect()), ["r(3) .", "r(3) ."]);
    }
}
