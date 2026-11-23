//! The program's predicates, as the result methods name and describe them.
//!
//! The predicates are those of the written program,
//! and those with rows added through [import_rows](crate::engine::Engine::import_rows).
//! A predicate is *stored whole* if the engine stores every one of its facts.
//! Every derived predicate is stored whole,
//! and so is every predicate that the program declares `@output` or exports.
//! Only an imported predicate can be stored partially, without the columns or rows that no
//! rule can use, or not at all, if the rules query its import at the endpoint.
//! The methods that deliver a predicate's facts fail for a predicate that is not stored whole.

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine, evaluate::extensional::ExtensionalOrigin, loaded::LoadedProgram,
        stores::Registered, transform::filter_pushdown::FilterPushdown,
    },
};

/// Where a predicate's rows come from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateRole {
    /// Not derived by any written rule.
    ///
    /// Its facts, if any, come from facts, imports, `@input`,
    /// or rows added through [import_rows](Engine::import_rows).
    Extensional,
    /// Derived by rules only.
    Derived,
    /// Derived by rules, and given input facts as well.
    Both,
}

impl PredicateRole {
    /// Returns the role's name: `extensional`, `derived`, or `both`.
    pub fn name(self) -> &'static str {
        match self {
            PredicateRole::Extensional => "extensional",
            PredicateRole::Derived => "derived",
            PredicateRole::Both => "both",
        }
    }

    /// Returns whether rules derive into the predicate.
    pub fn is_derived(self) -> bool {
        matches!(self, PredicateRole::Derived | PredicateRole::Both)
    }

    /// Returns whether the predicate can hold input facts.
    pub fn is_extensional(self) -> bool {
        matches!(self, PredicateRole::Extensional | PredicateRole::Both)
    }
}

/// One predicate of the program, as [predicates](Engine::predicates) lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateInfo {
    /// The predicate's resolved name.
    pub name: String,
    /// Its number of columns.
    pub arity: usize,
    /// Where its rows come from.
    pub role: PredicateRole,
}

/// The numbers of loaded and of derived facts of the program's predicates.
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) struct FactCounts {
    /// The number of input facts.
    pub(in crate::engine) loaded: usize,
    /// The number of facts that reasoning stored.
    pub(in crate::engine) derived: usize,
}

/// How much of a predicate's facts the engine stores.
enum StoredExtent {
    /// Every fact is stored, in this table.
    Whole(TableId),
    /// The table leaves out the columns or rows that no rule can use.
    Partial {
        /// The columns left out, by position.
        pruned: Vec<usize>,
        /// Whether the rows that no rule can use were left out.
        filtered: bool,
    },
    /// There is no table, since the rules query the predicate's import at its endpoint.
    Absent,
}

impl Engine {
    /// Returns the number of columns of a predicate of the program,
    /// or `None` for a name the program never used.
    pub(crate) fn arity_of(&self, predicate: &str) -> Option<usize> {
        if !self.names(predicate) {
            return None;
        }

        match self.stores.predicates.get(predicate) {
            Some(&Registered {
                arity: delivered, ..
            }) => Some(
                self.translation
                    .plan
                    .stored_layout(predicate, delivered)
                    .kept(),
            ),
            None => self.loaded.as_ref()?.written.arity(predicate).or_else(|| {
                self.translation
                    .declarations
                    .get(predicate)
                    .map(|declaration| declaration.types.len())
            }),
        }
    }

    /// Returns the program's outputs.
    ///
    /// They are the predicates that the program declares `@output` or exports,
    /// in declaration order.
    /// If it declares neither, they are the predicates that its rules derive, sorted by name.
    /// An output is stored whole,
    /// so [rows](Self::rows) and [count](Self::count) deliver all of its facts.
    pub fn outputs(&self) -> Vec<String> {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) if !written.declared_outputs().is_empty() => {
                written.declared_outputs().to_vec()
            }
            Some(_) => self
                .predicates()
                .into_iter()
                .filter(|info| info.role.is_derived())
                .map(|info| info.name)
                .collect(),
            None => Vec::new(),
        }
    }

    /// Returns where a predicate's rows come from (see [predicate](Self::predicate)).
    pub(in crate::engine) fn role_of(&self, name: &str) -> PredicateRole {
        let (derives, has_input_facts) = match &self.loaded {
            Some(LoadedProgram { written, .. }) => {
                (written.derives(name), written.has_input_facts(name))
            }
            None => (false, true),
        };
        match (derives, has_input_facts || self.holds_imported_rows(name)) {
            (true, true) => PredicateRole::Both,
            (true, false) => PredicateRole::Derived,
            (false, _) => PredicateRole::Extensional,
        }
    }

    /// Returns the numbers of loaded and of derived facts of the program's predicates.
    ///
    /// A block of extensional rows counts as loaded if it was added through
    /// [import_rows](crate::engine::Engine::import_rows),
    /// or if a written fact, import, or `@input` produces facts for the predicate.
    /// Every other row counts as derived,
    /// so the rows of an import with which a pipeline stage replaced a written rule count as
    /// derived.
    pub(in crate::engine) fn fact_counts(&self) -> FactCounts {
        let range = Revision(0)..Revision(self.run.step.max(1));
        let (mut loaded, mut derived) = (0, 0);
        for name in self.listed() {
            let Some(&Registered { table, .. }) = self.stores.predicates.get(&name) else {
                continue;
            };

            let has_input_facts = self
                .loaded
                .as_ref()
                .is_none_or(|loaded| loaded.written.has_input_facts(&name));
            let outside: usize = self.stores.extensional.get(&table).map_or(0, |blocks| {
                blocks
                    .iter()
                    .filter(|block| {
                        has_input_facts || block.origin == ExtensionalOrigin::ImportRows
                    })
                    .map(|block| self.stores.manager.row_count(table, block.range.clone()))
                    .sum()
            });
            let total = self.stores.manager.row_count(table, range.clone());
            loaded += outside;
            derived += total - outside;
        }

        FactCounts { loaded, derived }
    }

    /// Returns whether rows were added to a predicate through
    /// [import_rows](crate::engine::Engine::import_rows).
    pub(in crate::engine) fn holds_imported_rows(&self, predicate: &str) -> bool {
        self.stores
            .predicates
            .get(predicate)
            .is_some_and(|Registered { table, .. }| {
                self.stores.extensional.get(table).is_some_and(|blocks| {
                    blocks
                        .iter()
                        .any(|block| block.origin == ExtensionalOrigin::ImportRows)
                })
            })
    }

    /// Returns the resolved names of the predicates with rows added through
    /// [import_rows](crate::engine::Engine::import_rows),
    /// whether they wait for the first load or are stored.
    pub(in crate::engine) fn imported_predicates(&self) -> Vec<String> {
        let mut names = self.unloaded_rows.predicates();
        names.extend(
            self.stores
                .predicates
                .keys()
                .filter(|name| self.holds_imported_rows(name))
                .cloned(),
        );
        names
    }

    /// Returns the names of the program's predicates:
    /// the written program's and those with rows added through
    /// [import_rows](crate::engine::Engine::import_rows),
    /// or every registered one if no program is loaded.
    pub(in crate::engine) fn listed(&self) -> Vec<String> {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => {
                let mut names: Vec<String> = written.predicates().map(str::to_owned).collect();
                names.extend(
                    self.stores
                        .predicates
                        .keys()
                        .filter(|name| !written.names(name) && self.holds_imported_rows(name))
                        .cloned(),
                );
                names
            }
            None => self.stores.predicates.keys().cloned().collect(),
        }
    }

    /// Returns whether a name is one of the program's predicates.
    fn names(&self, predicate: &str) -> bool {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => {
                written.names(predicate) || self.holds_imported_rows(predicate)
            }
            None => self.stores.predicates.contains_key(predicate),
        }
    }

    /// Returns the table and the number of columns of a predicate of
    /// the program.
    ///
    /// # Errors
    ///
    /// Fails for a predicate that the program never used, and for one that a pipeline stage
    /// introduced, which no user wrote.
    pub(crate) fn written_predicate(&self, predicate: &str) -> Result<Registered, Diagnostic> {
        match self.stores.predicates.get(predicate) {
            Some(&registered) if self.names(predicate) => Ok(registered),
            _ => Err(EngineError::UnknownPredicate {
                predicate: predicate.to_owned(),
            }
            .diagnostic()),
        }
    }

    /// Returns the table and the number of columns of a predicate of the program that the
    /// engine stores whole.
    ///
    /// # Errors
    ///
    /// Fails if no program is loaded,
    /// for a name that is not one of the program's predicates,
    /// and for a predicate that the engine does not store whole, naming what it leaves out.
    pub(crate) fn whole_predicate(&self, predicate: &str) -> Result<Registered, Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }
        let Some(arity) = self.arity_of(predicate) else {
            return Err(EngineError::UnknownPredicate {
                predicate: predicate.to_owned(),
            }
            .diagnostic());
        };

        match self.stored_extent(predicate) {
            StoredExtent::Whole(table) => Ok(Registered { table, arity }),
            extent => Err(not_stored_whole(predicate, extent)),
        }
    }

    /// Returns the table and the number of columns of a predicate of the program if the
    /// engine stores every fact that the written program derives for it.
    ///
    /// The predicate must be [stored whole](Self::whole_predicate),
    /// and the pipeline stages must keep it whole:
    /// it is protected, or every stage that rewrote the program says that its rewrite derives
    /// all of the predicate's facts.
    /// The methods that read a predicate's facts read only such a predicate,
    /// since the stored facts of any other are a part of what the program derives.
    ///
    /// # Errors
    ///
    /// Fails as [whole_predicate](Self::whole_predicate) does,
    /// and for a predicate that a stage does not keep whole.
    pub(crate) fn complete_predicate(&self, predicate: &str) -> Result<Registered, Diagnostic> {
        let registered = self.whole_predicate(predicate)?;
        let Some(LoadedProgram {
            written, revision, ..
        }) = &self.loaded
        else {
            return Err(EngineError::NoProgram.diagnostic());
        };

        let kept = written.is_protected(predicate)
            || self
                .pipeline
                .applications(*revision)
                .iter()
                .all(|application| application.keeps_whole(predicate));
        if kept {
            return Ok(registered);
        }

        Err(EngineError::NotStoredWhole {
            predicate: predicate.to_owned(),
            missing: String::from(
                "the program is evaluated in a rewritten form, which derives only a part of \
                 its facts",
            ),
        }
        .diagnostic()
        .with_hint("declare it `@output`"))
    }

    /// Returns the table of a predicate of the written program if the engine stores every
    /// fact that the written program derives for it
    /// (see [complete_predicate](Self::complete_predicate)), and `None` otherwise.
    ///
    /// A node query reads such a predicate from the store, and derives any other again.
    pub(crate) fn kept_whole(&self, predicate: &str) -> Option<TableId> {
        self.complete_predicate(predicate)
            .ok()
            .map(|registered| registered.table)
    }

    /// Returns whether the filter pushdown stage made the imports of a predicate leave rows
    /// out.
    fn filtered_by_stage(&self, predicate: &str) -> bool {
        self.loaded.as_ref().is_some_and(|loaded| {
            self.pipeline
                .applications(loaded.revision)
                .iter()
                .any(|application| {
                    application.stage_name() == FilterPushdown::NAME
                        && !application.keeps_whole(predicate)
                })
        })
    }

    /// Returns how much of a predicate's facts the engine stores.
    fn stored_extent(&self, predicate: &str) -> StoredExtent {
        let Some(&Registered {
            table,
            arity: delivered,
        }) = self.stores.predicates.get(predicate)
        else {
            return StoredExtent::Absent;
        };

        let layout = self.translation.plan.stored_layout(predicate, delivered);
        let pruned: Vec<usize> = (0..layout.kept())
            .filter(|&column| layout.is_pruned(column))
            .collect();
        let filtered = self.filtered_by_stage(predicate);
        if pruned.is_empty() && !filtered {
            StoredExtent::Whole(table)
        } else {
            StoredExtent::Partial { pruned, filtered }
        }
    }
}

/// Returns the error for a predicate that the engine does not store whole, which names
/// what it leaves out in the program's terms.
fn not_stored_whole(predicate: &str, extent: StoredExtent) -> Diagnostic {
    let (missing, hint) = match extent {
        StoredExtent::Whole(_) => unreachable!("a predicate stored whole is delivered"),
        StoredExtent::Partial { pruned, filtered } => {
            let columns: Vec<String> = pruned
                .iter()
                .map(|column| (column + 1).to_string())
                .collect();
            let columns = match columns.split_last() {
                None => None,
                Some((last, [])) => Some((format!("column {last} is"), "it")),
                Some((last, rest)) => Some((
                    format!("columns {} and {last} are", rest.join(", ")),
                    "them",
                )),
            };
            let missing = match (columns, filtered) {
                (Some((columns, them)), false) => {
                    format!("{columns} not stored, since no rule reads {them}")
                }
                (Some((columns, _)), true) => format!(
                    "{columns} not stored, and only the rows the rules reading it can use are \
                     kept"
                ),
                (None, _) => String::from("only the rows the rules reading it can use are stored"),
            };
            (
                missing,
                "declare it `@output`, or call `retain_imports()` before loading",
            )
        }
        StoredExtent::Absent => (
            String::from("it is not stored, since the rules reading it query it at its endpoint"),
            "declare it `@output`",
        ),
    };

    EngineError::NotStoredWhole {
        predicate: predicate.to_owned(),
        missing,
    }
    .diagnostic()
    .with_hint(hint)
}
