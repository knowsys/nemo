//! The program's predicates, as the result methods name and describe them.
//!
//! The predicates are those of the written program.
//! A predicate is *kept in full* if the engine stores every one of its facts.
//! Every output is kept in full: every predicate that the program declares `@output` or
//! exports, or, if it declares none, that its rules and facts give facts,
//! and every predicate that [keep_predicates](Engine::keep_predicates) selects.
//! So is every predicate that an output needs and that rules and facts give facts.
//! An imported predicate can be stored partially, without the columns or rows that no
//! rule can use, or not at all, if the rules query its import at the endpoint.
//! A predicate that no output needs is neither kept nor derived.
//! The methods that deliver a predicate's facts fail for a predicate that is not kept in full.

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{Revision, TableId},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        loaded::LoadedProgram,
        stores::Registered,
        transform::{
            filter_pushdown::FilterPushdown, projection_pushdown::LeftOutColumns,
            sparql_rewrite::SparqlRewrite, unused::UnusedStatements,
        },
    },
};

/// Where a predicate's rows come from.
///
/// A fact counts as a rule without a body,
/// so the rules and facts of a program give facts to its *intensional* predicates,
/// and its imports and `@input` directives give facts to its *extensional* ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateRole {
    /// Given facts by no written rule or fact.
    ///
    /// Its facts, if any, come from imports,
    /// or from rows added through [add_rows](Engine::add_rows) to an `@input`.
    Extensional,
    /// Given facts by written rules and facts only.
    Intensional,
    /// Given facts by written rules or facts, and by imports or an `@input` as well.
    Both,
}

impl PredicateRole {
    /// Returns the role's name: `extensional`, `intensional`, or `both`.
    pub fn name(self) -> &'static str {
        match self {
            PredicateRole::Extensional => "extensional",
            PredicateRole::Intensional => "intensional",
            PredicateRole::Both => "both",
        }
    }

    /// Returns whether written rules or facts give the predicate facts.
    pub fn is_intensional(self) -> bool {
        matches!(self, PredicateRole::Intensional | PredicateRole::Both)
    }

    /// Returns whether the predicate can get facts from imports or an `@input`.
    pub fn is_extensional(self) -> bool {
        matches!(self, PredicateRole::Extensional | PredicateRole::Both)
    }
}

/// Predicates that [keep_predicates](Engine::keep_predicates) selects.
///
/// A selection by role selects by the [roles](PredicateRole) that
/// [predicates](Engine::predicates) lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PredicateSelection {
    /// The predicates with these resolved names, as [predicates](Engine::predicates) lists
    /// them.
    Named(Vec<String>),
    /// Every predicate that written rules or facts give facts:
    /// those whose role is intensional or both.
    Intensional,
    /// Every predicate that can get facts from imports or an `@input`:
    /// those whose role is extensional or both.
    Extensional,
    /// Every predicate.
    All,
}

/// One predicate of the program, as [predicates](Engine::predicates) lists it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateInfo {
    /// The predicate's resolved name (see [predicates](Engine::predicates)).
    pub name: String,
    /// Its number of columns.
    pub arity: usize,
    /// Where its rows come from.
    pub role: PredicateRole,
}

/// The numbers of input and of derived facts of the program's predicates.
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) struct FactCounts {
    /// The number of facts that the program's facts, imports and `@input` gave.
    pub(in crate::engine) input: usize,
    /// The number of facts that reasoning stored.
    pub(in crate::engine) derived: usize,
}

/// How much the engine stores of the facts that the written program gives a predicate.
enum StoredExtent {
    /// Every fact is stored, in this table.
    Whole(TableId),
    /// The imports leave out the columns or rows that no rule can use.
    Partial {
        /// The arguments left out, as positions counted from 0.
        pruned: Vec<usize>,
        /// Whether the rows that no rule can use were left out.
        filtered: bool,
    },
    /// This table holds, with every column, the facts that the program derives as a pipeline
    /// transformation rewrote it, and the transformation does not keep the predicate whole.
    Narrowed(TableId),
    /// There is no table, since the rules query the predicate's import at its endpoint.
    Absent,
    /// No output needs the predicate, so its facts are neither kept nor derived.
    Unneeded,
}

impl Engine {
    /// Returns the arity of a predicate of the program,
    /// or `None` for a name the program never used.
    ///
    /// It is the number of arguments that the written statements fix (see
    /// [WrittenProgram::arity](crate::engine::written::WrittenProgram::arity)),
    /// or else the width of the predicate's table,
    /// such as for an import whose resource gave its number of columns.
    pub(crate) fn arity_of(&self, predicate: &str) -> Option<usize> {
        if !self.names(predicate) {
            return None;
        }

        let written = self
            .loaded
            .as_ref()
            .and_then(|loaded| loaded.written.arity(predicate));
        written.or_else(|| {
            let &Registered { width, .. } = self.stores.predicates.get(predicate)?;
            Some(width)
        })
    }

    /// Returns the program's [outputs](crate::engine#outputs).
    ///
    /// They are the predicates that the program declares `@output` or exports,
    /// in declaration order.
    /// If it declares neither, they are the predicates that have rules or facts, sorted by name.
    /// Returns none before [set_program](Self::set_program).
    pub fn outputs(&self) -> Vec<String> {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => written.outputs().to_vec(),
            None => Vec::new(),
        }
    }

    /// Returns the predicates that the program declares with `@output`, in declaration order,
    /// or none before [set_program](Self::set_program).
    ///
    /// They are among the [outputs](Self::outputs), which also include the exports.
    pub fn declared_outputs(&self) -> Vec<String> {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => written.declared_outputs().to_vec(),
            None => Vec::new(),
        }
    }

    /// Returns where a predicate's rows come from (see [predicate](Self::predicate)).
    pub(in crate::engine) fn role_of(&self, name: &str) -> PredicateRole {
        let (intensional, extensional) = match &self.loaded {
            Some(LoadedProgram { written, .. }) => {
                (written.is_intensional(name), written.is_extensional(name))
            }
            None => (false, true),
        };
        match (intensional, extensional) {
            (true, true) => PredicateRole::Both,
            (true, false) => PredicateRole::Intensional,
            (false, _) => PredicateRole::Extensional,
        }
    }

    /// Returns the numbers of input and of derived facts of the program's predicates.
    ///
    /// The extensional rows of a predicate count as input
    /// if a written fact, import, or `@input` produces facts for it.
    /// Every other row counts as derived,
    /// so the rows of an import with which a transformation replaced a written rule count as
    /// derived.
    pub(in crate::engine) fn fact_counts(&self) -> FactCounts {
        let range = Revision(0)..Revision(self.run.step.max(1));
        let (mut input, mut derived) = (0, 0);
        for name in self.listed() {
            let Some(&Registered { table, .. }) = self.stores.predicates.get(&name) else {
                continue;
            };

            let has_input_facts = self
                .loaded
                .as_ref()
                .is_none_or(|loaded| loaded.written.has_input_facts(&name));
            let blocks = self
                .stores
                .extensional
                .get(&table)
                .filter(|_| has_input_facts);
            let outside: usize = blocks.map_or(0, |blocks| {
                blocks
                    .iter()
                    .map(|block| self.stores.manager.row_count(table, block.range.clone()))
                    .sum()
            });
            let total = self.stores.manager.row_count(table, range.clone());
            input += outside;
            derived += total - outside;
        }

        FactCounts { input, derived }
    }

    /// Returns the names of the program's predicates:
    /// the written program's, or every registered one if no program is loaded.
    pub(in crate::engine) fn listed(&self) -> Vec<String> {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => {
                written.predicates().map(str::to_owned).collect()
            }
            None => self.stores.predicates.keys().cloned().collect(),
        }
    }

    /// Returns whether a name is one of the program's predicates.
    fn names(&self, predicate: &str) -> bool {
        match &self.loaded {
            Some(LoadedProgram { written, .. }) => written.names(predicate),
            None => self.stores.predicates.contains_key(predicate),
        }
    }

    /// Returns the table and the number of columns of a predicate of the program that is
    /// kept in full: with every column,
    /// and with every fact that the written program gives it.
    ///
    /// The result methods and a trace read only such a predicate,
    /// since the stored facts of any other are a part of what the program derives.
    ///
    /// # Errors
    ///
    /// Fails if the engine has no program,
    /// for a name that is not one of the program's predicates,
    /// and for a predicate that is not kept in full, naming what it leaves out.
    pub(crate) fn whole_predicate(&self, predicate: &str) -> Result<Registered, Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }
        self.refuse_unneeded(predicate)?;
        let Some(arity) = self.arity_of(predicate) else {
            return Err(EngineError::UnknownPredicate {
                predicate: predicate.to_owned(),
            }
            .diagnostic());
        };

        // A predicate kept in full has a table column for each argument.
        match self.stored_extent(predicate) {
            StoredExtent::Whole(table) => Ok(Registered {
                table,
                width: arity,
            }),
            extent => Err(not_kept_in_full(predicate, extent)),
        }
    }

    /// Returns whether a predicate that every transformation keeps whole has no number of
    /// arguments:
    /// an output that no other statement names,
    /// or a predicate whose number of arguments only its rows show,
    /// from its imports or from [add_rows](Engine::add_rows), while it has none.
    ///
    /// Such a predicate has no table, and no rows.
    pub(crate) fn is_unsized(&self, predicate: &str) -> bool {
        self.loaded.is_some()
            && self.names(predicate)
            && self.arity_of(predicate).is_none()
            && self.narrowing_transformations(predicate).is_empty()
    }

    /// Fails for a predicate of the program that no output needs,
    /// whose facts the engine neither keeps nor derives.
    ///
    /// The methods that read a predicate check this before its number of columns,
    /// which no statement of the engine's program may give, as for an import that is not read.
    pub(crate) fn refuse_unneeded(&self, predicate: &str) -> Result<(), Diagnostic> {
        if self.names(predicate)
            && self
                .narrowing_transformations(predicate)
                .contains(&UnusedStatements::NAME)
        {
            return Err(not_kept_in_full(predicate, StoredExtent::Unneeded));
        }

        Ok(())
    }

    /// Returns the table and the number of columns of a predicate of the program whose
    /// stored facts have entry ids, which are their positions in the table.
    ///
    /// These are the predicates that are kept in full.
    /// A predicate that a transformation other than the filter pushdown narrowed has them
    /// too, for the facts that the engine stores.
    pub(crate) fn entry_id_table(&self, predicate: &str) -> Option<Registered> {
        self.loaded.as_ref()?;
        let arity = self.arity_of(predicate)?;

        // These tables have a column for each argument.
        match self.stored_extent(predicate) {
            StoredExtent::Whole(table) | StoredExtent::Narrowed(table) => Some(Registered {
                table,
                width: arity,
            }),
            StoredExtent::Partial { .. } | StoredExtent::Absent | StoredExtent::Unneeded => None,
        }
    }

    /// Returns the table and the number of columns of a predicate of the program whose facts the
    /// engine stores with every argument.
    ///
    /// The table can have only a part of the facts that the written program gives the predicate.
    /// Returns `None` for a predicate that no output needs,
    /// for one whose import the rules query at its endpoint,
    /// and for one whose imports leave out an argument.
    pub(crate) fn stored_facts_table(&self, predicate: &str) -> Option<Registered> {
        self.loaded.as_ref()?;
        let width = self.arity_of(predicate)?;
        let table = match self.stored_extent(predicate) {
            StoredExtent::Whole(table) | StoredExtent::Narrowed(table) => table,
            StoredExtent::Partial { pruned, .. } if pruned.is_empty() => {
                self.stores.predicates.get(predicate)?.table
            }
            StoredExtent::Partial { .. } | StoredExtent::Absent | StoredExtent::Unneeded => {
                return None;
            }
        };

        Some(Registered { table, width })
    }

    /// Returns whether the engine stores the facts of a predicate of the program without one or
    /// more of their arguments, which the predicate's imports leave out.
    pub(crate) fn stores_without_an_argument(&self, predicate: &str) -> bool {
        matches!(
            self.stored_extent(predicate),
            StoredExtent::Partial { pruned, .. } if !pruned.is_empty()
        )
    }

    /// Returns the names of the transformations that rewrote the engine's program and do not
    /// keep a predicate whole.
    ///
    /// No transformation narrows a protected predicate.
    fn narrowing_transformations(&self, predicate: &str) -> Vec<&'static str> {
        let Some(loaded) = &self.loaded else {
            return Vec::new();
        };
        if loaded.written.is_protected(predicate) {
            return Vec::new();
        }

        loaded
            .pipeline
            .applications()
            .iter()
            .filter(|application| !application.keeps_whole(predicate))
            .map(|application| application.transformation_name())
            .collect()
    }

    /// Returns the arguments of a predicate that its imports leave out, as positions counted
    /// from 0, since nothing reads them.
    fn left_out_arguments(&self, predicate: &str) -> Vec<usize> {
        let Some(loaded) = &self.loaded else {
            return Vec::new();
        };

        loaded
            .pipeline
            .applications()
            .iter()
            .filter_map(|application| application.record::<LeftOutColumns>())
            .flat_map(|record| record.left_out(predicate))
            .collect()
    }

    /// Returns how much the engine stores of the facts that the written program gives a
    /// predicate.
    fn stored_extent(&self, predicate: &str) -> StoredExtent {
        // A declaration may register a predicate whose statements the transformations removed:
        // one that no output needs, a plain import whose readers the SPARQL rewrite made
        // query the endpoint, or one whose imports load into a predicate with fewer arguments.
        let narrowing = self.narrowing_transformations(predicate);
        if narrowing.contains(&UnusedStatements::NAME) {
            return StoredExtent::Unneeded;
        }
        let pruned = self.left_out_arguments(predicate);
        let filtered = narrowing.contains(&FilterPushdown::NAME);
        if !pruned.is_empty() {
            return StoredExtent::Partial { pruned, filtered };
        }
        let Some(&Registered { table, .. }) = self.stores.predicates.get(predicate) else {
            return StoredExtent::Absent;
        };
        if narrowing.contains(&SparqlRewrite::NAME) {
            return StoredExtent::Absent;
        }

        if filtered {
            StoredExtent::Partial { pruned, filtered }
        } else if narrowing.is_empty() {
            StoredExtent::Whole(table)
        } else {
            StoredExtent::Narrowed(table)
        }
    }
}

/// Returns the error for a predicate that the engine does not keep in full, which names
/// what it leaves out in the program's terms.
fn not_kept_in_full(predicate: &str, extent: StoredExtent) -> Diagnostic {
    let missing = match extent {
        StoredExtent::Whole(_) => unreachable!("a predicate kept in full is delivered"),
        StoredExtent::Partial { pruned, filtered } => {
            let arguments: Vec<String> = pruned
                .iter()
                .map(|position| (position + 1).to_string())
                .collect();
            let arguments = match arguments.split_last() {
                None => None,
                Some((last, [])) => Some((format!("argument {last} is"), "it")),
                Some((last, rest)) => Some((
                    format!("arguments {} and {last} are", rest.join(", ")),
                    "them",
                )),
            };
            match (arguments, filtered) {
                (Some((arguments, them)), false) => {
                    format!("{arguments} left out, since no rule uses {them}")
                }
                (Some((arguments, _)), true) => format!(
                    "{arguments} left out, and only the facts that the rules can use are kept"
                ),
                (None, _) => String::from("only the facts that the rules can use are kept"),
            }
        }
        StoredExtent::Narrowed(_) => {
            String::from("the engine derives only the part of its facts that the outputs need")
        }
        StoredExtent::Absent => String::from(
            "its facts are fetched from the endpoint as the rules ask for them, and are not kept",
        ),
        StoredExtent::Unneeded => {
            String::from("no output needs its facts, so they are neither kept nor derived")
        }
    };

    EngineError::NotKeptInFull {
        predicate: predicate.to_owned(),
        missing,
    }
    .diagnostic()
    .with_hint("declare it `@output`, or have the engine keep it and reason again")
}
