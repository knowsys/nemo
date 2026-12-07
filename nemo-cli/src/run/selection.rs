//! Selecting the predicates that a run writes or prints.

use nemo::engine::{Engine, PredicateRole, PredicateSelection};

use crate::arguments::Mode;

/// Which predicates a run selects for writing or printing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Selection {
    /// The predicates that the program declares: its exports for writing,
    /// and its outputs for printing (see [Run::print](super::Run::print)).
    Declared,
    /// Every intensional predicate: those that rules or facts give facts.
    Intensional,
    /// Every extensional predicate: those that imports or `@input` can give facts.
    Extensional,
    /// Every predicate.
    All,
    /// No predicate.
    None,
}

impl Selection {
    /// Returns the selection a mode asks for.
    pub(super) fn of(mode: Mode) -> Self {
        match mode {
            Mode::Keep => Selection::Declared,
            Mode::Intensional => Selection::Intensional,
            Mode::Extensional => Selection::Extensional,
            Mode::All => Selection::All,
            Mode::None => Selection::None,
        }
    }

    /// Returns what the engine must be told to keep, so that it has every fact of the
    /// predicates that this selection writes or prints.
    ///
    /// It is `None` for [Declared](Self::Declared), whose predicates the engine keeps whole
    /// anyway, and for [None](Self::None).
    pub(super) fn kept(self) -> Option<PredicateSelection> {
        match self {
            Selection::Intensional => Some(PredicateSelection::Intensional),
            Selection::Extensional => Some(PredicateSelection::Extensional),
            Selection::All => Some(PredicateSelection::All),
            Selection::Declared | Selection::None => None,
        }
    }

    /// Returns whether a selection by role includes a predicate with `role`.
    ///
    /// [Declared](Self::Declared) and [None](Self::None) include no predicate by its role.
    fn admits(self, role: PredicateRole) -> bool {
        match self {
            Selection::Intensional => role.is_intensional(),
            Selection::Extensional => role.is_extensional(),
            Selection::All => true,
            Selection::Declared | Selection::None => false,
        }
    }

    /// Returns the predicates that the selection includes, in order.
    ///
    /// - [Declared](Self::Declared) includes the exported predicates,
    ///   in the order of the program's exports.
    ///   Printing selects its declared predicates itself.
    /// - A selection by role includes the predicates with a matching role, sorted by name.
    /// - [None](Self::None) includes no predicate.
    ///
    /// An export of a predicate that no statement uses is included only by
    /// [Declared](Self::Declared), since the engine lists no such predicate.
    pub(super) fn reaches(self, engine: &Engine) -> Vec<String> {
        match self {
            Selection::None => Vec::new(),
            Selection::Declared => engine
                .exports()
                .iter()
                .map(|specification| specification.predicate.clone())
                .collect(),
            selection => engine
                .predicates()
                .into_iter()
                .filter(|info| selection.admits(info.role))
                .map(|info| info.name)
                .collect(),
        }
    }
}
