//! The names of the module instances of a linked program.

use std::collections::HashMap;

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::ModuleError,
    engine::link::INSTANCE_SEPARATOR,
    model::{Identifier, IdentifierRole, Span, Statement},
};

/// The names of the module instances of a linked program.
///
/// Linking names a predicate of an instance by its *path*:
/// the aliases of the `@use`s that lead to the instance, and the predicate's resolved name in
/// its module, joined by `::`, as in `closure::reach`.
#[derive(Debug, Clone, Default)]
pub(in crate::engine) struct InstanceNames {
    /// The prefix of the names of each instance: its aliases, each followed by `::`,
    /// as in `closure::` or, for an instance inside that one, `closure::inner::`.
    namespaces: Vec<String>,
    /// The resolved name of the predicate that each `alias::name` which the program can write
    /// stands for, by that text.
    ///
    /// It differs from the text for an input that a module offers,
    /// which stands for the predicate that the `@use` binds to it,
    /// and for a name of a module with a base IRI.
    offered: HashMap<String, String>,
}

impl InstanceNames {
    /// Creates the names from the prefix of each instance,
    /// and from what each `alias::name` that the program can write stands for.
    pub(super) fn new(namespaces: Vec<String>, offered: HashMap<String, String>) -> Self {
        Self {
            namespaces,
            offered,
        }
    }

    /// Adds the names of the instances of another program.
    pub(in crate::engine) fn append(&mut self, mut other: Self) {
        self.namespaces.append(&mut other.namespaces);
        self.offered.extend(other.offered);
    }

    /// Splits the resolved name of a predicate into the path of its instance and its name in
    /// the module, if it is a predicate of an instance and that name is written bare.
    ///
    /// The two parts, joined by `::`, are the resolved name.
    pub(in crate::engine) fn path<'a>(&'a self, predicate: &'a str) -> Option<(&'a str, &'a str)> {
        self.namespaces.iter().find_map(|namespace| {
            let name = predicate.strip_prefix(namespace.as_str())?;
            let instance = namespace.strip_suffix(INSTANCE_SEPARATOR)?;

            Identifier::is_bare_predicate(name).then_some((instance, name))
        })
    }

    /// Returns the resolved name of the predicate that `instance::name` stands for.
    ///
    /// It is what the program reads the name as, if a `@use` of the program has the alias
    /// `instance` and its module offers `name`.
    /// Any other name of an instance is read as a path,
    /// so that it names a predicate that the module does not offer.
    /// Fails if the program has no instance with the path `instance`, with a diagnostic at
    /// `span`.
    pub(in crate::engine) fn predicate(
        &self,
        instance: &str,
        name: &str,
        span: Option<Span>,
    ) -> Result<String, Diagnostic> {
        let path = instance_name(instance, name);
        if let Some(predicate) = self.offered.get(&path) {
            return Ok(predicate.clone());
        }
        if self.instances().any(|known| known == instance) {
            return Ok(path);
        }

        // An instance inside another has no alias that a program can write.
        let mut aliases: Vec<&str> = self
            .instances()
            .filter(|known| !known.contains(INSTANCE_SEPARATOR))
            .collect();
        aliases.sort_unstable();
        aliases.dedup();
        let mut problem = ModuleError::UnknownModule {
            module: instance.to_owned(),
        }
        .at(span);
        if !aliases.is_empty() {
            problem = problem.with_note(format!("the aliases in use are: {}", aliases.join(", ")));
        }

        Err(problem)
    }

    /// Returns a statement of the linked program with every predicate of an instance that has
    /// a [path](Self::path) named by it, as in `closure::reach(?x, ?y)`.
    pub(in crate::engine) fn with_paths(&self, statement: &Statement) -> Statement {
        let mut by_path = |identifier: &Identifier,
                           role: IdentifierRole,
                           _: Option<Span>|
         -> Result<Option<Identifier>, Diagnostic> {
            let Identifier::Iri(predicate) = identifier else {
                return Ok(None);
            };
            if role != IdentifierRole::Predicate {
                return Ok(None);
            }

            Ok(self
                .path(predicate)
                .map(|(instance, name)| Identifier::Qualified {
                    module: instance.to_owned(),
                    name: name.to_owned(),
                }))
        };
        let mut statement = statement.clone();
        statement
            .rename_identifiers(&mut by_path)
            .expect("a renaming that returns no error fails nowhere");

        statement
    }

    /// Returns the path of each instance.
    fn instances(&self) -> impl Iterator<Item = &str> {
        self.namespaces
            .iter()
            .filter_map(|namespace| namespace.strip_suffix(INSTANCE_SEPARATOR))
    }
}

/// Returns the text `instance::name`,
/// which is the path of the predicate `name` of a module instance.
///
/// `instance` is the alias of a `@use` of the program,
/// or the aliases that lead to an instance inside another, separated by `::`.
pub(in crate::engine) fn instance_name(instance: &str, name: &str) -> String {
    format!("{instance}{INSTANCE_SEPARATOR}{name}")
}
