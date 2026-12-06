//! What modules an engine can read besides the files next to a program:
//! module roots, and module texts registered by name.

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{AboutResource, EngineError, ModuleError},
    engine::{Engine, link::location::Location},
    model::ModuleName,
};

/// The module roots and registered module texts of an engine.
#[derive(Debug, Default)]
pub(in crate::engine) struct ModuleSources {
    /// The module roots by name, with their directories.
    pub(super) roots: HashMap<String, PathBuf>,
    /// The registered module texts, by the name a `@use` in the program writes for them.
    texts: HashMap<ModuleName, Arc<str>>,
}

impl ModuleSources {
    /// Returns the registered module texts by location.
    ///
    /// A name is resolved as a `@use` in the program resolves it,
    /// so whether it begins with a root is decided by the roots declared at the time of the
    /// call.
    pub(super) fn texts(&self) -> HashMap<Location, Arc<str>> {
        self.texts
            .iter()
            .filter_map(|(name, text)| {
                let location = Location::resolve(name, &Location::program(), &self.roots).ok()?;
                Some((location, text.clone()))
            })
            .collect()
    }
}

impl Engine {
    /// Registers a module text under the name that a `@use` in the program writes for it,
    /// such as `lib::tc`, or `shared::tc` for a module in the root `shared`.
    ///
    /// A `@use` of the module, in the program or in another module, reads this text
    /// instead of the module's file.
    /// This serves modules that exist only in memory, such as an editor's unsaved buffer
    /// or a text in a browser.
    /// Registering a name again replaces its text.
    /// If the engine has a program, the text [takes effect for it](crate::engine#settings)
    /// at once.
    ///
    /// # Errors
    ///
    /// - Returns a parse error if `name` is not a module name,
    ///   and [SOURCE_TOO_LARGE](crate::codes::SOURCE_TOO_LARGE) for a text of 4 GiB or more.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    ///   data from the network.
    /// - Returns the first problem of the engine's program with the text,
    ///   such as a module that does not parse or does not offer a name that the program uses.
    ///
    /// A call that fails changes nothing.
    pub fn set_module(&mut self, name: &str, text: impl Into<String>) -> Result<(), Diagnostic> {
        let module = ModuleName::parse(name)?;
        let text: String = text.into();
        if u32::try_from(text.len()).is_err() {
            return Err(EngineError::SourceTooLarge {
                name: name.to_owned(),
            }
            .diagnostic()
            .with_resource(name.to_owned()));
        }

        self.refuse_while_suspended("setting a module")?;
        let text: Arc<str> = Arc::from(text);
        let texts = &mut self.settings.modules.texts;
        if texts.get(&module) == Some(&text) {
            return Ok(());
        }

        let previous = texts.insert(module.clone(), text);
        self.restage(|settings| match previous {
            Some(previous) => {
                settings.modules.texts.insert(module, previous);
            }
            None => {
                settings.modules.texts.remove(&module);
            }
        })
    }

    /// Declares a module root: a directory whose modules any file names as `name::module`.
    ///
    /// The modules in a root name each other relative to their own directories,
    /// and cannot name modules outside the root with `super`.
    /// Declaring a name again replaces its directory.
    /// If the engine has a program, the root [takes effect for it](crate::engine#settings)
    /// at once.
    ///
    /// # Errors
    ///
    /// - Returns [NOT_A_ROOT_NAME](crate::codes::NOT_A_ROOT_NAME) if `name` is not a single
    ///   plain name, or is `super`.
    /// - Returns [METHOD_SUSPENDED](crate::codes::METHOD_SUSPENDED) if a run is suspended for
    ///   data from the network.
    /// - Returns the first problem of the engine's program with the root,
    ///   such as a module that cannot be read.
    ///
    /// A call that fails changes nothing.
    pub fn set_module_root(
        &mut self,
        name: &str,
        directory: impl Into<PathBuf>,
    ) -> Result<(), Diagnostic> {
        let not_a_root = || {
            ModuleError::NotARootName {
                name: name.to_owned(),
            }
            .diagnostic()
        };
        let module = ModuleName::parse(name).map_err(|_| not_a_root())?;
        let [root] = module.segments.as_slice() else {
            return Err(not_a_root());
        };
        if module.parents > 0 {
            return Err(not_a_root());
        }

        self.refuse_while_suspended("setting a module root")?;
        let directory = directory.into();
        let roots = &mut self.settings.modules.roots;
        if roots.get(root) == Some(&directory) {
            return Ok(());
        }

        let root = root.clone();
        let previous = roots.insert(root.clone(), directory);
        self.restage(|settings| match previous {
            Some(previous) => {
                settings.modules.roots.insert(root, previous);
            }
            None => {
                settings.modules.roots.remove(&root);
            }
        })
    }
}
