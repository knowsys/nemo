//! Where a module file or a directory of modules lies.
//!
//! A `@use` names its module rather than locating it:
//! `lib::tc` is the file `lib/tc.rls` next to the file that contains the `@use`,
//! unless a `@module` block is in scope (see [find](super::find)),
//! each leading `super` goes one directory up,
//! and a name that begins with a module root names a file inside the root's directory.
//! A location's *tree* is the directory it is relative to:
//! the directory of a module root, or the *program directory* of the `@use` that names it.
//! That is the directory of the program file that the `@use` is written in.
//! A `@use` in a copy of a module file has the program directory of the `@use` that made the
//! copy, so the module files that a program reaches through each other lie in one tree.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};

use crate::{diagnostics::ModuleError, model::ModuleName};

/// The end of the name of every module file.
pub(super) const MODULE_FILE_SUFFIX: &str = ".rls";

/// A module, or a directory of modules, independent of where its tree lies on disk.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Location {
    /// The module root it lies in, or `None` if its tree is a program directory.
    pub(super) root: Option<String>,
    /// How many directories above the program's directory it lies, which is zero inside a
    /// root.
    pub(super) parents: usize,
    /// The directories below that, followed by the module's name for a module.
    pub(super) segments: Vec<String>,
}

impl Location {
    /// Returns the location of the program's directory.
    pub(super) fn program() -> Self {
        Self {
            root: None,
            parents: 0,
            segments: Vec::new(),
        }
    }

    /// Returns the location of the directory a module lies in.
    pub(super) fn directory(&self) -> Self {
        let mut directory = self.clone();
        directory.segments.pop();
        directory
    }

    /// Returns the location of the file or directory of the given name in this directory.
    pub(super) fn child(&self, name: &str) -> Self {
        let mut child = self.clone();
        child.segments.push(name.to_owned());
        child
    }

    /// Returns the location `steps` directories above this directory.
    ///
    /// # Errors
    ///
    /// Returns the name of the root this location lies in if the steps lead out of it.
    pub(super) fn up(&self, steps: usize) -> Result<Self, String> {
        let mut location = self.clone();
        for _ in 0..steps {
            if location.segments.pop().is_some() {
                continue;
            }
            if let Some(root) = &location.root {
                return Err(root.clone());
            }

            location.parents += 1;
        }

        Ok(location)
    }

    /// Resolves a module name written in a file in the directory `from`.
    ///
    /// A name of two or more parts whose first part is one of `roots` names a module in that root.
    /// Any other name is relative to `from`.
    ///
    /// # Errors
    ///
    /// Returns an error if the name's `super` steps lead out of the root `from` lies in.
    pub(super) fn resolve(
        name: &ModuleName,
        from: &Location,
        roots: &HashMap<String, PathBuf>,
    ) -> Result<Self, ModuleError> {
        if let Some(root) = root_of(name, roots) {
            return Ok(Self {
                root: Some(root.to_owned()),
                parents: 0,
                segments: name.segments[1..].to_vec(),
            });
        }

        let mut location = from
            .up(name.parents)
            .map_err(|root| ModuleError::LeavesRoot {
                module: name.to_string(),
                root,
            })?;
        location.segments.extend(name.segments.iter().cloned());
        Ok(location)
    }

    /// Returns the location's tree: its root's directory,
    /// or `program`, the program directory of the `@use` that names the location.
    ///
    /// # Panics
    ///
    /// Panics if the location's root is not one of `roots`.
    pub(super) fn tree<'a>(
        &self,
        program: &'a Path,
        roots: &'a HashMap<String, PathBuf>,
    ) -> &'a Path {
        match &self.root {
            Some(root) => roots.get(root).expect("locations lie in declared roots"),
            None => program,
        }
    }

    /// Returns the path of the module file at this location, given the location's `tree`.
    pub(super) fn file(&self, tree: &Path) -> PathBuf {
        let mut path = self.directory().path(tree);
        if let Some(name) = self.segments.last() {
            path.push(format!("{name}{MODULE_FILE_SUFFIX}"));
        }

        path
    }

    /// Returns the path of the directory at this location, given the location's `tree`.
    pub(super) fn path(&self, tree: &Path) -> PathBuf {
        let mut path = tree.to_path_buf();
        for _ in 0..self.parents {
            path.push("..");
        }

        path.extend(&self.segments);
        path
    }
}

/// Returns the root a module name begins with:
/// its first part, if the name has two or more parts, no `super` step, and the root is declared.
pub(super) fn root_of<'a>(
    name: &'a ModuleName,
    roots: &HashMap<String, PathBuf>,
) -> Option<&'a str> {
    let first = name.segments.first()?;

    (name.parents == 0 && name.segments.len() >= 2 && roots.contains_key(first))
        .then_some(first.as_str())
}
