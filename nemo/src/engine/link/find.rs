//! Finding the module that a `@use` names:
//! a `@module` block in scope, or a file or a block in a file.
//!
//! The first part of a name is looked up from the `@use` outwards:
//! among the blocks of the block that contains the `@use`,
//! then among those of each block around it, up to the blocks of the file.
//! The innermost block of that name wins.
//! A name that no block in scope begins with is looked up in the directory of the file,
//! after its `super` steps, or in a module root.
//! There, a file and a directory of the same name form one module:
//! the parts after the name are blocks of the file or entries of the directory,
//! and a part that both define makes the name ambiguous.

use std::path::{Path, PathBuf};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{self, ModuleError},
    engine::link::{
        Linker, UseProblems,
        files::identity,
        location::{Location, root_of},
    },
    model::{ModuleName, Span, Statement, UseDirective},
};

/// The `@module` blocks of a file or of a block, by name, each with the blocks inside it.
#[derive(Debug, Clone, Default)]
pub(super) struct Blocks(Vec<(String, Blocks)>);

impl Blocks {
    /// Returns the blocks among `statements`, with the blocks inside them.
    ///
    /// Of the blocks of one name in the same file or block, the first is the block of that
    /// name, and each of the others adds a problem to `taken` and is left out.
    pub(super) fn of(statements: &[Statement], taken: &mut Vec<Diagnostic>) -> Self {
        let mut blocks: Vec<(String, Blocks)> = Vec::new();
        let mut spans: Vec<Option<Span>> = Vec::new();
        for statement in statements {
            let Statement::Module(block) = statement else {
                continue;
            };

            if let Some(index) = blocks.iter().position(|(name, _)| *name == block.name) {
                let mut problem = ModuleError::DuplicateModule {
                    name: block.name.clone(),
                }
                .at(block.span);
                if let Some(first) = spans[index] {
                    problem = problem.with_label(first, "first defined here");
                }

                taken.push(problem);
                continue;
            }

            blocks.push((block.name.clone(), Self::of(&block.statements, taken)));
            spans.push(block.span);
        }

        Self(blocks)
    }

    /// Returns the block of the given name, with the blocks inside it.
    pub(super) fn get(&self, name: &str) -> Option<&Blocks> {
        self.0
            .iter()
            .find(|(own, _)| own == name)
            .map(|(_, inner)| inner)
    }

    /// Returns the block that a path of names leads to, from these blocks inwards.
    pub(super) fn at(&self, path: &[String]) -> Option<&Blocks> {
        path.iter().try_fold(self, |blocks, name| blocks.get(name))
    }

    /// Returns the names of the blocks, in source order.
    pub(super) fn names(&self) -> impl Iterator<Item = &str> {
        self.0.iter().map(|(name, _)| name.as_str())
    }
}

/// Where a module is defined: a file, or a `@module` block in a file.
#[derive(Debug, Clone)]
pub(super) struct Definition {
    /// The module file, or `None` for the program being linked.
    pub(super) file: Option<Location>,
    /// The names of the blocks from the file's top level down to the module,
    /// which are none for the file itself.
    pub(super) blocks: Vec<String>,
}

/// Where a `@use` is written: its file, and the blocks around it.
pub(super) struct Context<'a> {
    /// The file, or `None` for the program being linked.
    pub(super) file: Option<&'a Location>,
    /// The location of the file's directory.
    pub(super) directory: &'a Location,
    /// The blocks of the file.
    pub(super) blocks: &'a Blocks,
    /// The names of the blocks around the `@use`, from the file's top level inwards.
    pub(super) path: &'a [String],
}

impl Context<'_> {
    /// Returns how many names of the path lead to the innermost block around the `@use`
    /// that holds a block of the given name,
    /// or `None` if no block in scope has that name.
    ///
    /// Zero stands for the file, whose blocks are in scope everywhere in it.
    fn depth_of(&self, name: &str) -> Option<usize> {
        (0..=self.path.len()).rev().find(|&depth| {
            self.blocks
                .at(&self.path[..depth])
                .is_some_and(|blocks| blocks.get(name).is_some())
        })
    }
}

impl Linker<'_> {
    /// Finds the module that a `@use` written in `context` names.
    ///
    /// `program` is the program directory of the `@use` (see [location](super::location)).
    /// Returns an error for a name that leads to no module or to two,
    /// for a name that leads out of a root,
    /// and for a name that begins with a root while a module of the same name is in scope
    /// or lies next to the file.
    ///
    /// In an [incomplete](crate::model::Program::incomplete) program,
    /// a `@use` of a block of the program does not link, without a problem of its own,
    /// since what the block takes and offers is not known.
    /// A name that begins with neither `super` nor a root and leads to no module may be the
    /// name of a block that did not parse,
    /// so its problem is one of something [missing](diagnostics::missing).
    pub(super) fn find(
        &mut self,
        directive: &UseDirective,
        context: &Context<'_>,
        program: &Path,
    ) -> Result<Definition, UseProblems> {
        let name = &directive.module;
        if let Some(root) = root_of(name, self.roots) {
            if let Some(local) = self.local(root, context, program) {
                return Err(ModuleError::AmbiguousRoot {
                    root: root.to_owned(),
                    local,
                }
                .at(directive.span)
                .into());
            }

            let directory = Location {
                root: Some(root.to_owned()),
                parents: 0,
                segments: Vec::new(),
            };
            return self.find_in(directory, 1, directive, program, false);
        }

        let in_incomplete_program = context.file.is_none() && self.program.incomplete;
        if name.parents == 0
            && let Some(depth) = context.depth_of(&name.segments[0])
        {
            if in_incomplete_program {
                return Err(UseProblems(Vec::new()));
            }

            let mut blocks = context.path[..depth].to_vec();
            let inside = context
                .blocks
                .at(&blocks)
                .expect("the path leads to a block");
            if let Some(problem) = missing_block(inside, &name.segments, directive) {
                return Err(problem.into());
            }

            blocks.extend(name.segments.iter().cloned());
            return Ok(Definition {
                file: context.file.cloned(),
                blocks,
            });
        }

        let directory = context.directory.up(name.parents).map_err(|root| {
            ModuleError::LeavesRoot {
                module: name.to_string(),
                root,
            }
            .at(directive.span)
        })?;
        // A name without `super` steps that no block in scope begins with may be the name of
        // a block that did not parse.
        let block_may_be_missing = in_incomplete_program && name.parents == 0;
        self.find_in(directory, 0, directive, program, block_may_be_missing)
    }

    /// Finds the module that the parts of a name from `first` on lead to from a directory.
    ///
    /// `block_may_be_missing` says whether the name may be that of a block of the program
    /// that did not parse.
    fn find_in(
        &mut self,
        directory: Location,
        first: usize,
        directive: &UseDirective,
        program: &Path,
        block_may_be_missing: bool,
    ) -> Result<Definition, UseProblems> {
        let parts = &directive.module.segments[first..];
        let mut location = directory;
        // A file passed on the way that has no block of the next part's name,
        // which explains a module that is found nowhere.
        let mut lacking = None;
        for (index, part) in parts.iter().enumerate() {
            location = location.child(part);
            let Some(next) = parts.get(index + 1) else {
                if !self.exists(&location, program) {
                    let tree = location.tree(program, self.roots);
                    let problem = self.missing(&location, tree, directive, lacking);
                    return Err(diagnostics::missing(problem, block_may_be_missing).into());
                }

                return Ok(Definition {
                    file: Some(location),
                    blocks: Vec::new(),
                });
            };

            let in_file = match self.file_blocks(&location, program, directive)? {
                Some(blocks) => match blocks.get(next) {
                    Some(_) => Some(missing_block(blocks, &parts[index + 1..], directive)),
                    None => {
                        lacking.get_or_insert_with(|| (location.clone(), next.clone()));
                        None
                    }
                },
                None => None,
            };
            let entry = self.entry(&location, next, program);
            match (in_file, entry) {
                (Some(_), Some(entry)) => {
                    let tree = location.tree(program, self.roots);
                    let module = ModuleName {
                        parents: directive.module.parents,
                        segments: directive.module.segments[..first + index + 2].to_vec(),
                    };
                    return Err(ModuleError::AmbiguousModule {
                        module: module.to_string(),
                        file: identity(&location.file(tree)),
                        other: identity(&entry.path(tree)),
                    }
                    .at(directive.span)
                    .into());
                }
                (Some(Some(problem)), None) => return Err(problem.into()),
                (Some(None), None) => {
                    return Ok(Definition {
                        file: Some(location),
                        blocks: parts[index + 1..].to_vec(),
                    });
                }
                (None, _) => {}
            }
        }

        unreachable!("a module name has a part after its `super` steps")
    }

    /// Describes a module named `root` that a name beginning with the root could mean
    /// instead: a block in scope, or a file or a directory next to the file of the `@use`.
    fn local(&self, root: &str, context: &Context<'_>, program: &Path) -> Option<String> {
        if context.depth_of(root).is_some() {
            return Some(String::from("a `@module` block in this file"));
        }

        let location = context.directory.child(root);
        if self.exists(&location, program) {
            return Some(format!("`{root}.rls` next to this file"));
        }
        if self.directory_exists(&location, program) {
            return Some(String::from("a directory next to this file"));
        }

        None
    }

    /// Returns the file or the directory of the given name in the directory at `directory`,
    /// preferring the file, or `None` if there is neither.
    fn entry(&self, directory: &Location, name: &str, program: &Path) -> Option<FileOrDirectory> {
        let location = directory.child(name);
        if self.exists(&location, program) {
            return Some(FileOrDirectory::File(location));
        }

        self.directory_exists(&location, program)
            .then_some(FileOrDirectory::Directory(location))
    }
}

/// A file or a directory of modules.
enum FileOrDirectory {
    /// The module file at a location.
    File(Location),
    /// The directory at a location.
    Directory(Location),
}

impl FileOrDirectory {
    /// Returns the path of the file or directory, given the tree that its location lies in.
    fn path(&self, tree: &Path) -> PathBuf {
        match self {
            Self::File(location) => location.file(tree),
            Self::Directory(location) => location.path(tree),
        }
    }
}

/// Returns an error if the blocks inside `blocks` hold no block that the names lead to,
/// one inside the other.
fn missing_block(
    blocks: &Blocks,
    names: &[String],
    directive: &UseDirective,
) -> Option<Diagnostic> {
    let mut inside = blocks;
    for (index, name) in names.iter().enumerate() {
        match inside.get(name) {
            Some(inner) => inside = inner,
            None => {
                let mut problem = ModuleError::NoSuchModule {
                    module: directive.module.to_string(),
                }
                .at(directive.span);
                if index > 0 {
                    problem = problem.with_note(format!(
                        "the `@module` block `{}` holds no block `{name}`",
                        names[..index].join("::")
                    ));
                }

                return Some(problem);
            }
        }
    }

    None
}
