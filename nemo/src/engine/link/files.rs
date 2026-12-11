//! The module files: whether a module file or a directory lies at a location,
//! and reading and parsing a file's text.
//!
//! One call of the engine links several times: the program, each module that it uses,
//! for the module's own check, and, in a check, each `@module` block that no `@use` reaches.
//! All of these linkings read through the [ModuleFiles] of the call.
//! So a module's text is read once per call, registered as a source named by the file's path,
//! and parsed once under that source's id,
//! and the check of a module reads the statements that its copies were made from.
//! Each copy of a module of the file is a clone of the parsed statements,
//! whose spans are moved to a source of the copy's own.

use std::{
    cell::RefCell,
    collections::{BTreeSet, HashMap, hash_map},
    fs,
    path::{Component, Path, PathBuf},
};

use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::{
    diagnostics::{AboutResource, EngineError, ModuleError},
    engine::{
        link::{Linker, find::Blocks, location::Location},
        resources::{FileOrigin, lies_inside},
        sources::Sources,
    },
    model::{Program, SourceId, UseDirective},
};

/// The places where the linkings of one call of the engine looked for module files.
///
/// A `@use` finds its module by looking for files and directories, of which some do not exist.
/// What it finds can change only when a file at one of these places appears, changes or goes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModuleLookups {
    /// The paths at which a module file was looked for, each as the name of its resource.
    files: BTreeSet<String>,
    /// The paths at which a directory of modules was looked for, in the same form.
    directories: BTreeSet<String>,
}

impl ModuleLookups {
    /// Returns whether what the linkings found can depend on a file at `path`:
    /// whether they looked for a module file there, or for a directory that the path lies in.
    pub fn depend_on(&self, path: &Path) -> bool {
        let name = resource_name(path);

        self.files.contains(&name)
            || self
                .directories
                .iter()
                .any(|directory| lies_inside(&name, directory))
    }
}

/// The module files that one call of the engine read, for every linking of the call.
#[derive(Default)]
pub(in crate::engine) struct ModuleFiles {
    /// The source ids of the files, by the name they are registered under.
    sources: HashMap<String, SourceId>,
    /// The files that parse, by source id.
    parsed: HashMap<SourceId, ParsedFile>,
    /// Where the linkings looked for module files.
    lookups: RefCell<ModuleLookups>,
}

impl ModuleFiles {
    /// Returns where the linkings looked for module files so far.
    pub(in crate::engine) fn lookups(&self) -> ModuleLookups {
        self.lookups.borrow().clone()
    }

    /// Returns the text of each file, by the name that the file is registered under.
    ///
    /// Two linkings of one program that read the same texts under the same names make the
    /// same linked program.
    pub(in crate::engine) fn texts(&self, sources: &Sources) -> HashMap<String, String> {
        self.sources
            .iter()
            .map(|(name, &file)| {
                let text = sources.text(file).unwrap_or_default();
                (name.clone(), text.to_owned())
            })
            .collect()
    }

    /// Returns the source ids that the files are registered under.
    ///
    /// The sources must stay registered while a linking may still read through these files.
    pub(in crate::engine) fn sources(&self) -> impl Iterator<Item = SourceId> + '_ {
        self.sources.values().copied()
    }
}

/// A module file as parsed, under the file's source id.
pub(super) struct ParsedFile {
    /// The file's program.
    pub(super) program: Program,
    /// The file's `@module` blocks.
    pub(super) blocks: Blocks,
}

/// Returns the directory that a file's relative paths are resolved against:
/// its parent, or the current directory if it has none.
pub(in crate::engine) fn directory_of(path: &Path) -> PathBuf {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

impl Linker<'_> {
    /// Returns whether a module file lies at a location:
    /// as a registered module text, as a resource registered under the file's path,
    /// or on disk, with every part matching exactly.
    ///
    /// `program` is the program directory of the `@use` that names the location
    /// (see [location](super::location)).
    pub(super) fn exists(&self, location: &Location, program: &Path) -> bool {
        let tree = location.tree(program, self.roots);
        let file = location.file(tree);
        self.files
            .lookups
            .borrow_mut()
            .files
            .insert(resource_name(&file));

        self.texts.contains_key(location)
            || match self.access.origin(&file) {
                FileOrigin::Registered(_) => true,
                FileOrigin::Disk => find_exactly(location, tree).is_ok(),
                FileOrigin::Nowhere => false,
            }
    }

    /// Returns whether a directory lies at a location:
    /// as the directory of a registered module text or of a registered resource,
    /// or on disk, with every part matching exactly.
    pub(super) fn directory_exists(&self, location: &Location, program: &Path) -> bool {
        let tree = location.tree(program, self.roots);
        self.files
            .lookups
            .borrow_mut()
            .directories
            .insert(resource_name(&location.path(tree)));
        let of_text = self.texts.keys().any(|text| {
            text.root == location.root
                && text.parents == location.parents
                && text.segments.len() > location.segments.len()
                && text.segments.starts_with(&location.segments)
        });

        of_text
            || self.access.registers_inside(&location.path(tree))
            || (self.access.reads_disk() && directory_exactly(location, tree))
    }

    /// Returns the `@module` blocks of the module file at a location,
    /// or `None` if no module file lies there.
    ///
    /// Fails for a file that cannot be read, that does not parse,
    /// or that has two blocks of one name.
    pub(super) fn file_blocks(
        &mut self,
        location: &Location,
        program: &Path,
        directive: &UseDirective,
    ) -> Result<Option<&Blocks>, Diagnostic> {
        if !self.exists(location, program) {
            return Ok(None);
        }

        let tree = location.tree(program, self.roots).to_path_buf();
        let file = self.read(location, &tree, directive)?;
        Ok(Some(&self.parsed(file)?.blocks))
    }

    /// Returns the error that no module file lies at a location,
    /// with notes on what lies there instead.
    ///
    /// `tree` is the location's tree (see [Location::tree]).
    /// `lacking` is a file in the same tree that the name passed on its way,
    /// with the name of the block that the file does not hold.
    pub(super) fn missing(
        &self,
        location: &Location,
        tree: &Path,
        directive: &UseDirective,
        lacking: Option<(Location, String)>,
    ) -> Diagnostic {
        let path = location.file(tree);
        // The file does not exist, so the problem is not *in* it.
        let mut problem = ModuleError::NoSuchModule {
            module: directive.module.to_string(),
        }
        .at(directive.span)
        .with_note(format!("looked for `{}`", identity(&path)));
        if self.access.reads_disk()
            && let Err(missing) = find_exactly(location, tree)
            && let Some(note) = self.missing_note(missing, directive)
        {
            problem = problem.with_note(note);
        }
        if let Some((file, block)) = lacking {
            let file = identity(&file.file(tree));
            problem = problem.with_note(format!("`{file}` holds no `@module` block `{block}`"));
        }

        problem
    }

    /// Reads a module's text, unless a linking of the same call did,
    /// and returns the source id it is registered under.
    ///
    /// A text registered with [register_module](crate::engine::Engine::register_module) is
    /// used instead of the file, and otherwise a resource registered under the file's path.
    /// The source is named by the module file's path in every case.
    pub(super) fn read(
        &mut self,
        location: &Location,
        tree: &Path,
        directive: &UseDirective,
    ) -> Result<SourceId, Diagnostic> {
        let path = location.file(tree);
        let name = identity(&path);
        if let Some(&file) = self.files.sources.get(&name) {
            return Ok(file);
        }

        let text = match (self.texts.get(location), self.access.origin(&path)) {
            (Some(text), _) => text.to_string(),
            (None, FileOrigin::Registered(bytes)) => {
                String::from_utf8(bytes.to_vec()).map_err(|error| {
                    ModuleError::ModuleUnreadable {
                        module: directive.module.to_string(),
                        reason: error.utf8_error().to_string(),
                    }
                    .at(directive.span)
                    .with_resource(name.clone())
                })?
            }
            (None, FileOrigin::Disk) => self.read_file(location, tree, &path, directive)?,
            (None, FileOrigin::Nowhere) => {
                return Err(self.missing(location, tree, directive, None));
            }
        };

        // Spans address a source by 32-bit offsets, as for the program itself.
        if u32::try_from(text.len()).is_err() {
            return Err(EngineError::SourceTooLarge { name: name.clone() }
                .at(directive.span)
                .with_resource(name));
        }

        let file = self.sources.add_module_file(name.clone(), text);
        self.files.sources.insert(name, file);
        Ok(file)
    }

    /// Reads a module's file from disk, after checking that every part of the module's name
    /// matches its directory or file name exactly.
    fn read_file(
        &self,
        location: &Location,
        tree: &Path,
        path: &Path,
        directive: &UseDirective,
    ) -> Result<String, Diagnostic> {
        if find_exactly(location, tree).is_err() {
            return Err(self.missing(location, tree, directive, None));
        }

        fs::read_to_string(path).map_err(|error| {
            ModuleError::ModuleUnreadable {
                module: directive.module.to_string(),
                reason: error.to_string(),
            }
            .at(directive.span)
            .with_resource(identity(path))
        })
    }

    /// Returns the path by which a module file is known, which is the same for every writing
    /// of the file's path: the canonical path of a file that is read from disk,
    /// and otherwise the path with each `..` step taken.
    pub(super) fn file_key(&self, path: &Path) -> PathBuf {
        let canonical = match self.access.origin(path) {
            FileOrigin::Disk => fs::canonicalize(path).ok(),
            FileOrigin::Registered(_) | FileOrigin::Nowhere => None,
        };

        canonical.unwrap_or_else(|| PathBuf::from(resource_name(path)))
    }

    /// Returns a note that explains why a module file is missing, if there is one.
    fn missing_note(&self, missing: Missing, directive: &UseDirective) -> Option<String> {
        let module = &directive.module;
        match missing {
            Missing::Case(found) => Some(format!(
                "`{found}` differs in case, and module names match file names exactly"
            )),
            Missing::Directory(name) => Some(format!(
                "`{name}` is a directory, whose modules are named as in `{module}::name`"
            )),
            Missing::Nothing => match module.segments.as_slice() {
                [root] if module.parents == 0 && self.roots.contains_key(root) => Some(format!(
                    "`{root}` is a module root, whose modules are named as in `{root}::name`"
                )),
                _ => None,
            },
        }
    }

    /// Returns a module file that [read](Self::read) registered under `file`,
    /// parsed under that source id, unless a linking of the same call parsed it.
    ///
    /// Fails for a file that does not parse, or that has two blocks of one name.
    /// The first error is returned, and the file's other problems of these kinds are reported.
    /// Such a file is not kept, so each `@use` of it finds and reports the same problems,
    /// of which a check reports each once.
    pub(super) fn parsed(&mut self, file: SourceId) -> Result<&ParsedFile, Diagnostic> {
        let entry = match self.files.parsed.entry(file) {
            hash_map::Entry::Occupied(entry) => return Ok(entry.into_mut()),
            hash_map::Entry::Vacant(entry) => entry,
        };

        let text = self.sources.text(file).unwrap_or_default();
        let (program, diagnostics) = Program::parse_with_file(text, file);
        let mut failure = None;
        for diagnostic in diagnostics {
            if failure.is_none() && diagnostic.severity() == Severity::Error {
                failure = Some(diagnostic);
            } else {
                self.reports.add(diagnostic, self.sources);
            }
        }
        if let Some(problem) = failure {
            return Err(problem);
        }

        let mut taken = Vec::new();
        let blocks = Blocks::of(&program.statements, &mut taken);
        let mut taken = taken.into_iter();
        if let Some(problem) = taken.next() {
            for other in taken {
                self.reports.add(other, self.sources);
            }

            return Err(problem);
        }

        Ok(entry.insert(ParsedFile { program, blocks }))
    }
}

/// Returns the name under which the bytes of a file are registered as a resource:
/// the file's path with `/` between the parts, without `.` steps,
/// and with each `..` step taken that follows a part.
///
/// Registered bytes are no files, so a step up is taken by name alone.
pub(in crate::engine) fn resource_name(path: &Path) -> String {
    let mut taken = PathBuf::new();
    for component in path.components() {
        let follows_part = matches!(taken.components().next_back(), Some(Component::Normal(_)));
        if component == Component::ParentDir && follows_part {
            taken.pop();
        } else {
            taken.push(component);
        }
    }

    identity(&taken)
}

/// Returns the name a module file is registered under:
/// its path with `.` steps dropped and `/` between the parts.
///
/// The same file thus has one name however the path to it was joined.
pub(super) fn identity(path: &Path) -> String {
    let mut name = String::new();
    for component in path.components() {
        match component {
            // A step that leads nowhere is not part of the name.
            Component::CurDir => {}
            Component::RootDir => {
                if !name.ends_with('/') {
                    name.push('/');
                }
            }
            other => {
                if !name.is_empty() && !name.ends_with('/') {
                    name.push('/');
                }

                name.push_str(&other.as_os_str().to_string_lossy());
            }
        }
    }

    if name.is_empty() {
        String::from(".")
    } else {
        name
    }
}

/// How a name was found among the entries of a directory.
enum Entry {
    /// An entry has exactly the name.
    Exact,
    /// No entry has the name, but this entry's name differs from it only in case.
    Differs(String),
    /// No entry has the name.
    Missing,
}

/// Returns how a name was found among the entries of a directory.
///
/// Comparing with the entries, rather than opening the joined path,
/// makes a case-insensitive filesystem distinguish names by case as other filesystems do.
fn entry(directory: &Path, name: &str) -> Entry {
    let Ok(entries) = fs::read_dir(directory) else {
        return Entry::Missing;
    };

    let mut differs = None;
    for entry in entries.flatten() {
        let found = entry.file_name();
        let Some(found) = found.to_str() else {
            continue;
        };
        if found == name {
            return Entry::Exact;
        }
        if found.eq_ignore_ascii_case(name) {
            differs = Some(found.to_owned());
        }
    }

    differs.map_or(Entry::Missing, Entry::Differs)
}

/// Why no module file lies at a location.
enum Missing {
    /// A directory or the file differs in case from the name's part,
    /// and this is its name on disk.
    Case(String),
    /// A directory with the module's name lies where its file was expected,
    /// and this is the directory's name.
    Directory(String),
    /// Nothing lies there.
    Nothing,
}

/// Returns whether a directory lies at a location,
/// with every part of its name matching a directory exactly.
///
/// `tree` is the location's tree (see [Location::tree]).
fn directory_exactly(location: &Location, tree: &Path) -> bool {
    let mut directory = Location {
        segments: Vec::new(),
        ..location.clone()
    }
    .path(tree);
    for part in &location.segments {
        if !matches!(entry(&directory, part), Entry::Exact) {
            return false;
        }

        directory.push(part);
    }

    directory.is_dir()
}

/// Checks that a module file lies at a location,
/// with every part of the name matching a directory or the file exactly.
///
/// `tree` is the location's tree (see [Location::tree]).
fn find_exactly(location: &Location, tree: &Path) -> Result<(), Missing> {
    let Some((name, directories)) = location.segments.split_last() else {
        return Err(Missing::Nothing);
    };

    let mut directory = Location {
        segments: Vec::new(),
        ..location.clone()
    }
    .path(tree);
    for part in directories {
        match entry(&directory, part) {
            Entry::Exact => directory.push(part),
            Entry::Differs(found) => return Err(Missing::Case(found)),
            Entry::Missing => return Err(Missing::Nothing),
        }
    }

    match entry(&directory, &format!("{name}.rls")) {
        Entry::Exact => Ok(()),
        Entry::Differs(found) => Err(Missing::Case(found)),
        Entry::Missing if directory.join(name).is_dir() => Err(Missing::Directory(name.clone())),
        Entry::Missing => Err(Missing::Nothing),
    }
}
