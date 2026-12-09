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
    collections::{HashMap, hash_map},
    fs,
    path::{Component, Path, PathBuf},
};

use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::{
    diagnostics::{AboutResource, EngineError, ModuleError},
    engine::{
        link::{
            Linker,
            find::Blocks,
            location::{Location, MODULE_FILE_SUFFIX},
        },
        settings::Resources,
    },
    model::{
        Directive, Identifier, OptionValue, Program, SourceId, Statement, TermKind, UseDirective,
    },
};

/// The resources that are read in place of files: the bytes registered with
/// [set_resource](crate::engine::Engine::set_resource) under the path of a file,
/// and whether no file is read at all
/// (see [forbid_file_access](crate::engine::Engine::forbid_file_access)).
#[derive(Debug, Clone, Copy)]
pub(in crate::engine) struct RegisteredResources<'a> {
    /// The registered bytes, by the name of their resource.
    pub(in crate::engine) bytes: &'a Resources,
    /// Whether no file is read.
    pub(in crate::engine) forbids_files: bool,
}

/// The module files that one call of the engine read, for every linking of the call.
#[derive(Default)]
pub(in crate::engine) struct ModuleFiles {
    /// The source ids of the files, by the name they are registered under.
    sources: HashMap<String, SourceId>,
    /// The files that parse, by source id.
    parsed: HashMap<SourceId, ParsedFile>,
}

impl ModuleFiles {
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

/// Resolves the relative resource of a module's `@import` against the directory
/// the module was read from, so that a module can ship the data it reads.
///
/// The resource becomes the name under which bytes are registered for the file next to the
/// module, if there are such bytes or if no file is read.
/// Otherwise it becomes the *absolute* path of that file.
/// The linked program is translated against the import directory of the using program.
/// That directory would otherwise be joined onto a relative path a second time,
/// and the import would read a file next to the using program rather than next to the
/// module, or none at all.
/// Joining leaves an absolute path unchanged, and registered bytes are found by their name.
///
/// Absolute paths and URLs are left unchanged, and so is a statement that is not an import.
pub(super) fn anchor_import_resources(
    statement: &mut Statement,
    directory: &Path,
    resources: RegisteredResources<'_>,
) {
    let Statement::Directive(Directive::Import(import)) = statement else {
        return;
    };

    for option in &mut import.options {
        if option.name != "resource" {
            continue;
        }
        let OptionValue::Term(value) = &mut option.value else {
            continue;
        };

        // A resource is written as a string or as an IRI, and the
        // engine accepts both.
        let resource = match &value.kind {
            TermKind::String(resource) => resource.clone(),
            TermKind::Constant(Identifier::Iri(resource)) => resource.clone(),
            _ => continue,
        };
        if Path::new(&resource).is_absolute() || resource.contains("://") {
            continue;
        }

        let joined = directory.join(&resource);
        let name = resource_name(&joined);
        if resources.forbids_files || resources.bytes.contains_key(&name) {
            value.kind = TermKind::String(name);
            continue;
        }

        let Ok(absolute) = std::path::absolute(&joined) else {
            continue;
        };

        value.kind = TermKind::String(identity(&absolute));
    }
}

/// Returns whether a resource of the given name can be a module file,
/// which every resource is whose name ends in `.rls`.
pub(in crate::engine) fn is_module_file(name: &str) -> bool {
    name.ends_with(MODULE_FILE_SUFFIX)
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

        self.texts.contains_key(location)
            || self
                .resources
                .bytes
                .contains_key(&resource_name(&location.file(tree)))
            || (!self.resources.forbids_files && find_exactly(location, tree).is_ok())
    }

    /// Returns whether a directory lies at a location:
    /// as the directory of a registered module text or of a registered resource,
    /// or on disk, with every part matching exactly.
    pub(super) fn directory_exists(&self, location: &Location, program: &Path) -> bool {
        let tree = location.tree(program, self.roots);
        let of_text = self.texts.keys().any(|text| {
            text.root == location.root
                && text.parents == location.parents
                && text.segments.len() > location.segments.len()
                && text.segments.starts_with(&location.segments)
        });
        // The program's own directory has the name `.`, which no resource name begins with.
        let directory = resource_name(&location.path(tree));
        let of_resource = self.resources.bytes.names().any(|name| {
            directory == "."
                || name
                    .strip_prefix(directory.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
        });

        of_text
            || of_resource
            || (!self.resources.forbids_files && directory_exactly(location, tree))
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
        if !self.resources.forbids_files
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
    /// A text registered with [set_module](crate::engine::Engine::set_module) is used instead
    /// of the file, and otherwise a resource registered under the file's path.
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

        let registered = self.resources.bytes.get(&resource_name(&path));
        let text = match (self.texts.get(location), registered) {
            (Some(text), _) => text.to_string(),
            (None, Some(bytes)) => String::from_utf8(bytes.to_vec()).map_err(|error| {
                ModuleError::ModuleUnreadable {
                    module: directive.module.to_string(),
                    reason: error.utf8_error().to_string(),
                }
                .at(directive.span)
                .with_resource(name.clone())
            })?,
            (None, None) => self.read_file(location, tree, &path, directive)?,
        };

        // Spans address a source by 32-bit offsets, as for the program itself.
        if u32::try_from(text.len()).is_err() {
            return Err(EngineError::SourceTooLarge { name: name.clone() }
                .at(directive.span)
                .with_resource(name));
        }

        let file = self.sources.add_transient(name.clone(), text);
        self.files.sources.insert(name, file);
        Ok(file)
    }

    /// Reads a module's file from disk, after checking that every part of the module's name
    /// matches its directory or file name exactly.
    ///
    /// The file is missing if no file is read.
    fn read_file(
        &self,
        location: &Location,
        tree: &Path,
        path: &Path,
        directive: &UseDirective,
    ) -> Result<String, Diagnostic> {
        if self.resources.forbids_files || find_exactly(location, tree).is_err() {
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
