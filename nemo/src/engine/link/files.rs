//! The module files: whether a module file or a directory lies at a location,
//! reading a file's text, and parsing it for each instance.
//!
//! A module's text is read once per linking and registered under the file's path.
//! Each instance parses it under a source id of its own.

use std::{
    fs,
    path::{Component, Path, PathBuf},
};

use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::{
    diagnostics::{AboutResource, EngineError, ModuleError},
    engine::link::{Linker, find::Blocks, location::Location},
    model::{
        Directive, Identifier, OptionValue, Program, SourceId, Statement, TermKind, UseDirective,
    },
};

/// Resolves the relative resource of a module's `@import` against the directory
/// the module was read from, so that a module can ship the data it reads.
///
/// The rewritten path is *absolute*.
/// The linked program is translated against the import directory of the using program.
/// That directory would otherwise be joined onto a relative path a second time,
/// and the import would read a file next to the using program rather than next to the
/// module, or none at all.
/// Joining leaves an absolute path unchanged.
///
/// Absolute paths and URLs are left unchanged, and so is a statement that is not an import.
pub(super) fn anchor_import_resources(statement: &mut Statement, directory: &Path) {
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
        let Ok(absolute) = std::path::absolute(&joined) else {
            continue;
        };

        value.kind = TermKind::String(identity(&absolute));
    }
}

/// Returns the directory that a file's relative paths are resolved against:
/// its parent, or the current directory if it has none.
pub(in crate::engine) fn directory_of(path: &Path) -> PathBuf {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

impl Linker<'_> {
    /// Returns whether a module file lies at a location,
    /// either on disk, with every part matching exactly, or as a registered module text.
    ///
    /// `program` is the directory of the program that contains the outermost `@use`.
    pub(super) fn exists(&self, location: &Location, program: &Path) -> bool {
        self.texts.contains_key(location)
            || find_exactly(location, location.tree(program, self.roots)).is_ok()
    }

    /// Returns whether a directory lies at a location,
    /// either on disk, with every part matching exactly,
    /// or as the directory of a registered module text.
    pub(super) fn directory_exists(&self, location: &Location, program: &Path) -> bool {
        let registered = self.texts.keys().any(|text| {
            text.root == location.root
                && text.parents == location.parents
                && text.segments.len() > location.segments.len()
                && text.segments.starts_with(&location.segments)
        });

        registered || directory_exactly(location, location.tree(program, self.roots))
    }

    /// Returns the `@module` blocks of the module file at a location,
    /// or `None` if no module file lies there.
    ///
    /// The file is read and parsed once per linking.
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
        if !self.blocks.contains_key(&file) {
            let text = self.sources.text(file).unwrap_or_default().to_owned();
            let (parsed, diagnostics) = Program::parse_with_file(&text, file);
            if let Some(problem) = diagnostics
                .into_iter()
                .find(|diagnostic| diagnostic.severity() == Severity::Error)
            {
                return Err(problem);
            }

            self.blocks.insert(file, Blocks::of(&parsed.statements)?);
        }

        Ok(self.blocks.get(&file))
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
        if let Err(missing) = find_exactly(location, tree)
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

    /// Reads a module's text once per linking, and returns the source id it is registered under.
    ///
    /// A text registered with [set_module](crate::engine::Engine::set_module)
    /// is used instead of the file.
    /// The source is named by the module file's path either way.
    pub(super) fn read(
        &mut self,
        location: &Location,
        tree: &Path,
        directive: &UseDirective,
    ) -> Result<SourceId, Diagnostic> {
        let path = location.file(tree);
        let name = identity(&path);
        if let Some(&file) = self.files.get(&name) {
            return Ok(file);
        }

        let text = match self.texts.get(location) {
            Some(text) => text.to_string(),
            None => self.read_file(location, tree, &path, directive)?,
        };

        // Spans address a source by 32-bit offsets, as for the program itself.
        if u32::try_from(text.len()).is_err() {
            return Err(EngineError::SourceTooLarge { name: name.clone() }
                .at(directive.span)
                .with_resource(name));
        }

        let file = self.sources.add_transient(name.clone(), text);
        self.files.insert(name, file);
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

    /// Parses a module file's text under the source id of one of its instances,
    /// so that the statements' spans identify the instance they belong to.
    ///
    /// Parser warnings are reported for the first instance only.
    pub(super) fn parse(
        &mut self,
        file: SourceId,
        instance: SourceId,
    ) -> Result<Vec<Statement>, Diagnostic> {
        let text = self.sources.text(file).unwrap_or_default().to_owned();
        let (module, diagnostics) = Program::parse_with_file(&text, instance);
        let first = self.reported.insert(file);

        // The first error ends linking, and the parser's other
        // diagnostics are reported with it.
        let mut failure = None;
        for diagnostic in diagnostics {
            if failure.is_none() && diagnostic.severity() == Severity::Error {
                failure = Some(diagnostic);
            } else if first {
                self.reports.add(diagnostic, self.sources);
            }
        }

        match failure {
            Some(problem) => Err(problem),
            None => Ok(module.statements),
        }
    }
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
