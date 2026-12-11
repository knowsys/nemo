//! The resources registered in memory, and where an engine reads a file from.
//!
//! A registered resource stands in for a file: the engine reads its bytes wherever it would
//! read the file of that path, for a `@use` as for an `@import`.
//! Every such read asks a [FileAccess] where the file is read from.

use std::{
    borrow::Cow,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
};

use nemo_io::remote::Request;

use crate::{
    engine::{
        link::{directory_of, resource_name},
        sources::Sources,
    },
    model::Span,
};

/// Returns whether the file of a resource name lies inside the directory of another name,
/// directly or in a directory inside it.
pub(crate) fn lies_inside(name: &str, directory: &str) -> bool {
    match directory {
        // The working directory holds every path that does not leave it.
        "." => !name.starts_with('/') && !name.starts_with("../"),
        directory => name
            .strip_prefix(directory)
            .is_some_and(|rest| rest.starts_with('/')),
    }
}

/// Returns whether a resource name is the path of a file,
/// as every name is but a URL and the empty name, which stands for standard input.
pub(crate) fn names_file(name: &str) -> bool {
    !name.is_empty() && !Request::is_remote(name)
}

/// The resources registered in memory, by name.
///
/// The name of a resource is the path of a file, unless it [names no file](names_file),
/// so two writings of one path name one resource, as `./data/p.csv` and `data/p.csv` do.
#[derive(Debug, Default, Clone)]
pub(crate) struct Resources {
    /// The bytes of each resource, by the name it is [kept under](Self::kept_name).
    bytes: HashMap<String, Arc<[u8]>>,
}

impl Resources {
    /// Returns the name that a resource is kept under: the [name](resource_name) of its path,
    /// or the name as it is if it names no file.
    fn kept_name(name: &str) -> Cow<'_, str> {
        if names_file(name) {
            Cow::Owned(resource_name(Path::new(name)))
        } else {
            Cow::Borrowed(name)
        }
    }

    /// Returns whether two names name one resource.
    pub(crate) fn same(one: &str, other: &str) -> bool {
        Self::kept_name(one) == Self::kept_name(other)
    }

    /// Returns the bytes registered under a name, if there are any.
    pub(crate) fn get(&self, name: &str) -> Option<&Arc<[u8]>> {
        self.bytes.get(Self::kept_name(name).as_ref())
    }

    /// Returns whether bytes are registered under a name.
    pub(crate) fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Registers bytes under a name, and returns the bytes that were registered under it.
    pub(crate) fn insert(&mut self, name: &str, bytes: Arc<[u8]>) -> Option<Arc<[u8]>> {
        self.bytes.insert(Self::kept_name(name).into_owned(), bytes)
    }

    /// Removes the bytes registered under a name, and returns them.
    pub(crate) fn remove(&mut self, name: &str) -> Option<Arc<[u8]>> {
        self.bytes.remove(Self::kept_name(name).as_ref())
    }
}

/// Where the file of a path is read from.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FileOrigin<'a> {
    /// The bytes registered under the path.
    Registered(&'a Arc<[u8]>),
    /// The disk, where the file may not exist.
    Disk,
    /// Nowhere: no bytes are registered under the path, and the disk is not read.
    Nowhere,
}

/// How an engine reads files: the registered resources, which stand in for the files of their
/// paths, and whether the disk is read for every other file
/// (see [forbid_file_access](crate::engine::Engine::forbid_file_access)).
#[derive(Debug, Clone, Copy)]
pub(crate) struct FileAccess<'a> {
    /// The registered resources.
    registered: &'a Resources,
    /// Whether the disk is read.
    reads_disk: bool,
}

impl<'a> FileAccess<'a> {
    /// Returns the access to files of an engine with the given registered resources.
    pub(crate) fn new(registered: &'a Resources, reads_disk: bool) -> Self {
        Self {
            registered,
            reads_disk,
        }
    }

    /// Returns where the file of a path is read from.
    pub(crate) fn origin(self, path: &Path) -> FileOrigin<'a> {
        match self.registered.bytes.get(&resource_name(path)) {
            Some(bytes) => FileOrigin::Registered(bytes),
            None if self.reads_disk => FileOrigin::Disk,
            None => FileOrigin::Nowhere,
        }
    }

    /// Returns the bytes registered under a name that [names no file](names_file),
    /// if there are any.
    pub(crate) fn registered(self, name: &str) -> Option<&'a Arc<[u8]>> {
        self.registered.get(name)
    }

    /// Returns whether the disk is read, and standard input with it.
    pub(crate) fn reads_disk(self) -> bool {
        self.reads_disk
    }

    /// Returns whether a resource is registered under a path inside a directory.
    pub(crate) fn registers_inside(self, directory: &Path) -> bool {
        let directory = resource_name(directory);

        self.registered
            .bytes
            .keys()
            .any(|name| names_file(name) && lies_inside(name, &directory))
    }
}

/// The file that the resource of an import names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImportFile {
    /// The path of the file.
    pub(crate) path: PathBuf,
    /// Whether the path depends on the engine's
    /// [import directory](crate::engine::Engine::set_import_directory).
    pub(crate) follows_import_directory: bool,
}

impl ImportFile {
    /// Returns the file that a resource names in an import at `span`,
    /// or `None` for a resource that [names no file](names_file).
    ///
    /// A relative resource of an import in a module file is relative to the directory of that
    /// file, so that a module can ship the data that it reads.
    /// Any other relative resource is relative to `import_directory` if one is set.
    /// Otherwise it is relative to the directory of the file that contains the import,
    /// or to the working directory for an import without a file.
    pub(crate) fn of(
        resource: &str,
        span: Option<Span>,
        sources: &Sources,
        import_directory: Option<&Path>,
    ) -> Option<Self> {
        if !names_file(resource) {
            return None;
        }

        let written = Path::new(resource);
        if written.is_absolute() {
            return Some(Self {
                path: written.to_path_buf(),
                follows_import_directory: false,
            });
        }

        let file = span.map(|span| span.file);
        let module = file.and_then(|file| sources.module_file_name(file));
        let directory = match (module, import_directory) {
            (Some(module), _) => directory_of(Path::new(module)),
            (None, Some(directory)) => directory.to_path_buf(),
            (None, None) => file
                .and_then(|file| sources.file_name(file))
                .map_or_else(|| PathBuf::from("."), |name| directory_of(Path::new(name))),
        };

        // A resource in the working directory keeps the name it was written with,
        // which is how diagnostics name it.
        let path = if directory.as_path() == Path::new(".") {
            written.to_path_buf()
        } else {
            directory.join(written)
        };

        Some(Self {
            path,
            follows_import_directory: module.is_none(),
        })
    }
}
