//! The settings of an engine: what its user sets it up with.

use std::{
    borrow::Cow,
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::{
    engine::{
        PredicateSelection,
        cancel::CancelToken,
        link::{ModuleSources, resource_name},
        remote::ClientSlot,
        staging::EngineStages,
    },
    model::Term,
    telemetry::SinkSlot,
};

/// The settings of an engine.
///
/// A program method or a run reads them, and neither changes them.
#[derive(Debug, Default)]
pub(in crate::engine) struct Settings {
    /// Whether imports are stored with every column,
    /// which [keep_import_columns](crate::engine::Engine::keep_import_columns) sets.
    ///
    /// Otherwise the [projection stage](crate::engine::transform::projection_pushdown) makes
    /// imports leave out the columns that nothing reads.
    pub(in crate::engine) retain_import_columns: bool,
    /// The pipeline stages that run over every program
    /// (see [stages](crate::engine::Engine::stages)).
    pub(in crate::engine) stages: EngineStages,
    /// The predicates that the engine keeps whole beside the program's outputs,
    /// as the calls of [keep_predicates](crate::engine::Engine::keep_predicates) select them,
    /// in call order.
    pub(in crate::engine) kept: Vec<PredicateSelection>,
    /// The in-memory resources registered through
    /// [set_resource](crate::engine::Engine::set_resource), by name.
    ///
    /// An import of a resource with one of these names reads the bytes from here
    /// instead of the filesystem.
    pub(in crate::engine) resources: Resources,
    /// The values set through [set_parameter](crate::engine::Engine::set_parameter),
    /// by the name of their parameter without its `$`.
    ///
    /// The program methods and [check_program](crate::engine::Engine::check_program) write them
    /// into the `@parameter` declarations of the program they are given.
    pub(in crate::engine) parameters: BTreeMap<String, Term>,
    /// The module roots and the module texts registered by name,
    /// which linking reads.
    pub(in crate::engine) modules: ModuleSources,
    /// The directory that relative import resources are resolved against, if one is set.
    pub(in crate::engine) import_directory: Option<PathBuf>,
    /// Whether the engine reads no files, as
    /// [forbid_file_access](crate::engine::Engine::forbid_file_access) sets it.
    pub(in crate::engine) forbids_files: bool,
    /// The cancellation flag, which [reason](crate::engine::Engine::reason) checks between
    /// rule applications.
    ///
    /// [cancel_token](crate::engine::Engine::cancel_token) returns handles to it.
    pub(in crate::engine) cancel: CancelToken,
    /// The sink that receives telemetry events,
    /// if one was [installed](crate::engine::Engine::set_telemetry).
    pub(in crate::engine) telemetry: SinkSlot,
    /// The client through which the plain methods send their requests
    /// (see [set_client](crate::engine::Engine::set_client)).
    pub(in crate::engine) client: ClientSlot,
}

/// The resources registered in memory, by name.
///
/// The name of a resource is the path of a file, unless it is a URL or empty,
/// so two writings of one path name one resource, as `./data/p.csv` and `data/p.csv` do.
#[derive(Debug, Default, Clone)]
pub(crate) struct Resources {
    /// The bytes of each resource, by the name it is [kept under](Self::kept_name).
    bytes: HashMap<String, Arc<[u8]>>,
}

impl Resources {
    /// Returns the name that a resource is kept under: the [name](resource_name) of its path,
    /// or the name as it is for a URL and for the empty name, which stands for standard input.
    fn kept_name(name: &str) -> Cow<'_, str> {
        if name.is_empty() || name.contains("://") {
            Cow::Borrowed(name)
        } else {
            Cow::Owned(resource_name(Path::new(name)))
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

    /// Returns the names that the resources are kept under.
    pub(crate) fn names(&self) -> impl Iterator<Item = &str> {
        self.bytes.keys().map(String::as_str)
    }
}
