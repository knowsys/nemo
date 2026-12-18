//! The settings of an engine: what its user sets it up with.

use std::{collections::BTreeMap, path::PathBuf};

use crate::{
    engine::{
        PredicateSelection,
        cancel::CancelToken,
        link::ModuleSources,
        remote::ClientSlot,
        resources::{FileAccess, Resources},
        staging::EngineTransformations,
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
    /// Otherwise the [projection transformation](crate::engine::transform::projection_pushdown)
    /// makes imports leave out the columns that nothing reads.
    pub(in crate::engine) retain_import_columns: bool,
    /// The transformations that run over every program
    /// (see [program_transformations](crate::engine::Engine::program_transformations)).
    pub(in crate::engine) transformations: EngineTransformations,
    /// The predicates that the engine keeps whole beside the program's outputs,
    /// as the calls of [keep_predicates](crate::engine::Engine::keep_predicates) select them,
    /// in call order.
    pub(in crate::engine) kept: Vec<PredicateSelection>,
    /// The in-memory resources registered through
    /// [register_resource](crate::engine::Engine::register_resource), by name.
    ///
    /// They are read in place of the files and the URLs of their names
    /// (see [access](Self::access)).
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
    /// (see [set_remote_client](crate::engine::Engine::set_remote_client)).
    pub(in crate::engine) client: ClientSlot,
}

impl Settings {
    /// Returns how the engine reads files.
    pub(in crate::engine) fn access(&self) -> FileAccess<'_> {
        FileAccess::new(&self.resources, !self.forbids_files)
    }
}
