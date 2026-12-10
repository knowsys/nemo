//! The program that an engine holds.

use std::{collections::HashMap, sync::Arc};

use crate::{
    engine::{
        Engine,
        compile::compiled::CompiledProgram,
        link::{InputBinding, InstanceNames},
        written::WrittenProgram,
    },
    model::Program,
    pipeline::Pipeline,
};

/// The program that an engine holds: as it was given, as it was written,
/// as the pipeline stages rewrote it, and as it was compiled.
#[derive(Debug)]
pub(in crate::engine) struct LoadedProgram {
    /// The programs that the engine was given, unlinked:
    /// that of the last [set_program](Engine::set_program),
    /// then those of the [extend_program](Engine::extend_program) calls since.
    ///
    /// A change of a setting that the program depends on links and stages them again,
    /// and an extension links them again.
    pub(in crate::engine) given: Vec<Program>,
    /// The text of each module file that the given programs were linked with,
    /// by the name that the file is registered under.
    ///
    /// An extension appends to the program while linking reads these texts.
    pub(in crate::engine) modules: HashMap<String, String>,
    /// The pipeline of the program: its written revision,
    /// and the revisions that the pipeline stages made of it.
    ///
    /// The compiled program was translated from the latest revision.
    pub(in crate::engine) pipeline: Pipeline,
    /// The written program, which results and diagnostics refer to.
    pub(in crate::engine) written: WrittenProgram,
    /// The inputs of modules that the written program's own `@use`s bind,
    /// which the validation of an extension or a change checks again.
    pub(in crate::engine) bindings: Vec<InputBinding>,
    /// The names of the module instances in the written program,
    /// by which results and traces write a predicate of a module,
    /// and a fact given from outside the program names one.
    pub(in crate::engine) instances: InstanceNames,
    /// The compiled program.
    ///
    /// A run shares it, and nothing changes it while a run holds it.
    pub(in crate::engine) compiled: Arc<CompiledProgram>,
}

impl Engine {
    /// Returns the pipeline of the loaded program.
    ///
    /// # Panics
    ///
    /// Panics if no program is loaded.
    pub(in crate::engine) fn pipeline(&self) -> &Pipeline {
        &self
            .loaded
            .as_ref()
            .expect("the method needs a loaded program")
            .pipeline
    }
}
