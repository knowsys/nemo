//! The program that an engine holds.

use std::sync::Arc;

use crate::{
    engine::{
        Engine,
        compile::compiled::CompiledProgram,
        link::{InputBinding, InstanceNames},
        written::WrittenProgram,
    },
    model::{Program, Term},
    pipeline::Pipeline,
};

/// The program that an engine holds: as it was given, as it was written,
/// as the transformations rewrote it, and as it was compiled.
#[derive(Debug)]
pub(in crate::engine) struct LoadedProgram {
    /// The program that the engine was given, unlinked (see [program](Engine::program)).
    pub(in crate::engine) given: Program,
    /// The parameters that the written program itself declares,
    /// each with the value that its declaration states.
    ///
    /// The written program has the value [set](Engine::set_parameter) for a parameter in the
    /// place of the stated one,
    /// so a change of a setting writes the program again with the stated values.
    pub(in crate::engine) stated: Vec<(String, Option<Term>)>,
    /// The pipeline of the program: its written revision,
    /// and the revisions that the transformations made of it.
    ///
    /// The compiled program was translated from the latest revision.
    pub(in crate::engine) pipeline: Pipeline,
    /// The written program, which results and diagnostics refer to.
    pub(in crate::engine) written: WrittenProgram,
    /// The inputs of modules that the written program's own `@use`s bind,
    /// which the validation of a change checks again.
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
