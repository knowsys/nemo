//! Module names.

use std::fmt::{self, Display, Formatter};

/// The name of the module in a `@use`, such as `graph::tc` or `super::util::pairs`.
///
/// The first part is looked up from the `@use` outwards:
/// among the [`@module` blocks](crate::model::ModuleBlock) of the block that contains the
/// `@use`, then among those of each block around it,
/// then in the directory of the file that contains the `@use`.
/// There, a part names a directory or a file without its `.rls`,
/// and the parts after a file name its blocks and the blocks inside them.
/// Each `super` goes one directory up from the file's directory.
/// If a name has two or more parts and its first part names a
/// [module root](crate::engine::Engine::register_module_root),
/// the name refers to a module inside that root instead.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ModuleName {
    /// The number of `super` parts at the start of the name.
    pub parents: usize,
    /// The parts after the `super` parts: directories, a file name without `.rls`,
    /// and blocks.
    pub segments: Vec<String>,
}

impl Display for ModuleName {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for _ in 0..self.parents {
            f.write_str("super::")?;
        }

        f.write_str(&self.segments.join("::"))
    }
}
