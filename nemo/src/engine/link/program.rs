//! The program being linked, as far as the copies of its `@module` blocks need it.
//!
//! A copy of one of the program's blocks is a clone of the block's statements,
//! as the engine was given them.
//! A registered text says where the block is written:
//! the copy's spans are moved to a source of the copy's own, an instance of the block's file,
//! and the `@use`s inside the copy find their modules beside that file.

use std::path::{Path, PathBuf};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    engine::link::{
        Linker,
        find::Blocks,
        location::Location,
        module::{ModuleFile, block_named, module_at},
    },
    model::{Directive, Program, SourceId, Statement, UseDirective},
};

/// The program being linked, as far as the copies of its `@module` blocks need it.
pub(super) struct ProgramBlocks<'p> {
    /// The program's blocks, by name.
    pub(super) blocks: Blocks,
    /// Statements of the program, of which a copy reads the `@module` blocks,
    /// and the `@prefix` directives beside them.
    statements: &'p [Statement],
    /// Whether the program is [incomplete](Program::incomplete),
    /// so that a block or a statement of a block may be missing in it.
    pub(super) incomplete: bool,
}

impl<'p> ProgramBlocks<'p> {
    /// Returns the blocks among statements of a program,
    /// which is [incomplete](Program::incomplete) if `incomplete` is true,
    /// and adds to `taken` a problem for each block whose name an earlier block beside it has.
    pub(super) fn of(
        statements: &'p [Statement],
        incomplete: bool,
        taken: &mut Vec<Diagnostic>,
    ) -> Self {
        Self {
            blocks: Blocks::of(statements, taken),
            statements,
            incomplete,
        }
    }

    /// Returns the source id of the file that the block at `path` is written in,
    /// or `None` for a block without a span.
    ///
    /// The blocks inside a block are written in its file.
    fn file(&self, path: &[String]) -> Option<SourceId> {
        let outermost = path.first().expect("a block of the program has a name");
        block_named(self.statements, outermost)
            .span
            .map(|span| span.file)
    }
}

/// Takes the `@module` blocks out of a program.
///
/// Returns the statements that the copies of the blocks are made from,
/// which are the blocks and copies of the `@prefix` directives beside them,
/// and the program without its blocks.
pub(super) fn take_blocks(program: Program) -> (Vec<Statement>, Program) {
    let mut copied = Vec::new();
    let mut kept = Vec::with_capacity(program.statements.len());
    for statement in program.statements {
        match statement {
            Statement::Module(_) => copied.push(statement),
            Statement::Directive(Directive::Prefix(_)) => {
                copied.push(statement.clone());
                kept.push(statement);
            }
            statement => kept.push(statement),
        }
    }

    let program = Program {
        statements: kept,
        span: program.span,
        incomplete: program.incomplete,
    };
    (copied, program)
}

impl Linker<'_> {
    /// Returns the path of the file that the program's block at `path` is written in,
    /// as a module file is known by its path,
    /// so that a block that its own copy uses through its file is a cycle.
    /// Returns an empty path for a block whose file has no registered text.
    pub(super) fn program_block_file(&self, path: &[String]) -> PathBuf {
        self.program
            .file(path)
            .and_then(|file| self.sources.file_name(file))
            .map(|name| self.file_key(Path::new(name)))
            .unwrap_or_default()
    }

    /// Reads the block at `path` in the program being linked, for the copy that the
    /// `@use` `written` makes.
    ///
    /// Returns the block's file, and the block's statements and scope.
    /// The statements are cloned from the program,
    /// and those of their spans that lie in the block's file are moved to an instance of it,
    /// which is registered for this copy.
    /// A block without a span has no file:
    /// its copy keeps the spans of its statements and has no instance,
    /// and the `@use`s inside it find their modules from the working directory.
    pub(super) fn read_program_block(
        &mut self,
        path: &[String],
        written: &UseDirective,
    ) -> Result<(ModuleFile, (Vec<Statement>, NameScope)), Diagnostic> {
        let (mut statements, scope) = module_at(self.program.statements, path)?;
        let file = self.program.file(path);
        if let Some(file) = file {
            let instance = self.sources.add_instance(file, written.clone());
            for statement in &mut statements {
                statement.move_spans(file, instance);
            }
        }

        let module_file = ModuleFile {
            location: None,
            directory: Location::program(),
            tree: self.directory(file),
            blocks: self.program.blocks.clone(),
            name: file
                .and_then(|file| self.sources.file_name(file))
                .map(str::to_owned),
        };

        Ok((module_file, (statements, scope)))
    }
}
