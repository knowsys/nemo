//! The program being linked, as far as the copies of its `@module` blocks need it.

use std::{fs, path::PathBuf};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    engine::{
        link::{
            Linker,
            find::Blocks,
            location::Location,
            module::{ModuleFile, take_block},
        },
        sources::Sources,
    },
    model::{Program, SourceId, Statement, UseDirective},
};

/// The program being linked, as far as the copies of its `@module` blocks need it.
pub(super) struct ProgramBlocks {
    /// The program's blocks.
    pub(super) blocks: Blocks,
    /// The source id of the program's text, if the text is registered.
    ///
    /// Each copy of a block then parses the text again, under a source id of its own,
    /// so that its spans tell the copies apart.
    file: Option<SourceId>,
    /// The program's file name in diagnostics, if its text is registered.
    name: Option<String>,
    /// The program's blocks, from which a copy is made if the text is not registered,
    /// with the program's spans.
    statements: Vec<Statement>,
    /// The program's own scope, which its blocks inherit.
    scope: NameScope,
}

impl ProgramBlocks {
    /// Returns the blocks of a program, and what the copies of its blocks are made from.
    ///
    /// Fails for two blocks of one name in the same file or block.
    pub(super) fn of(program: &Program, sources: &Sources) -> Result<Self, Diagnostic> {
        let blocks = Blocks::of(&program.statements)?;
        let file = program
            .statements
            .iter()
            .find_map(Statement::span)
            .map(|span| span.file)
            .filter(|file| sources.text(*file).is_some());
        let name = file
            .and_then(|file| sources.file_name(file))
            .map(str::to_owned);
        let statements = match file {
            Some(_) => Vec::new(),
            None => program
                .statements
                .iter()
                .filter(|statement| matches!(statement, Statement::Module(_)))
                .cloned()
                .collect(),
        };

        Ok(Self {
            blocks,
            file,
            name,
            statements,
            scope: NameScope::of(&program.statements),
        })
    }

    /// Returns the program's path as a module file is known by its path,
    /// so that a block of the program that its own copy uses is a cycle,
    /// or an empty path for a program whose text is not registered.
    pub(super) fn canonical(&self) -> PathBuf {
        self.name
            .as_deref()
            .map(|name| fs::canonicalize(name).unwrap_or_else(|_| PathBuf::from(name)))
            .unwrap_or_default()
    }
}

impl Linker<'_> {
    /// Reads the block at `path` in the program being linked, for the copy that the
    /// `@use` `written` makes.
    ///
    /// Returns the program as the block's file, and the block's statements and scope.
    pub(super) fn read_program_block(
        &mut self,
        path: &[String],
        written: &UseDirective,
    ) -> Result<(ModuleFile, (Vec<Statement>, NameScope)), Diagnostic> {
        let file = ModuleFile {
            location: None,
            directory: Location::program(),
            blocks: self.program.blocks.clone(),
            imports: None,
            name: self.program.name.clone(),
        };

        let module = match self.program.file {
            Some(text) => {
                let instance = self.sources.add_instance(text, written.clone());
                let source = self.sources.text(text).unwrap_or_default().to_owned();
                // The program's problems were reported when it was parsed.
                let (parsed, _) = Program::parse_with_file(&source, instance);
                let scope = NameScope::of(&parsed.statements);
                take_block(parsed.statements, scope, path)?
            }
            None => take_block(
                self.program.statements.clone(),
                self.program.scope.clone(),
                path,
            )?,
        };

        Ok((file, module))
    }
}
