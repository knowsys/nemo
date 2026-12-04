//! Reading the input of a validated program: the rows of its imports,
//! and the rows given through [import_rows](crate::engine::Engine::import_rows) before the
//! first load.
//!
//! The [InputReader] takes over from the [Validator] of the program.
//! It reads by what the validation resolved, and checks no statement.
//! Its methods for one format are in the format's file, beside the validator's.

use std::{collections::HashMap, path::Path};

use nemo_physical::{
    diagnostics::Diagnostic, dictionary::LabelScope, management::TableId, trie::RowBuffer,
    value::ErrorCounts,
};

use crate::{
    engine::{
        compile::compiled::CompiledProgram,
        compile::translation::{TranslationState, ValidatedProgram, Validator},
        remote::FetchedResource,
    },
    telemetry::SinkSlot,
};

/// What reading the input of a program takes besides its validated program.
pub(crate) struct ReadingSetup<'a> {
    /// The directory against which relative import resources are resolved,
    /// if the engine sets one.
    pub(crate) import_directory: Option<&'a Path>,
    /// The slot of the installed telemetry sink, which receives a report of each import's load.
    pub(crate) telemetry: &'a SinkSlot,
    /// The failed evaluations of import conditions, counted per error kind.
    ///
    /// A row whose condition fails to evaluate is dropped.
    pub(crate) errors: &'a mut ErrorCounts,
}

/// The input rows of a program, encoded for their tables.
pub(crate) struct ProgramInput {
    /// The rows of the program's facts and imports, by table.
    pub(crate) facts: HashMap<TableId, RowBuffer>,
    /// The rows given through [import_rows](crate::engine::Engine::import_rows) before the
    /// first load, by table, which are stored apart since they are not part of the program.
    pub(crate) imported: Vec<(TableId, RowBuffer)>,
}

/// The reader of the input of a validated program.
pub(crate) struct InputReader<'a> {
    /// The validator of the program, which has the stores that the rows are encoded for,
    /// and which resolves an unsized import once its resource gives its number of columns.
    pub(super) validator: Validator<'a>,
    /// What reading takes besides the validated program.
    pub(super) reading: ReadingSetup<'a>,
    /// The remote resources fetched for the imports,
    /// by the position of each import's directive among the statements.
    pub(super) fetched: HashMap<usize, FetchedResource>,
    /// Per resource that an RDF import reads, the label scope of its blank nodes.
    ///
    /// So the imports of one resource agree on its blank nodes.
    /// The scopes close when the reader [finishes](Self::finish).
    pub(super) documents: HashMap<String, LabelScope>,
    /// The encoded rows of the blocks given through
    /// [import_rows](crate::engine::Engine::import_rows) before the first load, per table.
    imported: Vec<(TableId, RowBuffer)>,
}

impl<'a> InputReader<'a> {
    /// Creates the reader that takes over from a program's validator.
    ///
    /// `fetched` contains the remote resources of the program's imports,
    /// by the position of each import's directive among the statements.
    pub(crate) fn new(
        validator: Validator<'a>,
        reading: ReadingSetup<'a>,
        fetched: HashMap<usize, FetchedResource>,
    ) -> Self {
        Self {
            validator,
            reading,
            fetched,
            documents: HashMap::new(),
            imported: Vec::new(),
        }
    }

    /// Reads the input of a validated program, and returns the compiled program.
    ///
    /// The rows given through [import_rows](crate::engine::Engine::import_rows) before the
    /// first load are checked and encoded, and the imports are read.
    /// A refused row ends the reading, as a problem in an import's data does.
    pub(crate) fn read(
        &mut self,
        validated: ValidatedProgram,
    ) -> Result<CompiledProgram, Diagnostic> {
        let ValidatedProgram {
            mut compiled,
            imports,
            opened,
        } = validated;
        for block in self.validator.setup.imported {
            let rows = self.encode_imported_rows(block)?;
            self.imported.push(rows);
        }

        self.read_imports(imports, &opened, &mut compiled)?;
        Ok(compiled)
    }

    /// Dissolves the reader into the translation state that persists,
    /// and the rows that the validation and the reader encoded.
    ///
    /// It cannot fail, so the translation state can be recovered after a failed reading too.
    pub(crate) fn finish(self) -> (TranslationState, ProgramInput) {
        let InputReader {
            validator,
            documents,
            imported,
            ..
        } = self;
        for scope in documents.values() {
            validator.stores.dictionary.close_label_scope(*scope);
        }

        let (state, facts) = validator.finish();
        (state, ProgramInput { facts, imported })
    }
}
