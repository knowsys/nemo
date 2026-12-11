//! Reading the input of a validated program: the rows given through
//! [add_rows](crate::engine::Engine::add_rows) before the program was set,
//! and, in the first phase of a run, the rows of its imports.
//!
//! The [InputReader] takes over from the [Validator] of the program.
//! It reads by what the validation resolved, and checks no statement.
//! Its methods for one format are in the format's file, beside the validator's.

use std::{collections::HashMap, sync::Arc};

use nemo_physical::{
    diagnostics::Diagnostic, dictionary::LabelScope, management::TableId, trie::RowBuffer,
    value::ErrorCounts,
};

use crate::{
    engine::{
        compile::translation::{TranslationState, Validator, imports::SizedPredicate},
        remote::FetchedResource,
        resources::FileAccess,
    },
    telemetry::SinkSlot,
};

/// What reading the input of a program takes besides its validated program.
pub(crate) struct ReadingSetup<'a> {
    /// How the engine reads files, by which the imports read theirs.
    pub(crate) access: FileAccess<'a>,
    /// The slot of the installed telemetry sink, which receives a report of each import's read.
    pub(crate) telemetry: &'a SinkSlot,
    /// The failed evaluations of import conditions, counted per error kind.
    ///
    /// A row whose condition fails to evaluate is dropped.
    pub(crate) errors: &'a mut ErrorCounts,
}

/// What stopped a reading of imports before every import was read.
pub(crate) enum ReadingStop {
    /// An import failed with this error.
    Failed(Diagnostic),
    /// The engine's cancel token was cancelled.
    Cancelled,
}

/// The rows that one import read, by the table that they go into.
pub(crate) type ImportRows = HashMap<TableId, RowBuffer>;

/// What a reading of imports read (see [read_unread](InputReader::read_unread)).
#[derive(Default)]
pub(crate) struct ImportsRead {
    /// Per import that was read whole, the position of its directive among the statements,
    /// and its rows by table.
    pub(crate) read: Vec<(usize, ImportRows)>,
    /// The predicates that unsized imports registered, whether their imports were read whole
    /// or not.
    pub(crate) sized: Vec<SizedPredicate>,
    /// What stopped the reading before every import was read, if anything did.
    pub(crate) stop: Option<ReadingStop>,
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
    /// The bytes of standard input, once an import has read them.
    ///
    /// Standard input can be read only once, so the imports that name it share its bytes.
    pub(super) standard_input: Option<Arc<[u8]>>,
    /// Per resource that an RDF import reads, the label scope of its blank nodes.
    ///
    /// So the imports of one resource agree on its blank nodes.
    /// The scopes that are not [taken](Self::take_documents) close when the reader
    /// [finishes](Self::finish).
    pub(super) documents: HashMap<String, LabelScope>,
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
            standard_input: None,
            documents: HashMap::new(),
        }
    }

    /// Gives the reader the label scopes of the documents that earlier readers read,
    /// so the imports that it reads agree with theirs on the blank nodes of each document.
    pub(crate) fn with_documents(mut self, documents: HashMap<String, LabelScope>) -> Self {
        self.documents = documents;
        self
    }

    /// Takes the label scopes of the documents read, which stay open.
    pub(crate) fn take_documents(&mut self) -> HashMap<String, LabelScope> {
        std::mem::take(&mut self.documents)
    }

    /// Checks and encodes the blocks of rows given through
    /// [add_rows](crate::engine::Engine::add_rows) that wait for the program,
    /// and returns those that the program takes, by table.
    ///
    /// The first refused value of a block is a problem of the block,
    /// which [report_data_problem](Validator::report_data_problem) handles.
    /// A block that the program refuses as a whole was handled when it was registered,
    /// and is left out.
    pub(crate) fn encode_waiting_rows(&mut self) -> Result<Vec<(TableId, RowBuffer)>, Diagnostic> {
        let blocks = self.validator.setup.imported;
        let mut encoded = Vec::new();
        for block in blocks {
            if !self.validator.is_registered(block) {
                continue;
            }

            match self.encode_imported_rows(block) {
                Ok(rows) => encoded.push(rows),
                Err(problem) => self.validator.report_data_problem(problem)?,
            }
        }

        Ok(encoded)
    }

    /// Dissolves the reader into the translation state that persists,
    /// and the fact rows that the validation encoded, by table.
    ///
    /// It cannot fail, so the translation state can be recovered after a failed reading too.
    pub(crate) fn finish(self) -> (TranslationState, HashMap<TableId, RowBuffer>) {
        let InputReader {
            validator,
            documents,
            ..
        } = self;
        for scope in documents.values() {
            validator.stores.dictionary.close_label_scope(*scope);
        }

        validator.finish()
    }
}
