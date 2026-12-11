//! The first phase of a run: reading the imports of the engine's program that no run has
//! read yet.
//!
//! The run first needs the remote resources that these imports read, apart from those
//! registered through [register_resource](crate::engine::Engine::register_resource).
//! If it has no response to a request yet, it is suspended with nothing read.
//! It then reads the imports in directive order, the DSV imports as one batch after the
//! others, and stores the rows of each import that it read whole as input facts.
//! An import that fails, and those that the run did not reach, stay unread,
//! and the run ends with the failure.
//! The cancel token is checked between imports.
//! A later run reads what is left.

use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    fmt,
    sync::Arc,
};

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::LabelScope,
    management::{Revision, TableId},
    stopwatch::Stopwatch,
    trie::RowBuffer,
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::translation::{
            ImportsRead, InputReader, ReadingStop, ValidationPurpose, Validator,
            exports::ResolvedExport,
            imports::{ResolvedImport, SizedPredicate},
        },
        evaluate::extensional::ExtensionalOrigin,
        remote::{FetchedResource, RequestSlots, ResourceRequest, Response},
    },
};

/// The imports of the engine's program that no run has read yet.
#[derive(Default)]
pub(in crate::engine) struct UnreadImports {
    /// The imports, resolved, in directive order.
    pub(in crate::engine) imports: Vec<ResolvedImport>,
    /// The exports of the engine's program, resolved,
    /// which a predicate that an import sizes must fit.
    pub(in crate::engine) exports: Vec<ResolvedExport>,
}

impl UnreadImports {
    /// Returns the positions of the imports' directives among the statements of the engine's
    /// program.
    pub(in crate::engine) fn statements(&self) -> HashSet<usize> {
        self.imports
            .iter()
            .map(|resolved| resolved.import.statement)
            .collect()
    }
}

impl fmt::Debug for UnreadImports {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut statements: Vec<usize> = self.statements().into_iter().collect();
        statements.sort_unstable();
        f.debug_struct("UnreadImports")
            .field("statements", &statements)
            .finish_non_exhaustive()
    }
}

/// An import of the engine's program that a run read, whose rows are stored.
#[derive(Debug, Clone)]
pub(in crate::engine) struct ReadImport {
    /// The position of the import's directive among the statements of the engine's staged
    /// program.
    pub(in crate::engine) statement: usize,
    /// The resolved name of the import's predicate.
    pub(in crate::engine) predicate: String,
    /// The name under which registered bytes serve the import,
    /// or `None` for an import that reads no resource.
    pub(in crate::engine) resource: Option<String>,
    /// Whether the import read a file whose path depends on the engine's import directory.
    pub(in crate::engine) follows_import_directory: bool,
}

impl ReadImport {
    /// Returns the record of an import that a run read.
    fn of(resolved: &ResolvedImport) -> Self {
        Self {
            statement: resolved.import.statement,
            predicate: resolved.import.predicate.clone(),
            resource: resolved.resource_name(),
            follows_import_directory: resolved
                .import
                .file
                .as_ref()
                .is_some_and(|file| file.follows_import_directory),
        }
    }
}

/// A run before it read its imports: the remote resources that it fetched and still needs.
#[derive(Debug, Default)]
pub(in crate::engine) struct SuspendedRead {
    /// The remote resources fetched so far, by the position of the import that reads each.
    fetched: HashMap<usize, FetchedResource>,
    /// The requests sent, with their responses once given.
    pub(in crate::engine) slots: RequestSlots<ResourceRequest>,
    /// The imports that ask for the same request as one in a slot,
    /// and receive its response once it arrives.
    sharing: Vec<ResourceRequest>,
}

impl SuspendedRead {
    /// Returns the requests, among the given ones, whose resources have not been fetched.
    fn missing(&self, requests: Vec<ResourceRequest>) -> Vec<ResourceRequest> {
        requests
            .into_iter()
            .filter(|request| !self.fetched.contains_key(&request.statement))
            .collect()
    }

    /// Adds the given requests under fresh ids.
    ///
    /// Each distinct request is sent once.
    /// An import that asks for the same request (URL, form and headers) as one that was
    /// fetched or is pending receives that request's response,
    /// so that imports of one document read the same bytes.
    /// `ids` is the last id given, which this advances.
    fn add_requests(&mut self, requests: Vec<ResourceRequest>, ids: &mut u64) {
        for request in requests {
            if let Some(response) = self.response_to(&request) {
                self.fetched
                    .insert(request.statement, FetchedResource { request, response });
            } else if self
                .slots
                .0
                .iter()
                .any(|slot| slot.key.request == request.request)
            {
                self.sharing.push(request);
            } else {
                self.slots.push(request.request.clone(), request, ids);
            }
        }
    }

    /// Returns the response fetched for the same request as the given one, if there is one.
    fn response_to(&self, request: &ResourceRequest) -> Option<Response> {
        self.fetched
            .values()
            .find(|fetched| fetched.request.request == request.request)
            .map(|fetched| fetched.response.clone())
    }

    /// Moves the responses given so far to the fetched resources,
    /// and keeps the requests without a response pending.
    fn take_responses(&mut self) {
        let slots = std::mem::take(&mut self.slots.0);
        for slot in slots {
            match slot.response {
                Some(response) => {
                    self.fetched.insert(
                        slot.key.statement,
                        FetchedResource {
                            request: slot.key,
                            response,
                        },
                    );
                }
                None => self.slots.0.push(slot),
            }
        }

        for request in std::mem::take(&mut self.sharing) {
            match self.response_to(&request) {
                Some(response) => {
                    self.fetched
                        .insert(request.statement, FetchedResource { request, response });
                }
                None => self.sharing.push(request),
            }
        }
    }
}

impl Engine {
    /// Reads the imports that no run has read yet, as the first phase of the run that
    /// `reading` begins (see the module documentation).
    ///
    /// Returns the run suspended for the responses that it still needs, if it needs any.
    /// What the run reads is stored, also if the reading fails or is cancelled.
    pub(super) fn read_unread_imports(
        &mut self,
        mut reading: SuspendedRead,
    ) -> Result<Option<SuspendedRead>, Diagnostic> {
        if self.unread.imports.is_empty() {
            self.keep_documents(HashMap::new());
            return Ok(None);
        }

        reading.take_responses();
        if !reading.slots.has_pending() {
            let missing = reading.missing(self.unread_requests());
            reading.add_requests(missing, &mut self.request_ids);
        }
        if reading.slots.has_pending() {
            return Ok(Some(reading));
        }

        let begun = Stopwatch::start();
        let outcome = self.read_fetched(reading);
        self.run.timings.read += begun.nanos();
        outcome.map(|()| None)
    }

    /// Returns the requests for the remote resources of the unread imports,
    /// apart from the resources that are registered.
    fn unread_requests(&self) -> Vec<ResourceRequest> {
        self.unread
            .imports
            .iter()
            .filter_map(|resolved| resolved.request.clone())
            .filter(|request| !self.settings.resources.contains_key(&request.resource))
            .collect()
    }

    /// Reads the unread imports with the remote resources that `reading` fetched,
    /// and stores what was read.
    fn read_fetched(&mut self, reading: SuspendedRead) -> Result<(), Diagnostic> {
        let unread = std::mem::take(&mut self.unread);
        let documents = std::mem::take(&mut self.documents);
        let cancel = self.settings.cancel.clone();

        // The reader resolves an unsized import against the engine's translation state,
        // as the validation of the program would have.
        let state = std::mem::take(&mut self.translation);
        let purpose = ValidationPurpose::Load {
            transformations: &[],
        };
        let (stores, setup, reading_setup) = self.translation_parts(purpose);
        let validator = Validator::new(stores, setup, state, Vec::new());
        let mut reader =
            InputReader::new(validator, reading_setup, reading.fetched).with_documents(documents);
        let read = reader.read_unread(&unread.imports, &unread.exports, &|| cancel.is_cancelled());
        let documents = reader.take_documents();
        let (state, _) = reader.finish();
        self.translation = state;

        let stored = self.store_read(unread, read);
        self.keep_documents(documents);
        stored
    }

    /// Keeps the label scopes of the documents read so far while imports of the program are
    /// unread, so that a later run reads them with the same blank nodes,
    /// and closes the scopes once none is.
    fn keep_documents(&mut self, documents: HashMap<String, LabelScope>) {
        self.documents.extend(documents);
        if self.unread.imports.is_empty() {
            for (_, scope) in self.documents.drain() {
                self.stores.dictionary.close_label_scope(scope);
            }
        }
    }

    /// Stores the rows of the imports that were read whole, in one revision,
    /// keeps the other imports unread, and returns what stopped the reading.
    ///
    /// A predicate that an unsized import registered stays registered if an import of it was
    /// read whole, and the compiled program gets its column types.
    /// Otherwise it is unregistered and open again, as before the run.
    fn store_read(&mut self, unread: UnreadImports, read: ImportsRead) -> Result<(), Diagnostic> {
        let ImportsRead { read, sized, stop } = read;
        let UnreadImports { imports, exports } = unread;
        let done: HashSet<usize> = read.iter().map(|(statement, _)| *statement).collect();
        let (read_imports, imports): (Vec<ResolvedImport>, Vec<ResolvedImport>) = imports
            .into_iter()
            .partition(|resolved| done.contains(&resolved.import.statement));
        self.unread = UnreadImports { imports, exports };
        self.read_imports
            .extend(read_imports.iter().map(ReadImport::of));

        let (kept, dropped): (Vec<SizedPredicate>, Vec<SizedPredicate>) =
            sized.into_iter().partition(|sized| {
                read_imports
                    .iter()
                    .any(|resolved| resolved.import.predicate == sized.predicate)
            });
        for sized in dropped {
            self.unregister_sized(sized);
        }
        let loaded = self.loaded.as_mut().expect("a run has a program");
        let compiled = Arc::get_mut(&mut loaded.compiled)
            .expect("nothing holds the program while a run reads its imports");
        for sized in kept {
            compiled
                .types
                .columns_mut()
                .insert(sized.table, sized.column_types);
        }

        let mut rows: HashMap<TableId, RowBuffer> = HashMap::new();
        for (table, buffer) in read.into_iter().flat_map(|(_, by_table)| by_table) {
            match rows.entry(table) {
                Entry::Vacant(entry) => {
                    entry.insert(buffer);
                }
                Entry::Occupied(mut entry) => {
                    let merged = entry.get_mut();
                    for index in 0..buffer.len() {
                        merged.push_row(buffer.row(index));
                    }
                }
            }
        }
        let types = &self
            .loaded
            .as_ref()
            .expect("a run has a program")
            .compiled
            .types;
        for (&table, rows) in &rows {
            self.assert_stored_types(types, table, rows);
        }

        let grown = self.store_input(rows, Revision(self.run.step), ExtensionalOrigin::Load);
        if !grown.is_empty() {
            self.run.step += 1;
            self.run.dirty.extend(grown);
        }

        match stop {
            None => Ok(()),
            Some(ReadingStop::Failed(problem)) => Err(problem),
            Some(ReadingStop::Cancelled) => Err(EngineError::Cancelled.diagnostic()),
        }
    }

    /// Unregisters a predicate that an unsized import registered, and opens it again,
    /// since none of its imports was read whole.
    fn unregister_sized(&mut self, sized: SizedPredicate) {
        self.stores.predicates.remove(&sized.predicate);
        self.translation.seeds.remove(&sized.table);
        self.translation.open.insert(sized.predicate);
        self.stores.manager.drop_table(sized.table);
    }
}
