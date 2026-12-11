//! The remote resources of a program's imports.
//!
//! Resolving an import gives the request for its resource, if the resource is remote.
//! A run sends the requests of the imports that it reads before it reads any,
//! and each import reads the response found by the position of its directive.

use std::{
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nemo_io::{codes, file_format::FileFormat, remote::Request};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{AboutResource, TranslationError},
    engine::{
        compile::translation::{
            InputReader, Validator,
            imports::{ImportReading, PendingImport},
            options::DirectiveOptions,
        },
        remote::{Failure, FetchedResource, ResourceRequest},
    },
    model::OnError,
};

impl Validator<'_> {
    /// Returns the request for the resource of an import that was resolved to `reading`,
    /// whose directive gives `options`, or `None` for an import that needs none.
    ///
    /// An import needs no request if a run read its data already, if its resource is local or
    /// registered through [register_resource](crate::engine::Engine::register_resource),
    /// or if it fetches in its rule applications, as an import with atoms in its `where`
    /// clause does.
    pub(super) fn import_request(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
        reading: &ImportReading,
    ) -> Option<ResourceRequest> {
        if import.reads_nothing {
            return None;
        }

        if import.format == FileFormat::Sparql {
            // A bound import sends its requests in its rule applications.
            let ImportReading::Sparql(reading) = reading else {
                return None;
            };

            let spec = reading.spec();
            let resource = spec.resource();
            if self.setup.resources.contains_key(&resource) {
                return None;
            }

            return Some(ResourceRequest {
                statement: import.statement,
                resource,
                request: spec.request(),
            });
        }

        // Bytes registered under the resource name take precedence over the network,
        // so data added through register_resource is not fetched again.
        let resource = options.resource().filter(|resource| {
            Request::is_remote(resource) && !self.setup.resources.contains_key(resource)
        })?;
        let mut request = Request::get(resource);
        request.accept = import.format.media_type();
        request.headers = options.headers().to_vec();

        Some(ResourceRequest {
            statement: import.statement,
            resource: resource.to_owned(),
            request,
        })
    }
}

/// Whether an import read standard input, which a process can read only once.
static STANDARD_INPUT_READ: AtomicBool = AtomicBool::new(false);

/// Returns the bytes of standard input, read to its end,
/// or `None` if an import read them before.
fn standard_input() -> Result<Option<Arc<[u8]>>, Diagnostic> {
    if STANDARD_INPUT_READ.swap(true, Ordering::Relaxed) {
        return Ok(None);
    }

    let mut bytes = Vec::new();
    Read::read_to_end(&mut std::io::stdin().lock(), &mut bytes).map_err(|error| {
        Diagnostic::error(
            codes::UNREADABLE,
            format!("could not read `<stdin>`: {error}"),
        )
        .with_resource(String::from("<stdin>"))
    })?;
    Ok(Some(Arc::from(bytes)))
}

impl InputReader<'_> {
    /// Returns the bytes that were fetched for an import whose directive gives `options`,
    /// the bytes of standard input for the empty resource, and `None` for any other import.
    ///
    /// Standard input is not read if bytes are registered under the empty name,
    /// which stand in for it, or if the engine does not read the disk.
    /// A failed fetch fails the import,
    /// or, with `on_error: warn`, leaves the import reading nothing, with a warning.
    /// The imports of standard input that one reader reads share its bytes. Standard input
    /// that an earlier reader read leaves the import reading nothing, with a warning.
    ///
    /// # Panics
    ///
    /// Panics for an import whose `request` has no response and whose resource is not
    /// registered.
    pub(super) fn fetched_bytes(
        &mut self,
        import: &mut PendingImport,
        options: &DirectiveOptions,
        request: Option<&ResourceRequest>,
    ) -> Result<Option<Arc<[u8]>>, Diagnostic> {
        if let Some(FetchedResource { request, response }) = self.fetched.remove(&import.statement)
        {
            return match response {
                Ok(bytes) => Ok(Some(bytes)),
                Err(failure) => self.failed_fetch(import, options.on_error(), &request, &failure),
            };
        }

        assert!(
            request.is_none_or(|request| {
                self.validator
                    .setup
                    .resources
                    .contains_key(&request.resource)
            }),
            "an import is read with the response to its request"
        );
        if !options.resource().is_some_and(str::is_empty) {
            return Ok(None);
        }

        let access = self.reading.access;
        if access.registered("").is_some() || !access.reads_disk() {
            return Ok(None);
        }

        if self.standard_input.is_none() {
            let Some(bytes) = standard_input()? else {
                self.validator.stores.report(
                    TranslationError::StdinReadAgain
                        .at(import.span)
                        .with_resource(String::from("<stdin>")),
                );
                import.reads_nothing = true;
                return Ok(Some(Arc::from([])));
            };
            self.standard_input = Some(bytes);
        }

        Ok(self.standard_input.clone())
    }

    /// Handles the failed fetch of an import's remote resource.
    ///
    /// It fails the import, or, if `on_error` is [OnError::Warn], reports a warning and returns
    /// empty bytes, so that the import reads nothing.
    fn failed_fetch(
        &mut self,
        import: &mut PendingImport,
        on_error: OnError,
        request: &ResourceRequest,
        failure: &Failure,
    ) -> Result<Option<Arc<[u8]>>, Diagnostic> {
        let mut problem = failure.diagnostic(&request.request.url);
        if let Some(span) = import.span {
            problem = problem.with_label(span, "requested by this import");
        }
        if on_error == OnError::Fail {
            return Err(problem);
        }

        self.validator.stores.report(
            TranslationError::ImportFailed {
                resource: request.resource.clone(),
                reason: failure.to_string(),
            }
            .at(import.span)
            .with_resource(request.resource.clone()),
        );

        import.reads_nothing = true;
        Ok(Some(Arc::from([])))
    }
}
