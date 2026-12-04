//! The remote resources of a translation's imports.
//!
//! Resolving an import gives the request for its resource, if the resource is remote.
//! The program is stored with the responses, each found by the position of its import's
//! directive.

use std::{io::Read, sync::Arc};

use nemo_io::{codes, file_format::FileFormat, remote::Request};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::{AboutResource, TranslationError},
    engine::{
        compile::translation::{
            InputReader, Validator,
            imports::{ImportReading, PendingImport, ResolvedImport},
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
    /// An import needs no request if its data is already stored, if its resource is local or
    /// registered through [add_resource](crate::engine::Engine::add_resource),
    /// or if it fetches during reasoning, as an import with atoms in its `where` clause does.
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
            // A bound import sends its requests during reasoning, never at load.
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
        // so data added through add_resource is not fetched again.
        let resource = options.resource().filter(|resource| {
            Request::is_remote(resource) && !self.setup.resources.contains_key(*resource)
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

/// Returns the bytes of standard input, read to its end.
fn standard_input() -> Result<Arc<[u8]>, Diagnostic> {
    let mut bytes = Vec::new();
    Read::read_to_end(&mut std::io::stdin().lock(), &mut bytes).map_err(|error| {
        Diagnostic::error(
            codes::UNREADABLE,
            format!("could not read `<stdin>`: {error}"),
        )
        .with_resource(String::from("<stdin>"))
    })?;
    Ok(Arc::from(bytes))
}

impl InputReader<'_> {
    /// Returns the bytes of the remote resources of this translation's resolved imports,
    /// taken from what was fetched for them by the position of their directives.
    ///
    /// The result has one entry per import, which is `None` if nothing was fetched for it.
    /// Standard input is read here too, once.
    /// A failed fetch fails its import,
    /// or, with `on_error = warn`, leaves the import reading nothing, with a warning.
    ///
    /// # Panics
    ///
    /// Panics for an import whose request has no response.
    pub(super) fn prefetch(
        &mut self,
        imports: &mut [ResolvedImport],
    ) -> Result<Vec<Option<Arc<[u8]>>>, Diagnostic> {
        let mut fetched: Vec<Option<Arc<[u8]>>> = Vec::new();
        fetched.resize_with(imports.len(), || None);

        let mut piped = Vec::new();
        for (index, resolved) in imports.iter_mut().enumerate() {
            let ResolvedImport {
                import,
                options,
                request,
                ..
            } = resolved;
            if import.reads_nothing {
                continue;
            }

            if options.resource().is_some_and(str::is_empty) {
                piped.push(index);
            }

            if let Some(FetchedResource { request, response }) =
                self.fetched.remove(&import.statement)
            {
                fetched[index] = match response {
                    Ok(bytes) => Some(bytes),
                    Err(failure) => {
                        self.failed_fetch(import, options.on_error(), &request, &failure)?
                    }
                };
                continue;
            }

            assert!(
                request.is_none(),
                "a program is stored with the remote resources that its imports ask for"
            );
        }

        // The empty resource is standard input, read once and shared by
        // every import naming it, since it can be read only once.
        if !piped.is_empty() {
            let bytes = standard_input()?;
            for index in piped {
                fetched[index] = Some(Arc::clone(&bytes));
            }
        }

        Ok(fetched)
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

        self.validator.stores.pipeline.report(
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
