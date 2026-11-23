//! The remote resources of a translation's imports.
//!
//! Resolving an import gives the request for its resource, if the resource is remote.
//! The program is stored with the responses, each found by the position of its import's
//! directive.

use std::{io::Read, sync::Arc};

use nemo_io::{codes, file_format::FileFormat, remote::Request};
use nemo_physical::{diagnostics::Diagnostic, value::ValueRef};

use crate::{
    diagnostics::{AboutResource, TranslationError},
    engine::{
        compile::translation::{
            InputReader, Validator,
            imports::{ImportReading, PendingImport, ResolvedImport},
            options::on_error,
        },
        remote::{Failure, FetchedResource, ResourceRequest},
    },
    model::{Identifier, OnError, TermKind},
};

impl<'a> Validator<'a> {
    /// Returns the request for the resource of an import that was resolved to `reading`,
    /// or `None` for an import that needs none.
    ///
    /// An import needs no request if its data is already stored, if its resource is local or
    /// registered through [add_resource](crate::engine::Engine::add_resource),
    /// or if it fetches during reasoning, as an import with atoms in its `where` clause does.
    pub(super) fn import_request(
        &self,
        import: &PendingImport,
        reading: &ImportReading,
    ) -> Result<Option<ResourceRequest>, Diagnostic> {
        if import.preloaded {
            return Ok(None);
        }

        if import.format == FileFormat::Sparql {
            // A bound import sends its requests during reasoning, never at load.
            let ImportReading::Sparql(reading) = reading else {
                return Ok(None);
            };

            let spec = reading.spec();
            let resource = spec.resource();
            if self.setup.resources.contains_key(&resource) {
                return Ok(None);
            }

            return Ok(Some(ResourceRequest {
                statement: import.statement,
                resource,
                request: spec.request(),
            }));
        }
        let Some(resource) = self.remote_resource(import)? else {
            return Ok(None);
        };

        let mut request = Request::get(&resource);
        request.accept = import.format.media_type();
        let bindings = self.guard_bindings(&import.guards)?;
        for (key, value) in &import.options {
            if matches!(&key.kind, TermKind::Constant(Identifier::Bare(name)) if name == "http_headers")
            {
                request.headers = self.header_option(value, &bindings)?;
            }
        }

        Ok(Some(ResourceRequest {
            statement: import.statement,
            resource,
            request,
        }))
    }

    /// Returns the remote, unregistered resource of an import, if it has one.
    ///
    /// Bytes registered under the resource name take precedence over the network,
    /// so data added through [add_resource](crate::engine::Engine::add_resource) is not fetched
    /// again.
    fn remote_resource(&self, import: &PendingImport) -> Result<Option<String>, Diagnostic> {
        if matches!(import.format, FileFormat::Sparql | FileFormat::Parquet) {
            // SPARQL builds its own request, and Parquet does not accept
            // remote resources.
            return Ok(None);
        }

        Ok(self.resource_name(import)?.filter(|resource| {
            Request::is_remote(resource) && !self.setup.resources.contains_key(resource)
        }))
    }

    /// Returns the evaluated resource that an import names,
    /// or `None` if it names none, or names it by a value that is neither a string nor an IRI.
    fn resource_name(&self, import: &PendingImport) -> Result<Option<String>, Diagnostic> {
        let bindings = self.guard_bindings(&import.guards)?;
        for (key, value) in &import.options {
            if !matches!(&key.kind, TermKind::Constant(Identifier::Bare(name)) if name == "resource")
            {
                continue;
            }

            let evaluated = self.option_value(value, &bindings)?;
            return Ok(match evaluated.as_ref() {
                ValueRef::String(path) => Some(path.to_owned()),
                ValueRef::Iri(iri) => Some(iri.to_string()),
                _ => None,
            });
        }

        Ok(None)
    }
}

/// Returns what a failed fetch of an import does, as its `on_error` option sets it,
/// which is [OnError::Fail] by default.
fn import_on_error(import: &PendingImport) -> Result<OnError, Diagnostic> {
    import
        .options
        .iter()
        .find(|(key, _)| matches!(&key.kind, TermKind::Constant(Identifier::Bare(name)) if name == "on_error"))
        .map_or(Ok(OnError::Fail), |(_, value)| on_error(value))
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
                import, request, ..
            } = resolved;
            if import.preloaded {
                continue;
            }

            if self
                .validator
                .resource_name(import)?
                .is_some_and(|resource| resource.is_empty())
            {
                piped.push(index);
            }

            if let Some(FetchedResource { request, response }) =
                self.fetched.remove(&import.statement)
            {
                fetched[index] = match response {
                    Ok(bytes) => Some(bytes),
                    Err(failure) => self.failed_fetch(import, &request, &failure)?,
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
    /// It fails the import, or, with `on_error = warn`, reports a warning and returns empty
    /// bytes, so that the import reads nothing.
    fn failed_fetch(
        &mut self,
        import: &mut PendingImport,
        request: &ResourceRequest,
        failure: &Failure,
    ) -> Result<Option<Arc<[u8]>>, Diagnostic> {
        let mut problem = failure.diagnostic(&request.request.url);
        if let Some(span) = import.span {
            problem = problem.with_label(span, "requested by this import");
        }
        if import_on_error(import)? == OnError::Fail {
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

        // Marked as preloaded, the import registers its table and reads nothing.
        import.preloaded = true;
        Ok(Some(Arc::from([])))
    }
}
