//! Parquet imports: resolving a directive, and reading a file's columns into a predicate with
//! as many columns.
//!
//! This module is part of a build with the `parquet` feature.

use nemo_io::{parquet::ParquetReader, remote::Request, selection::RowSelection};
use nemo_physical::{diagnostics::Diagnostic, value::Type};

use crate::{
    diagnostics::TranslationError,
    engine::compile::translation::{
        InputReader, Validator,
        imports::{ImportReading, PendingImport, UnsizedImport, required_resource},
        unsupported,
    },
};

/// What the program fixes of a Parquet import, before anything is read.
pub(crate) struct ParquetShape {
    /// The resource that the import reads, a file.
    pub(crate) resource: String,
    /// The number of columns, all of them kept, if the predicate's declaration or the
    /// directive's column names fix it.
    pub(crate) width: Option<usize>,
}

/// What reading a Parquet import takes, once its columns are known.
pub(crate) struct ParquetReading {
    /// The selection of the file's columns and rows.
    selection: RowSelection,
    /// The resource that the import reads, a file.
    resource: String,
    /// The number of columns that the file must have.
    width: usize,
    /// The number of columns that the import delivers to its table.
    arity: usize,
}

impl Validator<'_> {
    /// Returns what the program fixes of a Parquet import: its resource and its width.
    ///
    /// `in_memory` tells whether bytes are registered under a resource name.
    /// The Parquet reader needs a seekable file,
    /// so a remote, an in-memory or a standard-input resource is an error.
    fn parquet_shape(
        &self,
        import: &PendingImport,
        in_memory: &dyn Fn(&str) -> bool,
    ) -> Result<ParquetShape, Diagnostic> {
        let bindings = self.guard_bindings(&import.guards)?;
        let directive = self.plain_directive(import.format, &import.options, &bindings, true)?;
        let resource = required_resource(directive.resource, import)?;
        if Request::is_remote(&resource) || in_memory(&resource) || resource.is_empty() {
            return Err(unsupported(
                "a remote, in-memory, or standard-input Parquet resource",
                import.span,
            ));
        }

        let width = match self.state.declarations.get(&import.predicate) {
            Some(declaration) => Some(declaration.types.len()),
            None if !import.variables.is_empty() => Some(import.variables.len()),
            None => None,
        };

        Ok(ParquetShape { resource, width })
    }

    /// Resolves one Parquet import: its resource, its number of columns and its table.
    ///
    /// The import is unsized if neither its shape nor its predicate's registration fixes the
    /// number of columns.
    pub(super) fn resolve_parquet(
        &mut self,
        import: &PendingImport,
    ) -> Result<ImportReading, Diagnostic> {
        let resources = &self.setup.resources;
        let shape = self.parquet_shape(import, &|resource| resources.contains_key(resource))?;
        match self.registered_width(&import.predicate).or(shape.width) {
            Some(width) => self.sized_parquet(import, shape, width),
            None => Ok(ImportReading::Unsized(UnsizedImport::Parquet(shape))),
        }
    }

    /// Resolves a Parquet import with `width` columns, all of them kept:
    /// registers its table, and settles the selection of its columns and rows.
    pub(super) fn sized_parquet(
        &mut self,
        import: &PendingImport,
        shape: ParquetShape,
        width: usize,
    ) -> Result<ImportReading, Diagnostic> {
        let layout = self.state.plan.layout_of(&import.predicate, width);
        let selection = self.import_selection(import, &layout)?;
        self.register_import(import, vec![Type::ANY; layout.kept()], &layout)?;

        Ok(ImportReading::Parquet(ParquetReading {
            selection,
            resource: shape.resource,
            width,
            arity: layout.delivered(),
        }))
    }
}

impl InputReader<'_> {
    /// Reads one resolved Parquet import, and adds its rows to its predicate's facts.
    ///
    /// Fails for a file with another number of columns than the import was resolved with.
    pub(super) fn read_parquet(
        &mut self,
        import: &PendingImport,
        reading: ParquetReading,
    ) -> Result<(), Diagnostic> {
        let ParquetReading {
            selection,
            resource,
            width,
            arity,
        } = reading;
        let path = self.resource_path(import.span, &resource);
        let file_arity = ParquetReader::width(&path)?;

        // The import names as many columns as the width,
        // so the file disagrees with the names.
        if file_arity != width && !import.variables.is_empty() {
            return Err(TranslationError::ImportColumnCount {
                declared: import.variables.len().into(),
                arity: file_arity.into(),
            }
            .at(import.span)
            .with_hint("name every column after the predicate: `@import q(?x, ?y) from …`"));
        }
        if file_arity != width {
            return Err(TranslationError::ParquetArity {
                resource,
                columns: file_arity.into(),
                predicate: import.predicate.clone(),
                arity: width.into(),
            }
            .at(import.span));
        }

        let loaded = ParquetReader::with_selection(selection).read_path(
            &path,
            self.validator.stores.dictionary,
            self.validator.setup.context,
        )?;
        self.absorb(
            self.validator.import_table(import),
            arity,
            loaded,
            &resource,
            false,
        );
        Ok(())
    }

    /// Returns the number of columns that the file of an unsized Parquet import has,
    /// read from the schema in its footer, without the data.
    pub(super) fn sniff_parquet(
        &self,
        import: &PendingImport,
        shape: &ParquetShape,
    ) -> Result<usize, Diagnostic> {
        let path = self.resource_path(import.span, &shape.resource);
        ParquetReader::width(&path)
    }
}
