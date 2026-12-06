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
        options::{DirectiveOptions, plain_directive},
        unsupported,
    },
};

/// What the program fixes of a Parquet import, before anything is read.
#[derive(Clone)]
pub(crate) struct ParquetShape {
    /// The resource that the import reads, a file.
    pub(crate) resource: String,
    /// The predicate's arity, which is also the file's width since every column is kept,
    /// if the predicate's declaration or the directive's column names fix it.
    pub(crate) arity: Option<usize>,
}

/// What reading a Parquet import takes, once its columns are known.
#[derive(Clone)]
pub(crate) struct ParquetReading {
    /// The selection of the file's columns and rows.
    selection: RowSelection,
    /// The resource that the import reads, a file.
    resource: String,
    /// The number of columns that the file must have.
    source_width: usize,
    /// The number of columns that the import delivers to its table.
    width: usize,
}

impl Validator<'_> {
    /// Returns what the program fixes of a Parquet import, whose directive gives `options`:
    /// its resource and its width.
    ///
    /// `in_memory` tells whether bytes are registered under a resource name.
    /// The Parquet reader needs a seekable file,
    /// so a remote, an in-memory or a standard-input resource is an error.
    fn parquet_shape(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
        in_memory: &dyn Fn(&str) -> bool,
    ) -> Result<ParquetShape, Diagnostic> {
        let directive = plain_directive(import.format, options, true)?;
        let resource = required_resource(directive.resource, import)?;
        if Request::is_remote(&resource) || in_memory(&resource) || resource.is_empty() {
            return Err(unsupported(
                "a remote, in-memory, or standard-input Parquet resource",
                import.span,
            ));
        }

        let arity = match self.state.declarations.get(&import.predicate) {
            Some(declaration) => Some(declaration.types.len()),
            None if !import.variables.is_empty() => Some(import.variables.len()),
            None => None,
        };

        Ok(ParquetShape { resource, arity })
    }

    /// Resolves one Parquet import, whose directive gives `options`:
    /// its resource, its number of columns and its table.
    ///
    /// The import is unsized if neither its shape nor its predicate's registration fixes the
    /// number of columns.
    pub(super) fn resolve_parquet(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let resources = &self.setup.resources;
        let shape = self.parquet_shape(import, options, &|resource| {
            resources.contains_key(resource)
        })?;
        match self.registered_arity(import).or(shape.arity) {
            Some(arity) => self.sized_parquet(import, shape, arity),
            None => Ok(ImportReading::Unsized(UnsizedImport::Parquet(shape))),
        }
    }

    /// Resolves a Parquet import of arity `arity`, whose file columns are all kept:
    /// registers its table, and settles the selection of its columns and rows.
    pub(super) fn sized_parquet(
        &mut self,
        import: &PendingImport,
        shape: ParquetShape,
        arity: usize,
    ) -> Result<ImportReading, Diagnostic> {
        let layout = import.layout(vec![true; arity]);
        let selection = self.import_selection(import, &layout)?;
        self.register_import(import, vec![Type::ANY; layout.arity()], &layout)?;

        Ok(ImportReading::Parquet(ParquetReading {
            selection,
            resource: shape.resource,
            source_width: layout.source_width(),
            width: layout.delivered_width(),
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
            source_width,
            width,
        } = reading;
        let path = self.resource_path(import.span, &resource);
        let file_width = ParquetReader::width(&path)?;

        // The file has a column per argument of the predicate, whether the directive names
        // the columns, a pipeline stage named them, or the rules fix the arity.
        if file_width != source_width {
            return Err(TranslationError::ParquetArity {
                resource,
                columns: file_width.into(),
                predicate: import.predicate.clone(),
                arity: source_width.into(),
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
            width,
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
