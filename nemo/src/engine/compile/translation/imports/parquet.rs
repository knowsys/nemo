//! Parquet imports: resolving a directive into the formats and names of its columns,
//! and reading the columns of a file as the rows of a predicate.
//!
//! This module is part of a build with the `parquet` feature.

use std::sync::Arc;

use nemo_io::{
    parquet::{ParquetReader, ParquetReaderOptions},
    value_format::{ColumnFormat, ValueFormat},
};
use nemo_physical::{diagnostics::Diagnostic, value::Type};

use crate::{
    diagnostics::{AboutResource, TranslationError},
    engine::compile::translation::{
        InputReader, Validator,
        imports::{ImportReading, PendingImport, UnsizedImport, json::PlainShape},
        options::DirectiveOptions,
    },
    model::Span,
};

/// What reading a Parquet import takes, once its columns are known.
#[derive(Clone)]
pub(crate) struct ParquetReading {
    /// How the file is read: the formats and names of its columns,
    /// and the selection of its rows.
    options: ParquetReaderOptions,
    /// Whether the directive gives the formats of the columns.
    listed: bool,
    /// The position of the `format` option's value, if the directive gives it.
    formats_span: Option<Span>,
    /// The resource that the import reads.
    resource: String,
    /// The number of columns that the import delivers to its table.
    width: usize,
}

impl Validator<'_> {
    /// Resolves one Parquet import, whose directive gives `options`:
    /// its options, its column formats and its table.
    ///
    /// The import is unsized if neither its directive nor the number of arguments of its
    /// predicate fixes the number of columns
    /// (see [unnamed_import_width](Self::unnamed_import_width)).
    pub(super) fn resolve_parquet(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let shape = self.plain_shape(import, options)?;
        if shape.formats.is_some() {
            return self.formatted_parquet(import, shape);
        }

        match self.unnamed_import_width(import) {
            Some(width) => self.sized_parquet(import, shape, width),
            None => Ok(ImportReading::Unsized(UnsizedImport::Parquet(shape))),
        }
    }

    /// Resolves a Parquet import whose shape gives no formats, of a file with `width`
    /// columns, each of which is read as `any`.
    pub(super) fn sized_parquet(
        &mut self,
        import: &PendingImport,
        mut shape: PlainShape,
        width: usize,
    ) -> Result<ImportReading, Diagnostic> {
        shape.formats = Some(vec![ColumnFormat::new(ValueFormat::Any); width]);
        self.formatted_parquet(import, shape)
    }

    /// Resolves a Parquet import whose shape has the formats of its columns:
    /// registers its table, and settles how its file is read.
    fn formatted_parquet(
        &mut self,
        import: &PendingImport,
        shape: PlainShape,
    ) -> Result<ImportReading, Diagnostic> {
        let PlainShape {
            directive,
            resource,
            formats,
        } = shape;
        let formats = formats.expect("the import's columns have their formats");

        let kept = formats
            .iter()
            .map(|format| format.value != ValueFormat::Skip)
            .collect();
        let layout = import.layout(kept);

        // What the kept columns can hold follows from their formats alone.
        let kept_types: Vec<Type> = formats
            .iter()
            .filter(|format| format.value != ValueFormat::Skip)
            .map(|format| Type::of_domains(format.domains()))
            .collect();
        let options = ParquetReaderOptions {
            formats: Some(formats),
            columns: directive.columns,
            selection: self.import_selection(import, &layout)?,
        };
        self.register_import(import, kept_types, &layout)?;

        Ok(ImportReading::Parquet(ParquetReading {
            options,
            listed: directive.formats.is_some(),
            formats_span: directive.formats_span,
            resource,
            width: layout.delivered_width(),
        }))
    }
}

impl InputReader<'_> {
    /// Reads one resolved Parquet import, and adds its rows to its predicate's facts.
    ///
    /// `fetched` holds the bytes fetched for the import or read from standard input, if any.
    /// Without names, the columns are read by position,
    /// so a file with another number of columns than the import has formats is refused.
    pub(super) fn read_parquet(
        &mut self,
        import: &PendingImport,
        reading: ParquetReading,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<(), Diagnostic> {
        let ParquetReading {
            options,
            listed,
            formats_span,
            resource,
            width,
        } = reading;
        let input = self.import_input(import, &resource, fetched)?;

        // Without names, the file has a column per format: per format that the directive
        // lists, or else per argument of the predicate, whether the directive's variables,
        // a transformation or the rules fix their number.
        if options.columns.is_none() {
            let formats = options.formats.as_ref().map_or(0, |formats| formats.len());
            let columns = ParquetReader::width(&input)?;
            if columns != formats {
                let problem = if listed {
                    TranslationError::ColumnFormatCount {
                        format: import.format.to_string(),
                        columns: columns.into(),
                        found: formats.into(),
                    }
                    .at(formats_span.or(import.span))
                    .with_resource(resource)
                } else {
                    TranslationError::ParquetArity {
                        resource,
                        columns: columns.into(),
                        predicate: import.predicate.clone(),
                        arity: formats.into(),
                    }
                    .at(import.span)
                };

                return Err(problem);
            }
        }

        let loaded = ParquetReader::new(options).read(
            &input,
            self.validator.stores.dictionary,
            self.validator.setup.context,
        )?;
        self.absorb(
            self.validator.import_table(import),
            width,
            loaded,
            &resource,
            true,
        );
        Ok(())
    }

    /// Returns the number of columns that the resource of an unsized Parquet import has,
    /// read from the schema in its footer, without the data.
    ///
    /// `fetched` holds the bytes fetched for the import or read from standard input, if any.
    pub(super) fn sniff_parquet(
        &self,
        import: &PendingImport,
        shape: &PlainShape,
        fetched: Option<&Arc<[u8]>>,
    ) -> Result<usize, Diagnostic> {
        ParquetReader::width(&self.import_input(import, &shape.resource, fetched.cloned())?)
    }
}
