//! JSON imports: resolving a directive into the formats and keys of its columns,
//! and reading the records of the resource as the rows of a predicate.

use std::sync::Arc;

use nemo_io::{
    compression::Compression,
    file_format::FileFormat,
    json::{JsonReader, JsonReaderOptions},
    load::{Reader, Resource},
    value_format::{ColumnFormat, ValueFormat},
};
use nemo_physical::{diagnostics::Diagnostic, value::Type};

use crate::{
    diagnostics::AboutResource,
    engine::compile::translation::{
        InputReader, Validator,
        imports::{ImportReading, PendingImport, UnsizedImport, required_resource},
        options::{DirectiveOptions, PlainDirectiveOptions, plain_directive},
    },
};

/// What the program fixes of an import with plain options, such as a JSON import,
/// before anything is read.
#[derive(Clone)]
pub(crate) struct PlainShape {
    /// The directive's options.
    pub(crate) directive: PlainDirectiveOptions,
    /// The resource that the import reads.
    pub(crate) resource: String,
    /// The format of each column,
    /// or `None` if only the predicate's other uses or the data fix the number of columns.
    pub(crate) formats: Option<Vec<ColumnFormat>>,
}

/// What reading a JSON import takes, once its columns are known.
#[derive(Clone)]
pub(crate) struct JsonReading {
    /// How the resource is read: the formats and keys of its columns,
    /// and the selection of its rows.
    options: JsonReaderOptions,
    /// The resource that the import reads.
    resource: String,
    /// The number of columns that the import delivers to its table.
    width: usize,
}

impl Validator<'_> {
    /// Returns what the program fixes of a JSON or Parquet import, whose directive gives
    /// `options`: its options, its resource, and the formats of its columns if the program
    /// gives them.
    ///
    /// - The directive's `format` option fixes them.
    /// - Otherwise the `columns` option or the directive's column variables fix the number of
    ///   columns, and every column is read as `any`.
    ///
    /// Otherwise the formats are left open, and resolving the import takes the number of
    /// columns from the predicate, or else from the resource.
    /// A `@declare` chooses no format: it is checked against the types that the formats give.
    pub(super) fn plain_shape(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<PlainShape, Diagnostic> {
        let directive = plain_directive(import.format, options, true)?;
        let resource = required_resource(directive.resource.clone(), import)?;
        let terms = |columns: usize| vec![ColumnFormat::new(ValueFormat::Any); columns];
        let formats = if let Some(formats) = &directive.formats {
            Some(formats.clone())
        } else if let Some(names) = &directive.columns {
            Some(terms(names.len()))
        } else if !import.variables.is_empty() {
            Some(terms(import.variables.len()))
        } else {
            None
        };

        Ok(PlainShape {
            directive,
            resource,
            formats,
        })
    }

    /// Resolves one JSON import, whose directive gives `options`:
    /// its options, its column formats and its table.
    ///
    /// The import is unsized if neither its directive nor the number of arguments of its
    /// predicate fixes the number of columns
    /// (see [unnamed_import_width](Self::unnamed_import_width)).
    pub(super) fn resolve_json(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let shape = self.plain_shape(import, options)?;
        if shape.formats.is_some() {
            return self.formatted_json(import, shape);
        }

        match self.unnamed_import_width(import) {
            Some(width) => self.sized_json(import, shape, width),
            None => Ok(ImportReading::Unsized(UnsizedImport::Json(shape))),
        }
    }

    /// Resolves a JSON import whose shape gives no formats, with `width` source columns,
    /// each of which is read as `any`.
    pub(super) fn sized_json(
        &mut self,
        import: &PendingImport,
        mut shape: PlainShape,
        width: usize,
    ) -> Result<ImportReading, Diagnostic> {
        shape.formats = Some(vec![ColumnFormat::new(ValueFormat::Any); width]);
        self.formatted_json(import, shape)
    }

    /// Resolves a JSON import whose shape has the formats of its columns:
    /// registers its table, and settles how its resource is read.
    ///
    /// The resource is a document that holds an array of records,
    /// or has one record per line for the format `jsonl`.
    fn formatted_json(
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

        // The directive's formats keep or skip the columns of the records,
        // the import only checks some of the kept ones, and the reader delivers only the rest.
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
        let mut options = JsonReaderOptions::new(formats);
        options.lines = import.format == FileFormat::Jsonl;
        options.columns = directive.columns;
        options.path = directive.path;
        options.limit = directive.limit;
        options.compression = directive.compression;
        options.selection = self.import_selection(import, &layout)?;
        self.register_import(import, kept_types, &layout)?;

        Ok(ImportReading::Json(JsonReading {
            options,
            resource,
            width: layout.delivered_width(),
        }))
    }
}

impl InputReader<'_> {
    /// Reads one resolved JSON import, and adds its records to its predicate's facts.
    pub(super) fn read_json(
        &mut self,
        import: &PendingImport,
        reading: JsonReading,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<(), Diagnostic> {
        let JsonReading {
            options,
            resource,
            width,
        } = reading;
        let compression = options.compression;
        let reader = JsonReader::new(options);
        let loaded = match self.import_input(import, &resource, fetched)? {
            Resource::Bytes { bytes, .. } => reader
                .read(
                    compression.open_bytes(bytes, &resource),
                    self.validator.stores.dictionary,
                    self.validator.setup.context,
                )
                .map_err(|diagnostic| diagnostic.with_resource(resource.clone())),
            Resource::Path(path) => reader.read_path(
                path,
                self.validator.stores.dictionary,
                self.validator.setup.context,
            ),
        }?;
        self.absorb(
            self.validator.import_table(import),
            width,
            loaded,
            &resource,
            true,
        );

        Ok(())
    }

    /// Returns the number of kept columns that the resource of an unsized JSON import has,
    /// read from its first record.
    ///
    /// Returns `None` for a resource without a record,
    /// and fails with [RECORD_NOT_AN_ARRAY](crate::codes::RECORD_NOT_AN_ARRAY) for one whose
    /// first record is no array.
    pub(super) fn sniff_json(
        &self,
        import: &PendingImport,
        shape: &PlainShape,
        fetched: Option<&Arc<[u8]>>,
    ) -> Result<Option<usize>, Diagnostic> {
        let PlainShape {
            directive,
            resource,
            ..
        } = shape;
        let lines = import.format == FileFormat::Jsonl;
        let pointer = directive.path.as_deref();
        match self.import_input(import, resource, fetched.cloned())? {
            Resource::Bytes { bytes, .. } => {
                let source = Compression::Auto.open_bytes(bytes, resource);

                JsonReader::sniff_width_from(source, lines, pointer)
                    .map_err(|diagnostic| diagnostic.with_resource(resource.clone()))
            }
            Resource::Path(path) => {
                JsonReader::sniff_width(path, lines, pointer, directive.compression)
            }
        }
    }
}
