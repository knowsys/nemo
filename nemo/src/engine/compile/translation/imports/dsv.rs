//! DSV imports: resolving a directive into its options, table and column formats,
//! and loading the DSV imports that one run reads as one batch.

use std::sync::Arc;

use nemo_io::{
    dsv::{DsvBatch, DsvReaderOptions, DsvResource},
    load::Resource,
    value_format::{ColumnFormat, ValueFormat},
};
use nemo_physical::{diagnostics::Diagnostic, management::TableId, value::Type};

use crate::{
    diagnostics::AboutResource,
    engine::compile::translation::{
        ImportRows, InputReader, Validator,
        imports::{ImportReading, PendingImport, UnsizedImport, required_resource},
        options::{DirectiveOptions, DsvDirectiveOptions, dsv_directive},
    },
};

/// What reading a DSV import takes, once its columns are known.
#[derive(Clone)]
pub(crate) struct DsvReading {
    /// How the resource is read: its delimiter, its column formats, and the condition on its
    /// rows.
    options: DsvReaderOptions,
    /// The resource that the import reads.
    resource: String,
    /// The number of columns that the import delivers to its table.
    width: usize,
}

/// One DSV import with its source opened, awaiting the batched load.
pub(super) struct PreparedDsv {
    /// The resource and its reading options.
    source: DsvResource,
    /// The table that receives the rows.
    table: TableId,
    /// The table's width.
    width: usize,
    /// The resource name, for reporting.
    resource: String,
}

/// What the program fixes of a DSV import, before anything is read.
#[derive(Clone)]
pub(crate) struct DsvShape {
    /// The directive's options.
    pub(crate) directive: DsvDirectiveOptions,
    /// The resource that the import reads.
    pub(crate) resource: String,
    /// The format of each source column,
    /// or `None` if only the predicate's other uses or the data fix the number of columns.
    pub(crate) formats: Option<Vec<ColumnFormat>>,
}

impl Validator<'_> {
    /// Returns what the program fixes of a DSV import, whose directive gives `options`:
    /// its options, its resource, and the formats of its columns if the program gives them.
    ///
    /// - The directive's `format` option fixes them.
    /// - Otherwise the `columns` option or the directive's column variables fix the number of
    ///   columns, and every column is read as `any`.
    ///
    /// Otherwise the formats are left open, and [resolve_dsv](Self::resolve_dsv) takes the
    /// number of columns from the predicate.
    /// A `@declare` chooses no format: it is checked against the types that the formats give.
    fn dsv_shape(
        &self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<DsvShape, Diagnostic> {
        let directive = dsv_directive(import.format, options, import.span, true)?;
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

        Ok(DsvShape {
            directive,
            resource,
            formats,
        })
    }

    /// Resolves one DSV import, whose directive gives `options`:
    /// its options, its column formats and its table.
    ///
    /// The import is unsized if neither its directive nor the number of arguments of its
    /// predicate fixes the number of columns
    /// (see [unnamed_import_width](Self::unnamed_import_width)).
    pub(super) fn resolve_dsv(
        &mut self,
        import: &PendingImport,
        options: &DirectiveOptions,
    ) -> Result<ImportReading, Diagnostic> {
        let shape = self.dsv_shape(import, options)?;
        if shape.formats.is_some() {
            return self.formatted_dsv(import, shape);
        }

        match self.unnamed_import_width(import) {
            Some(width) => self.sized_dsv(import, shape, width),
            None => Ok(ImportReading::Unsized(UnsizedImport::Dsv(shape))),
        }
    }

    /// Resolves a DSV import whose shape gives no formats, with `width` source columns,
    /// each of which is read as `any`.
    pub(super) fn sized_dsv(
        &mut self,
        import: &PendingImport,
        mut shape: DsvShape,
        width: usize,
    ) -> Result<ImportReading, Diagnostic> {
        shape.formats = Some(vec![ColumnFormat::new(ValueFormat::Any); width]);
        self.formatted_dsv(import, shape)
    }

    /// Resolves a DSV import whose shape has the formats of its columns:
    /// registers its table, and settles how its resource is read.
    fn formatted_dsv(
        &mut self,
        import: &PendingImport,
        shape: DsvShape,
    ) -> Result<ImportReading, Diagnostic> {
        let DsvShape {
            directive,
            resource,
            formats,
        } = shape;
        let formats = formats.expect("the import's columns have their formats");

        // The columns that the import only checks are parsed, and not delivered
        // (see `DsvReaderOptions::checked_only`), so that they still decide which rows are
        // well-formed.
        // Their positions are among the kept columns, which the directive does not skip.
        let kept = formats
            .iter()
            .map(|format| format.value != ValueFormat::Skip)
            .collect();
        let layout = import.layout(kept);
        let checked_only: Vec<bool> = layout
            .source_columns()
            .zip(&formats)
            .map(|(column, format)| format.value != ValueFormat::Skip && !layout.delivers(column))
            .collect();

        // What the kept columns can hold follows from their formats
        // alone, so no file is read for it.
        let kept_types: Vec<Type> = formats
            .iter()
            .filter(|format| format.value != ValueFormat::Skip)
            .map(|format| Type::of_domains(format.domains()))
            .collect();
        self.register_import(import, kept_types, &layout)?;

        if import.reads_nothing {
            return Ok(ImportReading::Nothing);
        }

        let mut options = DsvReaderOptions::new(directive.delimiter, formats);
        options.checked_only = checked_only;
        options.quoting = directive.quoting;
        options.columns = directive.columns.clone();
        options.ignore_headers = directive.ignore_headers;
        options.compression = directive.compression;
        options.condition = self
            .import_condition(import, &layout)?
            .map(|(_, filter)| filter);
        options.limit = directive.limit;

        Ok(ImportReading::Dsv(DsvReading {
            options,
            resource,
            width: layout.delivered_width(),
        }))
    }
}

impl InputReader<'_> {
    /// Returns the number of kept columns that the resource of an unsized DSV import has,
    /// read from its first row, or `None` for a resource without rows.
    pub(super) fn sniff_dsv(
        &self,
        import: &PendingImport,
        shape: &DsvShape,
        fetched: Option<&Arc<[u8]>>,
    ) -> Result<Option<usize>, Diagnostic> {
        let DsvShape {
            directive,
            resource,
            ..
        } = shape;
        match self.import_input(import, resource, fetched.cloned())? {
            Resource::Bytes { bytes, .. } => DsvReaderOptions::sniff_width_from(
                directive.compression.open_bytes(bytes, resource),
                directive.delimiter,
                directive.quoting,
                directive.ignore_headers,
            )
            .map_err(|diagnostic| diagnostic.with_resource(resource.clone())),
            Resource::Path(path) => DsvReaderOptions::sniff_width(
                path,
                directive.delimiter,
                directive.quoting,
                directive.ignore_headers,
                directive.compression,
            ),
        }
    }

    /// Returns a resolved DSV import with its source opened, for the
    /// [batched load](Self::load_dsv_batch).
    ///
    /// Fails if the import's resource is read from nowhere.
    pub(super) fn dsv_source(
        &self,
        import: &PendingImport,
        reading: DsvReading,
        fetched: Option<Arc<[u8]>>,
    ) -> Result<PreparedDsv, Diagnostic> {
        let DsvReading {
            options,
            resource,
            width,
        } = reading;
        let input = self.import_input(import, &resource, fetched)?;

        Ok(PreparedDsv {
            source: DsvResource { input, options },
            table: self.validator.import_table(import),
            width,
            resource,
        })
    }

    /// Loads prepared DSV imports as one batch, each given with the position of its
    /// directive, and returns the rows of each by the position of its directive.
    ///
    /// The batch fails as a whole.
    pub(super) fn load_dsv_batch(
        &mut self,
        batch: Vec<(usize, PreparedDsv)>,
    ) -> Result<Vec<(usize, ImportRows)>, Diagnostic> {
        let sources: Vec<DsvResource> = batch
            .iter()
            .map(|(_, prepared)| prepared.source.clone())
            .collect();
        let loaded = DsvBatch::new(sources).load(
            self.validator.stores.dictionary,
            self.validator.setup.context,
        )?;

        let mut read = Vec::with_capacity(batch.len());
        for ((statement, prepared), loaded) in batch.into_iter().zip(loaded) {
            let mark = self.validator.stores.reports.mark();
            self.absorb(
                prepared.table,
                prepared.width,
                loaded,
                &prepared.resource,
                true,
            );
            self.validator.stores.reports.own_since(mark, statement);
            read.push((statement, std::mem::take(&mut self.validator.facts)));
        }

        Ok(read)
    }
}
