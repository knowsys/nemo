//! Exports: a program's export directives as specifications,
//! and writing a predicate's rows in the serialization that a specification names.

use std::{
    io::{ErrorKind, Write},
    ops::ControlFlow,
    path::Path,
};

#[cfg(feature = "parquet")]
use nemo_io::parquet::ParquetWriter;
use nemo_io::{
    codes,
    compression::Compression,
    dsv::{DsvWriter, DsvWriterOptions},
    file_format::{FileFormat, RdfVariant},
    json::{JsonWriter, JsonWriterOptions},
    rdf::{RdfWriter, RdfWriterOptions},
    value_format::{ColumnFormat, ValueFormat},
    write::{RowSink, Writer, Written},
};
use nemo_physical::{diagnostics::Diagnostic, management::ColumnOrder, value::ValueRef};

use crate::{
    diagnostics::{AboutResource, EngineError, TranslationError},
    engine::{Engine, compile::translation::exports::spec_without_options, stores::decode_stored},
};

/// One export: the predicate, and the file and serialization to write it to.
///
/// [export_specs](Engine::export_specs) returns the program's export directives in this form,
/// and [export_spec](Engine::export_spec) the export of any predicate in a format.
///
/// # Example
///
/// ```
/// use nemo::{engine::{Engine, ExportSpec}, model::Program};
///
/// let (program, _) = Program::parse("pair(1, 2) . pair(3, 4) .");
/// let mut engine = Engine::new();
/// engine.set_program(program).expect("the program is set");
/// engine.reason()?;
///
/// let spec = ExportSpec::csv("pair");
/// assert_eq!(spec.file_name(), "pair.csv");
/// let bytes = engine.export_bytes(&spec)?;
/// let text = String::from_utf8(bytes).expect("CSV is text");
/// assert_eq!(text.lines().count(), 2);
/// # Ok::<(), nemo::diagnostics::Diagnostic>(())
/// ```
#[derive(Debug, Clone)]
pub struct ExportSpec {
    /// The resolved name of the exported predicate.
    pub predicate: String,
    /// The resource name, or `None` for the conventional `predicate.extension`
    /// (see [file_name](Self::file_name)).
    pub resource: Option<String>,
    /// The serialization.
    pub format: ExportFormat,
    /// The stream compression, which is never applied to Parquet,
    /// since Parquet compresses internally.
    pub compression: Compression,
    /// The largest number of rows to write, or `None` for no limit.
    pub limit: Option<u64>,
}

/// The serialization of one export, with the options of its format.
#[derive(Debug, Clone)]
pub enum ExportFormat {
    /// Delimiter-separated values.
    Dsv {
        /// The column delimiter.
        delimiter: u8,
        /// The file extension that goes with the format's name, such as `csv`.
        extension: String,
        /// The column formats, or `None` to write every column in the
        /// [Any](crate::values::ValueFormat::Any) format.
        ///
        /// A column whose format admits a missing value writes a null as an empty cell.
        /// The [Json](crate::values::ValueFormat::Json) format is refused,
        /// since a cell is text and not a JSON value.
        formats: Option<Vec<ColumnFormat>>,
        /// The names of the written columns, which are written first, as a header row,
        /// or `None` to write no header.
        columns: Option<Vec<String>>,
    },
    /// An RDF serialization.
    ///
    /// The predicate must have three columns, or four with the graph first.
    Rdf {
        /// The serialization variant.
        variant: RdfVariant,
        /// The base IRI, which is written if the serialization supports one.
        base: Option<String>,
        /// The program's prefix declarations,
        /// which are written if the serialization abbreviates IRIs.
        prefixes: Vec<(String, String)>,
    },
    /// JSON records: each row is one record.
    Json {
        /// Whether the records are written one per line (JSON Lines),
        /// rather than as the elements of one array.
        lines: bool,
        /// The column formats, or `None` to write every column in the
        /// [Any](crate::values::ValueFormat::Any) format,
        /// in which each value says what it is.
        formats: Option<Vec<ColumnFormat>>,
        /// The keys of the columns, with which a record is an object,
        /// or `None` to write each record as an array.
        columns: Option<Vec<String>>,
    },
    /// A Parquet file.
    Parquet,
}

impl ExportFormat {
    /// Returns the conventional file extension of this serialization.
    pub fn extension(&self) -> &str {
        match self {
            ExportFormat::Dsv { extension, .. } => extension,
            ExportFormat::Rdf { variant, .. } => variant.extension(),
            ExportFormat::Json { lines: false, .. } => "json",
            ExportFormat::Json { lines: true, .. } => "jsonl",
            ExportFormat::Parquet => "parquet",
        }
    }
}

/// Returns the error for an RDF export whose predicate's arity does not fit the serialization.
///
/// A serialization of triples needs three arguments, and one of quads needs four,
/// with the graph first.
fn rdf_export_arity(variant: RdfVariant, predicate: &str, arity: usize) -> TranslationError {
    TranslationError::RdfExportArity {
        columns: variant.width().into(),
        layout: String::from(if variant.quads() {
            "quads (graph, subject, predicate, object)"
        } else {
            "triples (subject, predicate, object)"
        }),
        predicate: predicate.to_owned(),
        arity: arity.into(),
    }
}

impl ExportSpec {
    /// Returns the problem with writing rows of `arity` columns in the specification's
    /// format, if there is one:
    /// the `format` and `columns` options of delimiter-separated values and JSON list one
    /// format and one name per column, and an RDF statement has three columns, or four with
    /// its graph.
    pub(crate) fn arity_problem(&self, arity: usize) -> Option<TranslationError> {
        match &self.format {
            ExportFormat::Dsv {
                formats: Some(formats),
                ..
            }
            | ExportFormat::Json {
                formats: Some(formats),
                ..
            } if formats.len() != arity => Some(TranslationError::ExportFormatArity {
                predicate: self.predicate.clone(),
                declared: formats.len().into(),
                arity: arity.into(),
            }),
            ExportFormat::Dsv {
                columns: Some(names),
                ..
            }
            | ExportFormat::Json {
                columns: Some(names),
                ..
            } if names.len() != arity => Some(TranslationError::ColumnNameCount {
                names: names.len().into(),
                columns: arity.into(),
            }),
            ExportFormat::Rdf { variant, .. } if arity != variant.width() => {
                Some(rdf_export_arity(*variant, &self.predicate, arity))
            }
            _ => None,
        }
    }

    /// Creates a specification that writes a predicate as comma-separated values,
    /// with every column in the [Any](crate::values::ValueFormat::Any) format.
    pub fn csv(predicate: impl Into<String>) -> Self {
        Self {
            predicate: predicate.into(),
            resource: None,
            format: ExportFormat::Dsv {
                delimiter: b',',
                extension: String::from("csv"),
                formats: None,
                columns: None,
            },
            compression: Compression::Auto,
            limit: None,
        }
    }

    /// Returns whether the specification writes to standard output,
    /// which an empty resource name requests.
    pub fn is_stdout(&self) -> bool {
        self.resource.as_deref() == Some("")
    }

    /// Returns the name of the file this specification writes to, relative to the export
    /// directory.
    ///
    /// It is the resource name, or else the conventional `predicate.extension`,
    /// in which every character of the predicate other than a letter, a digit, `.`, `-` or `_`
    /// is replaced by `_`.
    /// Under gzip compression, `.gz` is appended if the name does not end with it,
    /// except for Parquet.
    /// The name is empty for standard output.
    pub fn file_name(&self) -> String {
        let name = self.named();
        if name.is_empty() {
            return name;
        }

        // A gzipped stream gets `.gz`, because every reader that detects
        // compression by name, this engine's included, needs it to unwrap
        // the stream. Parquet is never gzipped.
        if self.compression == Compression::Gzip
            && !name.ends_with(".gz")
            && !matches!(self.format, ExportFormat::Parquet)
        {
            return format!("{name}.gz");
        }

        name
    }

    /// Returns the file name of the specification, without the `.gz` suffix that gzip
    /// compression adds.
    fn named(&self) -> String {
        self.resource.clone().unwrap_or_else(|| {
            let mangled: String = self
                .predicate
                .chars()
                .map(|character| {
                    if character.is_alphanumeric() || matches!(character, '.' | '-' | '_') {
                        character
                    } else {
                        '_'
                    }
                })
                .collect();
            format!("{mangled}.{}", self.format.extension())
        })
    }
}

/// The configured writer of one export.
enum ExportWriter {
    /// Delimiter-separated values.
    Dsv(DsvWriter),
    /// An RDF serialization.
    Rdf(RdfWriter),
    /// A JSON array of row arrays.
    Json(JsonWriter),
    /// A Parquet file, which is written apart from the others,
    /// since its writer needs the whole target and never writes to a gzip stream.
    #[cfg(feature = "parquet")]
    Parquet(ParquetWriter),
}

impl ExportWriter {
    /// Writes a resource to a stream, compressed as the writer's options say,
    /// as [Writer::write_compressed_with] describes.
    ///
    /// `feed` writes the rows into the sink of the resource.
    /// A Parquet file compresses itself, and is written to the stream as it is.
    fn write_compressed_with(
        &self,
        target: impl Write + Send,
        name: Option<&Path>,
        feed: impl FnOnce(&mut dyn RowSink) -> Result<(), Diagnostic>,
    ) -> Result<Written, Diagnostic> {
        match self {
            ExportWriter::Dsv(writer) => writer.write_compressed_with(target, name, feed),
            ExportWriter::Rdf(writer) => writer.write_compressed_with(target, name, feed),
            ExportWriter::Json(writer) => writer.write_compressed_with(target, name, feed),
            #[cfg(feature = "parquet")]
            ExportWriter::Parquet(writer) => {
                let mut sink = writer.start(target);
                feed(&mut sink)?;

                sink.finish()
            }
        }
    }

    /// Writes a resource to a file, as [Writer::write_path_with] describes.
    ///
    /// `feed` writes the rows into the sink of the resource.
    fn write_path_with(
        &self,
        path: &Path,
        feed: impl FnOnce(&mut dyn RowSink) -> Result<(), Diagnostic>,
    ) -> Result<Written, Diagnostic> {
        match self {
            ExportWriter::Dsv(writer) => writer.write_path_with(path, feed),
            ExportWriter::Rdf(writer) => writer.write_path_with(path, feed),
            ExportWriter::Json(writer) => writer.write_path_with(path, feed),
            #[cfg(feature = "parquet")]
            ExportWriter::Parquet(writer) => writer.write_path_with(path, feed),
        }
    }
}

impl Engine {
    /// Writes the rows of the given export specifications into the given directory,
    /// as [export](Self::export) does.
    ///
    /// The specifications can also be built directly,
    /// for example to write a predicate that the program does not export,
    /// or to write in another serialization.
    /// An export to a file is written row by row and holds no copy of the predicate's facts.
    /// An export to standard output is serialized whole before it is written.
    /// If the standard output is closed, an export to it ends without an error.
    ///
    /// # Errors
    ///
    /// - Returns [NO_PROGRAM](crate::codes::NO_PROGRAM) if the engine has no program,
    ///   also for an empty list of specifications.
    /// - Returns [UNKNOWN_PREDICATE](crate::codes::UNKNOWN_PREDICATE) for a predicate that the
    ///   program neither uses nor declares as an output, and
    ///   [NOT_KEPT_IN_FULL](crate::codes::NOT_KEPT_IN_FULL) for one that is not
    ///   [kept in full](Self::keep_predicates).
    /// - Returns [EXPORT_FORMAT_ARITY](crate::codes::EXPORT_FORMAT_ARITY),
    ///   [COLUMN_NAME_COUNT](crate::codes::COLUMN_NAME_COUNT) or
    ///   [RDF_EXPORT_ARITY](crate::codes::RDF_EXPORT_ARITY) for a specification whose column
    ///   formats, column names or RDF layout do not fit the predicate's number of columns,
    ///   [JSON_ONLY_FORMAT](crate::codes::JSON_ONLY_FORMAT) for an export of
    ///   delimiter-separated values with a column in the
    ///   [Json](crate::values::ValueFormat::Json) format,
    ///   and [FEATURE_UNAVAILABLE](crate::codes::FEATURE_UNAVAILABLE) for Parquet in a build
    ///   without the `parquet` feature.
    /// - Otherwise, returns the failure to write a file.
    pub fn export_only(
        &mut self,
        directory: impl AsRef<Path>,
        specs: &[ExportSpec],
    ) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }

        let directory = directory.as_ref();
        for spec in specs {
            if spec.is_stdout() {
                let bytes = self.export_bytes(spec)?;
                let mut stdout = std::io::stdout().lock();
                let written = stdout.write_all(&bytes).and_then(|()| stdout.flush());
                match written {
                    // A closed pipe means the reader has all it wants.
                    Err(error) if error.kind() != ErrorKind::BrokenPipe => {
                        return Err(Diagnostic::error(
                            codes::OUTPUT_UNWRITABLE,
                            format!("could not write the output: {error}"),
                        )
                        .with_resource(String::from("<stdout>")));
                    }
                    _ => continue,
                }
            }

            let path = directory.join(spec.file_name());
            let writer = self.export_writer(spec)?;
            let written = writer.write_path_with(&path, |sink| self.feed_export(spec, sink))?;
            self.report_dropped(spec, written.dropped, path.display().to_string());
        }

        Ok(())
    }

    /// Returns the specification that writes a predicate in a format,
    /// as the export directive without options gives it: `@export predicate to format .`
    ///
    /// The export writes every fact of the predicate to the file that
    /// [ExportSpec::file_name] names.
    /// Delimiter-separated values and JSON have each column in the
    /// [Any](crate::values::ValueFormat::Any) format,
    /// and an RDF serialization writes the program's base IRI and prefixes and abbreviates
    /// IRIs by them.
    /// `predicate` is the resolved name of the predicate.
    /// It is checked when the export is written:
    /// [export_bytes](Self::export_bytes) and [export_only](Self::export_only) return the
    /// error for a predicate that they cannot write.
    ///
    /// # Errors
    ///
    /// - Returns [OPTION_MISSING](crate::codes::OPTION_MISSING) for
    ///   [Dsv](FileFormat::Dsv), which needs a delimiter,
    ///   and for the generic RDF format, which takes its serialization from the name of its
    ///   resource.
    /// - Returns [UNSUPPORTED](crate::codes::UNSUPPORTED) for [Sparql](FileFormat::Sparql),
    ///   which is only imported.
    /// - Returns [FEATURE_UNAVAILABLE](crate::codes::FEATURE_UNAVAILABLE) for
    ///   [Parquet](FileFormat::Parquet) in a build without the `parquet` feature.
    pub fn export_spec(
        &self,
        predicate: &str,
        format: FileFormat,
    ) -> Result<ExportSpec, Diagnostic> {
        spec_without_options(predicate.to_owned(), format, &self.translation.scope)
    }

    /// Returns the bytes that [export_only](Self::export_only) would write to the file of one
    /// export specification, compression included.
    ///
    /// It suits environments without a filesystem, such as browsers.
    ///
    /// # Errors
    ///
    /// Returns what [export_only](Self::export_only) returns for one specification,
    /// and the failure to serialize the rows.
    pub fn export_bytes(&mut self, spec: &ExportSpec) -> Result<Vec<u8>, Diagnostic> {
        let name = spec.file_name();

        // The standard output has no name to detect compression by,
        // so the compression option alone decides.
        let target = (!spec.is_stdout()).then(|| Path::new(&name));
        let mut bytes = Vec::new();
        let writer = self.export_writer(spec)?;
        let written = writer
            .write_compressed_with(&mut bytes, target, |sink| self.feed_export(spec, sink))?;
        self.report_dropped(spec, written.dropped, name);

        Ok(bytes)
    }

    /// Writes the rows that one export specification selects into a sink,
    /// after checking the number of their columns against what the format requires.
    ///
    /// The rows are decoded from the predicate's table one at a time,
    /// and the read ends at the specification's limit.
    /// A predicate whose number of arguments is not known has no rows.
    ///
    /// # Errors
    ///
    /// Returns what [cursor](Self::cursor) returns, and fails if the sink cannot be written.
    fn feed_export(&mut self, spec: &ExportSpec, sink: &mut dyn RowSink) -> Result<(), Diagnostic> {
        let cursor = self.cursor(&spec.predicate)?;
        let limit = spec.limit.unwrap_or(u64::MAX);
        let Some(table) = cursor.table.filter(|_| cursor.remaining() > 0 && limit > 0) else {
            return Ok(());
        };

        if let Some(problem) = spec.arity_problem(cursor.arity) {
            return Err(problem.diagnostic());
        }

        let order = ColumnOrder::identity(cursor.arity);
        self.stores
            .manager
            .ensure_order(table, cursor.range.clone(), &order);

        let mut row: Vec<ValueRef<'_>> = Vec::with_capacity(cursor.arity);
        let mut written = 0;
        let mut failure = None;
        self.stores
            .manager
            .for_each_row_from(table, cursor.range, &order, 0, |values| {
                row.clear();
                row.extend(
                    values
                        .iter()
                        .map(|&value| decode_stored(&self.stores.dictionary, value)),
                );
                if let Err(problem) = sink.write_row(&row) {
                    failure = Some(problem);
                    return ControlFlow::Break(());
                }

                written += 1;
                if written < limit {
                    ControlFlow::Continue(())
                } else {
                    ControlFlow::Break(())
                }
            });

        failure.map_or(Ok(()), Err)
    }

    /// Returns the configured writer of one export specification.
    fn export_writer(&self, spec: &ExportSpec) -> Result<ExportWriter, Diagnostic> {
        Ok(match &spec.format {
            ExportFormat::Dsv {
                delimiter,
                formats,
                columns,
                ..
            } => {
                if let Some(json) = formats
                    .iter()
                    .flatten()
                    .find(|column| column.value == ValueFormat::Json)
                {
                    return Err(TranslationError::JsonOnlyFormat {
                        format: json.to_string(),
                    }
                    .diagnostic());
                }
                let arity = self.arity_of(&spec.predicate).unwrap_or(0);
                let formats = formats
                    .clone()
                    .unwrap_or_else(|| vec![ColumnFormat::new(ValueFormat::Any); arity]);
                let mut options = DsvWriterOptions::new(*delimiter, formats);
                options.columns = columns.clone();
                options.compression = spec.compression;
                ExportWriter::Dsv(DsvWriter::new(options))
            }
            ExportFormat::Rdf {
                variant,
                base,
                prefixes,
            } => {
                let mut options = RdfWriterOptions::new(*variant);
                options.base = base.clone();
                options.prefixes = prefixes.clone();
                options.compression = spec.compression;
                ExportWriter::Rdf(RdfWriter::new(options))
            }
            ExportFormat::Json {
                lines,
                formats,
                columns,
            } => {
                let arity = self.arity_of(&spec.predicate).unwrap_or(0);
                let formats = formats
                    .clone()
                    .unwrap_or_else(|| vec![ColumnFormat::new(ValueFormat::Any); arity]);
                let mut options = JsonWriterOptions::new(formats);
                options.lines = *lines;
                options.columns = columns.clone();
                options.compression = spec.compression;
                ExportWriter::Json(JsonWriter::new(options))
            }
            #[cfg(feature = "parquet")]
            ExportFormat::Parquet => ExportWriter::Parquet(ParquetWriter::new(
                self.arity_of(&spec.predicate).unwrap_or(0),
            )),
            #[cfg(not(feature = "parquet"))]
            ExportFormat::Parquet => {
                return Err(TranslationError::FeatureUnavailable {
                    what: String::from("a Parquet export"),
                    feature: String::from("parquet"),
                }
                .diagnostic());
            }
        })
    }

    /// Reports the rows an export dropped, if any.
    fn report_dropped(&mut self, spec: &ExportSpec, dropped: u64, resource: String) {
        if dropped > 0 {
            self.reports.add(
                TranslationError::ExportDropped {
                    dropped: dropped.into(),
                    predicate: spec.predicate.clone(),
                }
                .diagnostic()
                .with_resource(resource),
                &self.sources,
            );
        }
    }
}
