//! Reading Parquet files.

use std::{fmt::Display, fs::File, path::Path};

use arrow::datatypes::Fields;
use bytes::Bytes;
use parquet::{
    arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder},
    file::reader::ChunkReader,
};

use nemo_physical::{
    diagnostics::Diagnostic, dictionary::Dictionary, function::EvaluationContext, value::DataValue,
};

use crate::{
    AboutResource,
    arrow::ColumnReading,
    error::IoError,
    load::{BlankNodes, Loaded, Resource, RowIntake},
    selection::RowSelection,
    value_format::{CellRead, ColumnFormat, ValueFormat},
};

/// The options of a Parquet resource for reading.
///
/// The default options read every column of the resource as `any`, by position.
#[derive(Debug, Clone, Default)]
pub struct ParquetReaderOptions {
    /// The format of each column, or `None` to read each column of the resource as `any`.
    ///
    /// Without [names](Self::columns), the resource has one column per format.
    pub formats: Option<Vec<ColumnFormat>>,
    /// The name of each column, in the order of [formats](Self::formats),
    /// or `None` to read the columns of the resource by position.
    ///
    /// With names, each column is found by its name among the columns of the resource,
    /// and a column of the resource that is not named is not read.
    /// Without formats, each named column is read as `any`.
    pub columns: Option<Vec<String>>,
    /// The columns delivered and the rows admitted.
    pub selection: RowSelection,
}

/// A reader of Parquet resources, which decodes record batches into row buffers.
///
/// It reads a file or bytes in memory rather than a stream, since Parquet is read by seeking:
/// first the footer, then the record batches.
/// Each cell is read by the Arrow field of its column and the column's format,
/// as the [module](crate::parquet) describes.
/// A cell that its column does not read makes its row malformed,
/// and a row with a missing value that its column does not admit is skipped and counted.
/// Without names, a resource with another number of columns than the options have formats has
/// only malformed rows.
#[derive(Debug, Clone, Default)]
pub struct ParquetReader {
    /// The options of the read resources.
    options: ParquetReaderOptions,
}

/// A column of the resource that a read reads.
struct ReadColumn {
    /// The position of the column in the resource.
    position: usize,
    /// The position of the column in the record batches.
    batch: usize,
    /// The reading of the column's cells.
    reading: ColumnReading,
    /// Whether the column is delivered.
    delivered: bool,
}

impl ParquetReader {
    /// Creates a reader with the given options.
    pub fn new(options: ParquetReaderOptions) -> Self {
        Self { options }
    }

    /// Returns the number of columns of a resource, read from its schema alone.
    ///
    /// # Errors
    ///
    /// Returns an error if the resource cannot be opened or has no Parquet schema.
    pub fn width(resource: &Resource) -> Result<usize, Diagnostic> {
        match resource {
            Resource::Path(path) => schema_width(open(path)?, resource),
            Resource::Bytes { bytes, .. } => {
                schema_width(Bytes::from_owner(bytes.clone()), resource)
            }
        }
    }

    /// Reads all rows of a resource, interning the values as they arrive.
    ///
    /// `context` is the evaluation context of the selection's condition.
    ///
    /// # Errors
    ///
    /// Returns an error if the resource cannot be opened or read as Parquet,
    /// [HEADER_LACKS_COLUMN](crate::codes::HEADER_LACKS_COLUMN) or
    /// [HEADER_REPEATS_COLUMN](crate::codes::HEADER_REPEATS_COLUMN) if the resource lacks a
    /// named column or has it more than once,
    /// and [UNSUPPORTED_COLUMN_TYPE](crate::codes::UNSUPPORTED_COLUMN_TYPE) if a column in the
    /// format `any` has a type that the reader does not read.
    ///
    /// # Panics
    ///
    /// Panics if the options have formats and names, and not one name per format.
    pub fn read(
        &self,
        resource: &Resource,
        dictionary: &mut Dictionary,
        context: EvaluationContext,
    ) -> Result<Loaded, Diagnostic> {
        match resource {
            Resource::Path(path) => self.read_from(open(path)?, resource, dictionary, context),
            Resource::Bytes { bytes, .. } => self.read_from(
                Bytes::from_owner(bytes.clone()),
                resource,
                dictionary,
                context,
            ),
        }
    }

    /// Reads all rows of `input`, the content of `resource`.
    fn read_from<T: ChunkReader + 'static>(
        &self,
        input: T,
        resource: &Resource,
        dictionary: &mut Dictionary,
        context: EvaluationContext,
    ) -> Result<Loaded, Diagnostic> {
        let mut builder = open_builder(input, resource)?;
        let fields = builder.schema().fields().clone();
        let formats = self.formats(fields.len());
        let selection = &self.options.selection;
        let arity = (0..formats.len())
            .filter(|&column| formats[column].value != ValueFormat::Skip && selection.keeps(column))
            .count();
        let mut intake = RowIntake::of_arity(arity, selection.clone(), context);

        let Some(positions) = self.positions(&fields, &formats, resource)? else {
            let rows = builder.metadata().file_metadata().num_rows();
            for _ in 0..rows {
                intake.count_malformed(0);
            }

            return Ok(intake.finish());
        };

        // A column that is not delivered still decides whether a row is well-formed,
        // but it is read from the resource only if one of its cells can make a row malformed
        // or miss a value.
        let mut columns = Vec::new();
        for (column, (position, &format)) in positions.into_iter().zip(&formats).enumerate() {
            let Some(position) = position else {
                continue;
            };

            let reading = ColumnReading::of(&fields[position], format)
                .map_err(|unread| unsupported_type(resource, unread))?;
            let delivered = selection.keeps(column);
            if delivered || reading.fallible() {
                columns.push(ReadColumn {
                    position,
                    batch: 0,
                    reading,
                    delivered,
                });
            }
        }

        // The record batches hold the columns that are read, in the order of the resource,
        // and a column named twice once.
        let mut read: Vec<usize> = columns.iter().map(|column| column.position).collect();
        read.sort_unstable();
        read.dedup();
        for column in &mut columns {
            column.batch = read
                .binary_search(&column.position)
                .expect("every column that is read is in the record batches");
        }
        if read.len() < fields.len() {
            let mask = ProjectionMask::roots(builder.parquet_schema(), read.iter().copied());
            builder = builder.with_projection(mask);
        }

        let reader = builder
            .build()
            .map_err(|error| unreadable(resource, error))?;

        let blanks = BlankNodes::open(None, "file", dictionary);
        let mut kept: Vec<DataValue> = Vec::with_capacity(arity);
        let take_batches = || -> Result<(), Diagnostic> {
            for batch in reader {
                let batch = batch.map_err(|error| unreadable(resource, error))?;
                for row in 0..batch.num_rows() {
                    // A cell that is not read ends the row, except for a missing value:
                    // the cells after it still decide whether the row is malformed.
                    kept.clear();
                    let mut unadmitted = false;
                    let mut malformed = false;
                    for column in &columns {
                        let array = batch.column(column.batch).as_ref();
                        let delivered = column.delivered && !unadmitted;
                        let cell = if delivered {
                            let mut null = |label: Option<&str>| match label {
                                Some(label) => blanks.null(label, dictionary),
                                None => DataValue::null(dictionary.fresh_null()),
                            };
                            column.reading.read(array, row, &mut null)
                        } else {
                            column.reading.read(array, row, &mut |_| DataValue::null(0))
                        };

                        match cell {
                            CellRead::Value(value) if delivered => kept.push(value.into_owned()),
                            CellRead::Missing if delivered => {
                                kept.push(DataValue::null(dictionary.fresh_null()));
                            }
                            CellRead::Value(_) | CellRead::Missing => {}
                            CellRead::Unadmitted => unadmitted = true,
                            CellRead::Malformed => {
                                malformed = true;
                                break;
                            }
                        }
                    }

                    if malformed {
                        intake.count_malformed(0);
                    } else if unadmitted {
                        intake.count_missing(0);
                    } else {
                        intake.take(&kept, dictionary, 0);
                    }
                }
            }

            Ok(())
        };
        let outcome = take_batches();
        blanks.close(dictionary);
        outcome?;

        let loaded = intake.finish();
        tracing::debug!(rows = loaded.rows.len(), counts = ?loaded.counts, "read a Parquet resource");

        Ok(loaded)
    }

    /// Returns the format of each column that a read of a resource with `width` columns reads.
    fn formats(&self, width: usize) -> Vec<ColumnFormat> {
        let any = ColumnFormat::new(ValueFormat::Any);
        match (&self.options.formats, &self.options.columns) {
            (Some(formats), _) => formats.clone(),
            (None, Some(names)) => vec![any; names.len()],
            (None, None) => vec![any; width],
        }
    }

    /// Returns the position among the `fields` of a resource of the column of each format,
    /// or `None` for a [Skip](ValueFormat::Skip) column, whose name is not looked up.
    ///
    /// Returns `None` if the options name no columns and the resource has another number of
    /// columns than formats.
    ///
    /// # Errors
    ///
    /// Returns an error if the resource lacks a named column or has it more than once.
    fn positions(
        &self,
        fields: &Fields,
        formats: &[ColumnFormat],
        resource: &Resource,
    ) -> Result<Option<Vec<Option<usize>>>, Diagnostic> {
        let read = |format: &ColumnFormat| format.value != ValueFormat::Skip;
        let Some(names) = &self.options.columns else {
            return Ok((fields.len() == formats.len()).then(|| {
                formats
                    .iter()
                    .enumerate()
                    .map(|(position, format)| read(format).then_some(position))
                    .collect()
            }));
        };
        assert_eq!(
            names.len(),
            formats.len(),
            "the options of a Parquet read give one name per format"
        );

        names
            .iter()
            .zip(formats)
            .map(|(name, format)| {
                if !read(format) {
                    return Ok(None);
                }

                let mut found = fields
                    .iter()
                    .enumerate()
                    .filter(|(_, field)| field.name() == name)
                    .map(|(position, _)| position);
                let name = name.clone();
                let problem = match (found.next(), found.next()) {
                    (Some(position), None) => return Ok(Some(position)),
                    (None, _) => IoError::HeaderLacksColumn { name },
                    (Some(_), Some(_)) => IoError::HeaderRepeatsColumn { name },
                };

                Err(problem.diagnostic().with_resource(resource.name()))
            })
            .collect::<Result<_, _>>()
            .map(Some)
    }
}

/// Opens a Parquet file.
fn open(path: &Path) -> Result<File, Diagnostic> {
    File::open(path).map_err(|error| IoError::unreadable(path, &error))
}

/// Returns the number of columns in the schema of `input`, the content of `resource`.
fn schema_width<T: ChunkReader + 'static>(
    input: T,
    resource: &Resource,
) -> Result<usize, Diagnostic> {
    Ok(open_builder(input, resource)?.schema().fields().len())
}

/// Returns the builder of the reader of `input`, the content of `resource`.
fn open_builder<T: ChunkReader + 'static>(
    input: T,
    resource: &Resource,
) -> Result<ParquetRecordBatchReaderBuilder<T>, Diagnostic> {
    ParquetRecordBatchReaderBuilder::try_new(input).map_err(|error| unreadable(resource, error))
}

/// Returns the diagnostic of a resource that cannot be read as Parquet.
fn unreadable(resource: &Resource, reason: impl Display) -> Diagnostic {
    IoError::Unreadable {
        resource: resource.name(),
        reason: reason.to_string(),
    }
    .diagnostic()
}

/// Returns the error for a column whose type, described by `data_type`, the reader does not
/// read.
fn unsupported_type(resource: &Resource, data_type: impl Display) -> Diagnostic {
    IoError::UnsupportedColumnType {
        resource: resource.name(),
        data_type: data_type.to_string(),
    }
    .diagnostic()
}
