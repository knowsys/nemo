//! Reading Parquet files.

use std::{fmt::Display, fs::File, path::Path};

use bytes::Bytes;
use parquet::{
    arrow::{ProjectionMask, arrow_reader::ParquetRecordBatchReaderBuilder},
    file::reader::ChunkReader,
};

use nemo_physical::{
    diagnostics::Diagnostic, dictionary::Dictionary, function::EvaluationContext, value::DataValue,
};

use crate::{
    arrow::CellReading,
    error::IoError,
    load::{BlankNodes, Loaded, Resource, RowIntake},
    selection::RowSelection,
};

/// A reader of Parquet resources, which decodes record batches into row buffers.
///
/// It reads a file or bytes in memory rather than a stream, since Parquet is read by seeking:
/// first the footer, then the record batches.
/// Each cell is read by the Arrow field of its column, as the [mapping](crate::arrow)
/// describes.
/// A null label names one null throughout the resource,
/// and an Arrow null is a null of its own.
/// A cell that its field does not read makes its row malformed.
/// A column that the mapping does not read fails the read with an error that names its type.
#[derive(Debug, Clone, Default)]
pub struct ParquetReader {
    /// The columns delivered and the rows admitted.
    selection: RowSelection,
}

impl ParquetReader {
    /// Creates a reader that delivers every column and admits every row.
    pub fn new() -> Self {
        Self {
            selection: RowSelection::default(),
        }
    }

    /// Creates a reader that delivers the columns and rows of a selection.
    ///
    /// Every column decides whether a row is well-formed, delivered or not,
    /// but a column that is not delivered is read from the resource only if one of its cells
    /// can make a row malformed.
    pub fn with_selection(selection: RowSelection) -> Self {
        Self { selection }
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
    /// or if a column has a type that the reader does not read.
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

        // Every column decides whether a row is well-formed, delivered or not,
        // so a column of a type that is not read fails the file in either case.
        let readings: Vec<CellReading> = builder
            .schema()
            .fields()
            .iter()
            .map(|field| {
                CellReading::of(field).map_err(|unread| unsupported_type(resource, unread))
            })
            .collect::<Result<_, _>>()?;

        let width = readings.len();
        let delivered: Vec<bool> = (0..width)
            .map(|position| self.selection.keeps(position))
            .collect();
        let read: Vec<usize> = (0..width)
            .filter(|&position| delivered[position] || readings[position].fallible())
            .collect();
        if read.len() < width {
            let mask = ProjectionMask::roots(builder.parquet_schema(), read.iter().copied());
            builder = builder.with_projection(mask);
        }

        let reader = builder
            .build()
            .map_err(|error| unreadable(resource, error))?;

        let mut intake = RowIntake::new(width, &self.selection, context);
        let blanks = BlankNodes::open(None, "file", dictionary);
        let mut kept: Vec<DataValue> = Vec::new();
        let take_batches = || -> Result<(), Diagnostic> {
            for batch in reader {
                let batch = batch.map_err(|error| unreadable(resource, error))?;
                for row in 0..batch.num_rows() {
                    kept.clear();
                    let well_formed =
                        read.iter().zip(batch.columns()).all(|(&position, column)| {
                            let reading = &readings[position];
                            if !delivered[position] {
                                return reading
                                    .read(column.as_ref(), row, &mut |_| DataValue::null(0))
                                    .is_some();
                            }

                            let mut null = |label: Option<&str>| match label {
                                Some(label) => blanks.null(label, dictionary),
                                None => DataValue::null(dictionary.fresh_null()),
                            };
                            reading
                                .read(column.as_ref(), row, &mut null)
                                .map(|value| kept.push(value))
                                .is_some()
                        });
                    if well_formed {
                        intake.take(&kept, dictionary, 0);
                    } else {
                        intake.count_malformed(0);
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
