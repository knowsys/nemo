//! Writing Parquet files.

use std::{io::Write, path::Path, sync::Arc};

use arrow::{
    array::{ArrayRef, RecordBatch, RecordBatchOptions},
    datatypes::{Field, Schema},
};
use parquet::arrow::ArrowWriter;

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, ValueRef},
};

use crate::{
    AboutResource,
    arrow::{ColumnForm, ColumnSurvey},
    error::IoError,
    value_format::{ColumnFormat, ValueFormat},
    write::{RowSink, Written, create, write_rows},
};

/// The options of a Parquet file for writing.
#[derive(Debug, Clone)]
pub struct ParquetWriterOptions {
    /// The format of each column of the written rows.
    ///
    /// A [Skip](ValueFormat::Skip) column is not written.
    pub formats: Vec<ColumnFormat>,
    /// The name of each column, in the order of [formats](Self::formats),
    /// or `None` to name the written columns `column0`, `column1`, …
    pub columns: Option<Vec<String>>,
}

impl ParquetWriterOptions {
    /// Creates options for rows with the given column formats, whose columns are named by
    /// their positions.
    pub fn new(formats: impl IntoIterator<Item = impl Into<ColumnFormat>>) -> Self {
        Self {
            formats: formats.into_iter().map(Into::into).collect(),
            columns: None,
        }
    }
}

/// A writer of Parquet files, which writes each column in the Arrow form that its format and
/// its values give it, as the [module](crate::parquet) describes.
///
/// The form of a column depends on all of its values, so the rows are written as one record
/// batch when the file is finished.
/// A row with a value that has no form in its column is dropped and counted.
/// A file cannot hold a row without columns, so such rows are dropped and counted as well.
#[derive(Debug, Clone)]
pub struct ParquetWriter {
    /// The options of the written files.
    options: ParquetWriterOptions,
}

impl ParquetWriter {
    /// Creates a writer with the given options.
    ///
    /// # Panics
    ///
    /// Panics if the options have names, and not one name per format.
    pub fn new(options: ParquetWriterOptions) -> Self {
        if let Some(names) = &options.columns {
            assert_eq!(
                names.len(),
                options.formats.len(),
                "the options of a Parquet file give one name per column format"
            );
        }

        Self { options }
    }

    /// Starts a file on a target.
    pub fn start<W: Write + Send>(&self, target: W) -> ParquetSink<W> {
        ParquetSink {
            options: self.options.clone(),
            target,
            rows: Vec::new(),
        }
    }

    /// Writes rows to a target.
    ///
    /// # Errors
    ///
    /// Returns an error if the target cannot be written.
    ///
    /// # Panics
    ///
    /// Panics if a row does not have one value per format of the options.
    pub fn write<'a>(
        &self,
        target: impl Write + Send,
        rows: impl IntoIterator<Item = &'a [DataValue]>,
    ) -> Result<Written, Diagnostic> {
        let mut sink = self.start(target);
        write_rows(&mut sink, rows)?;

        sink.finish()
    }

    /// Writes a file, creating its parent directories.
    ///
    /// `feed` writes the rows into the sink of the file.
    ///
    /// # Errors
    ///
    /// Returns the error of `feed`, or an error if the file cannot be created or written.
    ///
    /// # Panics
    ///
    /// Panics if a row does not have one value per format of the options.
    pub fn write_path_with(
        &self,
        path: impl AsRef<Path>,
        feed: impl FnOnce(&mut dyn RowSink) -> Result<(), Diagnostic>,
    ) -> Result<Written, Diagnostic> {
        let path = path.as_ref();

        // The Parquet writer buffers its target itself.
        let written = create(path).and_then(|file| {
            let mut sink = self.start(file);
            feed(&mut sink)?;

            sink.finish()
        });

        written.map_err(|diagnostic| diagnostic.with_resource(path.display().to_string()))
    }

    /// Writes rows to a file as [write_path_with](Self::write_path_with) does.
    ///
    /// # Errors
    ///
    /// Returns an error if the file cannot be created or written.
    ///
    /// # Panics
    ///
    /// Panics if a row does not have one value per format of the options.
    pub fn write_path<'a>(
        &self,
        path: impl AsRef<Path>,
        rows: impl IntoIterator<Item = &'a [DataValue]>,
    ) -> Result<Written, Diagnostic> {
        self.write_path_with(path, |sink| write_rows(sink, rows))
    }
}

/// The sink of the rows of one Parquet file.
///
/// The rows are collected and written as one record batch when the file is finished,
/// since the form of each column depends on all of its values.
#[derive(Debug)]
pub struct ParquetSink<W: Write + Send> {
    /// The options of the file.
    options: ParquetWriterOptions,
    /// The target of the file.
    target: W,
    /// The rows collected so far.
    rows: Vec<Vec<DataValue>>,
}

impl<W: Write + Send> RowSink for ParquetSink<W> {
    /// Collects one row.
    ///
    /// # Panics
    ///
    /// Panics if the row does not have one value per format of the options.
    fn write_row(&mut self, row: &[ValueRef<'_>]) -> Result<(), Diagnostic> {
        assert_eq!(
            row.len(),
            self.options.formats.len(),
            "a row of a Parquet export has one value per column format"
        );
        self.rows
            .push(row.iter().map(|&value| value.to_owned()).collect());

        Ok(())
    }

    fn finish(self) -> Result<Written, Diagnostic> {
        let ParquetSink {
            options,
            target,
            rows,
        } = self;

        // The columns that are written, each with its position in a row and its name.
        let written: Vec<(usize, String)> = options
            .formats
            .iter()
            .enumerate()
            .filter(|(_, format)| format.value != ValueFormat::Skip)
            .enumerate()
            .map(|(count, (column, _))| {
                let name = match &options.columns {
                    Some(names) => names[column].clone(),
                    None => format!("column{count}"),
                };

                (column, name)
            })
            .collect();
        let forms: Vec<ColumnForm> = written
            .iter()
            .map(|&(column, _)| {
                let mut survey = ColumnSurvey::new(options.formats[column]);
                for row in &rows {
                    survey.add(row[column].as_ref());
                }

                survey.form()
            })
            .collect();

        // A row group takes its number of rows from its first column,
        // so a file without columns holds no rows.
        let kept: Vec<&Vec<DataValue>> = if written.is_empty() {
            Vec::new()
        } else {
            rows.iter()
                .filter(|row| {
                    written
                        .iter()
                        .zip(&forms)
                        .all(|(&(column, _), form)| form.holds(row[column].as_ref()))
                })
                .collect()
        };

        let fields: Vec<Field> = written
            .iter()
            .zip(&forms)
            .map(|((_, name), form)| form.field(name.as_str()))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let arrays: Vec<ArrayRef> = written
            .iter()
            .zip(&forms)
            .map(|(&(column, _), form)| form.array(kept.iter().map(|row| row[column].as_ref())))
            .collect();
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(kept.len())),
        )
        .map_err(IoError::output_unwritable)?;

        let mut writer =
            ArrowWriter::try_new(target, schema, None).map_err(IoError::output_unwritable)?;
        writer
            .write(&batch)
            .and_then(|()| writer.close().map(|_| ()))
            .map_err(IoError::output_unwritable)?;

        Ok(Written {
            rows: kept.len() as u64,
            dropped: (rows.len() - kept.len()) as u64,
        })
    }
}
