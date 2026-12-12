//! Reading a predicate's rows as Arrow record batches.
//!
//! The rows are converted to Arrow arrays by [nemo-io's mapping](nemo_io::arrow),
//! and passed to Python through the Arrow C stream interface (`__arrow_c_stream__`),
//! which libraries such as pandas, polars and duckdb read without pyarrow.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, RecordBatch},
    datatypes::Schema,
    ffi_stream::FFI_ArrowArrayStream,
    record_batch::{RecordBatchIterator, RecordBatchOptions},
};
use nemo_io::arrow::{ColumnForm, ColumnSurvey};
use pyo3::{prelude::*, types::PyCapsule};

/// The rows of a predicate as Arrow record batches,
/// which other libraries read through the Arrow C stream interface.
#[pyclass(frozen, module = "nmo")]
#[derive(Debug)]
pub struct ArrowStream {
    /// The schema shared by the batches.
    schema: Arc<Schema>,
    /// The record batches.
    batches: Vec<RecordBatch>,
}

#[pymethods]
impl ArrowStream {
    /// Returns the Arrow C stream capsule.
    ///
    /// Each call returns a new stream over the same batches.
    /// `requested_schema` is ignored.
    #[pyo3(signature = (requested_schema = None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let reader = RecordBatchIterator::new(
            self.batches.clone().into_iter().map(Ok),
            self.schema.clone(),
        );
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }

    /// Returns the number of rows across all batches.
    fn __len__(&self) -> usize {
        self.batches.iter().map(RecordBatch::num_rows).sum()
    }
}

/// Reads the rows of a predicate into an [ArrowStream].
///
/// Raises `DiagnosticsError`, rendered against `sources`, if the rows cannot be read.
pub(crate) fn stream(
    py: Python<'_>,
    engine: &mut nemo::engine::Engine,
    sources: &nemo::diagnostics::render::SourceTexts,
    predicate: &str,
) -> PyResult<ArrowStream> {
    // The whole cursor is read first, since the form of a column depends on all of its
    // values, and every batch has that form.
    let mut cursor = engine
        .cursor(predicate)
        .map_err(|diagnostic| crate::errors::raise(py, vec![diagnostic], sources))?;
    let arity = engine.predicate(predicate).map_or(0, |info| info.arity);
    let mut chunks = Vec::new();
    while !cursor.is_done() {
        let chunk = engine
            .read_rows(&mut cursor, 1 << 16)
            .map_err(|diagnostic| crate::errors::raise(py, vec![diagnostic], sources))?;
        if chunk.is_empty() {
            break;
        }
        chunks.push(chunk);
    }

    let forms: Vec<ColumnForm> = (0..arity)
        .map(|column| {
            let mut survey = ColumnSurvey::default();
            for value in chunks.iter().flat_map(|chunk| chunk.column(column)) {
                survey.add(value.as_ref());
            }

            survey.form()
        })
        .collect();

    let schema = ColumnForm::schema(&forms);
    let batches: Vec<RecordBatch> = chunks
        .iter()
        .map(|chunk| {
            let arrays: Vec<ArrayRef> = forms
                .iter()
                .enumerate()
                .map(|(index, form)| {
                    form.array(chunk.column(index).iter().map(|value| value.as_ref()))
                })
                .collect();
            // The batch states its row count, since the row of a predicate without columns
            // is in no column.
            RecordBatch::try_new_with_options(
                schema.clone(),
                arrays,
                &RecordBatchOptions::new().with_row_count(Some(chunk.len())),
            )
            .map_err(|error| crate::errors::NemoError::new_err(error.to_string()))
        })
        .collect::<PyResult<_>>()?;
    let batches = if batches.is_empty() {
        vec![RecordBatch::new_empty(schema.clone())]
    } else {
        batches
    };
    Ok(ArrowStream { schema, batches })
}
