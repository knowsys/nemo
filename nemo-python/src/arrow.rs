//! Reading a predicate's rows as Arrow record batches, and as a pandas data frame.
//!
//! The rows are converted to Arrow arrays by [nemo-io's mapping](nemo_io::arrow),
//! and passed to Python through the Arrow C stream interface (`__arrow_c_stream__`),
//! which libraries such as pandas, polars and duckdb read without pyarrow.
//! In a data frame, a column whose Arrow type pandas has a column type for is converted by
//! pyarrow, and every other column holds the Python values that the engine's `rows` returns.

use std::sync::Arc;

use arrow::{
    array::{ArrayRef, RecordBatch},
    datatypes::{DataType, Field, Schema},
    ffi_stream::FFI_ArrowArrayStream,
    record_batch::{RecordBatchIterator, RecordBatchOptions},
};
use nemo::engine::RowChunk;
use nemo_io::arrow::{ColumnForm, ColumnSurvey};
use pyo3::{
    prelude::*,
    types::{PyCapsule, PyDict},
};

use crate::values::to_python;

/// The tag of a column of IRIs, whose cells are the texts of the IRIs.
const IRI_TAG: &str = "nemo.iri";

/// The rows of a predicate as Arrow record batches,
/// which other libraries read through the Arrow C stream interface.
///
/// The columns are named `column0`, `column1` and so on, and hold the exact values.
/// A column whose values are all of one kind has the Arrow type of that kind:
///
/// - booleans are `bool`, floats `float32`, doubles `float64` and strings `string`,
/// - integers are `int64`, and integers and decimals are `decimal128` if one of them is a
///   decimal or beyond 64 bits,
/// - dates are `date32`, times `time64[us]` and dateTimes `timestamp[us]`,
///   with the offset of the dateTimes as the time zone,
/// - tuples are lists or structs, and maps are Arrow maps or structs.
///
/// A kind that Arrow lacks is marked by an Arrow extension name on the column's field,
/// and a library that does not know the name reads the column by its Arrow type:
///
/// - IRIs are `string` marked `nemo.iri`,
/// - nulls are `string` marked `nemo.null`, each written as `_:` and its label,
/// - durations are `string` marked `nemo.duration`,
/// - language strings are a struct of `value` and `language` marked `nemo.langstring`,
/// - literals of other datatypes are a struct of `lexical` and `datatype` marked `nemo.literal`,
/// - tuples are marked `nemo.tuple` if they are a struct or have a label,
///   and maps are marked `nemo.map` if they have a label.
///
/// Dates, times and dateTimes are `string` marked `nemo.date`, `nemo.time` or `nemo.datetime`
/// if one of them does not fit these types: a date or a dateTime outside the years 1 to 9999,
/// a time or a dateTime finer than a microsecond, a date or a time with an offset,
/// or dateTimes that differ in their offsets.
/// A column with values of several kinds is a struct marked `nemo.any` with one field per kind,
/// such as `iri`, `string` and `int`, of which one is set in each row.
/// A value that the Arrow type of its kind does not hold, such as an integer of more than 38
/// digits or a tuple among tuples with other labels, is `string` in Nemo syntax marked
/// `nemo.term`.
/// A column of a predicate without rows has the type `null`.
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

/// All rows of a predicate, with the Arrow form of each of its columns.
pub(crate) struct PredicateRows {
    /// The rows, in the chunks in which they were read.
    chunks: Vec<RowChunk>,
    /// The form of each column.
    forms: Vec<ColumnForm>,
    /// The schema of all columns, with fields named `column0`, `column1`, …
    schema: Arc<Schema>,
}

impl PredicateRows {
    /// Reads all rows of a predicate.
    ///
    /// Raises `DiagnosticsError`, rendered against `sources`, if the rows cannot be read.
    pub(crate) fn read(
        py: Python<'_>,
        engine: &mut nemo::engine::Engine,
        sources: &nemo::diagnostics::render::SourceTexts,
        predicate: &str,
    ) -> PyResult<Self> {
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

        Ok(Self {
            chunks,
            forms,
            schema,
        })
    }

    /// Returns the columns at the given positions, in that order, as an [ArrowStream].
    pub(crate) fn stream(&self, columns: &[usize]) -> PyResult<ArrowStream> {
        let schema = Arc::new(
            self.schema
                .project(columns)
                .expect("the positions are those of columns"),
        );
        let batches: Vec<RecordBatch> = self
            .chunks
            .iter()
            .map(|chunk| {
                let arrays: Vec<ArrayRef> = columns
                    .iter()
                    .map(|&column| {
                        self.forms[column]
                            .array(chunk.column(column).iter().map(|value| value.as_ref()))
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

    /// Returns the rows as a `pandas.DataFrame`, with columns named `column0`, `column1`, …
    ///
    /// pyarrow converts each column whose Arrow type
    /// [pandas has a column type for](native_in_pandas).
    /// Every other column is an `object` column of the values that [to_python] returns.
    ///
    /// pyarrow could convert the other columns too, but it turns a struct into a dict,
    /// with the integers in it as floats, and a map into a list of pairs.
    ///
    /// Raises `ImportError` if pandas or pyarrow is missing,
    /// and `ValueError` for a map whose keys convert to the same dict key.
    pub(crate) fn data_frame<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pandas = py.import("pandas")?;
        let pyarrow = py.import("pyarrow")?;

        let (native, objects): (Vec<usize>, Vec<usize>) =
            (0..self.forms.len()).partition(|&column| native_in_pandas(self.schema.field(column)));
        let frame = pyarrow
            .getattr("table")?
            .call1((self.stream(&native)?,))?
            .call_method0("to_pandas")?;

        let object = PyDict::new(py);
        object.set_item("dtype", "object")?;
        // The positions ascend, so the columns before each one are in place when it is inserted.
        for column in objects {
            let values: Vec<Py<PyAny>> = self
                .chunks
                .iter()
                .flat_map(|chunk| chunk.column(column))
                .map(|value| to_python(py, value.as_ref()))
                .collect::<PyResult<_>>()?;
            let series = pandas.getattr("Series")?.call((values,), Some(&object))?;
            frame.call_method1("insert", (column, self.schema.field(column).name(), series))?;
        }

        Ok(frame)
    }
}

/// Returns whether pandas has a column type for the values of a column with the given Arrow
/// field.
///
/// The cells of a column of IRIs are the IRIs' texts, which pandas treats as strings.
/// pandas has no column type for a date or a time alone.
fn native_in_pandas(field: &Field) -> bool {
    let native = matches!(
        field.data_type(),
        DataType::Boolean
            | DataType::Int64
            | DataType::Float32
            | DataType::Float64
            | DataType::Utf8
            | DataType::Timestamp(..)
    );

    native && matches!(field.extension_type_name(), None | Some(IRI_TAG))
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
    let rows = PredicateRows::read(py, engine, sources, predicate)?;
    let columns: Vec<usize> = (0..rows.forms.len()).collect();
    rows.stream(&columns)
}
