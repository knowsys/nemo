//! Parquet, the standard columnar file format, read and written through Arrow.
//!
//! Parquet has its own compression, so no stream compression applies.
//!
//! The columns of a file are read by position, or by name if the options name them,
//! and a column of the file that is not named is then not read.
//! A written column has the name that the options give it,
//! or else `column0`, `column1`, … counted over the written columns.
//! Each column is written in the Arrow form that the [arrow](crate::arrow) module describes
//! for its format.
//!
//! In an [Any](crate::value_format::ValueFormat::Any) column,
//! each cell is read as the [arrow](crate::arrow) module describes,
//! and an Arrow null is a null of its own.
//! In a column with any other format, a cell that is an Arrow null is a
//! [missing value](crate::value_format::ColumnFormat),
//! and every other cell is read by the kind of column that the file has:
//! - A text column without a tag of Nemo, which is a tag that starts with `nemo.`,
//!   says only that its cells are text.
//!   The column's format reads each cell as it reads a cell of delimiter-separated values.
//! - A text column tagged `nemo.term` is read by a
//!   [Nemo](crate::value_format::ValueFormat::Nemo) column in the same way.
//! - Any other column says what its values are.
//!   A typed format keeps the value that `any` reads from a cell, if that value is of the
//!   column format's [domains](crate::value_format::ColumnFormat::domains).
//!
//! Any other cell makes its row malformed.
//! So `iri` reads a text column of another tool as IRIs, and `int` reads the text `42` there
//! as an integer.
//! From a column tagged `nemo.any`, `iri` keeps the IRIs, and a string there makes its row
//! malformed, as does every cell of a column tagged `nemo.langstring`.
//! An `int` column holds integers of any width and integral decimals,
//! while under `double` a `Float32` cell makes its row malformed.
//! A [Skip](crate::value_format::ValueFormat::Skip) column is not read, whatever its type.
//!
//! A [ParquetReader] and a [ParquetWriter] with the same options are inverses:
//! what one writes, the other reads back as the same rows,
//! up to the names of the nulls that `any` and `nemo` write with their labels.
//! The exceptions are these:
//! - A null written as an Arrow null, in a column with the marker `?`, is read back as a new
//!   null, so a null that stood in two places is read back as two.
//! - A `skip` column is not written, but a read by position expects it,
//!   so a file written with a `skip` column is read back with the same formats only by name.
//! - A [Text](crate::value_format::ValueFormat::Text) column only writes.

mod reader;
mod writer;

pub use reader::{ParquetReader, ParquetReaderOptions};
pub use writer::{ParquetSink, ParquetWriter, ParquetWriterOptions};

#[cfg(test)]
mod tests;
