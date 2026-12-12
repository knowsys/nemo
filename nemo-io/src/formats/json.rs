//! JSON records: a resource is an array of records, or has one record per line,
//! and each record is one row.
//!
//! A [JsonReader] and a [JsonWriter] with the same options are inverses:
//! what one writes, the other reads back as the same rows,
//! up to the names of the nulls that `any` and `nemo` write with their labels.
//! The exceptions are these:
//! - A null written as `null`, in a `json` column or in every column with the marker `?`,
//!   is read back as a new null, so a null that stood in two places is read back as two.
//! - A `skip` column is left out of a written record but expected in a read one,
//!   so records written as arrays with a `skip` column are not read back with the same
//!   formats.
//! - A [Text](crate::value_format::ValueFormat::Text) column only writes.
//!
//! A record is an array with one element per column,
//! or an object whose keys are the names of the columns.
//! In an [Any](crate::value_format::ValueFormat::Any) or a
//! [Json](crate::value_format::ValueFormat::Json) column,
//! a JSON value is read as the value of its own kind:
//!
//! | JSON | value |
//! |---|---|
//! | string | string |
//! | `true`, `false` | boolean |
//! | number without a fraction or an exponent | integer, of any size |
//! | any other number | double |
//! | array | tuple without a label |
//! | object | map without a label, whose keys are strings |
//! | `null`, or an absent key of a record | a null of its own |
//!
//! A `json` column holds only these values: every object is a map, whatever its keys are,
//! and a value of any other kind has no form there.
//! In an `any` column, every other value is an object whose keys start with `@`.
//! Its first key names the value's format, and its value is the bare form as a string:
//! `{"@iri": "http://example.org/a"}`, `{"@decimal": "1.5"}`, `{"@date": "2026-10-18"}`.
//! The other forms are
//! - `{"@null": 5}` for a null, which the label names throughout the document,
//! - `{"@langstring": "hallo", "@language": "de"}` for a language string,
//! - `{"@literal": "5cm", "@datatype": "http://example.org/length"}` for a literal of a
//!   datatype without a format,
//! - `{"@tuple": [1, 2], "@label": "point"}` for a tuple with a label, and
//! - `{"@map": [[1, "one"]], "@label": "names"}` for a map with a label, with a key that is
//!   not a string, or with a string key that starts with `@`. The label is optional there.
//!
//! In a column with any other format, a cell holds the text that the format reads in
//! delimiter-separated values: the content of a string, the spelling of a number as it is
//! written, or `true` or `false`.
//! So `19.99` and `"19.99"` are the same decimal, `"INF"` is a double, and under `string` the
//! number `5` is the string `"5"`.
//! A `langstring` column holds strings such as `"\"hallo\"@de"`, and a `nemo` column strings
//! such as `"<http://example.org/a>"` or `"_:5"`, which names the same null as `{"@null": 5}`.
//! An array or an object makes the row malformed there,
//! and `null` and an absent key are [missing values](crate::value_format::ColumnFormat).
//! Such a column writes the text that its format writes in a cell:
//! `int`, `double`, `decimal`, `number` and `float` as a JSON number where that text is one
//! and as a string otherwise, as `"INF"`, `bool` as `true` or `false`,
//! and every other format as a string, so `nemo` writes the integer 42 as `"42"`.
//!
//! A `text` column writes a boolean, a null, a tuple and a map in JSON's own form,
//! without the labels of tuples and maps and with the text of each key of a map as a string.
//! It writes a number as a JSON number where its text is one,
//! and every other value as a string that holds its lexical form.

pub(crate) mod parse;
mod reader;
pub(crate) mod value;
mod writer;

pub use reader::{JsonReader, JsonReaderOptions};
pub use writer::{JsonSink, JsonWriter, JsonWriterOptions};

#[cfg(test)]
mod tests;
