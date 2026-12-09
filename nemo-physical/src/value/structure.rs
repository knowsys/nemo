//! Structured values: tuples and maps of data values, which may have a label.

mod map;
mod tuple;

pub use map::{MapRef, MapValue};
pub use tuple::{TupleRef, TupleValue};
