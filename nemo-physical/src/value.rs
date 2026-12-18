//! Data values and the operations on them.
//!
//! A data value is a value as users of this crate see it,
//! such as an IRI, a string, a number, a dateTime or a structured value.
//! [DataValue] is the owned form.
//! Its constructors bring each value into canonical form.
//! [ValueRef] is the borrowed view, which is obtained without allocation
//! from an owned value or from the engine's results.
//!
//! Every value belongs to one [domain](ValueDomain).
//!
//! Equality, order and hashing of values follow *term identity*:
//! two values are equal exactly if they are the same term,
//! so `1`, `1.0d` and `"1"` are three distinct values.
//! The order of values under term identity is the *term order*.
//! It orders values of different domains by domain, and values of one domain by value.
//! An owned value and its borrowed view compare, hash and print the same way.
//! XSD's comparison by value, under which `1` and `1.0d` are equal, gives the *value order*.
//! It is computed by [value_eq](ValueRef::value_eq) and [value_cmp](ValueRef::value_cmp).
//!
//! A [Type] is an upper bound on the values that a column or an expression can hold.
//!
//! Values are written in *term syntax*, Nemo's notation for values,
//! by the [Display](std::fmt::Display) of [DataValue] and [ValueRef],
//! and read from it by [ReadValue::from_term_syntax].
//! [ValueRef::term_parts] returns a written value as its [parts](TermPart),
//! with its IRIs in an [IriForm].
//! [NameKind] distinguishes the names that term syntax writes without quotes or brackets,
//! [BUILTIN_NAMES] are the names that it reserves for calls,
//! and [Escape] reads its escape sequences.

pub(crate) mod datatype;
mod domain;
mod error;
mod error_counts;
mod escape;
mod iri;
mod language_string;
mod literal;
mod name;
pub(crate) mod number;
mod owned;
mod read;
mod reference;
mod structure;
pub(crate) mod temporal;
mod term_parts;
mod typing;

pub use domain::ValueDomain;
pub use error::EvaluationError;
pub use error_counts::ErrorCounts;
pub use escape::Escape;
pub use iri::{Iri, IriRef};
pub use language_string::{LanguageString, LanguageStringRef};
pub use literal::{OtherLiteral, OtherLiteralRef};
pub use name::{BUILTIN_NAMES, NameKind, is_builtin_name};
pub use number::{Decimal, DecimalRef, Double, Float, Number, NumberRef};
pub use owned::DataValue;
pub use read::ReadValue;
pub use reference::ValueRef;
pub use structure::{MapRef, MapValue, TupleRef, TupleValue};
pub use temporal::{Date, DateTime, Duration, Time, TimezoneOffset};
pub use term_parts::{IriAbbreviations, IriForm, TermPart, TermPartRole};
pub use typing::{
    DomainSet, LabelBound, MapShape, NameClash, Reference, ReferencedTypes, TupleShape, Type,
    TypeName,
};
