//! Type definitions, the declarations of the columns of predicates,
//! and the type expressions that they contain.

use std::fmt::{self, Display, Formatter};

use crate::model::{Identifier, Span, fmt_list, span_ignoring_eq};

/// The base types of type expressions, each written as a keyword such as `int`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BaseType {
    /// Any value.
    Any,
    /// A plain string.
    String,
    /// A language-tagged string.
    LanguageString,
    /// An IRI.
    Iri,
    /// An integer of any size, from the value space of `xsd:integer`.
    Int,
    /// A 64-bit floating point number.
    Double,
    /// A 32-bit floating point number.
    Float,
    /// A decimal number, integers included.
    Decimal,
    /// Any number: an integer, a decimal, a float or a double.
    Number,
    /// An instant, given by a date and a time of day.
    DateTime,
    /// A calendar day.
    Date,
    /// A time of day.
    Time,
    /// Any duration: one without months, one with months but no seconds, or one with both.
    Duration,
    /// A duration without months.
    DayTimeDuration,
    /// A duration with months but no seconds.
    YearMonthDuration,
    /// A boolean.
    Bool,
    /// A null: a value that an existential rule invented, or a blank node read from RDF.
    Null,
    /// Any tuple, of any shape.
    Tuple,
    /// Any map, of any shape.
    Map,
}

/// Implements [BaseType::ALL], [BaseType::name] and [BaseType::from_name] from one table of
/// names, so that the three cannot disagree.
macro_rules! base_type_names {
    ($($variant:ident => $name:literal,)+) => {
        impl BaseType {
            /// Every base type.
            pub const ALL: [Self; [$($name),+].len()] = [$(BaseType::$variant,)+];

            /// Returns the type's name in declarations.
            pub fn name(&self) -> &'static str {
                match self {
                    $(BaseType::$variant => $name,)+
                }
            }

            /// Returns the base type that a keyword names, or `None` for any other name.
            pub fn from_name(name: &str) -> Option<Self> {
                match name {
                    $($name => Some(BaseType::$variant),)+
                    _ => None,
                }
            }
        }
    };
}

base_type_names! {
    Any => "any",
    String => "string",
    LanguageString => "langstring",
    Iri => "iri",
    Int => "int",
    Double => "double",
    Float => "float",
    Decimal => "decimal",
    Number => "number",
    DateTime => "datetime",
    Date => "date",
    Time => "time",
    Duration => "duration",
    DayTimeDuration => "daytimeduration",
    YearMonthDuration => "yearmonthduration",
    Bool => "bool",
    Null => "null",
    Tuple => "tuple",
    Map => "map",
}

impl Display for BaseType {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// What a tuple or map type says about the label of its values.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TypeLabel {
    /// No label, as in `(int, int)` or `{ host: string }`.
    Unlabeled,
    /// Any label or none, as in `_(int, int)` or `_{ host: string }`.
    Anonymous,
    /// Exactly this label, as in `point(int, int)` or `point{ x: int }`.
    Named(Identifier),
}

impl TypeLabel {
    /// Writes the label that a tuple or map type is written with, if there is one.
    fn fmt_prefix(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TypeLabel::Unlabeled => Ok(()),
            TypeLabel::Anonymous => f.write_str("_"),
            TypeLabel::Named(name) => write!(f, "{name}"),
        }
    }
}

/// A type expression, which is written like the values that it describes.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TypeExpression {
    /// A base type like `string`.
    Base(BaseType),
    /// A type that a `@type` directive defines, referred to by its type name.
    Named(Identifier),
    /// A tuple type like `(string, int)`, `point(double, double)` or `_(int, int)`.
    Tuple {
        /// What the type says about the label.
        label: TypeLabel,
        /// The types of the elements.
        fields: Vec<TypeExpression>,
    },
    /// A map type like `{ host: string, port: int }`, with or without a label.
    Map {
        /// What the type says about the label.
        label: TypeLabel,
        /// The fields, each the name of a key with the type of its value.
        ///
        /// A key is a constant, which `@base` and `@prefix` resolve like a key in a map value.
        fields: Vec<(Identifier, TypeExpression)>,
    },
    /// A union type like `iri | null`, which has the values of all its members.
    ///
    /// A union has at least two members.
    Union(Vec<TypeExpression>),
}

impl Display for TypeExpression {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            TypeExpression::Base(base) => write!(f, "{base}"),
            TypeExpression::Named(name) => write!(f, "{name}"),
            TypeExpression::Tuple { label, fields } => {
                label.fmt_prefix(f)?;
                f.write_str("(")?;
                fmt_list(f, fields)?;
                f.write_str(")")
            }
            TypeExpression::Map { label, fields } => {
                label.fmt_prefix(f)?;
                f.write_str("{ ")?;
                for (index, (name, field)) in fields.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }

                    write!(f, "{name}: {field}")?;
                }

                f.write_str(" }")
            }
            TypeExpression::Union(members) => {
                for (index, member) in members.iter().enumerate() {
                    if index > 0 {
                        f.write_str(" | ")?;
                    }

                    write!(f, "{member}")?;
                }

                Ok(())
            }
        }
    }
}

/// A column declaration, which is a type with an optional name, such as `name: string`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ArgumentDeclaration {
    /// The column's name, if declared.
    pub name: Option<String>,
    /// The column's type.
    pub datatype: TypeExpression,
}

impl Display for ArgumentDeclaration {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        if let Some(name) = &self.name {
            write!(f, "{name}: ")?;
        }

        write!(f, "{}", self.datatype)
    }
}

/// A type definition, such as `@type list = nil() | cons(int, list) .`.
///
/// It gives a type name to the values of a type expression.
/// Only the type analysis reads the type name: no value changes,
/// a value without a type name may stand where the type name is expected,
/// and a value that a rule uses under two different type names is an error.
#[derive(Debug, Clone)]
pub struct TypeDirective {
    /// The type name that the directive defines.
    pub name: Identifier,
    /// The type expression of the defined type.
    pub definition: TypeExpression,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(TypeDirective: name, definition);

impl Display for TypeDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "@type {} = {} .", self.name, self.definition)
    }
}

/// A predicate declaration, such as `@declare person(name: string, birth: datetime) .`.
///
/// In a module, a declaration of an input declares it as an `@input` with columns does
/// (see [InputDirective](crate::model::InputDirective)).
#[derive(Debug, Clone)]
pub struct DeclareDirective {
    /// The declared predicate.
    pub predicate: Identifier,
    /// The columns, which fix the arity.
    pub columns: Vec<ArgumentDeclaration>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(DeclareDirective: predicate, columns);

impl Display for DeclareDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "@declare {}(", self.predicate)?;
        fmt_list(f, &self.columns)?;
        f.write_str(") .")
    }
}
