//! Terms, the arguments of atoms, facts and other terms.

mod aggregate;
mod documentation;
mod operation;
mod variable;

pub use self::{
    aggregate::{Aggregate, AggregateKind},
    documentation::BuiltinDocumentation,
    operation::{Operation, Operator},
    variable::{Variable, VariableKind},
};

use std::fmt::{self, Display, Formatter};

use nemo_physical::value::{Decimal, Number, ValueRef};

use crate::model::{Identifier, Span, TypeExpression, fmt_list, span_ignoring_eq};

/// The kinds of [Term]s, with their contents.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TermKind {
    /// A variable.
    Variable(Variable),
    /// A constant, which is a bare name, an IRI, a prefixed name or a module-qualified name.
    Constant(Identifier),
    /// A blank node `_:label`, which is a null local to the program.
    ///
    /// [Setting](crate::engine::Engine::set_program) a program creates one null per label,
    /// so two mentions of `_:a` in a program name the same unknown value,
    /// and `_:a` in another program names a different one.
    BlankNode(String),
    /// A plain string.
    String(String),
    /// A language-tagged string like `"hello"@en`.
    LanguageString {
        /// The text.
        text: String,
        /// The language tag, without the `@`.
        language: String,
    },
    /// A boolean.
    Boolean(bool),
    /// A number like `42`, `1.5`, `2.5f` or `2.5e3`.
    Number(Number),
    /// A literal with an explicit datatype, like `"P1Y"^^xsd:duration`.
    RdfLiteral {
        /// The lexical form.
        lexical: String,
        /// The datatype's name.
        datatype: Identifier,
    },
    /// An uninterpreted function term like `pair(?x, ?y)`.
    Function {
        /// The function's name.
        name: Identifier,
        /// The argument terms.
        arguments: Vec<Term>,
        /// The names of the arguments, one per argument,
        /// if the term is written with named arguments, as in `person(name: ?n)`.
        ///
        /// Only an atom may have named arguments.
        /// A function term that has them is rejected when the program is
        /// [set](crate::engine::Engine::set_program).
        labels: Option<Vec<String>>,
    },
    /// A tuple like `(1, 2)`.
    Tuple(Vec<Term>),
    /// A type, written as in a declaration.
    ///
    /// It is the second argument of `isType` and `asType`, and stands nowhere else.
    Type(TypeExpression),
    /// A map like `{a: 1, b: 2}`, with an optional label, as in `point{x: 1}`.
    ///
    /// The label must directly precede the brace,
    /// since a name followed by a space and a brace, like `csv { … }`,
    /// starts the options of a directive.
    Map {
        /// The map's label, if it has one.
        label: Option<Identifier>,
        /// The key-value pairs, in the order in which they are written.
        pairs: Vec<(Term, Term)>,
    },
    /// An application of a builtin operator.
    Operation(Operation),
    /// An aggregate, like `#sum(?v)`.
    Aggregate(Aggregate),
}

/// A term, which is the content of one argument position
/// in an atom, a fact or an enclosing term.
#[derive(Debug, Clone)]
pub struct Term {
    /// The kind of the term, with its content.
    pub kind: TermKind,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(Term: kind);

impl Term {
    /// Creates a term without a source position.
    pub fn new(kind: TermKind) -> Self {
        Self { kind, span: None }
    }

    /// Creates a variable term.
    pub fn variable(variable: Variable) -> Self {
        Self::new(TermKind::Variable(variable))
    }

    /// Creates an integer term.
    pub fn integer(value: i64) -> Self {
        Self::new(TermKind::Number(Number::Decimal(Decimal::from(value))))
    }

    /// Creates a plain string term.
    pub fn string(value: impl Into<String>) -> Self {
        Self::new(TermKind::String(value.into()))
    }

    /// Creates a constant term with a bare name.
    pub fn constant(name: impl Into<String>) -> Self {
        Self::new(TermKind::Constant(Identifier::bare(name)))
    }
}

impl From<TermKind> for Term {
    fn from(kind: TermKind) -> Self {
        Self::new(kind)
    }
}

/// Writes a pair of a map or of a `#map`, as `key: value`.
///
/// A key is written in parentheses where its end and the `:` would read as one name:
/// a prefixed name with an empty local name, as `ex:`, a literal whose datatype is a bare name,
/// as `"5"^^meters`, and an infix operation, which may end in either, as `?x + a`.
/// A comparison as the value is written in parentheses too, since a pair takes none without them.
pub(crate) fn fmt_pair(f: &mut Formatter<'_>, key: &Term, value: &Term) -> fmt::Result {
    let empty_local =
        |name: &Identifier| matches!(name, Identifier::Prefixed { name, .. } if name.is_empty());
    let enclosed_key = match &key.kind {
        TermKind::Operation(operation) => operation.is_infix(),
        TermKind::Constant(name) => empty_local(name),
        TermKind::RdfLiteral { datatype, .. } => {
            matches!(datatype, Identifier::Bare(_)) || empty_local(datatype)
        }
        _ => false,
    };
    let enclosed_value = matches!(
        &value.kind,
        TermKind::Operation(operation)
            if operation.is_infix() && operation.operator.precedence() == Some(3)
    );

    if enclosed_key {
        write!(f, "({key}): ")?;
    } else {
        write!(f, "{key}: ")?;
    }
    if enclosed_value {
        write!(f, "({value})")
    } else {
        write!(f, "{value}")
    }
}

/// Writes a list of arguments, each preceded by its label if `labels` gives one.
///
/// A list built in code may have fewer labels than terms,
/// and the terms beyond the labels are written without one.
pub(crate) fn fmt_labeled(
    f: &mut Formatter<'_>,
    terms: &[Term],
    labels: Option<&[String]>,
) -> fmt::Result {
    for (index, term) in terms.iter().enumerate() {
        if index > 0 {
            f.write_str(", ")?;
        }
        if let Some(label) = labels.and_then(|labels| labels.get(index)) {
            write!(f, "{label}: ")?;
        }

        write!(f, "{term}")?;
    }

    Ok(())
}

impl Display for Term {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match &self.kind {
            TermKind::Variable(variable) => write!(f, "{variable}"),
            TermKind::Constant(name) => write!(f, "{}", name.as_constant()),
            TermKind::BlankNode(label) => write!(f, "_:{label}"),
            TermKind::String(string) => fmt_string(f, string),
            TermKind::LanguageString { text, language } => {
                fmt_string(f, text)?;
                write!(f, "@{language}")
            }
            TermKind::Boolean(value) => write!(f, "{value}"),
            // A number is written in the term syntax of its value:
            // a float with its suffix,
            // and a value without the form of a number literal as a typed literal.
            TermKind::Number(number) => write!(f, "{}", ValueRef::Number(number.as_ref())),
            TermKind::RdfLiteral { lexical, datatype } => {
                fmt_string(f, lexical)?;
                write!(f, "^^{datatype}")
            }
            TermKind::Function {
                name,
                arguments,
                labels,
            } => {
                write!(f, "{name}(")?;
                fmt_labeled(f, arguments, labels.as_deref())?;
                f.write_str(")")
            }
            TermKind::Tuple(terms) => {
                f.write_str("(")?;
                fmt_list(f, terms)?;
                if terms.len() == 1 {
                    f.write_str(",")?;
                }

                f.write_str(")")
            }
            TermKind::Map { label, pairs } => {
                if let Some(label) = label {
                    write!(f, "{label}")?;
                }

                f.write_str("{")?;
                for (index, (key, value)) in pairs.iter().enumerate() {
                    if index > 0 {
                        f.write_str(", ")?;
                    }

                    fmt_pair(f, key, value)?;
                }

                f.write_str("}")
            }
            TermKind::Type(datatype) => write!(f, "{datatype}"),
            TermKind::Operation(operation) => write!(f, "{operation}"),
            TermKind::Aggregate(aggregate) => write!(f, "{aggregate}"),
        }
    }
}

/// Writes a string in quotes, with its backslashes, quotes and carriage returns escaped.
///
/// A string with a line break is written between `"""`, with its lines as they are,
/// since a string with one quote at each end ends on its line.
fn fmt_string(f: &mut Formatter<'_>, string: &str) -> fmt::Result {
    let quotes = if string.contains('\n') {
        "\"\"\""
    } else {
        "\""
    };
    let escaped = string
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\r', "\\r");
    write!(f, "{quotes}{escaped}{quotes}")
}
