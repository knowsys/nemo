//! Import and export directives.
//!
//! Both specify a predicate, a format and its options, and *guards*,
//! which are bindings `, ?x = value` after the options that the option values may use.

use std::{
    fmt::{self, Display, Formatter},
    hash::{Hash, Hasher},
};

use crate::model::{Atom, Identifier, Operation, Span, Term, fmt_list, span_ignoring_eq};

/// One option of an import or export directive, as in `resource: "p.csv"`.
#[derive(Debug, Clone)]
pub struct DirectiveOption {
    /// The option's name, such as `resource`.
    pub name: String,
    /// The option's value.
    pub value: OptionValue,
    /// The position of the name, or `None` for an option built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(DirectiveOption: name, value);

impl DirectiveOption {
    /// Creates an option whose value is a term, without a source position.
    pub fn term(name: impl Into<String>, value: Term) -> Self {
        Self {
            name: name.into(),
            value: OptionValue::Term(value),
            span: None,
        }
    }

    /// Creates an option whose value is keywords, without a source position.
    pub fn keywords(name: impl Into<String>, keywords: Vec<Keyword>) -> Self {
        Self {
            name: name.into(),
            value: OptionValue::Keywords {
                keywords,
                span: None,
            },
            span: None,
        }
    }
}

impl Display for DirectiveOption {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.name, self.value)
    }
}

/// The value of a directive's option.
#[derive(Debug, Clone)]
pub enum OptionValue {
    /// A term, which is evaluated with the directive's guards and the program's parameters.
    Term(Term),
    /// Keywords, which are matched by their spelling:
    /// the column formats of `format`, as in `(int?, string)`, and the mode of `on_error`.
    Keywords {
        /// The keywords in order.
        keywords: Vec<Keyword>,
        /// The position of the value, with its parentheses,
        /// or `None` for a value built programmatically.
        span: Option<Span>,
    },
}

impl OptionValue {
    /// Returns the value's source position.
    pub fn span(&self) -> Option<Span> {
        match self {
            OptionValue::Term(term) => term.span,
            OptionValue::Keywords { span, .. } => *span,
        }
    }

    /// Returns the value's term, or `None` if the value is keywords.
    pub(crate) fn term(&self) -> Option<&Term> {
        match self {
            OptionValue::Term(term) => Some(term),
            OptionValue::Keywords { .. } => None,
        }
    }

    /// Returns the value's keywords, or `None` if the value is a term.
    pub(crate) fn keywords(&self) -> Option<&[Keyword]> {
        match self {
            OptionValue::Term(_) => None,
            OptionValue::Keywords { keywords, .. } => Some(keywords),
        }
    }
}

// Equality and hashing ignore the position, as for every component.
impl PartialEq for OptionValue {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (OptionValue::Term(term), OptionValue::Term(other)) => term == other,
            (
                OptionValue::Keywords { keywords, .. },
                OptionValue::Keywords {
                    keywords: other, ..
                },
            ) => keywords == other,
            _ => false,
        }
    }
}

impl Eq for OptionValue {}

impl Hash for OptionValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            OptionValue::Term(term) => term.hash(state),
            OptionValue::Keywords { keywords, .. } => keywords.hash(state),
        }
    }
}

impl Display for OptionValue {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            OptionValue::Term(term) => write!(f, "{term}"),

            // One keyword is written alone, and any other number of them in parentheses.
            OptionValue::Keywords { keywords, .. } => match keywords.as_slice() {
                [keyword] => write!(f, "{keyword}"),
                _ => {
                    f.write_str("(")?;
                    fmt_list(f, keywords)?;
                    f.write_str(")")
                }
            },
        }
    }
}

/// A keyword in the value of a directive's option, such as `int`, or `int?` with the marker.
#[derive(Debug, Clone)]
pub struct Keyword {
    /// The keyword without its marker.
    pub name: String,
    /// Whether the keyword carries the marker `?`,
    /// with which a column format admits a missing value.
    pub marked: bool,
    /// The position of the keyword and its marker,
    /// or `None` for a keyword built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(Keyword: name, marked);

impl Keyword {
    /// Creates a keyword without the marker and without a source position.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            marked: false,
            span: None,
        }
    }

    /// Returns whether this is the keyword `name` without the marker.
    pub(crate) fn is(&self, name: &str) -> bool {
        !self.marked && self.name == name
    }
}

impl Display for Keyword {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)?;
        if self.marked {
            f.write_str("?")?;
        }

        Ok(())
    }
}

/// Writes a format specification `format { name: value, … }`,
/// followed by the guards `, ?x = value`.
fn fmt_specification(
    f: &mut Formatter<'_>,
    format: &Identifier,
    options: impl IntoIterator<Item = String>,
    guards: &[(String, Term)],
) -> fmt::Result {
    write!(f, "{format} {{")?;
    for (index, option) in options.into_iter().enumerate() {
        if index > 0 {
            f.write_str(",")?;
        }

        write!(f, " {option}")?;
    }

    f.write_str(" }")?;
    for (variable, value) in guards {
        write!(f, ", ?{variable} = {value}")?;
    }

    Ok(())
}

/// An import directive, such as `@import p from csv { resource: "p.csv" } .`.
///
/// In any format, an import may name its columns after the predicate,
/// and keep only the rows for which the conditions of a `where` clause hold, as in
/// `@import age(?who, ?years) from csv { … } where ISINTEGER(?years) .`.
///
/// A SPARQL import may also restrict its rows by atoms over other predicates,
/// which are called *binding atoms*.
/// For example, `@import q(?x, ?y) from sparql { … } where b(?x), c(?y) .`
/// imports the query's solutions for which every atom of the `where` clause holds.
/// These solutions are fetched during reasoning, as the predicates of the `where` clause grow.
#[derive(Debug, Clone)]
pub struct ImportDirective {
    /// The predicate that receives the rows.
    pub predicate: Identifier,
    /// The variables that name the predicate's columns in order, as in `q(?x, ?y)`,
    /// each by its name without the `?`, or empty if the directive names none.
    pub variables: Vec<String>,
    /// The format's name, like `csv`.
    pub format: Identifier,
    /// The format options.
    pub options: Vec<DirectiveOption>,
    /// The guards, which bind variables that the option values may use,
    /// each to one ground value, as in `, ?x = 5`.
    /// Each guard pairs a variable's name, without the `?`, with the value.
    pub guards: Vec<(String, Term)>,
    /// The binding atoms of the `where` clause.
    ///
    /// A row is imported only if every atom holds,
    /// with each variable denoting the column of that name.
    pub bindings: Vec<Atom>,
    /// The conditions of the `where` clause.
    ///
    /// A row is imported only if every condition holds,
    /// with each variable denoting the column of that name.
    pub conditions: Vec<Operation>,
    /// Per column that the import keeps of its source, whether the import only checks it,
    /// or empty if it only checks none.
    ///
    /// The import reads such a column as it reads the others,
    /// so a row that is malformed there is dropped, but does not store it:
    /// its predicate has one argument fewer for each such column.
    /// Only the engine sets it, when it rewrites a program that reads fewer columns than its
    /// imports keep, and no program text can.
    pub(crate) checked_only: Vec<bool>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(
    ImportDirective: predicate,
    variables,
    format,
    options,
    guards,
    bindings,
    conditions,
    checked_only
);

impl ImportDirective {
    /// Creates an import of a predicate from a format with options,
    /// without column names, guards, a `where` clause or a source position.
    pub fn new(
        predicate: impl Into<Identifier>,
        format: impl Into<Identifier>,
        options: Vec<DirectiveOption>,
    ) -> Self {
        Self {
            predicate: predicate.into(),
            variables: Vec::new(),
            format: format.into(),
            options,
            guards: Vec::new(),
            bindings: Vec::new(),
            conditions: Vec::new(),
            checked_only: Vec::new(),
            span: None,
        }
    }

    /// Returns whether the directive restricts its rows by binding atoms.
    pub fn is_bound(&self) -> bool {
        !self.bindings.is_empty()
    }

    /// Returns the value of the option of the given name, or `None` if the directive does not
    /// give it.
    pub(crate) fn option(&self, name: &str) -> Option<&OptionValue> {
        self.options
            .iter()
            .find_map(|option| (option.name == name).then_some(&option.value))
    }
}

/// What happens if a fetch of a remote import fails, as the import's `on_error` option says.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum OnError {
    /// The run fails.
    #[default]
    Fail,
    /// The run keeps the rows that arrived, and warns.
    Warn,
}

impl OnError {
    /// The values that the option accepts, separated by commas.
    pub(crate) const NAMES: &'static str = "fail, warn";

    /// Returns the behavior that an option value names,
    /// or `None` if the value is not one of the keywords `fail` and `warn`.
    pub(crate) fn from_value(value: &OptionValue) -> Option<Self> {
        match value.keywords()? {
            [keyword] if keyword.is("fail") => Some(Self::Fail),
            [keyword] if keyword.is("warn") => Some(Self::Warn),
            _ => None,
        }
    }
}

impl Display for ImportDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "@import {}", self.predicate)?;
        if !self.variables.is_empty() {
            f.write_str("(")?;
            let variables: Vec<String> = self
                .variables
                .iter()
                .map(|variable| format!("?{variable}"))
                .collect();
            fmt_list(f, &variables)?;
            f.write_str(")")?;
        }

        // The columns that the import only checks are written as the option `skip_checked`,
        // which no format takes, as the arguments of the predicate that the import kept them
        // for, counted from 1.
        let checked: Vec<String> = self
            .checked_only
            .iter()
            .enumerate()
            .filter(|(_, checked)| **checked)
            .map(|(column, _)| (column + 1).to_string())
            .collect();
        let options = self.options.iter().map(ToString::to_string).chain(
            (!checked.is_empty()).then(|| format!("skip_checked: ({})", checked.join(", "))),
        );
        f.write_str(" from ")?;
        fmt_specification(f, &self.format, options, &self.guards)?;

        let clause: Vec<String> = self
            .bindings
            .iter()
            .map(ToString::to_string)
            .chain(self.conditions.iter().map(ToString::to_string))
            .collect();
        if !clause.is_empty() {
            f.write_str(" where ")?;
            fmt_list(f, &clause)?;
        }

        f.write_str(" .")
    }
}

/// An export directive, such as `@export p to csv { resource: "p.csv" } .`.
#[derive(Debug, Clone)]
pub struct ExportDirective {
    /// The predicate whose rows are written.
    pub predicate: Identifier,
    /// The format's name, like `csv`.
    pub format: Identifier,
    /// The format options.
    pub options: Vec<DirectiveOption>,
    /// The guards, which bind variables that the option values may use,
    /// each to one ground value, as in `, ?x = 5`.
    /// Each guard pairs a variable's name, without the `?`, with the value.
    pub guards: Vec<(String, Term)>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(ExportDirective: predicate, format, options, guards);

impl Display for ExportDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "@export {} to ", self.predicate)?;
        let options = self.options.iter().map(ToString::to_string);
        fmt_specification(f, &self.format, options, &self.guards)?;
        f.write_str(" .")
    }
}
