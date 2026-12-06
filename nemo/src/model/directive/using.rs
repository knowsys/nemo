//! The `@use` directive, which uses a module.

use std::fmt::{self, Display, Formatter};

use crate::model::{Identifier, ModuleName, Span, Term, span_ignoring_eq};

/// A use of a module, such as `@use lib::tc { edge: link, $file: "e.csv" } as t .`.
///
/// It makes a copy of the module for the using program, and does three things:
/// - It binds the module's `@input` predicates to predicates of the using program.
/// - It binds the module's `@parameter`s to values.
/// - It makes the module's `@output` predicates available as `alias::name`.
///
/// Bindings are by name, and a leading `$` marks a parameter.
#[derive(Debug, Clone)]
pub struct UseDirective {
    /// The module's name.
    pub module: ModuleName,
    /// The input bindings, each from an input predicate to a predicate of the using program.
    pub bindings: Vec<(Identifier, Identifier)>,
    /// The parameter bindings, each from a parameter's name, without the `$`, to a value.
    pub values: Vec<(String, Term)>,
    /// The alias that qualifies the names of the module's outputs.
    ///
    /// A `@use` written without `as` has the last part of the module name as its alias.
    pub alias: String,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(UseDirective: module, bindings, values, alias);

impl Display for UseDirective {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "@use {}", self.module)?;
        if !self.bindings.is_empty() || !self.values.is_empty() {
            f.write_str(" {")?;
            let mut first = true;
            for (input, actual) in &self.bindings {
                if !first {
                    f.write_str(",")?;
                }

                first = false;
                write!(f, " {input}: {actual}")?;
            }

            for (name, value) in &self.values {
                if !first {
                    f.write_str(",")?;
                }

                first = false;
                write!(f, " ${name}: {value}")?;
            }

            f.write_str(" }")?;
        }

        // Without `as`, a `@use` reads the last part of the module name as the alias.
        if self.module.segments.last() != Some(&self.alias) {
            write!(f, " as {}", self.alias)?;
        }

        f.write_str(" .")
    }
}
