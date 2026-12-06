//! `@module` blocks, which define modules inside a file.

use std::fmt::{self, Display, Formatter};

use crate::model::{Span, Statement, span_ignoring_eq};

/// A `@module` block, such as `@module tc { @input edge . … }`,
/// which defines a module inside a file.
///
/// A file is a module, and its blocks are modules inside it:
/// the block `tc` of the file `graph.rls` is the module `graph::tc`,
/// and a block inside that block is `graph::tc::name`.
/// A block adds nothing to a program until a `@use` names it.
///
/// A block sees no predicate and no parameter of the file or block around it,
/// only its `@prefix` and `@base` declarations,
/// which the block's own declarations replace.
#[derive(Debug, Clone)]
pub struct ModuleBlock {
    /// The module's name.
    pub name: String,
    /// The statements of the module, in source order.
    pub statements: Vec<Statement>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(ModuleBlock: name, statements);

impl ModuleBlock {
    /// Writes the block, with its closing `}` after `indent`
    /// and its statements one level deeper.
    ///
    /// Only the start of each statement is indented:
    /// a line break inside a statement lies inside a string,
    /// whose text an indentation would change.
    /// The attributes of a rule end with line breaks of their own,
    /// so each is indented as a line.
    fn write_indented(&self, f: &mut Formatter<'_>, indent: &str) -> fmt::Result {
        write!(f, "@module {} {{", self.name)?;
        if self.statements.is_empty() {
            return f.write_str("}");
        }

        let inner = format!("{indent}    ");
        for statement in &self.statements {
            f.write_str("\n")?;
            match statement {
                Statement::Module(block) => {
                    f.write_str(&inner)?;
                    block.write_indented(f, &inner)?;
                }
                Statement::Rule(rule) => {
                    for attribute in &rule.attributes {
                        writeln!(f, "{inner}{attribute}")?;
                    }

                    f.write_str(&inner)?;
                    rule.fmt_without_attributes(f)?;
                }
                other => write!(f, "{inner}{other}")?,
            }
        }

        write!(f, "\n{indent}}}")
    }
}

impl Display for ModuleBlock {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.write_indented(f, "")
    }
}
