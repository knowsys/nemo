//! Rules, the statements that derive new facts.

use std::fmt::{self, Display, Formatter};

use crate::model::{Atom, Attribute, Literal, Span, fmt_list, span_ignoring_eq};

/// A rule, which derives its head atoms whenever all its body literals hold,
/// such as `reach(?x, ?y) :- edge(?x, ?y) .`.
#[derive(Debug, Clone)]
pub struct Rule {
    /// The attributes attached to the rule, like `#[name("reach")]`.
    pub attributes: Vec<Attribute>,
    /// The head, whose atoms the rule derives.
    pub head: Vec<Atom>,
    /// The body, whose literals must all hold.
    pub body: Vec<Literal>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
}

span_ignoring_eq!(Rule: attributes, head, body);

impl Rule {
    /// Creates a rule without attributes or a source position.
    pub fn new(head: Vec<Atom>, body: Vec<Literal>) -> Self {
        Self {
            attributes: Vec::new(),
            head,
            body,
            span: None,
        }
    }

    /// Writes the rule without its attributes, which [Display] writes on lines of their own.
    pub(crate) fn fmt_without_attributes(&self, f: &mut Formatter<'_>) -> fmt::Result {
        fmt_list(f, &self.head)?;
        if !self.body.is_empty() {
            f.write_str(" :- ")?;
            fmt_list(f, &self.body)?;
        }

        f.write_str(" .")
    }
}

impl Display for Rule {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for attribute in &self.attributes {
            writeln!(f, "{attribute}")?;
        }

        self.fmt_without_attributes(f)
    }
}
