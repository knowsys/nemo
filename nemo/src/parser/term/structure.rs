//! Parsing tuples, maps, and terms in parentheses.

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    model::{Identifier, Span, Term, TermKind, Variable},
    parser::{
        cursor::Parser,
        lexer::{Token, TokenKind},
    },
};

impl Parser<'_> {
    /// Parses the rest of a term in parentheses, after its `(` at `start`.
    ///
    /// `()` is the empty tuple, and a single term in parentheses is that term.
    /// A comma after the first element makes a tuple, so `(1,)` is a tuple of one element.
    pub(super) fn parenthesized(&mut self, start: Span) -> Result<Term, Diagnostic> {
        if self.eat(&TokenKind::ParenClose).is_some() {
            return Ok(self.spanned(start, TermKind::Tuple(Vec::new())));
        }

        let first = self.term()?;
        if self.eat(&TokenKind::ParenClose).is_some() {
            return Ok(first);
        }

        self.expect(&TokenKind::Comma, "`,` or `)` in the parentheses")?;
        let mut elements = vec![first];
        elements.extend(self.list(&TokenKind::ParenClose, "`)` closing the tuple", Self::term)?);
        Ok(self.spanned(start, TermKind::Tuple(elements)))
    }

    /// Parses the rest of a map `{key: value, …}`, after its `{` at `start`.
    ///
    /// `label` is the name directly before the `{`, if there is one,
    /// and `key` parses each key with the `:` after it.
    pub(in crate::parser) fn map(
        &mut self,
        start: Span,
        label: Option<Identifier>,
        mut key: impl FnMut(&mut Self) -> Result<Term, Diagnostic>,
    ) -> Result<Term, Diagnostic> {
        let pairs = self.list(&TokenKind::BraceClose, "`}` closing the map", |parser| {
            let key = key(parser)?;
            let value = parser.plain_term()?;
            Ok((key, value))
        })?;

        Ok(self.spanned(start, TermKind::Map { label, pairs }))
    }

    /// Parses the key of a pair, as of a map, and the `:` after it.
    ///
    /// A name that is a [label](Self::at_label) is the key alone, as in `{a: 1}`.
    /// Any other key is a term without comparisons, as in `{"a": 1}` or `{ex:a: 1}`.
    pub(in crate::parser) fn pair_key(&mut self) -> Result<Term, Diagnostic> {
        if let Some(name) = self.label() {
            return Ok(self.name_term(&name));
        }

        let tight = self.tight_name();
        let key = self.plain_term()?;
        self.separator("`:` between the map key and its value", tight)?;
        Ok(key)
    }

    /// Returns the term that a name alone is:
    /// `_` is the anonymous variable, `true` and `false` are booleans,
    /// and any other name is a constant.
    fn name_term(&self, token: &Token) -> Term {
        let kind = match self.text(token) {
            "_" => TermKind::Variable(Variable::anonymous()),
            "true" => TermKind::Boolean(true),
            "false" => TermKind::Boolean(false),
            name => TermKind::Constant(Identifier::Bare(name.to_owned())),
        };

        Term {
            kind,
            span: Some(token.span),
        }
    }

    /// Returns the prefix and the local name of a prefixed name written without spaces,
    /// as `a:1`, if one is next.
    ///
    /// As a key, such a name probably lacks the space after the `:` that would make the `:`
    /// separate the key from its value.
    pub(in crate::parser) fn tight_name(&self) -> Option<(String, String)> {
        let (name, colon, local) = (self.lookahead(0), self.lookahead(1), self.lookahead(2));
        let tight = name.kind == TokenKind::Ident
            && colon.kind == TokenKind::Colon
            && local.kind == TokenKind::Ident
            && Self::adjacent(name.span, colon.span)
            && Self::adjacent(colon.span, local.span);

        tight.then(|| (self.text(name).to_owned(), self.text(local).to_owned()))
    }

    /// Consumes the `:` between a key and its value,
    /// or returns an error in which `expected` describes it.
    ///
    /// The error hints at the `:` if a `=` stands in its place,
    /// and at a space if the key is the prefixed name `tight` from [tight_name](Self::tight_name).
    pub(in crate::parser) fn separator(
        &mut self,
        expected: &str,
        tight: Option<(String, String)>,
    ) -> Result<(), Diagnostic> {
        if self.eat(&TokenKind::Colon).is_some() {
            return Ok(());
        }

        let mut problem = self.unexpected(expected);
        if self.at(&TokenKind::Equal) {
            problem = problem.with_hint("write `:` instead of `=` between a key and its value");
        } else if let Some((name, value)) = tight {
            problem = problem.with_hint(format!(
                "write `{name}: {value}` with a space, since `{name}:{value}` is a prefixed name"
            ));
        }

        Err(problem)
    }
}
