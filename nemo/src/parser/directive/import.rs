//! Parsing import and export directives,
//! which share the specification of a predicate, a format and options.

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::ParseError,
    model::{
        Atom, DirectiveOption, ExportDirective, Identifier, ImportDirective, Keyword, Literal,
        Operation, OptionValue, Span, Term, TermKind, VariableKind,
    },
    parser::{
        cursor::{Parser, excerpt},
        lexer::{Token, TokenKind},
    },
};

/// The parsed parts of an import or export specification.
struct Specification {
    /// The predicate.
    predicate: Identifier,
    /// The variables that an import names its columns by, or empty if it names none.
    variables: Vec<String>,
    /// The format.
    format: Identifier,
    /// The options.
    options: Vec<DirectiveOption>,
    /// The guards, which bind variables that the option values may use.
    guards: Vec<(String, Term)>,
    /// An import's binding atoms, if it has a `where` clause.
    bindings: Vec<Atom>,
    /// An import's conditions, if it has a `where` clause.
    conditions: Vec<Operation>,
}

impl Parser<'_> {
    /// Parses `@import predicate from format { … }`, with its guards
    /// and its `where` clause.
    pub(super) fn import_directive(&mut self) -> Result<ImportDirective, Diagnostic> {
        let specification = self.specification("from", true)?;

        Ok(ImportDirective {
            predicate: specification.predicate,
            variables: specification.variables,
            format: specification.format,
            options: specification.options,
            guards: specification.guards,
            bindings: specification.bindings,
            conditions: specification.conditions,
            checked_only: Vec::new(),
            span: None,
        })
    }

    /// Parses `@export predicate to format { … }`, with its guards.
    pub(super) fn export_directive(&mut self) -> Result<ExportDirective, Diagnostic> {
        let specification = self.specification("to", false)?;

        Ok(ExportDirective {
            predicate: specification.predicate,
            format: specification.format,
            options: specification.options,
            guards: specification.guards,
            span: None,
        })
    }

    /// Parses an import or export specification,
    /// such as `predicate from format { key: value, … }`.
    ///
    /// `connective` is the word before the format,
    /// which is `from` for an import and `to` for an export.
    /// It is a keyword only in this position.
    /// `bindable` says whether the specification may name its columns after the predicate
    /// and end in a `where` clause, as an import may.
    fn specification(
        &mut self,
        connective: &str,
        bindable: bool,
    ) -> Result<Specification, Diagnostic> {
        let predicate = self.identifier()?;
        let mut variables = Vec::new();
        if bindable && self.eat(&TokenKind::ParenOpen).is_some() {
            variables = self.separated(|parser| {
                parser.expect_variable(VariableKind::Universal, "a column variable like `?x`")
            })?;
            self.expect(&TokenKind::ParenClose, "`)` closing the column variables")?;
        }

        // The rule arrow in place of the connective gets a hint with the word to write.
        let arrow = self.at(&TokenKind::ArrowLeft);
        self.expect_word(
            connective,
            &format!("`{connective}` before the format"),
            || ParseError::ExpectedConnective {
                connective: connective.to_owned(),
            },
        )
        .map_err(|problem| match arrow {
            true => problem.with_hint(format!(
                "write `{connective}` instead of `:-` before the format"
            )),
            false => problem,
        })?;
        let format = self.identifier()?;
        let options = self
            .after(&TokenKind::BraceOpen, |parser| {
                parser.list(
                    &TokenKind::BraceClose,
                    "`}` closing the format options",
                    Self::directive_option,
                )
            })?
            .unwrap_or_default();

        // Guards `, ?x = term` follow the options.
        let mut guards = Vec::new();
        while self.eat(&TokenKind::Comma).is_some() {
            let variable = self.expect_variable(
                VariableKind::Universal,
                "a variable like `?x` to assign after the options",
            )?;
            self.expect(&TokenKind::Equal, "`=` after the variable")?;
            guards.push((variable, self.term()?));
        }

        // The `where` clause contains binding atoms and conditions, as in a rule body.
        // `where` is a keyword only in this position.
        let mut bindings = Vec::new();
        let mut conditions = Vec::new();
        if bindable && self.at_word("where") {
            self.advance();
            for literal in self.separated(Self::literal)? {
                match literal {
                    Literal::Positive(atom) => bindings.push(atom),
                    Literal::Operation(operation) => conditions.push(operation),
                    Literal::Negative(atom) => {
                        return Err(ParseError::NegationInWhere.at(atom.span));
                    }
                }
            }
        }

        Ok(Specification {
            predicate,
            variables,
            format,
            options,
            guards,
            bindings,
            conditions,
        })
    }

    /// Parses one option of a directive, as `resource: "p.csv"`.
    ///
    /// The option's name decides how its value is read:
    /// - The value of `format` and of `on_error` is keywords
    ///   if it is a keyword or keywords in parentheses, and a term otherwise.
    ///   Only the column formats of `format` carry the marker `?`, as in `(int?, string)`.
    /// - A bare key of a map that `http_headers` gives is the header's name, as a string.
    /// - Any other value is a term.
    fn directive_option(&mut self) -> Result<DirectiveOption, Diagnostic> {
        let (name, span) = self.option_name()?;
        let keywords = match name.as_str() {
            "format" => self.keywords(true),
            "on_error" => self.keywords(false),
            _ => None,
        };
        let value = match keywords {
            Some(keywords) => keywords,
            None if name == "http_headers" => OptionValue::Term(self.headers()?),
            None => OptionValue::Term(self.plain_term()?),
        };

        Ok(DirectiveOption { name, value, span })
    }

    /// Parses the name of an option, which is a bare name, and the `:` after it,
    /// and returns the name with its position.
    ///
    /// Any other key is read as a term, so that the error points at all of it.
    fn option_name(&mut self) -> Result<(String, Option<Span>), Diagnostic> {
        const SEPARATOR: &str = "`:` between option key and value";
        if self.is_bare_constant(self.lookahead(0))
            && let Some(name) = self.label()
        {
            return Ok((self.text(&name).to_owned(), Some(name.span)));
        }

        let tight = self.tight_name();
        let key = self.plain_term()?;
        if let TermKind::Constant(Identifier::Bare(name)) = &key.kind {
            self.separator(SEPARATOR, None)?;
            return Ok((name.clone(), key.span));
        }
        // A key such as `limit:10` is most likely an option written without a space.
        if tight.is_some() {
            self.separator(SEPARATOR, tight)?;
        }

        Err(ParseError::Expected {
            expected: String::from("a bare option name"),
            found: format!("`{}`", excerpt(&key.to_string())),
        }
        .at(key.span)
        .with_hint("write the option name bare, as `resource: …`"))
    }

    /// Parses a value of keywords if the next tokens are one,
    /// and returns `None` without consuming anything otherwise.
    ///
    /// A value of keywords is a keyword, as in `int`, or keywords in parentheses,
    /// as in `(int, string)`, and it ends the option.
    /// `markers` says whether a keyword may carry the marker `?`, as in `int?`.
    fn keywords(&mut self, markers: bool) -> Option<OptionValue> {
        let start = self.peek_span();
        let (keywords, length) = if self.at(&TokenKind::ParenOpen) {
            self.parenthesized_keywords(markers)?
        } else {
            let (keyword, length) = self.keyword_at(0, markers)?;
            (vec![keyword], length)
        };
        if !matches!(
            self.lookahead(length).kind,
            TokenKind::Comma | TokenKind::BraceClose
        ) {
            return None;
        }

        for _ in 0..length {
            self.advance();
        }

        Some(OptionValue::Keywords {
            keywords,
            span: Some(self.span_from(start)),
        })
    }

    /// Returns the keywords in parentheses that the next tokens are, as in `(int, string)`,
    /// with the number of these tokens, or `None` if the next tokens are no such keywords.
    ///
    /// As after the element of a tuple, a comma may follow a single keyword, as in `(int,)`.
    fn parenthesized_keywords(&self, markers: bool) -> Option<(Vec<Keyword>, usize)> {
        let mut keywords = Vec::new();
        let mut ahead = 1;
        if self.lookahead(ahead).kind != TokenKind::ParenClose {
            loop {
                let (keyword, length) = self.keyword_at(ahead, markers)?;
                keywords.push(keyword);
                ahead += length;
                if self.lookahead(ahead).kind != TokenKind::Comma {
                    break;
                }

                ahead += 1;
                if keywords.len() == 1 && self.lookahead(ahead).kind == TokenKind::ParenClose {
                    break;
                }
            }
        }

        (self.lookahead(ahead).kind == TokenKind::ParenClose).then_some((keywords, ahead + 1))
    }

    /// Returns the keyword that starts `ahead` tokens after the next one,
    /// with its number of tokens, or `None` if no keyword starts there.
    ///
    /// If `markers` is set, a marker `?` directly after the keyword belongs to it.
    fn keyword_at(&self, ahead: usize, markers: bool) -> Option<(Keyword, usize)> {
        let token = self.lookahead(ahead);
        if !self.is_bare_constant(token) {
            return None;
        }

        let marker = self.lookahead(ahead + 1);
        let marked = markers && marker.kind == TokenKind::MissingMarker;
        let end = if marked { marker.span } else { token.span }.end;
        let keyword = Keyword {
            name: self.text(token).to_owned(),
            marked,
            span: Some(Span { end, ..token.span }),
        };

        Some((keyword, 1 + usize::from(marked)))
    }

    /// Returns whether a token is a bare name that the term parser reads as a constant.
    ///
    /// The other bare names are `_`, the anonymous variable, and the booleans `true` and
    /// `false`.
    fn is_bare_constant(&self, token: &Token) -> bool {
        token.kind == TokenKind::Ident && !matches!(self.text(token), "_" | "true" | "false")
    }

    /// Parses the value of an `http_headers` option.
    ///
    /// A bare key of a map written there, as in `{ Accept: "text/csv" }`,
    /// is the header's name as written, so it is read as a string and not as a name.
    fn headers(&mut self) -> Result<Term, Diagnostic> {
        let start = self.peek_span();
        if self.eat(&TokenKind::BraceOpen).is_none() {
            return self.plain_term();
        }

        self.map(start, None, |parser| {
            if parser.is_bare_constant(parser.lookahead(0)) {
                let name = match parser.label() {
                    Some(name) => Some(name),
                    None if parser.peek_second() == &TokenKind::Equal => {
                        let name = parser.advance();
                        parser.advance();
                        Some(name)
                    }
                    None => None,
                };
                if let Some(name) = name {
                    return Ok(Term {
                        kind: TermKind::String(parser.text(&name).to_owned()),
                        span: Some(name.span),
                    });
                }
            }

            parser.pair_key()
        })
    }
}
