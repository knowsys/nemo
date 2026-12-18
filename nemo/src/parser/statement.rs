//! Parsing statements, and the atoms and literals of facts and rules.

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    diagnostics::ParseError,
    model::{
        Atom, Attribute, Fact, Identifier, Literal, ModuleBlock, Operation, Operator, Rule, Span,
        Statement, Term, TermKind,
    },
    parser::{cursor::Parser, lexer::TokenKind},
};

impl Parser<'_> {
    /// Parses one statement, through its terminating ` .`,
    /// or a `@module` block through its closing `}`.
    ///
    /// A statement is a directive, a rule, a fact or a block.
    /// Attributes may come before a rule, and are an error before anything else.
    pub(super) fn statement(&mut self) -> Result<Statement, Diagnostic> {
        let attributes = self.attributes()?;

        if self.at(&TokenKind::At) {
            if let Some(attribute) = attributes.first() {
                return Err(ParseError::MisplacedAttribute.at(attribute.span));
            }

            if self.marked_text(self.lookahead(0)) == "module" {
                return Ok(Statement::Module(self.module_block()?));
            }

            return Ok(Statement::Directive(self.directive()?));
        }

        let start = self.peek_span();
        let head = self.separated(Self::atom)?;

        if self.eat(&TokenKind::ArrowLeft).is_some() {
            let body = self.separated(Self::literal)?;
            self.expect(&TokenKind::Dot, "`.` at the end of the rule")?;
            return Ok(Statement::Rule(Rule {
                attributes,
                head,
                body,
                span: Some(self.span_from(start)),
            }));
        }

        if let Some(attribute) = attributes.first() {
            return Err(ParseError::MisplacedAttribute.at(attribute.span));
        }

        let [atom] = <[Atom; 1]>::try_from(head)
            .map_err(|_| ParseError::FactWithSeveralHeads.at(Some(self.span_from(start))))?;
        self.expect(&TokenKind::Dot, "`.` at the end of the fact")?;

        Ok(Statement::Fact(Fact {
            predicate: atom.predicate,
            terms: atom.terms,
            labels: atom.labels,
            span: Some(self.span_from(start)),
        }))
    }

    /// Parses a `@module` block, `@module name { … }`, from its `@module`.
    ///
    /// The statements inside are parsed as those of a file are:
    /// one that does not parse is reported, and parsing goes on after it.
    /// A block without its `}` is reported, and holds the statements up to the end of the
    /// input.
    /// A `.` after the `}` is reported and skipped.
    fn module_block(&mut self) -> Result<ModuleBlock, Diagnostic> {
        let start = self.peek_span();
        self.advance();
        // A module name begins with its `super` steps, so no module can be named `super`.
        if self.at_word("super") {
            return Err(self.unexpected("the module's name"));
        }
        let name = self.name("the module's name")?;
        self.expect(&TokenKind::BraceOpen, "`{` opening the module")?;
        let statements = self.inside_block(start, |parser| {
            parser.statements_until(&TokenKind::BraceClose)
        })?;

        let closed = self.eat(&TokenKind::BraceClose).is_some();
        let span = self.span_from(start);
        if !closed {
            let problem = self
                .unexpected("`}` closing the module")
                .with_label(start, "the module begins here");
            self.report(problem);
        } else if let Some(dot) = self.eat(&TokenKind::Dot) {
            self.report(ParseError::DotAfterBlock.at(Some(dot.span)));
        }

        Ok(ModuleBlock {
            name,
            statements,
            span: Some(span),
        })
    }

    /// Parses the attributes `#[name(…)]` before a statement, if there are any.
    fn attributes(&mut self) -> Result<Vec<Attribute>, Diagnostic> {
        let mut attributes = Vec::new();
        while self.at(&TokenKind::AttributeOpen) {
            let start = self.peek_span();
            self.advance();
            let name = self.identifier()?;
            let arguments = self
                .after(&TokenKind::ParenOpen, |parser| {
                    parser.list(
                        &TokenKind::ParenClose,
                        "`,` or `)` after the argument",
                        Self::term,
                    )
                })?
                .unwrap_or_default();
            self.expect(&TokenKind::BracketClose, "`]` closing the attribute")?;
            attributes.push(Attribute {
                name,
                arguments,
                span: Some(self.span_from(start)),
            });
        }

        Ok(attributes)
    }

    /// Parses an atom, such as `parent(?x, ?y)`.
    pub(super) fn atom(&mut self) -> Result<Atom, Diagnostic> {
        if self.at(&TokenKind::Tilde) || self.negation_word().is_some() {
            return Err(ParseError::ExpectedAtom
                .at(Some(self.peek_span()))
                .with_hint("only a rule's body can negate an atom"));
        }

        let start = self.peek_span();
        let term = self.term()?;
        self.atom_from(term, start)
    }

    /// Parses one literal of a rule's body, which is an atom, an operation, such as `?x > 1`,
    /// or either of them negated with `~`, `not` or `NOT`.
    pub(super) fn literal(&mut self) -> Result<Literal, Diagnostic> {
        let start = self.peek_span();
        if self.eat(&TokenKind::Tilde).is_some() {
            return self.negation(start);
        }

        if let Some(exact) = self
            .negation_word()
            .map(|word| matches!(word, "not" | "NOT"))
        {
            if !exact {
                return Err(ParseError::ExpectedAtom
                    .at(Some(self.peek_span()))
                    .with_hint("write `not` or `NOT` to negate"));
            }

            self.advance();
            return self.negation(start);
        }

        let term = self.term()?;
        match term.kind {
            TermKind::Operation(operation) => Ok(Literal::Operation(operation)),
            _ => Ok(Literal::Positive(self.atom_from(term, start)?)),
        }
    }

    /// Returns the word `not` in the case it is written in, if it is next and negates what
    /// follows it.
    ///
    /// The word negates where a term follows it, as in `not p(?x)` or `not (?x = ?y)`.
    /// Before a `(` that touches it, it is a predicate, or the builtin `NOT`; before an
    /// operator, as in `not = ?x`, it is a constant; and before a `:` that touches it,
    /// it is a prefix.
    fn negation_word(&self) -> Option<&str> {
        let (word, next) = (self.lookahead(0), self.lookahead(1));
        let text = self.text(word);
        let negates = word.kind == TokenKind::Ident
            && text.eq_ignore_ascii_case("not")
            && match next.kind {
                TokenKind::Ident
                | TokenKind::Iri
                | TokenKind::BlankNode
                | TokenKind::Variable(_)
                | TokenKind::Number
                | TokenKind::String(_)
                | TokenKind::FString(_) => true,
                TokenKind::Colon | TokenKind::ParenOpen => !Self::adjacent(word.span, next.span),
                _ => false,
            };

        negates.then_some(text)
    }

    /// Parses what follows a negation that starts at `start`.
    ///
    /// A negated atom is a negative literal, and any other negated term is a call of
    /// the builtin `NOT`, as in `not ?x = ?y`. A bare name is read as an atom without
    /// its parentheses, so that the error points them out.
    fn negation(&mut self, start: Span) -> Result<Literal, Diagnostic> {
        let negated = self.peek_span();
        let term = self.term()?;
        if let TermKind::Function { .. } | TermKind::Constant(Identifier::Bare(_)) = term.kind {
            return Ok(Literal::Negative(self.atom_from(term, negated)?));
        }

        Ok(Literal::Operation(Operation {
            operator: Operator::Not,
            arguments: vec![term],
            span: Some(self.span_from(start)),
        }))
    }

    /// Converts a parsed term into an atom, or returns an error if the term is not an atom.
    ///
    /// An atom is parsed as a term first, since it looks like a function term.
    /// `start` is the span of the term's first token.
    fn atom_from(&self, term: Term, start: Span) -> Result<Atom, Diagnostic> {
        match term.kind {
            TermKind::Function {
                name,
                arguments,
                labels,
            } => Ok(Atom {
                predicate: name,
                terms: arguments,
                labels,
                span: Some(self.span_from(start)),
            }),
            TermKind::Operation(operation) => {
                let span = self.span_from(start);
                let written = self.span_text(start);

                // Builtin names are reserved, so a predicate with the name of a builtin
                // is parsed as a call of the builtin. The error points that out.
                if Operator::from_name(written) == Some(operation.operator) {
                    return Err(ParseError::ExpectedAtom
                        .diagnostic()
                        .with_label(
                            span,
                            format!("`{written}` is a builtin, so this is a call, not an atom"),
                        )
                        .with_hint("rename the predicate, since builtin names are reserved"));
                }

                Err(ParseError::ExpectedAtom
                    .diagnostic()
                    .with_label(span, "this is an expression, not an atom"))
            }

            // A name alone is a constant, and an atom without terms is written with
            // empty parentheses.
            TermKind::Constant(Identifier::Bare(name)) => Err(ParseError::ExpectedAtom
                .at(Some(self.span_from(start)))
                .with_hint(format!("write `{name}()` for an atom without terms"))),
            _ => Err(ParseError::ExpectedAtom.at(Some(self.span_from(start)))),
        }
    }
}
