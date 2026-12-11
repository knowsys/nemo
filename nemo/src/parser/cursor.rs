//! The parser's state, a cursor over the token buffer,
//! and the basic operations that the grammar uses to read the buffer.

use std::{borrow::Cow, cell::OnceCell};

use nemo_physical::{
    diagnostics::{Diagnostic, Location},
    value::Iri,
};

use crate::{
    codes,
    diagnostics::ParseError,
    model::{SourceId, Span, Statement, Term},
    parser::lexer::{self, Token, TokenKind},
};

/// Returns a diagnostic of parsing `source` in which every label has the line and column
/// at which its span starts, as its location without a name.
///
/// `lines` must be the [line starts](Span::line_starts) of `source`.
fn located(diagnostic: Diagnostic, source: &str, lines: &[usize]) -> Diagnostic {
    diagnostic.with_locations(|span| {
        let (line, column) = span.line_column_in(source, lines);
        Some(Location {
            source: None,
            line,
            column,
        })
    })
}

/// The state of a parser over one token buffer.
///
/// The functions of the grammar are its methods, spread over the modules of the parser.
pub(super) struct Parser<'a> {
    /// The source text that the spans of the tokens point into.
    source: &'a str,
    /// The token buffer, ending with [TokenKind::End].
    tokens: Vec<Token>,
    /// The index of the next token in the buffer.
    position: usize,
    /// The diagnostics reported so far.
    diagnostics: Vec<Diagnostic>,
    /// The current nesting depth of terms.
    depth: usize,
    /// How many `@module` blocks the parser is inside.
    blocks: usize,
    /// The name of the end of the token buffer in messages, such as `the end of the input`.
    end: &'static str,
    /// The [line starts](Span::line_starts) of the source text,
    /// which are computed when a statement does not parse.
    lines: OnceCell<Vec<usize>>,
}

/// The deepest nesting of terms that the parser accepts.
///
/// The term parser is recursive,
/// so deeper nesting is reported as an error instead of overflowing the stack.
pub(super) const MAX_NESTING: usize = 128;

/// The deepest nesting of `@module` blocks that the parser accepts.
///
/// A block is parsed recursively, as a term is.
pub(super) const MAX_BLOCK_NESTING: usize = 64;

impl<'a> Parser<'a> {
    /// Creates a parser over a token buffer, starting at the given nesting depth.
    ///
    /// `end` is the name of the buffer's end in messages.
    fn over(source: &'a str, tokens: Vec<Token>, depth: usize, end: &'static str) -> Self {
        Self {
            source,
            tokens,
            position: 0,
            diagnostics: Vec::new(),
            depth,
            blocks: 0,
            end,
            lines: OnceCell::new(),
        }
    }

    /// Tokenizes a whole source text and creates a parser over its tokens,
    /// keeping the diagnostics of the lexer.
    fn new(source: &'a str, file: SourceId) -> Self {
        let (tokens, diagnostics) = lexer::tokenize(source, file);

        Self {
            diagnostics,
            ..Self::over(source, tokens, 0, "the end of the input")
        }
    }

    /// Parses one item with `parse`, and requires the item to span the whole token buffer.
    ///
    /// `(tokens, diagnostics)` is the output of the lexer.
    /// If the lexer reported a diagnostic, the first one is returned as the error.
    /// `depth` is the nesting depth to start at, and `end` is the name of the buffer's end
    /// in messages.
    fn whole<T>(
        source: &'a str,
        (tokens, diagnostics): (Vec<Token>, Vec<Diagnostic>),
        depth: usize,
        end: &'static str,
        parse: impl FnOnce(&mut Self) -> Result<T, Diagnostic>,
    ) -> Result<T, Diagnostic> {
        if let Some(problem) = diagnostics.into_iter().next() {
            return Err(problem);
        }

        let mut parser = Self::over(source, tokens, depth, end);
        let parsed = parse(&mut parser)?;
        if !parser.at(&TokenKind::End) {
            return Err(parser.unexpected(end));
        }

        Ok(parsed)
    }

    /// Parses the statements of a whole source text.
    ///
    /// A statement that does not parse becomes a diagnostic,
    /// and parsing resumes after it (see [statements_until](Self::statements_until)).
    pub(super) fn program(source: &'a str, file: SourceId) -> (Vec<Statement>, Vec<Diagnostic>) {
        let mut parser = Self::new(source, file);
        let statements = parser.statements_until(&TokenKind::End);

        if parser.diagnostics.is_empty() {
            return (statements, parser.diagnostics);
        }

        let lines = parser
            .lines
            .take()
            .unwrap_or_else(|| Span::line_starts(source));
        let diagnostics = parser
            .diagnostics
            .into_iter()
            .map(|diagnostic| located(diagnostic, source, &lines))
            .collect();
        (statements, diagnostics)
    }

    /// Parses statements up to the next token of kind `end`, which is left unconsumed,
    /// or up to the end of the input.
    ///
    /// A statement that does not parse becomes a diagnostic,
    /// and parsing resumes where the next statement begins (see [recover](Self::recover)).
    /// If that is at or before the token at which the statement failed,
    /// the diagnostic is that of [the statement alone](Self::problem_alone),
    /// so that it lies in the statement, and not in the one after it.
    /// A statement that fails only because it reaches a token that the lexer rejected
    /// adds no diagnostic, since the lexer has already reported one.
    pub(super) fn statements_until(&mut self, end: &TokenKind) -> Vec<Statement> {
        let mut statements = Vec::new();
        while !self.at(end) && !self.at(&TokenKind::End) {
            let begin = self.position;
            match self.statement() {
                Ok(statement) => statements.push(statement),
                Err(diagnostic) => {
                    let repeats_lexer =
                        self.at(&TokenKind::Error) && diagnostic.code() == codes::EXPECTED;
                    let alone = if self.recover(begin) {
                        self.problem_alone(begin)
                    } else {
                        None
                    };
                    match alone {
                        Some(problem) => self.diagnostics.push(problem),
                        None if repeats_lexer => {}
                        None => self.diagnostics.push(diagnostic),
                    }
                }
            }
        }

        statements
    }

    /// Returns the problem of the statement whose tokens are those from `begin` up to the
    /// current position, where the next statement begins.
    ///
    /// The statement is parsed again without the tokens after it,
    /// so the problem says what the statement lacks where it ends.
    fn problem_alone(&self, begin: usize) -> Option<Diagnostic> {
        let last = self.tokens[self.position - 1].span;
        let mut tokens = self.tokens[begin..self.position].to_vec();
        tokens.push(Token {
            kind: TokenKind::End,
            span: Span {
                start: last.end,
                ..last
            },
        });

        Self::over(self.source, tokens, self.depth, "the next statement")
            .statement()
            .err()
    }

    /// Runs `parse` inside one more `@module` block,
    /// or returns an error at `start` if that would nest blocks deeper than
    /// [MAX_BLOCK_NESTING].
    pub(super) fn inside_block<T>(
        &mut self,
        start: Span,
        parse: impl FnOnce(&mut Self) -> T,
    ) -> Result<T, Diagnostic> {
        if self.blocks >= MAX_BLOCK_NESTING {
            return Err(ParseError::BlocksTooDeep {
                limit: MAX_BLOCK_NESTING,
            }
            .at(Some(start)));
        }

        self.blocks += 1;
        let parsed = parse(self);
        self.blocks -= 1;
        Ok(parsed)
    }

    /// Adds a diagnostic about a part that the parser reads anyway,
    /// such as a `.` after a block.
    pub(super) fn report(&mut self, diagnostic: Diagnostic) {
        self.diagnostics.push(diagnostic);
    }

    /// Parses one component with `parse`, and requires it to span the whole input.
    ///
    /// The spans of the component and of the error have the source id 0.
    pub(super) fn component<T>(
        source: &str,
        parse: impl FnOnce(&mut Parser<'_>) -> Result<T, Diagnostic>,
    ) -> Result<T, Diagnostic> {
        Parser::whole(
            source,
            lexer::tokenize(source, SourceId::new(0)),
            0,
            "the end of the input",
            parse,
        )
        .map_err(|problem| located(problem, source, &Span::line_starts(source)))
    }

    /// Parses the term that `span` covers in the source text,
    /// such as an expression inside a format string.
    ///
    /// The nesting depth continues from the current one,
    /// so format strings nested in format strings meet the same [MAX_NESTING] limit
    /// as any other term.
    pub(super) fn embedded(&self, span: Span) -> Result<Term, Diagnostic> {
        let slice = &self.source[span.start as usize..span.end as usize];

        Parser::whole(
            self.source,
            lexer::tokenize_embedded(slice, span.file, span.start as usize),
            self.depth,
            "the end of the embedded expression",
            Self::term,
        )
    }

    /// Runs `parse` one level of nesting deeper,
    /// or returns an error if that level would exceed [MAX_NESTING].
    ///
    /// Every recursive step of the term parser must go through this function,
    /// so that the limit holds.
    pub(super) fn nested<T>(
        &mut self,
        parse: impl FnOnce(&mut Self) -> Result<T, Diagnostic>,
    ) -> Result<T, Diagnostic> {
        if self.depth >= MAX_NESTING {
            return Err(ParseError::TooDeep { limit: MAX_NESTING }.at(Some(self.peek_span())));
        }

        self.depth += 1;
        let parsed = parse(self);
        self.depth -= 1;
        parsed
    }

    /// Returns the token `n` places after the next one,
    /// or the final [End](TokenKind::End) token if the buffer ends before it.
    pub(super) fn lookahead(&self, n: usize) -> &Token {
        &self.tokens[(self.position + n).min(self.tokens.len() - 1)]
    }

    /// Returns the next token's kind.
    pub(super) fn peek(&self) -> &TokenKind {
        &self.lookahead(0).kind
    }

    /// Returns the kind of the token after the next one.
    pub(super) fn peek_second(&self) -> &TokenKind {
        &self.lookahead(1).kind
    }

    /// Returns the next token's span.
    pub(super) fn peek_span(&self) -> Span {
        self.lookahead(0).span
    }

    /// Returns the span of the most recently consumed token,
    /// or of the first token if none has been consumed.
    pub(super) fn previous_span(&self) -> Span {
        self.tokens[self.position.saturating_sub(1)].span
    }

    /// Returns whether the next token has the given kind.
    pub(super) fn at(&self, kind: &TokenKind) -> bool {
        self.peek() == kind
    }

    /// Returns whether the next token is the given bare name.
    ///
    /// The grammar's contextual keywords, such as the `per` of an aggregate,
    /// are bare names that it recognizes only in certain positions.
    pub(super) fn at_word(&self, word: &str) -> bool {
        self.at(&TokenKind::Ident) && self.text(self.lookahead(0)) == word
    }

    /// Consumes and returns the next token.
    ///
    /// At the final [End](TokenKind::End) token, the position stays where it is.
    pub(super) fn advance(&mut self) -> Token {
        let token = self.tokens[self.position].clone();
        if self.position + 1 < self.tokens.len() {
            self.position += 1;
        }

        token
    }

    /// Consumes and returns the next token if it has the given kind.
    pub(super) fn eat(&mut self, kind: &TokenKind) -> Option<Token> {
        self.at(kind).then(|| self.advance())
    }

    /// Consumes and returns the next token,
    /// or returns an error if it does not have the given kind.
    ///
    /// `what` describes the expected token in the error.
    pub(super) fn expect(&mut self, kind: &TokenKind, what: &str) -> Result<Token, Diagnostic> {
        self.eat(kind).ok_or_else(|| self.unexpected(what))
    }

    /// Consumes the next token, or returns an error if it is not the given bare name.
    ///
    /// `what` describes the expected token in the error if the next token is not a bare name,
    /// and `error` builds the error if it is a different name.
    pub(super) fn expect_word(
        &mut self,
        word: &str,
        what: &str,
        error: impl FnOnce() -> ParseError,
    ) -> Result<(), Diagnostic> {
        let token = self.expect(&TokenKind::Ident, what)?;
        if self.text(&token) != word {
            return Err(error().at(Some(token.span)));
        }

        Ok(())
    }

    /// Returns the source text of a token without its first `front` and its last `back` bytes.
    fn slice(&self, token: &Token, front: usize, back: usize) -> &'a str {
        &self.source[token.span.start as usize + front..token.span.end as usize - back]
    }

    /// Returns the source text of a token.
    pub(super) fn text(&self, token: &Token) -> &'a str {
        self.slice(token, 0, 0)
    }

    /// Returns the source text a span covers.
    pub(super) fn span_text(&self, span: Span) -> &'a str {
        &self.source[span.start as usize..span.end as usize]
    }

    /// Returns the source text of a token without its first character,
    /// such as the `?` of a variable or the `@` of a directive.
    pub(super) fn marked_text(&self, token: &Token) -> &'a str {
        self.slice(token, 1, 0)
    }

    /// Returns the IRI of an IRI token,
    /// which is its text without the angle brackets and with its escapes decoded.
    pub(super) fn iri_text(&self, token: &Token) -> Cow<'a, str> {
        Iri::unescape(self.slice(token, 1, 1))
    }

    /// Returns the label of a blank node token, without its `_:`.
    pub(super) fn blank_label(&self, token: &Token) -> &'a str {
        self.slice(token, 2, 0)
    }

    /// Returns whether two spans touch without any characters between them.
    pub(super) fn adjacent(left: Span, right: Span) -> bool {
        left.end == right.start
    }

    /// Returns the span from the start of `start` to the end of the last consumed token.
    pub(super) fn span_from(&self, start: Span) -> Span {
        let end = self.tokens[self.position.saturating_sub(1)].span.end;

        Span {
            file: start.file,
            start: start.start,
            end,
        }
    }

    /// Returns the error that the next token is not the `expected` one.
    ///
    /// The error describes a string or a format string by its kind,
    /// and quotes any other token only as far as [excerpt] does.
    /// A token can span many lines or megabytes, and a message is one line.
    pub(super) fn unexpected(&self, expected: &str) -> Diagnostic {
        let token = &self.tokens[self.position];
        let found = match &token.kind {
            TokenKind::End => String::from(self.end),
            TokenKind::String(_) => String::from("a string"),
            TokenKind::FString(_) => String::from("a format string"),
            _ => format!("`{}`", excerpt(self.text(token))),
        };

        ParseError::Expected {
            expected: expected.to_owned(),
            found,
        }
        .at(Some(token.span))
    }

    /// Moves to where the next statement begins, after the statement that began at the token
    /// `begin` failed at the current position.
    ///
    /// The broken statement ends with the next ` .`,
    /// or before the next token that [begins a statement](Self::begins_statement),
    /// so that a statement without its ` .` does not take the statement after it along.
    /// If the broken statement was read into a line that begins a statement,
    /// as `p(?x) :- q(?x),` reads the head of a rule on the next line as its own,
    /// parsing resumes at the start of that line, before the current position.
    ///
    /// Inside a `@module` block, the broken statement also ends before a `}` that closes the
    /// block, so that the block's other statements are parsed.
    /// The `}` of a map or of options that the broken statement opened does not close the
    /// block.
    /// A `@module` that does not parse ends [with its block](Self::block_end),
    /// whose statements are not those of the file.
    ///
    /// Returns whether the next statement begins at or before the token at which the broken
    /// one failed, so that this token is not part of the broken statement.
    fn recover(&mut self, begin: usize) -> bool {
        let failure = self.position;
        if let Some(end) = self.block_end(begin) {
            self.position = end;
            return false;
        }

        let indentation = self.indentation(begin);
        let line_start = (begin + 1..=failure)
            .rev()
            .find(|&index| self.starts_line(index));
        if let Some(start) = line_start
            && self.begins_statement(start, indentation)
        {
            self.position = start;
            return true;
        }

        let mut braces = self.tokens[begin..failure]
            .iter()
            .fold(0usize, |open, token| match token.kind {
                TokenKind::BraceOpen => open + 1,
                TokenKind::BraceClose => open.saturating_sub(1),
                _ => open,
            });
        loop {
            match self.peek() {
                TokenKind::End => return false,
                TokenKind::Dot => {
                    self.advance();
                    return false;
                }
                _ if self.position > begin && self.begins_statement(self.position, indentation) => {
                    return self.position == failure;
                }
                TokenKind::BraceOpen => braces += 1,
                TokenKind::BraceClose if braces == 0 && self.blocks > 0 => return false,
                TokenKind::BraceClose => braces = braces.saturating_sub(1),
                _ => {}
            }

            self.advance();
        }
    }

    /// Returns the position after the block of a `@module` that begins at the token `begin`
    /// and did not parse, if the `{` of the block is on the line of the `@module`.
    ///
    /// The block ends with the `}` that closes its `{`, or with the input.
    fn block_end(&self, begin: usize) -> Option<usize> {
        let module = &self.tokens[begin];
        if module.kind != TokenKind::At || self.marked_text(module) != "module" {
            return None;
        }

        let line = self.line(module.span.start);
        let open = (begin + 1..self.tokens.len())
            .take_while(|&index| self.line(self.tokens[index].span.start) == line)
            .find(|&index| self.tokens[index].kind == TokenKind::BraceOpen)?;

        let mut braces = 0usize;
        for (index, token) in self.tokens.iter().enumerate().skip(open) {
            match token.kind {
                TokenKind::BraceOpen => braces += 1,
                TokenKind::BraceClose if braces == 1 => return Some(index + 1),
                TokenKind::BraceClose => braces -= 1,
                _ => {}
            }
        }

        Some(self.tokens.len() - 1)
    }

    /// Returns whether a statement begins at the token at `index`,
    /// as far as that can be told after a statement on a line indented by `indentation`
    /// did not parse.
    ///
    /// The name of a directive and the `#[` of an attribute only ever begin a statement.
    /// A name begins one if it is the first token on its line, and the line is not indented
    /// deeper than `indentation`.
    /// A statement that continues on further lines usually has them indented deeper.
    fn begins_statement(&self, index: usize, indentation: usize) -> bool {
        match self.tokens[index].kind {
            TokenKind::At | TokenKind::AttributeOpen => true,
            TokenKind::Ident | TokenKind::Iri | TokenKind::Colon => {
                self.starts_line(index) && self.indentation(index) <= indentation
            }
            _ => false,
        }
    }

    /// Returns the [line starts](Span::line_starts) of the source text.
    fn line_starts(&self) -> &[usize] {
        self.lines.get_or_init(|| Span::line_starts(self.source))
    }

    /// Returns the index of the line of the source text that contains the byte at `offset`.
    fn line(&self, offset: u32) -> usize {
        self.line_starts()
            .partition_point(|&start| start <= offset as usize)
            - 1
    }

    /// Returns whether the token at `index` is the first one on its line.
    fn starts_line(&self, index: usize) -> bool {
        index.checked_sub(1).is_none_or(|previous| {
            self.line(self.tokens[previous].span.end) < self.line(self.tokens[index].span.start)
        })
    }

    /// Returns the number of spaces and tabs at the start of the line on which the token at
    /// `index` begins.
    fn indentation(&self, index: usize) -> usize {
        let start = self.line_starts()[self.line(self.tokens[index].span.start)];
        self.source.as_bytes()[start..]
            .iter()
            .take_while(|byte| matches!(byte, b' ' | b'\t'))
            .count()
    }
}

/// The maximum number of characters of a token that a message quotes.
const EXCERPT: usize = 40;

/// Returns the part of a token's text that a message quotes.
///
/// This is the first line of the text, cut at [EXCERPT] characters,
/// with an ellipsis if anything is left out.
pub(super) fn excerpt(text: &str) -> String {
    let line = text.lines().next().unwrap_or("");
    match line.char_indices().nth(EXCERPT) {
        Some((cut, _)) => format!("{}…", &line[..cut]),
        None if line.len() < text.len() => format!("{line}…"),
        None => line.to_owned(),
    }
}
