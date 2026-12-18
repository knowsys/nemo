//! Lexing string literals and format strings, whose bodies are read the same way.
//!
//! A literal that opens with one quote ends on its line,
//! and one that opens with three quotes may span lines.
//! Everything inside a literal that ends on its line is on that line too,
//! also a literal with three quotes inside an expression of a format string.

use nemo_physical::value::{Escape, NameKind};

use crate::{
    diagnostics::ParseError,
    model::Span,
    parser::{
        cursor::MAX_NESTING,
        lexer::{FStringPart, Lexer, TokenKind},
    },
};

/// The result of one step through the body of a literal.
enum LiteralStep {
    /// Content, which was added to the text.
    Content,
    /// The closing quotes, which were consumed.
    Closed,
    /// The end of the input, before any closing quotes.
    Unterminated,
}

impl Lexer<'_> {
    /// Returns whether the literal is multiline, which means that it opens with three quotes
    /// and closes with three quotes.
    ///
    /// A literal that is not multiline ends on its line.
    /// The current position must be after the literal's first quote.
    /// If two more quotes follow, they are consumed.
    fn opens_multiline(&mut self) -> bool {
        let multiline = self.peek() == Some(b'"') && self.peek_at(1) == Some(b'"');
        if multiline {
            self.position += 2;
        }

        multiline
    }

    /// Runs `read` on the body of a literal whose opening quotes are consumed.
    ///
    /// For a literal that is not multiline, the input ends where the line does.
    fn within_literal<T>(&mut self, multiline: bool, read: impl FnOnce(&mut Self) -> T) -> T {
        let outer = self.limit;
        if !multiline {
            self.limit = self.line_end();
        }

        let result = read(self);
        self.limit = outer;
        result
    }

    /// Returns the position at which the current line ends, before its `\n` or `\r\n`,
    /// or the position at which the input ends if no line break comes before it.
    fn line_end(&self) -> usize {
        let rest = self
            .bytes
            .get(self.position..self.limit)
            .unwrap_or_default();
        let Some(length) = rest.iter().position(|&byte| byte == b'\n') else {
            return self.limit;
        };

        let end = self.position + length;
        if rest[..length].last() == Some(&b'\r') {
            end - 1
        } else {
            end
        }
    }

    /// Records that the literal that starts at `start` is not closed,
    /// and emits an error token from `start` to the current position.
    ///
    /// A literal that ends before the input does ends with its line,
    /// and its problem has a hint on how to write a literal that spans lines.
    fn unterminated(&mut self, start: usize, kind: ParseError) {
        let span = self.span(start);
        let problem = kind.at(Some(span));
        let problem = if self.position < self.bytes.len() {
            problem.with_hint(
                "close it on its line, or write `\"\"\"` at both ends to let it span lines",
            )
        } else {
            problem
        };
        self.reject(span, problem);
    }

    /// Returns whether the quote at the current position closes a multiline literal,
    /// which it does if two more quotes follow it.
    fn closes_multiline(&self) -> bool {
        self.peek_at(1) == Some(b'"') && self.peek_at(2) == Some(b'"')
    }

    /// Consumes the escape sequence whose backslash is at the current position,
    /// and adds the character that it stands for to `text`.
    ///
    /// [Escape::in_string] decodes the escape.
    /// A backslash that does not start an escape it decodes is kept in the text,
    /// since the text may be interpreted later, for example as a regular expression,
    /// where the backslash matters.
    fn escape(&mut self, text: &mut String) {
        self.position += 1;
        match Escape::in_string(&self.source[self.position..]) {
            Some(escape) => {
                text.push(escape.character);
                self.position += escape.length;
            }
            None => text.push('\\'),
        }
    }

    /// Takes one step through the body of a string or format string,
    /// and adds what it reads to `text`.
    ///
    /// A step reads a character, an escape, a quote inside a multiline literal,
    /// or the closing quotes.
    /// A `\r` before `\n` is dropped, so that a line break in a literal is `\n`
    /// however the file encodes line breaks.
    fn literal_step(&mut self, multiline: bool, text: &mut String) -> LiteralStep {
        let Some(byte) = self.peek() else {
            return LiteralStep::Unterminated;
        };

        match byte {
            b'"' if multiline && !self.closes_multiline() => {
                text.push('"');
                self.position += 1;
            }
            b'"' => {
                self.position += if multiline { 3 } else { 1 };
                return LiteralStep::Closed;
            }
            b'\r' if self.peek_at(1) == Some(b'\n') => self.position += 1,
            b'\\' => self.escape(text),
            _ => {
                let character = self.character();
                text.push(character);
            }
        }

        LiteralStep::Content
    }

    /// Consumes a string literal that starts at `start`, decodes its escapes,
    /// and emits its token.
    ///
    /// Three quotes open a multiline literal, which closes with three quotes.
    pub(super) fn string(&mut self, start: usize) {
        self.position += 1;
        let multiline = self.opens_multiline();
        let value = self.within_literal(multiline, |lexer| {
            let mut value = String::new();
            loop {
                match lexer.literal_step(multiline, &mut value) {
                    LiteralStep::Content => {}
                    LiteralStep::Closed => return Some(value),
                    LiteralStep::Unterminated => return None,
                }
            }
        });

        match value {
            Some(value) => self.push(TokenKind::String(value), start),
            None => self.unterminated(start, ParseError::UnterminatedString),
        }
    }

    /// Consumes a format string whose `f` is at `start` and whose opening quote is at the
    /// current position, and emits its token.
    ///
    /// The text parts are read as in a string literal, and `{{` and `}}` stand for braces.
    /// `{…}` encloses an embedded expression, whose span becomes a part,
    /// and braces inside the expression nest.
    /// A stray `}` is reported at its position.
    /// The format string then still extends to its closing quotes, but becomes an error token.
    pub(super) fn format_string(&mut self, start: usize) {
        self.position += 1;
        let multiline = self.opens_multiline();
        self.within_literal(multiline, |lexer| {
            lexer.format_string_body(start, multiline)
        });
    }

    /// Consumes the body of the format string that starts at `start`, through its closing
    /// quotes, and emits its token.
    fn format_string_body(&mut self, start: usize, multiline: bool) {
        let mut parts = Vec::new();
        let mut text = String::new();

        // Whether a stray `}` was reported, which makes the literal an error token.
        let mut stray = false;
        loop {
            match self.peek() {
                Some(b'{') if self.peek_at(1) == Some(b'{') => {
                    text.push('{');
                    self.position += 2;
                }
                Some(b'}') if self.peek_at(1) == Some(b'}') => {
                    text.push('}');
                    self.position += 2;
                }
                Some(b'{') => {
                    let Some(region) = self.embedded_expression(start) else {
                        return;
                    };
                    if !text.is_empty() {
                        parts.push(FStringPart::Text(std::mem::take(&mut text)));
                    }

                    parts.push(FStringPart::Expression(region));
                }
                Some(b'}') => {
                    let brace = self.position;
                    self.position += 1;
                    let span = self.span(brace);
                    self.diagnostics.push(ParseError::StrayBrace.at(Some(span)));
                    stray = true;
                }
                _ => match self.literal_step(multiline, &mut text) {
                    LiteralStep::Content => {}
                    LiteralStep::Closed if stray => {
                        self.push(TokenKind::Error, start);
                        return;
                    }
                    LiteralStep::Closed => {
                        if !text.is_empty() {
                            parts.push(FStringPart::Text(text));
                        }

                        self.push(TokenKind::FString(parts), start);
                        return;
                    }
                    LiteralStep::Unterminated => {
                        self.unterminated(start, ParseError::UnterminatedFormatString);
                        return;
                    }
                },
            }
        }
    }

    /// Consumes an embedded expression, from its opening brace at the current position
    /// through its closing brace, and returns the span between the braces.
    ///
    /// Braces inside the expression nest, and braces inside its string literals are skipped.
    /// Returns `None` if the input ends inside the expression,
    /// and reports an unterminated format string that starts at `start`.
    ///
    /// Returns `None` as well if [MAX_NESTING] other expressions enclose this one,
    /// and reports that at its brace.
    /// The rest of the input then belongs to the error token that starts at `start`,
    /// since where the format string ends is not known.
    fn embedded_expression(&mut self, start: usize) -> Option<Span> {
        if self.embedding >= MAX_NESTING {
            let brace = self.position;
            self.position += 1;
            let span = self.span(brace);
            self.diagnostics
                .push(ParseError::TooDeep { limit: MAX_NESTING }.at(Some(span)));
            self.position = self.bytes.len();
            self.push(TokenKind::Error, start);
            return None;
        }

        self.embedding += 1;
        let region = self.embedded_region(start);
        self.embedding -= 1;
        region
    }

    /// Consumes the expression of [embedded_expression](Self::embedded_expression),
    /// without counting its nesting.
    fn embedded_region(&mut self, start: usize) -> Option<Span> {
        self.position += 1;
        let expression = self.position;
        let mut depth = 1usize;
        loop {
            match self.peek() {
                None => {
                    self.unterminated(start, ParseError::UnterminatedFormatString);
                    return None;
                }

                // A brace inside a string literal of the expression closes nothing.
                // A quote directly after an `f` that does not end a longer name
                // opens a format string.
                Some(b'"') => {
                    let format = self.position > expression
                        && self.bytes[self.position - 1] == b'f'
                        && !self.source[expression..self.position - 1]
                            .chars()
                            .next_back()
                            .is_some_and(NameKind::continues);
                    if !self.skip_literal(start, format) {
                        return None;
                    }

                    continue;
                }
                Some(b'{') => depth += 1,
                Some(b'}') => {
                    depth -= 1;
                    if depth == 0 {
                        break;
                    }
                }
                _ => {}
            }

            self.position += 1;
        }

        let region = self.span(expression);
        self.position += 1;
        Some(region)
    }

    /// Consumes a string literal or format string inside an embedded expression,
    /// from its opening quote through its closing quotes.
    ///
    /// `format` says whether it is a format string,
    /// whose own embedded expressions are then consumed too.
    /// Returns `false` if the input ends inside the literal,
    /// and reports an unterminated format string that starts at `start`.
    fn skip_literal(&mut self, start: usize, format: bool) -> bool {
        self.position += 1;
        let multiline = self.opens_multiline();
        self.within_literal(multiline, |lexer| {
            lexer.skip_literal_body(start, format, multiline)
        })
    }

    /// Consumes the body of the literal of [skip_literal](Self::skip_literal),
    /// through its closing quotes.
    fn skip_literal_body(&mut self, start: usize, format: bool, multiline: bool) -> bool {
        let mut text = String::new();
        loop {
            if format && self.peek() == Some(b'{') {
                if self.peek_at(1) == Some(b'{') {
                    self.position += 2;
                } else if self.embedded_expression(start).is_none() {
                    return false;
                }

                continue;
            }

            match self.literal_step(multiline, &mut text) {
                LiteralStep::Content => {}
                LiteralStep::Closed => return true,
                LiteralStep::Unterminated => {
                    self.unterminated(start, ParseError::UnterminatedFormatString);
                    return false;
                }
            }
        }
    }
}
