//! The lexer, which turns source text into a buffer of tokens.

mod literal;
mod number;
mod token;

pub use self::token::{FStringPart, Token, TokenKind};

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{Iri, NameKind},
};

use crate::{
    diagnostics::ParseError,
    model::{SourceId, Span, VariableKind},
};

/// Tokenizes a whole source text.
///
/// Each lexical problem becomes a diagnostic and an [Error](TokenKind::Error) token,
/// so every byte of the input other than whitespace, comments and a leading byte order mark
/// belongs to a token.
/// The buffer ends with an [End](TokenKind::End) token.
/// A text too long for 32-bit spans becomes one diagnostic and only the [End](TokenKind::End)
/// token.
pub(super) fn tokenize(source: &str, file: SourceId) -> (Vec<Token>, Vec<Diagnostic>) {
    Lexer::new(source, file, 0).run()
}

/// Tokenizes an expression embedded in a format string, as [tokenize] does,
/// except that `%` does not start a comment, which would hide the rest of the expression.
///
/// The expression is a slice of a larger source text.
/// `offset` is the position of the slice in the larger text, and the spans of the tokens
/// are shifted by it.
pub(super) fn tokenize_embedded(
    source: &str,
    file: SourceId,
    offset: usize,
) -> (Vec<Token>, Vec<Diagnostic>) {
    Lexer {
        line_comments: false,
        ..Lexer::new(source, file, offset)
    }
    .run()
}

/// The state of the lexer over one source text.
struct Lexer<'a> {
    /// The source text.
    source: &'a str,
    /// The bytes of the source text, which the lexer inspects one at a time.
    bytes: &'a [u8],
    /// The id of the text that the spans point into.
    file: SourceId,
    /// The position of `source` within the text that `file` identifies.
    offset: usize,
    /// The position of the next byte to read in `source`.
    position: usize,
    /// The position at which the input ends for what is being read: the end of `source`,
    /// or the end of the line inside a string that cannot span lines.
    limit: usize,
    /// The tokens emitted so far.
    tokens: Vec<Token>,
    /// The diagnostics reported so far.
    diagnostics: Vec<Diagnostic>,
    /// Whether `%` starts a comment that ends with the line.
    line_comments: bool,
    /// The number of embedded expressions of format strings around the current position.
    embedding: usize,
    /// The index of the token of the last local name that a `:` separated from its prefix.
    local_name: Option<usize>,
}

impl<'a> Lexer<'a> {
    /// Creates a lexer for a text at `offset` in the text that `file` identifies.
    fn new(source: &'a str, file: SourceId, offset: usize) -> Self {
        Self {
            source,
            bytes: source.as_bytes(),
            file,
            offset,
            position: 0,
            limit: source.len(),
            tokens: Vec::new(),
            diagnostics: Vec::new(),
            line_comments: true,
            embedding: 0,
            local_name: None,
        }
    }

    /// Runs the lexer to the end of the input.
    fn run(mut self) -> (Vec<Token>, Vec<Diagnostic>) {
        // Spans store 32-bit offsets. A text that reaches beyond them is rejected as a whole,
        // so that no span points to a wrong location.
        if !addressable(self.offset, self.source.len()) {
            self.diagnostics.push(ParseError::TextTooLarge.diagnostic());
            self.push(TokenKind::End, 0);
            return (self.tokens, self.diagnostics);
        }

        // Many files written on Windows start with a UTF-8 byte order mark.
        // At the very start of a text, it marks the encoding and is not content.
        if self.offset == 0 && self.source.starts_with('\u{feff}') {
            self.position = '\u{feff}'.len_utf8();
        }

        loop {
            self.skip_trivia();
            let start = self.position;
            let Some(byte) = self.peek() else {
                self.push(TokenKind::End, start);
                return (self.tokens, self.diagnostics);
            };

            self.token(byte, start);
        }
    }

    /// Lexes the token that starts with `byte`, at the position `start`.
    fn token(&mut self, byte: u8, start: usize) {
        match byte {
            b'(' => self.single(TokenKind::ParenOpen),
            b')' => self.single(TokenKind::ParenClose),
            b'{' => self.single(TokenKind::BraceOpen),
            b'}' => self.single(TokenKind::BraceClose),
            b'[' => self.single(TokenKind::BracketOpen),
            b']' => self.single(TokenKind::BracketClose),
            b',' => self.single(TokenKind::Comma),
            b'.' => self.single(TokenKind::Dot),
            b'~' => self.single(TokenKind::Tilde),
            b'|' => self.single(TokenKind::Bar),
            b'+' => self.single(TokenKind::Plus),
            b'*' => self.single(TokenKind::Star),
            b'/' => self.single(TokenKind::Slash),
            b'=' => {
                self.position += 1;
                self.either(b'=', TokenKind::ValueEqual, TokenKind::Equal, start);
            }
            b'-' => {
                self.position += 1;
                self.either(b'>', TokenKind::ArrowRight, TokenKind::Minus, start);
            }
            b'>' => {
                self.position += 1;
                self.either(b'=', TokenKind::GreaterEq, TokenKind::Greater, start);
            }
            b':' => self.colon(start),
            b'!' => self.bang(start),
            // A `?` directly after a name, without a name of its own,
            // marks a column format that admits a missing value, as in `int?`.
            b'?' if self.follows_name(start)
                && NameKind::Marked.length(&self.source[start + 1..]) == 0 =>
            {
                self.single(TokenKind::MissingMarker);
            }
            b'?' => {
                self.position += 1;
                self.marked_name(TokenKind::Variable(VariableKind::Universal), start);
            }
            b'$' => {
                self.position += 1;
                self.marked_name(TokenKind::Variable(VariableKind::Global), start);
            }
            b'@' => self.at_sign(start),
            b'#' => {
                self.position += 1;
                if self.eat_byte(b'[') {
                    self.push(TokenKind::AttributeOpen, start);
                } else {
                    self.marked_name(TokenKind::Hash, start);
                }
            }
            b'^' => {
                self.position += 1;
                if self.eat_byte(b'^') {
                    self.push(TokenKind::Carets, start);
                } else {
                    // After a string, the writer most likely meant the `^^` of a datatype,
                    // and elsewhere a power.
                    let hint = if self.previous_is_string() {
                        "write `^^` to give a literal its datatype"
                    } else {
                        "write a power as `POW(base, exponent)`"
                    };
                    let span = self.span(start);
                    self.reject(span, ParseError::LoneCaret.at(Some(span)).with_hint(hint));
                }
            }
            b'<' => self.less_or_iri(start),
            b'"' => self.string(start),
            byte if byte.is_ascii_digit() => self.number(start),
            // `f"…"` opens a format string, never a name.
            b'f' if self.peek_at(1) == Some(b'"') => {
                self.position += 1;
                self.format_string(start);
            }

            // `_:label` is a blank node, whose label is a local name.
            // Otherwise, `_` starts a bare name, such as `_name` or `_` alone.
            // The parser makes a lone `_` an anonymous variable.
            b'_' if self.peek_at(1) == Some(b':')
                && NameKind::Local.length(&self.source[start + 2..]) > 0 =>
            {
                self.position += 2;
                self.take_name(NameKind::Local);
                self.push(TokenKind::BlankNode, start);
            }
            _ if self.take_name(NameKind::Bare) => self.push(TokenKind::Ident, start),
            _ => {
                let character = self.character();
                self.error(start, ParseError::UnexpectedCharacter { character });
            }
        }
    }

    /// Lexes the token that starts with `:`, which is `::`, `:-` or a colon alone.
    ///
    /// A colon alone separates a prefix from a local name
    /// if it directly follows a bare name, as in `ex:a`, or where a term starts,
    /// as for the empty prefix in `:a`.
    /// The local name directly after such a colon is lexed as one name token,
    /// so that `wd:42` and `ex:v1.2` are prefixed names.
    /// Any other colon separates a label or a key from its value:
    /// a colon after a space, as in `age :30`, after a term, as in `"a":1`,
    /// and after a prefixed or qualified name, as in `ex:a:1`.
    fn colon(&mut self, start: usize) {
        let separates_prefix = match self.tokens.last() {
            None => true,
            Some(token) if token.kind == TokenKind::Ident => {
                token.span.end as usize == self.offset + start && !self.ends_longer_name()
            }
            Some(_) => !self.follows_term(),
        };
        self.position += 1;
        let kind = if self.eat_byte(b':') {
            TokenKind::DoubleColon
        } else if self.eat_byte(b'-') {
            TokenKind::ArrowLeft
        } else {
            TokenKind::Colon
        };
        let colon = kind == TokenKind::Colon;
        self.push(kind, start);
        if colon && separates_prefix {
            let local = self.position;
            if self.take_name(NameKind::Local) {
                self.push(TokenKind::Ident, local);
                self.local_name = Some(self.tokens.len() - 1);
            }
        }
    }

    /// Returns whether the previous token, a name, is the last part of a longer name:
    /// the local name of a prefixed name, or the name after the `::` of a qualified name.
    fn ends_longer_name(&self) -> bool {
        let last = self.tokens.len() - 1;
        self.local_name == Some(last)
            || last
                .checked_sub(1)
                .is_some_and(|before| self.tokens[before].kind == TokenKind::DoubleColon)
    }

    /// Returns whether the previous token ends a term, so that a `:` after it separates the
    /// term from a value.
    ///
    /// These are the tokens after which a `<` compares, and a closing `}` or `]`.
    fn follows_term(&self) -> bool {
        self.follows_operand()
            || self.tokens.last().is_some_and(|token| {
                matches!(token.kind, TokenKind::BraceClose | TokenKind::BracketClose)
            })
    }

    /// Lexes the token that starts with `!`, which is `!=`, `!==` or an existential variable.
    fn bang(&mut self, start: usize) {
        self.position += 1;
        if self.eat_byte(b'=') {
            self.either(b'=', TokenKind::ValueUnequal, TokenKind::Unequal, start);
        } else {
            self.marked_name(TokenKind::Variable(VariableKind::Existential), start);
        }
    }

    /// Lexes the token that starts with `@`.
    ///
    /// Directly after a string literal, this is a language tag,
    /// with any subtags after `-`, as in `@en-US`.
    /// Elsewhere, it is a directive's name, such as `@prefix`.
    fn at_sign(&mut self, start: usize) {
        self.position += 1;
        if !self.previous_is_string() {
            self.marked_name(TokenKind::At, start);
            return;
        }
        if !self.take_name(NameKind::Marked) {
            self.error(start, ParseError::MarkerWithoutName);
            return;
        }

        while self.peek() == Some(b'-')
            && self
                .peek_at(1)
                .is_some_and(|byte| byte.is_ascii_alphanumeric())
        {
            self.position += 1;
            self.skip_while(|byte| byte.is_ascii_alphanumeric());
        }

        self.push(TokenKind::LanguageTag, start);
    }

    /// Skips whitespace, `%` line comments where they are allowed, and `/* … */` block comments.
    ///
    /// An unterminated block comment extends to the end of the input,
    /// and is reported as an error token over its `/*`.
    fn skip_trivia(&mut self) {
        loop {
            match self.peek() {
                Some(byte) if byte.is_ascii_whitespace() => self.position += 1,
                Some(b'%') if self.line_comments => self.skip_while(|byte| byte != b'\n'),
                Some(b'/') if self.peek_at(1) == Some(b'*') => self.block_comment(),
                _ => return,
            }
        }
    }

    /// Skips a block comment whose `/*` is at the current position.
    fn block_comment(&mut self) {
        let start = self.position;
        self.position += 2;
        let opener = self.span(start);
        while let Some(byte) = self.peek() {
            self.position += 1;
            if byte == b'*' && self.eat_byte(b'/') {
                return;
            }
        }

        self.reject(opener, ParseError::UnterminatedComment.at(Some(opener)));
    }

    /// Returns the byte at the current position.
    fn peek(&self) -> Option<u8> {
        self.peek_at(0)
    }

    /// Returns the byte `n` places after the current position,
    /// if the input does not [end](Self::limit) before it.
    fn peek_at(&self, n: usize) -> Option<u8> {
        let index = self.position + n;
        (index < self.limit).then(|| self.bytes[index])
    }

    /// Consumes the given byte if it is next, and returns whether it was.
    fn eat_byte(&mut self, byte: u8) -> bool {
        let next = self.peek() == Some(byte);
        if next {
            self.position += 1;
        }

        next
    }

    /// Consumes bytes as long as they satisfy the predicate.
    fn skip_while(&mut self, predicate: impl Fn(u8) -> bool) {
        while self.peek().is_some_and(&predicate) {
            self.position += 1;
        }
    }

    /// Consumes and returns the character at the current position.
    fn character(&mut self) -> char {
        let character = self.source[self.position..]
            .chars()
            .next()
            .expect("the position is on a character boundary");
        self.position += character.len_utf8();
        character
    }

    /// Consumes the byte at the current position, and emits a token of the given kind for it.
    fn single(&mut self, kind: TokenKind) {
        let start = self.position;
        self.position += 1;
        self.push(kind, start);
    }

    /// Emits a token from `start`, of the kind `long` if the next byte is `second`,
    /// and of the kind `short` otherwise.
    ///
    /// The first byte of the token must already be consumed,
    /// and `second` is consumed if it is next.
    fn either(&mut self, second: u8, long: TokenKind, short: TokenKind, start: usize) {
        let kind = if self.eat_byte(second) { long } else { short };
        self.push(kind, start);
    }

    /// Consumes the name after a marker character, such as the `?` of a variable,
    /// and emits a token of the given kind from `start`.
    ///
    /// If no name follows the marker, it emits an error token instead.
    fn marked_name(&mut self, kind: TokenKind, start: usize) {
        if self.take_name(NameKind::Marked) {
            self.push(kind, start);
        } else {
            self.error(start, ParseError::MarkerWithoutName);
        }
    }

    /// Consumes the longest name of the given kind at the current position,
    /// and returns whether there is one.
    fn take_name(&mut self, kind: NameKind) -> bool {
        let length = kind.length(&self.source[self.position..]);
        self.position += length;
        length > 0
    }

    /// Returns whether the previous token is a name that ends directly before `start`.
    fn follows_name(&self, start: usize) -> bool {
        self.tokens.last().is_some_and(|token| {
            token.kind == TokenKind::Ident && token.span.end as usize == self.offset + start
        })
    }

    /// Returns whether the previous token is a string that ends directly before the byte
    /// just consumed.
    ///
    /// This is what makes the `@en` in `"text"@en` a language tag.
    fn previous_is_string(&self) -> bool {
        self.tokens.last().is_some_and(|token| {
            matches!(token.kind, TokenKind::String(_))
                && token.span.end as usize == self.offset + self.position - 1
        })
    }

    /// Returns whether the previous token ends an operand, so that a `<` after it compares.
    ///
    /// A bare name and the closing brackets other than `)` are left out,
    /// since a keyword such as `where` and the `]` of an attribute stand before IRIs.
    fn follows_operand(&self) -> bool {
        self.tokens.last().is_some_and(|token| {
            matches!(
                token.kind,
                TokenKind::Variable(_)
                    | TokenKind::Iri
                    | TokenKind::BlankNode
                    | TokenKind::Number
                    | TokenKind::String(_)
                    | TokenKind::FString(_)
                    | TokenKind::LanguageTag
                    | TokenKind::ParenClose
            )
        })
    }

    /// Lexes the token that starts with `<`, which is an IRI, `<=` or `<`.
    ///
    /// `<` starts an IRI if a `>` follows before any whitespace,
    /// unless it follows an operand, as in `?x<?y`.
    /// An IRI that contains the character U+0000, written directly or as an escape,
    /// becomes an error token, and so does an [IRI that is not closed](Self::unclosed_iri).
    fn less_or_iri(&mut self, start: usize) {
        let rest = &self.bytes[start + 1..];
        let closes = if self.follows_operand() {
            None
        } else {
            rest.iter()
                .take_while(|byte| !byte.is_ascii_whitespace())
                .position(|&byte| byte == b'>')
        };

        match closes {
            Some(length) => {
                self.position = start + 1 + length + 1;
                let written = &self.source[start + 1..start + 1 + length];
                if Iri::unescape(written).contains('\u{0}') {
                    self.error(start, ParseError::NulInIri);
                } else {
                    self.push(TokenKind::Iri, start);
                }
            }
            None => match self.unclosed_iri(rest) {
                Some((length, problem)) => {
                    self.position = start + 1 + length;
                    self.error(start, problem);
                }
                None => {
                    self.position += 1;
                    self.either(b'=', TokenKind::LessEq, TokenKind::Less, start);
                }
            },
        }
    }

    /// Returns the length of the text after a `<` that can only be meant as an IRI,
    /// although no `>` closes it before whitespace, and the problem of that IRI.
    ///
    /// `rest` is the input after the `<`.
    /// A `<` is meant as an IRI where a term starts:
    /// a `<` compares only after an operand, a name or a closing bracket.
    /// With a `>` later on its line, the IRI has whitespace in it and ends with the `>`.
    /// Without one, the IRI is not terminated, and ends before the next whitespace.
    /// A `<` that whitespace or a `=` directly follows is not read as an IRI.
    fn unclosed_iri(&self, rest: &[u8]) -> Option<(usize, ParseError)> {
        let after_name = self
            .tokens
            .last()
            .is_some_and(|token| token.kind == TokenKind::Ident);
        if after_name || self.follows_term() {
            return None;
        }

        let closed = rest
            .iter()
            .take_while(|&&byte| byte != b'\n')
            .position(|&byte| byte == b'>');
        if let Some(length) = closed {
            return Some((length + 1, ParseError::WhitespaceInIri));
        }

        let length = rest
            .iter()
            .take_while(|byte| !byte.is_ascii_whitespace())
            .count();
        let written = length > 0 && rest[0] != b'=';
        written.then_some((length, ParseError::UnterminatedIri))
    }

    /// Emits a token from `start` to the current position.
    fn push(&mut self, kind: TokenKind, start: usize) {
        self.tokens.push(Token {
            kind,
            span: self.span(start),
        });
    }

    /// Records a lexical problem as a diagnostic,
    /// and emits an error token from `start` to the current position.
    fn error(&mut self, start: usize, kind: ParseError) {
        let span = self.span(start);
        self.reject(span, kind.at(Some(span)));
    }

    /// Records the diagnostic of a lexical problem and emits an error token over `span`.
    fn reject(&mut self, span: Span, diagnostic: Diagnostic) {
        self.diagnostics.push(diagnostic);
        self.tokens.push(Token {
            kind: TokenKind::Error,
            span,
        });
    }

    /// Returns the span from `start` to the current position.
    fn span(&self, start: usize) -> Span {
        Span {
            file: self.file,
            start: u32::try_from(self.offset + start).expect("source files stay below 4 GiB"),
            end: u32::try_from(self.offset + self.position).expect("source files stay below 4 GiB"),
        }
    }
}

/// Returns whether 32-bit spans can address a text of the given length
/// at the given offset within a larger text.
fn addressable(offset: usize, length: usize) -> bool {
    offset
        .checked_add(length)
        .is_some_and(|end| u32::try_from(end).is_ok())
}

#[cfg(test)]
mod tests {
    use super::addressable;

    /// A text that ends beyond the range of 32-bit offsets is not addressable.
    ///
    /// No test builds a 4 GiB text, so the guard is checked on its own.
    #[test]
    fn texts_beyond_the_span_range_are_not_addressable() {
        assert!(addressable(0, u32::MAX as usize));
        assert!(addressable(7, u32::MAX as usize - 7));
        assert!(!addressable(1, u32::MAX as usize));
        assert!(!addressable(usize::MAX, 1));
    }
}
