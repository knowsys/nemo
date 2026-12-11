//! The parser, which turns source text into program components.
//!
//! The parser of a whole program recovers from errors statement by statement.
//! A statement that does not parse becomes a diagnostic, and the other statements still parse.
//! The broken statement ends with the next ` .`, or before the next directive, attribute,
//! or line that begins with a name and is not indented deeper than the line on which the
//! broken statement begins.
//!
//! The public interface of the parser is the `parse` function of each component type.
//! [Program::parse] returns the program together with all diagnostics.
//! The other `parse` functions ([Rule], [Fact], [Atom], [Term], [Statement], [ModuleName])
//! parse one component, which must span the whole input, and fail at its first problem.
//! Each label of a diagnostic that a `parse` function returns has its location:
//! the line and column at which its span starts in the input, without the name of a source.
//!
//! [tokenize] splits a text into its tokens, whether or not it parses,
//! [ends_with_terminator] tells whether a text has the `.` that ends a statement,
//! and [DIRECTIVE_NAMES] lists the names that may follow `@`.

// A hand-written lexer first turns the whole input into a buffer of tokens.
// Every byte of the input other than whitespace and comments belongs to a token,
// and a text that the lexer rejects becomes an error token.
// A recursive descent parser, with Pratt parsing for operators,
// then reads the buffer from start to end.
// It decides what to parse by looking at the next tokens, and it never backtracks.

mod combinators;
mod cursor;
mod directive;
mod lexer;
mod name;
mod statement;
mod term;

use nemo_physical::diagnostics::{Diagnostic, Severity};

use crate::{
    diagnostics::ParseError,
    model::{Atom, Fact, ModuleName, Program, Rule, SourceId, Statement, Term},
    parser::cursor::{Parser, excerpt},
};

pub use self::lexer::{FStringPart, Token, TokenKind};

/// The names that may follow `@`: those of the directives, and `module`, which opens a
/// `@module` block.
pub const DIRECTIVE_NAMES: [&str; 13] = [
    "base",
    "prefix",
    "import",
    "export",
    "input",
    "output",
    "declare",
    "type",
    "parameter",
    "use",
    "module",
    "define",
    "extern",
];

/// Splits a source text into tokens.
///
/// A text that does not parse has tokens too,
/// so a tool can find the words around a position in a text that is still being written.
/// Whitespace and comments have no tokens.
/// A part that is not a token, such as a `?` without a name, becomes an
/// [Error](TokenKind::Error) token, and [Program::parse] reports what is wrong with it.
/// The tokens end with an [End](TokenKind::End) token,
/// which is the only token of a text too large to parse.
/// The spans have the source id 0, as those of [Program::parse] do.
pub fn tokenize(source: &str) -> Vec<Token> {
    lexer::tokenize(source, SourceId::new(0)).0
}

/// Returns whether the last token of a source text is the `.` that ends a statement.
///
/// Whitespace and comments after the `.` are no tokens,
/// and a `.` inside a comment or a string is none either.
pub fn ends_with_terminator(source: &str) -> bool {
    let tokens = tokenize(source);
    tokens
        .iter()
        .rev()
        .nth(1)
        .is_some_and(|last| last.kind == TokenKind::Dot)
}

impl Program {
    /// Parses a whole source text into a program, and returns it with the diagnostics.
    ///
    /// A statement that does not parse becomes a diagnostic,
    /// and the program contains every statement that parses.
    /// A program whose text has an error is [incomplete](Program::incomplete).
    /// The spans of the components and diagnostics have the source id 0,
    /// as those of the other `parse` functions do.
    /// [parse_with_file](Self::parse_with_file) parses a text that is registered with an
    /// [Engine](crate::engine::Engine).
    pub fn parse(source: &str) -> (Program, Vec<Diagnostic>) {
        Self::parse_with_file(source, SourceId::new(0))
    }

    /// Parses a whole source text into a program as [parse](Self::parse) does,
    /// with `file` as the source id of the spans.
    ///
    /// `file` is the id under which the text is registered,
    /// as [Engine::register_source](crate::engine::Engine::register_source) returns it.
    /// The spans of the components and diagnostics then point into the registered text.
    pub fn parse_with_file(source: &str, file: SourceId) -> (Program, Vec<Diagnostic>) {
        let (statements, diagnostics) = Parser::program(source, file);
        let incomplete = diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity() == Severity::Error);
        let program = Program {
            incomplete,
            ..Program::new(statements)
        };
        (program, diagnostics)
    }
}

impl Statement {
    /// Parses one statement spanning the whole input.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        Parser::component(source, |parser| parser.statement())
    }
}

impl Rule {
    /// Parses one rule spanning the whole input.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input, or an error if the input is another kind of
    /// statement.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        match Statement::parse(source)? {
            Statement::Rule(rule) => Ok(rule),
            _ => Err(other_statement("a rule", source)),
        }
    }
}

impl Fact {
    /// Parses one fact spanning the whole input.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input, or an error if the input is another kind of
    /// statement.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        match Statement::parse(source)? {
            Statement::Fact(fact) => Ok(fact),
            _ => Err(other_statement("a fact", source)),
        }
    }

    /// Parses one fact spanning the whole input, with or without its closing ` .`.
    ///
    /// Whitespace around the fact is ignored, and a comment may follow the fact.
    /// A fact written outside a program, such as on a command line,
    /// often leaves out the closing ` .`.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input, or an error if the input is another kind of
    /// statement.
    /// If the input ends where the parser expected more, the error says so.
    pub fn parse_loose(source: &str) -> Result<Self, Diagnostic> {
        let text = source.trim();
        let statement = if ends_with_terminator(text) {
            Statement::parse(text)?
        } else {
            // The `.` is added on a line of its own, where no comment of the text reaches it.
            Statement::parse(&format!("{text}\n."))
                .map_err(|problem| at_end_of_text(problem, text.len()))?
        };
        match statement {
            Statement::Fact(fact) => Ok(fact),
            _ => Err(other_statement("a fact", text)),
        }
    }
}

/// Returns the error for a statement that parses but is not of the `expected` kind.
///
/// The error quotes the start of the statement's text.
fn other_statement(expected: &str, source: &str) -> Diagnostic {
    ParseError::Expected {
        expected: expected.to_owned(),
        found: format!("`{}`", excerpt(source.trim())),
    }
    .diagnostic()
}

/// Returns the error for a text that was parsed with a `.` appended to it on a new line.
///
/// `problem` is the error of the parse, and `length` is the length of the text before
/// the `.` was appended.
/// If the parser found the appended `.` where it expected something else,
/// the returned error says that it found the end of the input instead, without a location.
/// Any other error is returned unchanged.
fn at_end_of_text(problem: Diagnostic, length: usize) -> Diagnostic {
    let at_terminator = problem
        .labels()
        .first()
        .is_some_and(|label| label.span.start as usize > length)
        && problem.field("found") == Some("`.`");
    let expected = problem
        .field("expected")
        .filter(|_| at_terminator)
        .map(str::to_owned);
    match expected {
        Some(expected) => ParseError::Expected {
            expected,
            found: String::from("the end of the input"),
        }
        .diagnostic(),
        None => problem,
    }
}

impl Atom {
    /// Parses one atom spanning the whole input.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        Parser::component(source, |parser| parser.atom())
    }
}

impl Term {
    /// Parses one term spanning the whole input.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        Parser::component(source, |parser| parser.term())
    }

    /// Parses terms separated by commas, spanning the whole input,
    /// as the arguments of an atom are written without labels, such as `a, "b", 3`.
    ///
    /// An input without a token has no terms.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input.
    pub(crate) fn parse_list(source: &str) -> Result<Vec<Self>, Diagnostic> {
        Parser::component(source, |parser| {
            if parser.at(&TokenKind::End) {
                return Ok(Vec::new());
            }

            parser.separated(Parser::term)
        })
    }
}

impl ModuleName {
    /// Parses one module name spanning the whole input, written as in a `@use` directive.
    ///
    /// # Errors
    ///
    /// Returns the first problem with the input.
    pub fn parse(source: &str) -> Result<Self, Diagnostic> {
        Parser::component(source, |parser| parser.module_name())
    }
}

#[cfg(test)]
mod tests;
