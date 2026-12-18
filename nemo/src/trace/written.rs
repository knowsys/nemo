//! The statements of the written program that a derivation names, and their source
//! positions.

use serde::{Deserialize, Serialize};

/// A rule of the written program, with its statement index, text and source position.
///
/// It is a rule statement, or an import with a `where` clause, which also derives facts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WrittenRule {
    /// The rule's statement index: its position in the written program, counted from 0.
    pub rule: usize,
    /// The rule's text, in which a predicate of a module is written as in the trace's facts,
    /// as in `closure::reach`.
    pub text: String,
    /// The rule's `#[name]`, if it has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Where the rule is written, which is a module file for a rule of a module.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceLocation>,
    /// The `@use` directives through which the rule's module is used, outermost first,
    /// or none for a rule of the main program.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub instances: Vec<WrittenStatement>,
}

/// A statement of the program as written, by its text and position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WrittenStatement {
    /// The statement's rendered text.
    pub text: String,
    /// Its source position.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<SourceLocation>,
}

/// A source position: a registered file, a byte range within it,
/// and the line and column the range starts at, as an editor counts them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceLocation {
    /// The file's registered name.
    pub file: String,
    /// The byte offset of the first character.
    pub start: u32,
    /// The byte offset one past the last character.
    pub end: u32,
    /// The 1-based line of the first character.
    pub line: u32,
    /// The 1-based column of the first character, in characters.
    pub column: u32,
}
