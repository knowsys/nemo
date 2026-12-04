//! The diagnostic codes of the logical layer,
//! and the registry that documents every code an engine can report.
//!
//! Codes are stable, public identifiers, so that tools and tests can match on them.
//! The `# Errors` sections of the public API name them.
//! Each kind has one constant, named after the kind.
//! Where two stages have kinds of the same name, the constant of one of them also names its
//! stage, as in `MODULES_TOO_DEEP`.
//! The first digit of a number says what the reader is working on,
//! the second the topic, and the last two count from 01 within the topic:
//! - `N1…`: the text of a program (`N10` the text, `N11` strings, numbers and names,
//!   `N12` atoms, rules and facts, `N13` aggregates, `N14` directives);
//! - `N2…`: rules (`N20` names, `N21` safe and stratified rules, `N22` aggregates,
//!   `N23` expressions and values, `N24` parameters, `N25` rules that never fire);
//! - `N3…`: declarations and types (`N30` `@declare` and named arguments, `N31` `@type`,
//!   `N32` values against `@declare`, `N33` values against `@type`);
//! - `N4…`: modules (`N40` finding a module, `N41` `@use`, `N42` the names of a module,
//!   `N43` inputs and parameters);
//! - `N5…`: imports and exports (`N50` the directive and its options, `N51` columns and
//!   formats, `N52` the `where` clause, `N53` SPARQL, `N54` remote resources,
//!   `N55` reading and writing data);
//! - `N6…`: the engine (`N60` loading, `N61` extending and reloading, `N62` facts given and
//!   read, `N63` running and remote requests);
//! - `N7…`: tracing (`N70` tracing a fact, `N71` trace queries).
//!
//! The IO layer's codes are among those of imports and exports.
//! `N0001` and `N0002` belong to the physical layer, and `N9…` is left to the front ends.
//! Severity is not part of a number, since one condition can be an error or a warning.

use std::sync::LazyLock;

use nemo_io::codes;
use nemo_physical::diagnostics::Registry;

use crate::diagnostics::{
    EngineError, ModuleError, ParseError, TraceError, TranslationError, TypeError,
};

pub use crate::diagnostics::{
    engine::codes::*, modules::codes::*, parse::codes::*, trace::codes::*, translation::codes::*,
    types::codes::*,
};
pub use nemo_io::codes::*;

/// The registry of every code an engine can report.
///
/// It contains the codes of the IO and physical layers, and those of this crate.
pub static REGISTRY: LazyLock<Registry> = LazyLock::new(|| {
    Registry::new()
        .with_registry(&codes::REGISTRY)
        .with_kinds::<ParseError>()
        .with_kinds::<TranslationError>()
        .with_kinds::<ModuleError>()
        .with_kinds::<TypeError>()
        .with_kinds::<EngineError>()
        .with_kinds::<TraceError>()
});

#[cfg(test)]
mod tests {
    use super::*;

    use nemo_physical::diagnostics::Code;

    /// Returns whether one empty line separates the paragraphs of a text,
    /// and no paragraph begins or ends with a space.
    fn has_clean_paragraphs(text: &str) -> bool {
        text.split("\n\n").all(|paragraph| {
            !paragraph.is_empty() && !paragraph.contains('\n') && paragraph == paragraph.trim()
        })
    }

    /// Every code has an explanation without runs of spaces and with clean paragraph breaks,
    /// and the registry finds the codes of every layer.
    ///
    /// Building the registry already rejects a code documented twice.
    #[test]
    fn every_code_is_explained() {
        assert!(has_clean_paragraphs("What happened.\n\nThe background."));
        assert!(!has_clean_paragraphs("What happened. \n\nThe background."));
        assert!(!has_clean_paragraphs("What happened.\nThe background."));

        for entry in REGISTRY.entries() {
            assert!(
                !entry.explanation.is_empty(),
                "{} ({}) has no explanation",
                entry.code,
                entry.name
            );

            // A line break in a string literal without a `\` before it keeps the indentation
            // of the next line.
            assert!(
                !entry.explanation.contains("  "),
                "{} ({}) has a run of spaces in its explanation",
                entry.code,
                entry.name
            );

            // A paragraph break is written `\n\n\` at the end of a line of the literal,
            // right after the last character of the paragraph.
            assert!(
                has_clean_paragraphs(entry.explanation),
                "{} ({}) has a malformed paragraph break in its explanation",
                entry.code,
                entry.name
            );
        }

        assert_eq!(
            REGISTRY.explain(EXPECTED).map(|entry| entry.name),
            Some("Expected")
        );
        assert_eq!(
            REGISTRY.explain(UNREADABLE).map(|entry| entry.name),
            Some("Unreadable")
        );
        assert_eq!(
            REGISTRY.explain(Code::INTERNAL).map(|entry| entry.name),
            Some("Internal")
        );
        assert_eq!(REGISTRY.explain(Code::new(9999)), None);
    }

    /// Returns whether a text names a method of the API,
    /// as `` `reason()` `` and `` `Engine::link` `` do.
    fn names_a_method(text: &str) -> bool {
        // Every second part of the text lies between two backticks.
        text.split('`').skip(1).step_by(2).any(|quoted| {
            quoted.starts_with("Engine::")
                || quoted.strip_suffix("()").is_some_and(|name| {
                    name.starts_with(|first: char| first.is_ascii_lowercase())
                        && name
                            .chars()
                            .all(|letter| letter.is_ascii_alphanumeric() || letter == '_')
                })
        })
    }

    /// No text of a code names a method of the API.
    ///
    /// Every frontend shows these texts, and the frontends name their methods differently:
    /// the command line has options instead, and JavaScript writes `importRows`.
    /// So a text says what to do in words, as "reason again to continue".
    #[test]
    fn no_code_names_a_method() {
        assert!(names_a_method("call `reason()` again to continue"));
        assert!(names_a_method("call `Engine::link` on the program first"));
        assert!(!names_a_method(
            "a function such as `RAND()`, or a call as `f(1)`"
        ));

        for entry in REGISTRY.entries() {
            let texts = [
                Some(entry.summary),
                Some(entry.explanation),
                entry.note,
                entry.hint,
            ];
            for text in texts.into_iter().flatten() {
                assert!(
                    !names_a_method(text),
                    "{} ({}) names a method: {text}",
                    entry.code,
                    entry.name
                );
            }
        }
    }
}
