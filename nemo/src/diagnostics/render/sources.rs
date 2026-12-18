//! The source texts that rendering quotes.
//!
//! A span addresses its text by a [SourceId].
//! The engine assigns the ids, since linking also reads the module files of `@use` directives.
//! A [SourceLookup] finds the text and the name of a file.
//! An [Engine](crate::engine::Engine) looks them up among the sources registered with it,
//! and [SourceTexts] keeps copies of texts apart from an engine.

use std::{
    collections::{HashMap, HashSet},
    fmt::Debug,
    sync::Arc,
};

use nemo_physical::diagnostics::{Diagnostic, Location, SourceId};

use crate::engine::RegisteredSource;

/// The source texts that rendering quotes, addressed by the [SourceId] of a span.
pub trait SourceLookup: Debug {
    /// Returns the text of a file, or an empty text for an unknown file.
    fn text(&self, file: SourceId) -> &str;

    /// Returns the name that rendered diagnostics show for a file,
    /// or `None` for an unknown file.
    fn name(&self, file: SourceId) -> Option<&str>;
}

/// One source text, with the name that rendered diagnostics show for it.
#[derive(Debug)]
struct SourceText {
    /// The name shown for the text, such as its path.
    name: Arc<str>,
    /// The text itself.
    text: String,
}

/// A registry of source texts, addressed by the [SourceId] of a span.
///
/// Rendering resolves a diagnostic's byte ranges against it.
///
/// # Example
///
/// ```
/// use nemo::{
///     diagnostics::render::{Renderer, SourceTexts},
///     engine::Engine,
/// };
///
/// let mut engine = Engine::new();
/// let reports = engine.check_program_text("main.rls", "p(1) . q(?x) :- r(?x) .");
///
/// let mut sources = SourceTexts::new();
/// sources.mirror(engine.sources());
/// let shown: Vec<String> = reports
///     .diagnostics()
///     .iter()
///     .map(|report| Renderer::plain(&sources).show(report))
///     .collect();
/// assert!(shown.iter().all(|block| block.contains("main.rls")));
/// ```
#[derive(Debug, Default)]
pub struct SourceTexts {
    /// The sources, by the index of their source id.
    files: HashMap<u32, SourceText>,
}

impl SourceTexts {
    /// Creates an empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a registry of one text under source id 0, without an engine.
    ///
    /// It suits the diagnostics of a text parsed outside an engine,
    /// since [Program::parse](crate::model::Program::parse) and the other `parse` functions
    /// give their spans the source id 0.
    pub fn detached(name: impl Into<String>, text: impl Into<String>) -> Self {
        let mut sources = Self::new();
        let name: String = name.into();
        sources.files.insert(
            0,
            SourceText {
                name: Arc::from(name),
                text: text.into(),
            },
        );
        sources
    }

    /// Makes the registry hold the texts of `sources`: it copies those whose source id it does
    /// not contain yet, and drops the texts whose source id is not among them.
    ///
    /// [Engine::sources](crate::engine::Engine::sources) returns the sources of an engine,
    /// which keeps a source while its program or a report points into it.
    pub fn mirror<'a>(&mut self, sources: impl IntoIterator<Item = RegisteredSource<'a>>) {
        let mut held = HashSet::new();
        for source in sources {
            held.insert(source.file.index());
            self.files
                .entry(source.file.index())
                .or_insert_with(|| SourceText {
                    name: Arc::from(source.name),
                    text: source.text.to_owned(),
                });
        }
        self.files.retain(|index, _| held.contains(index));
    }

    /// Returns a diagnostic in which every label whose file is in the registry has its
    /// location: the name of the file, and the line and column where the label's span starts.
    ///
    /// The diagnostics that an [Engine](crate::engine::Engine) returns have their locations
    /// already.
    /// This gives the labels of a text parsed without an engine the name of the text.
    pub fn locate(&self, diagnostic: Diagnostic) -> Diagnostic {
        diagnostic.with_locations(|span| {
            let source = self.source(span.file)?;
            let (line, column) = span.line_column(&source.text);
            Some(Location {
                source: Some(source.name.clone()),
                line,
                column,
            })
        })
    }

    /// Returns the text registered for a file, or an empty text for an unknown file.
    pub fn text(&self, file: SourceId) -> &str {
        self.source(file).map_or("", |source| source.text.as_str())
    }

    /// Returns the name registered for a file, or `None` for an unknown file.
    pub fn name(&self, file: SourceId) -> Option<&str> {
        self.source(file).map(|source| &*source.name)
    }

    /// Returns the source a source id addresses.
    fn source(&self, file: SourceId) -> Option<&SourceText> {
        self.files.get(&file.index())
    }
}

impl SourceLookup for SourceTexts {
    fn text(&self, file: SourceId) -> &str {
        SourceTexts::text(self, file)
    }

    fn name(&self, file: SourceId) -> Option<&str> {
        SourceTexts::name(self, file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use nemo_physical::diagnostics::{Code, Span};

    /// Locating gives a label the name of its text in the registry, with its line and column
    /// in that text, and gives a label of an unknown file no location.
    #[test]
    fn a_registry_locates_the_labels_of_its_texts() {
        let sources = SourceTexts::detached("example.rls", "p(1) .\nq(2) .\n");
        let span = |file, start| Span {
            file: SourceId::new(file),
            start,
            end: start + 1,
        };

        // Byte 7 starts the second line.
        let located = sources.locate(
            Diagnostic::error(Code::new(1), "refused")
                .with_label(span(0, 7), "here")
                .with_label(span(4, 7), "there"),
        );
        let expected = Location {
            source: Some("example.rls".into()),
            line: 2,
            column: 1,
        };
        assert_eq!(located.labels()[0].location, Some(expected));
        assert_eq!(located.labels()[1].location, None);
    }

    /// A file mirrored twice keeps the name and text that it was first mirrored with,
    /// and a file that the mirrored sources no longer contain is dropped.
    #[test]
    fn mirrored_sources_are_copied_once_and_dropped_when_gone() {
        let mut sources = SourceTexts::new();
        let file = SourceId::new(3);
        assert!(sources.name(file).is_none());

        sources.mirror([RegisteredSource {
            file,
            name: "module.rls",
            text: "p(1) .\n",
        }]);
        sources.mirror([RegisteredSource {
            file,
            name: "other.rls",
            text: "q(1) .\n",
        }]);
        assert_eq!(sources.name(file), Some("module.rls"));
        assert_eq!(sources.text(file), "p(1) .\n");

        sources.mirror([]);
        assert!(sources.name(file).is_none());
    }

    /// An unknown file has no name and an empty text.
    #[test]
    fn an_unregistered_file_resolves_to_nothing() {
        let sources = SourceTexts::new();
        assert!(sources.name(SourceId::new(7)).is_none());
        assert_eq!(sources.text(SourceId::new(7)), "");
    }
}
