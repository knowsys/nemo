//! Rendering of diagnostics as text, for a terminal or for exception messages.
//!
//! A [Diagnostic] is structured data: a code, a severity, labelled spans, named fields,
//! notes and hints.
//! Rendering quotes the source lines that the spans point into, so it needs the source texts.
//! It finds them through a [SourceLookup]:
//! an [Engine](crate::engine::Engine) with the sources registered with it,
//! or a [SourceTexts], which keeps copies of texts.

mod sources;

pub use sources::{SourceLookup, SourceTexts};

use std::{borrow::Cow, io::IsTerminal, ops::Range};

use ariadne::{Color, Config, IndexType, Report, ReportKind};

use nemo_physical::diagnostics::{Diagnostic, Label, Severity, SourceId, Span};

use crate::diagnostics::{AboutPredicate, AboutResource};

/// Returns the notes of a diagnostic, in the order that the rendering shows them.
///
/// They begin with a note naming the diagnostic's resource and one naming its predicate,
/// each only if the message does not name it already.
pub fn notes(diagnostic: &Diagnostic) -> Vec<String> {
    let mut notes = subject_notes(diagnostic);
    notes.extend(diagnostic.notes().iter().cloned());
    notes
}

/// Returns the notes that name a diagnostic's resource and its predicate.
///
/// A note is left out if the message already names its resource or predicate in backticks.
fn subject_notes(diagnostic: &Diagnostic) -> Vec<String> {
    let message = diagnostic.message();
    let mut notes = Vec::new();
    if let Some(resource) = diagnostic.resource()
        && !message.contains(&format!("`{resource}`"))
    {
        notes.push(format!("in `{resource}`"));
    }
    if let Some(predicate) = diagnostic.predicate()
        && !message.contains(&format!("`{predicate}`"))
    {
        notes.push(format!("predicate `{predicate}`"));
    }

    notes
}

/// Returns a source text for the snippet writer, in which a line ends at a line feed only,
/// as [Span::line_starts] counts the lines.
///
/// The writer also ends a line at a carriage return without a line feed, at a vertical tab,
/// at a form feed, and at the characters U+0085, U+2028 and U+2029.
/// Each of these is replaced by a space of the same length in bytes,
/// so that the byte ranges of the labels stay valid.
fn with_line_feeds_only(text: &str) -> Cow<'_, str> {
    let space_for = |(character, next): (char, Option<char>)| match character {
        // The carriage return of a `\r\n` belongs to the line break.
        '\r' if next == Some('\n') => None,
        '\r' | '\u{b}' | '\u{c}' => Some(' '),
        '\u{85}' => Some('\u{a0}'),
        '\u{2028}' | '\u{2029}' => Some('\u{2002}'),
        _ => None,
    };

    // Each character with the one after it.
    let pairs = || {
        let following = text.chars().skip(1).map(Some).chain([None]);
        text.chars().zip(following)
    };
    if !pairs().any(|pair| space_for(pair).is_some()) {
        return Cow::Borrowed(text);
    }

    Cow::Owned(
        pairs()
            .map(|pair| space_for(pair).unwrap_or(pair.0))
            .collect(),
    )
}

/// Returns the text that the rendering shows for a label:
/// its message, or `here` for a label that only marks the place.
fn label_text(label: &Label) -> &str {
    if label.message.is_empty() {
        "here"
    } else {
        &label.message
    }
}

/// The escape sequences for colour and emphasis that an output stream accepts.
///
/// They are all empty for a stream that accepts none,
/// so that the same code writes coloured and plain output.
#[derive(Debug, Clone, Copy)]
pub struct TerminalStyle {
    /// Whether any escapes are written.
    pub coloured: bool,
    /// The colour of errors.
    pub error: &'static str,
    /// The colour of warnings.
    pub warning: &'static str,
    /// The colour of secondary text, such as the `Note:` and `Help:` prefixes.
    pub accent: &'static str,
    /// The emphasis of a diagnostic's message.
    pub bold: &'static str,
    /// A stronger emphasis than [bold](Self::bold), in bold green.
    pub strong: &'static str,
    /// The sequence that restores the stream's default appearance.
    pub reset: &'static str,
}

impl TerminalStyle {
    /// The style for a terminal that shows colours.
    ///
    /// The accent is the colour that the snippet writer gives notes.
    const COLOURED: Self = Self {
        coloured: true,
        error: "\x1b[1;31m",
        warning: "\x1b[1;33m",
        accent: "\x1b[38;5;115m",
        bold: "\x1b[1m",
        strong: "\x1b[1;32m",
        reset: "\x1b[0m",
    };

    /// The style without any escapes.
    const PLAIN: Self = Self {
        coloured: false,
        error: "",
        warning: "",
        accent: "",
        bold: "",
        strong: "",
        reset: "",
    };

    /// Returns the style for the error stream.
    ///
    /// The style is coloured if the stream is a terminal
    /// and the environment variable `NO_COLOR` is not set.
    pub fn detect() -> Self {
        if std::io::stderr().is_terminal() && std::env::var_os("NO_COLOR").is_none() {
            Self::COLOURED
        } else {
            Self::PLAIN
        }
    }

    /// Returns the colour of a severity.
    fn severity(self, severity: Severity) -> &'static str {
        match severity {
            Severity::Error => self.error,
            Severity::Warning => self.warning,
        }
    }
}

/// The text renderer of diagnostics, for a terminal or any other text output.
///
/// The source lines of the labelled spans are quoted as a snippet, with the spans underlined
/// and each label's message beside its span, or `here` for a label without a message.
/// A diagnostic with nothing to quote becomes a compact block with the same header, notes and
/// hints.
///
/// # Example
///
/// ```
/// use nemo::{diagnostics::render::{Renderer, SourceTexts}, model::Program};
///
/// let text = "p(1) .\nq(?x) :- p(?x .";
/// let (_, diagnostics) = Program::parse(text);
/// let sources = SourceTexts::detached("example.rls", text);
/// let shown = Renderer::plain(&sources).show(&diagnostics[0]);
/// assert!(shown.contains("example.rls:2"));
/// assert!(shown.contains("q(?x) :- p(?x ."));
/// ```
#[derive(Debug)]
pub struct Renderer<'a> {
    /// The source texts that spans are resolved against.
    sources: &'a dyn SourceLookup,
    /// The escape sequences that the output accepts.
    style: TerminalStyle,
}

impl<'a> Renderer<'a> {
    /// Creates a renderer for the error stream, in the style that [TerminalStyle::detect]
    /// returns.
    pub fn new(sources: &'a dyn SourceLookup) -> Self {
        Self {
            sources,
            style: TerminalStyle::detect(),
        }
    }

    /// Creates a renderer that writes no escape sequences.
    ///
    /// It suits output that is not a terminal, such as exception messages or logs.
    pub fn plain(sources: &'a dyn SourceLookup) -> Self {
        Self {
            sources,
            style: TerminalStyle::PLAIN,
        }
    }

    /// Renders a diagnostic as text that ends with a newline.
    pub fn show(&self, diagnostic: &Diagnostic) -> String {
        // A label whose span points into an unknown source becomes a note,
        // so that its message is not lost.
        let mut located = Vec::new();
        let mut context: Vec<String> = Vec::new();
        for label in diagnostic.labels() {
            if self.sources.name(label.span.file).is_some() {
                located.push(label);
            } else {
                context.push(format!("{} (source not available)", label_text(label)));
            }
        }

        context.extend(notes(diagnostic));

        if located.is_empty() {
            return self.block(diagnostic, &context);
        }

        self.snippet(diagnostic, &located, &context)
            .unwrap_or_else(|| self.block(diagnostic, &context))
    }

    /// Renders a diagnostic with the source lines that `labels` point at, quoted and underlined.
    ///
    /// `labels` are the diagnostic's labels whose sources are known,
    /// and `context` contains the lines shown as notes.
    /// Returns `None` only if the snippet writer fails, which no diagnostic is expected to cause.
    fn snippet(
        &self,
        diagnostic: &Diagnostic,
        labels: &[&Label],
        context: &[String],
    ) -> Option<String> {
        let kind = match diagnostic.severity() {
            Severity::Error => ReportKind::Error,
            Severity::Warning => ReportKind::Warning,
        };

        // Spans are byte ranges. The writer applies or omits the colours itself,
        // so plain output needs only a configuration flag.
        let config = Config::new()
            .with_index_type(IndexType::Byte)
            .with_color(self.style.coloured);

        let mut report = Report::build(kind, self.place(labels[0].span))
            .with_config(config)
            .with_code(diagnostic.code())
            .with_message(diagnostic.message());

        // The writer starts a new group, headed by the problem's location, whenever a label
        // lies above the one before it in a source of the same name. So the labels are added
        // in source order: by the name of their source, in the order in which the names first
        // appear among the labels, and by position within it.
        // Sources of one name, such as a program and a copy of one of its blocks, hold one text.
        let name = |file: SourceId| self.sources.name(file);
        let first_in = |file: SourceId| {
            labels
                .iter()
                .position(|label| name(label.span.file) == name(file))
        };
        let mut order: Vec<usize> = (0..labels.len()).collect();
        order.sort_by_key(|&index| {
            let span = labels[index].span;
            (first_in(span.file), span.start)
        });
        for index in order {
            let label = labels[index];

            // The first label marks the problem, and the others show its context.
            let colour = match (index, diagnostic.severity()) {
                (0, Severity::Error) => Color::Red,
                (0, Severity::Warning) => Color::Yellow,
                _ => Color::BrightBlue,
            };
            let placed = ariadne::Label::new(self.place(label.span))
                .with_color(colour)
                .with_message(label_text(label));
            report = report.with_label(placed);
        }

        for line in context {
            report = report.with_note(line);
        }

        for hint in diagnostic.hints() {
            report = report.with_help(hint);
        }

        // The writer's cache gets each named source once, however many labels point into it.
        let mut quoted: Vec<(String, &str)> = labels
            .iter()
            .filter_map(|label| {
                let file = label.span.file;
                Some((self.sources.name(file)?.to_owned(), self.sources.text(file)))
            })
            .collect();
        quoted.sort_unstable();
        quoted.dedup();
        let quoted = quoted
            .into_iter()
            .map(|(name, text)| (name, with_line_feeds_only(text)));

        let mut rendered = Vec::new();
        report
            .finish()
            .write(ariadne::sources(quoted), &mut rendered)
            .ok()?;
        String::from_utf8(rendered).ok()
    }

    /// Returns a span in the form that the snippet writer accepts,
    /// as the source's name and a byte range clamped to its text.
    fn place(&self, span: Span) -> (String, Range<usize>) {
        let text = self.sources.text(span.file);
        let name = self.sources.name(span.file).unwrap_or_default().to_owned();
        let start = usize::try_from(span.start)
            .unwrap_or(usize::MAX)
            .min(text.len());
        let end = usize::try_from(span.end)
            .unwrap_or(usize::MAX)
            .clamp(start, text.len());
        (name, start..end)
    }

    /// Returns the compact rendering of a diagnostic without quoted source lines.
    ///
    /// It has the header that the snippet writer would write,
    /// then the lines of `context` as notes, then the hints.
    fn block(&self, diagnostic: &Diagnostic, context: &[String]) -> String {
        let TerminalStyle {
            accent,
            bold,
            reset,
            ..
        } = self.style;
        let colour = self.style.severity(diagnostic.severity());
        let kind = match diagnostic.severity() {
            Severity::Error => "Error",
            Severity::Warning => "Warning",
        };
        let mut block = format!(
            "{colour}[{}] {kind}:{reset} {bold}{}{reset}\n",
            diagnostic.code(),
            diagnostic.message()
        );
        for line in context {
            block.push_str(&format!("{accent}Note:{reset} {line}\n"));
        }

        for hint in diagnostic.hints() {
            block.push_str(&format!("{accent}Help:{reset} {hint}\n"));
        }

        block
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use nemo_physical::diagnostics::{Code, SourceId};

    /// Returns the plain rendering of a diagnostic against one source of two lines.
    fn render(diagnostic: &Diagnostic) -> String {
        let sources = SourceTexts::detached("test.rls", "p(1, 2) .\nq(?x) :- p(?x, 3) .\n");
        Renderer::plain(&sources).show(diagnostic)
    }

    /// A label's snippet names the source, line and column of its span, and quotes the line.
    #[test]
    fn a_label_points_at_its_source_line() {
        // Bytes 19..27 are the body atom `p(?x, 3)` of the second line.
        let span = Span {
            file: SourceId::new(0),
            start: 19,
            end: 27,
        };
        let rendered = render(
            &Diagnostic::error(Code::new(2101), "the predicate `p` is unknown")
                .with_label(span, "not declared anywhere"),
        );
        assert!(
            rendered.starts_with("[N2101] Error: the predicate `p` is unknown"),
            "the header names the code and the message:\n{rendered}"
        );
        assert!(
            rendered.contains("test.rls:2:10"),
            "the snippet points at the span:\n{rendered}"
        );
        assert!(
            rendered.contains("q(?x) :- p(?x, 3) ."),
            "the snippet quotes the line:\n{rendered}"
        );
        assert!(
            rendered.contains("not declared anywhere"),
            "the snippet carries the label:\n{rendered}"
        );
    }

    /// The labels of one source share one snippet, even if a later label lies above an earlier
    /// one.
    #[test]
    fn labels_of_one_source_share_one_snippet_whatever_their_order() {
        // The problem is on the second line, its context on the first.
        let span = |start, end| Span {
            file: SourceId::new(0),
            start,
            end,
        };
        let rendered = render(
            &Diagnostic::error(
                Code::new(4101),
                "alias `p` is used by two `@use` directives",
            )
            .with_label(span(10, 29), "here")
            .with_label(span(0, 9), "first used here"),
        );
        assert!(
            !rendered.contains("├─["),
            "one source, one snippet:\n{rendered}"
        );
        assert!(
            rendered.contains("first used here") && rendered.contains("here"),
            "both labels are shown:\n{rendered}"
        );
    }

    /// Two sources of one name and text, as a program and a copy of one of its blocks are.
    #[derive(Debug)]
    struct CopiedSource;

    impl SourceLookup for CopiedSource {
        fn text(&self, _: SourceId) -> &str {
            "p(1, 2) .\nq(?x) :- p(?x, 3) .\n"
        }

        fn name(&self, _: SourceId) -> Option<&str> {
            Some("test.rls")
        }
    }

    /// The labels of two sources of one name share one snippet, even if a later label lies
    /// above an earlier one.
    #[test]
    fn labels_of_one_name_share_one_snippet_whatever_their_source() {
        // The problem is on the second line of the one source, its context on the first line
        // of the other.
        let span = |file, start, end| Span {
            file: SourceId::new(file),
            start,
            end,
        };
        let rendered = Renderer::plain(&CopiedSource).show(
            &Diagnostic::error(Code::new(4309), "the predicate does not fit the input")
                .with_label(span(0, 10, 29), "here")
                .with_label(span(1, 0, 9), "declared here"),
        );
        assert!(
            !rendered.contains("├─["),
            "one name, one snippet:\n{rendered}"
        );
        assert!(
            rendered.contains("declared here") && rendered.contains("here"),
            "both labels are shown:\n{rendered}"
        );
    }

    /// A label without a message of its own is shown with `here`,
    /// in a snippet and in a note alike.
    #[test]
    fn a_label_without_a_message_reads_here() {
        let span = |file| Span {
            file: SourceId::new(file),
            start: 19,
            end: 27,
        };
        let marked = |file, message| {
            Diagnostic::error(Code::new(2101), "the predicate `p` is unknown")
                .with_label(span(file), message)
        };

        assert_eq!(render(&marked(0, "")), render(&marked(0, "here")));

        // File 9 was never registered, so the label becomes a note.
        let noted = render(&marked(9, ""));
        let expected = [
            "[N2101] Error: the predicate `p` is unknown",
            "Note: here (source not available)",
            "",
        ]
        .join("\n");
        assert_eq!(noted, expected);
    }

    /// A label in an unknown source is shown as a note with its message.
    #[test]
    fn a_label_the_run_cannot_place_keeps_its_message() {
        // File 9 was never registered, so the label has no line to point at.
        let span = Span {
            file: SourceId::new(9),
            start: 0,
            end: 1,
        };
        let rendered = render(
            &Diagnostic::error(Code::new(2101), "something is wrong")
                .with_label(span, "the offending name"),
        );
        let expected = [
            "[N2101] Error: something is wrong",
            "Note: the offending name (source not available)",
            "",
        ]
        .join("\n");
        assert_eq!(rendered, expected);
    }

    /// A diagnostic without labels is rendered as a compact block with its notes and hints.
    #[test]
    fn a_diagnostic_without_labels_still_shows_its_context() {
        let rendered = render(
            &Diagnostic::warning(Code::new(5501), "3 rows were dropped")
                .with_resource("data.csv")
                .with_hint("check the column formats"),
        );
        let expected = [
            "[N5501] Warning: 3 rows were dropped",
            "Note: in `data.csv`",
            "Help: check the column formats",
            "",
        ]
        .join("\n");
        assert_eq!(rendered, expected);
    }

    /// A message that names its resource gets no note for the resource,
    /// but a note for a predicate that it does not name.
    #[test]
    fn a_message_naming_its_resource_has_no_note_repeating_it() {
        let rendered = render(
            &Diagnostic::error(Code::new(5501), "could not read `data.csv`: not found")
                .with_resource("data.csv")
                .with_field("predicate", "p"),
        );
        let expected = [
            "[N5501] Error: could not read `data.csv`: not found",
            "Note: predicate `p`",
            "",
        ]
        .join("\n");
        assert_eq!(rendered, expected);
    }

    /// A snippet counts lines as the locations of the labels do: only a line feed ends a line.
    ///
    /// A character that other tools take for a line break adds no line and moves no column.
    #[test]
    fn only_a_line_feed_ends_a_line() {
        for unusual in ['\r', '\u{b}', '\u{c}', '\u{85}', '\u{2028}', '\u{2029}'] {
            let text = format!("p(\"a{unusual}b\") .\nq(?x) :- .\n");
            let at = |position: usize| {
                let start = u32::try_from(position).expect("the text is short");
                Span {
                    file: SourceId::new(0),
                    start,
                    end: start + 1,
                }
            };
            let sources = SourceTexts::detached("test.rls", text.as_str());
            let show = |span: Span| {
                Renderer::plain(&sources).show(
                    &Diagnostic::error(Code::new(1001), "expected a term").with_label(span, ""),
                )
            };

            // The `.` that ends the second line.
            let second = at(text.rfind('.').expect("the rule ends"));
            assert_eq!(second.line_column(&text), (2, 10), "{unusual:?}");
            let rendered = show(second);
            assert!(
                rendered.contains("test.rls:2:10"),
                "{unusual:?}:\n{rendered}"
            );
            assert!(rendered.contains("q(?x) :- ."), "{unusual:?}:\n{rendered}");

            // The `b` after the character, on the first line.
            let first = at(text.find('b').expect("the string holds it"));
            assert_eq!(first.line_column(&text), (1, 6), "{unusual:?}");
            let rendered = show(first);
            assert!(
                rendered.contains("test.rls:1:6"),
                "{unusual:?}:\n{rendered}"
            );
        }
    }
}
