//! Diagnostics as plain JavaScript data, and the errors that the bindings throw.

use std::collections::BTreeMap;

use serde::Serialize;
use wasm_bindgen::prelude::*;

use nemo::diagnostics::{
    Span, Utf16Lines,
    render::{Renderer, SourceTexts, notes},
};

/// The range of a source text that a label points at, counted as the strings of JavaScript
/// count: lines and columns from 1, columns in UTF-16 code units.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SourceRange {
    /// The name of the source text, such as `<program>` or the path of a module.
    pub source: String,
    /// The line at which the range starts.
    pub line: u32,
    /// The column at which the range starts.
    pub column: u32,
    /// The line at which the range ends.
    pub end_line: u32,
    /// The column just after the range.
    pub end_column: u32,
    /// The content of the line at which the range starts, without its line break.
    pub line_text: String,
}

/// A label of a [Diagnostic]: its message, and the range it points at if that is known.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Label {
    /// The label's message, which is empty for a label that only marks its range.
    pub message: String,
    /// The range that the label points at, if its source text is known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<SourceRange>,
}

/// A diagnostic as plain data, the form in which the bindings give diagnostics to
/// JavaScript.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Diagnostic {
    /// The stable code, like `"N2101"`.
    pub code: String,
    /// The severity, `"error"` or `"warning"`.
    pub severity: String,
    /// The main message.
    pub message: String,
    /// The named values of the problem, such as the `resource` or the `predicate` that it is
    /// about. A kind of diagnostic has the same names every time.
    pub fields: BTreeMap<String, String>,
    /// The labels, with the ranges they point at.
    pub labels: Vec<Label>,
    /// Additional notes.
    pub notes: Vec<String>,
    /// Hints on how to fix the problem.
    pub hints: Vec<String>,
    /// The full rendering, with source snippets and without colors.
    pub rendered: String,
}

/// Returns a diagnostic as plain data, with its rendering against `sources`.
///
/// A label has its range if `sources` holds the text that it points into.
pub(crate) fn resolve(
    diagnostic: &nemo::diagnostics::Diagnostic,
    sources: &SourceTexts,
) -> Diagnostic {
    Diagnostic {
        code: diagnostic.code().to_string(),
        severity: diagnostic.severity().to_string(),
        message: diagnostic.message().to_owned(),
        fields: diagnostic
            .fields()
            .iter()
            .map(|field| (field.name.to_string(), field.value.to_string()))
            .collect(),
        labels: diagnostic
            .labels()
            .iter()
            .map(|label| Label {
                message: label.message.clone(),
                range: range_of(label.span, sources),
            })
            .collect(),
        notes: notes(diagnostic),
        hints: diagnostic.hints().to_vec(),
        rendered: Renderer::plain(sources).show(diagnostic),
    }
}

/// Returns the range of a span in its text in `sources`,
/// or `None` if `sources` does not hold the text.
fn range_of(span: Span, sources: &SourceTexts) -> Option<SourceRange> {
    let source = sources.name(span.file)?;
    let text = sources.text(span.file);
    let lines = Utf16Lines::of(text);
    let (line, column) = lines.position(text, span.start as usize);
    let (end_line, end_column) = lines.position(text, span.end as usize);

    Some(SourceRange {
        source: source.to_owned(),
        line: line + 1,
        column: column + 1,
        end_line: end_line + 1,
        end_column: end_column + 1,
        line_text: lines.content(text, line).to_owned(),
    })
}

/// Returns a diagnostic whose hints name the methods of the JavaScript API.
///
/// The engine's hints name no method, since its frontends name their methods differently.
/// For [NO_CLIENT](nemo::codes::NO_CLIENT), [METHOD_SUSPENDED](nemo::codes::METHOD_SUSPENDED)
/// and [PARAMETER_WITHOUT_VALUE](nemo::codes::PARAMETER_WITHOUT_VALUE), the remedy itself
/// depends on the frontend, so their hints are replaced.
/// [NO_SUCH_RESOURCE](nemo::codes::NO_SUCH_RESOURCE) has no hint in the engine,
/// and gets the one that names `registerResource`.
fn with_browser_hints(diagnostic: nemo::diagnostics::Diagnostic) -> nemo::diagnostics::Diagnostic {
    let code = diagnostic.code();
    if code == nemo::codes::NO_CLIENT {
        diagnostic.without_hints().with_hint(
            "call `reasonAsync`, which fetches the data, \
             or `startReason`, and pass the responses to `resume`",
        )
    } else if code == nemo::codes::METHOD_SUSPENDED {
        diagnostic
            .without_hints()
            .with_hint("pass the responses to `resume`, or call `cancelSuspended`")
    } else if code == nemo::codes::PARAMETER_WITHOUT_VALUE {
        diagnostic
            .without_hints()
            .with_hint("give it a value with `setParameter`")
    } else if code == nemo::codes::NO_SUCH_RESOURCE {
        diagnostic.with_hint("provide the resource with `registerResource`")
    } else {
        diagnostic
    }
}

/// Returns the JavaScript form of a list of diagnostics.
pub(crate) fn to_js(diagnostics: &[Diagnostic]) -> JsValue {
    // The fields are a plain object, and not a `Map`.
    let serializer = serde_wasm_bindgen::Serializer::new().serialize_maps_as_objects(true);

    diagnostics
        .serialize(&serializer)
        .expect("plain data serializes")
}

/// Returns the `Error` to throw for the diagnostics of a failed call.
///
/// The error's message joins the renderings of the diagnostics,
/// and its `diagnostics` property lists them as plain data.
/// The hints name the bindings' methods, as [with_browser_hints] describes.
pub(crate) fn throw(
    diagnostics: Vec<nemo::diagnostics::Diagnostic>,
    sources: &SourceTexts,
) -> JsValue {
    let resolved: Vec<Diagnostic> = diagnostics
        .into_iter()
        .map(|diagnostic| resolve(&with_browser_hints(diagnostic), sources))
        .collect();
    let message = resolved
        .iter()
        .map(|diagnostic| diagnostic.rendered.trim_end())
        .collect::<Vec<_>>()
        .join("\n");
    let error = js_sys::Error::new(&message);
    let _ = js_sys::Reflect::set(&error, &JsValue::from_str("diagnostics"), &to_js(&resolved));
    error.into()
}
