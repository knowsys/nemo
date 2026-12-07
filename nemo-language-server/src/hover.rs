//! The hover text of the name under the cursor.
//!
//! It shows a predicate's signature and where its facts come from, a variable's type,
//! what a builtin or an aggregate computes, and a value label's declaration.

use nemo::{
    model::{BuiltinDocumentation, Span, VariableKind},
    values::TypeSyntax,
};

use crate::{
    document::Document,
    symbols::{Mention, Occurrence, Origin},
};

/// Returns the hover text, in Markdown, of what is at a byte offset, with the span it
/// describes, or `None` if there is nothing to describe there.
pub(crate) fn describe(document: &Document, offset: u32) -> Option<(String, Span)> {
    let symbols = document.symbols();
    if let Some(mentioned) = symbols.mention_at(offset) {
        let module = symbols.module_at(offset);
        return mention(document, &mentioned.mention, module).map(|text| (text, mentioned.span));
    }
    let occurrence = symbols.at(offset)?;
    Some((predicate(document, occurrence), occurrence.span))
}

/// Returns the hover text of a predicate: its signature, where its facts come from,
/// and its documentation.
fn predicate(document: &Document, occurrence: &Occurrence) -> String {
    format!(
        "{}\n\n{}",
        code(&signature(document, occurrence)),
        about(document, &occurrence.name, &occurrence.module)
    )
}

/// Returns the signature of a predicate.
///
/// The signature of a declared predicate is its declaration.
/// Any other predicate's signature lists the argument types that the check inferred,
/// and is only its name if they are not known.
pub(crate) fn signature(document: &Document, occurrence: &Occurrence) -> String {
    let name = &occurrence.name;
    let module = occurrence.module.as_slice();
    if let Some(documentation) = document.documentation(module, name) {
        return documentation.signature.clone();
    }
    // The check knows the types of a block's predicates only under the names of the copies
    // that `@use`s make, so a predicate inside a block shows none.
    let inferred = match module {
        [] => document.types().predicate(&occurrence.identifier),
        _ => None,
    };
    match inferred {
        Some(types) => {
            let columns: Vec<String> = types
                .iter()
                .map(|datatype| TypeSyntax::of(datatype).to_string())
                .collect();
            format!("{name}({})", columns.join(", "))
        }
        None => name.clone(),
    }
}

/// Returns where a predicate of a module comes from, and its documentation, in Markdown.
pub(crate) fn about(document: &Document, name: &str, module: &[String]) -> String {
    let mut text = sources(document, name, module);
    // The comment above the declaration documents the predicate.
    // Without one, the comments above the statements that derive it do.
    let comment = document
        .documentation(module, name)
        .and_then(|documentation| documentation.comment.as_ref());
    let comments = match comment {
        Some(comment) => std::slice::from_ref(comment),
        None => document.comments(module, name),
    };
    for comment in comments {
        text.push_str("\n\n");
        text.push_str(comment);
    }
    text
}

/// Returns where a predicate of a module comes from, and whether it is an output of the
/// module, as `stated as facts, derived by rules · output` or `imported from csv`.
fn sources(document: &Document, name: &str, module: &[String]) -> String {
    let symbols = document.symbols();
    let origins: Vec<&Origin> = symbols
        .definitions(name, module)
        .filter_map(|occurrence| occurrence.origin.as_ref())
        .collect();
    let mut formats: Vec<&str> = Vec::new();
    for origin in &origins {
        if let Origin::Import(format) = origin
            && !formats.contains(&format.as_str())
        {
            formats.push(format);
        }
    }

    let mut phrases: Vec<String> = Vec::new();
    if origins.contains(&&Origin::Fact) {
        phrases.push(String::from("stated as facts"));
    }
    if origins.contains(&&Origin::Rule) {
        phrases.push(String::from("derived by rules"));
    }
    if !formats.is_empty() {
        phrases.push(format!("imported from {}", formats.join(" and ")));
    }
    if origins.contains(&&Origin::Input) {
        phrases.push(String::from("given as an input"));
    }

    let mut text = if phrases.is_empty() {
        String::from("nothing gives it facts")
    } else {
        phrases.join(", ")
    };
    if symbols.is_output(name, module) {
        text.push_str(" · output");
    }
    text
}

/// Returns the hover text of a variable, a builtin, an aggregate or a value label,
/// or `None` if there is nothing to say about it.
///
/// There is nothing to say, for example, about a variable whose type is not known,
/// about a parameter, or about a value label that no `@type` declares.
///
/// `module` names the `@module` blocks around the mention, whose `@type`s declare its labels.
fn mention(document: &Document, mention: &Mention, module: &[String]) -> Option<String> {
    match mention {
        Mention::Variable(variable, rule) => {
            let datatype = match variable.kind {
                // An existential variable stands for a null that the rule creates.
                VariableKind::Existential => String::from("null"),
                VariableKind::Universal => {
                    let rule = document.slice(*rule);
                    let datatype = document.types().variable(rule, &variable.name)?;
                    TypeSyntax::of(datatype).to_string()
                }
                VariableKind::Global | VariableKind::Anonymous => return None,
            };
            Some(code(&format!("{variable}: {datatype}")))
        }
        Mention::Builtin(operator) => Some(builtin(&operator.documentation())),
        Mention::Aggregate(kind) => Some(builtin(&kind.documentation())),
        Mention::Label(label) => {
            let documentation = document.label(module, label)?;
            let mut text = code(&documentation.signature);
            if let Some(comment) = &documentation.comment {
                text.push_str("\n\n");
                text.push_str(comment);
            }
            Some(text)
        }
    }
}

/// Returns the hover text of a builtin or an aggregate: its signatures, and what it computes.
pub(crate) fn builtin(documentation: &BuiltinDocumentation) -> String {
    format!(
        "{}\n\n{}",
        code(&documentation.signatures.join("\n")),
        documentation.summary
    )
}

/// Returns source text as a Markdown code block of Nemo code.
fn code(source: &str) -> String {
    let wall = fence(source);
    format!("{wall}nemo\n{source}\n{wall}")
}

/// Returns a code fence of at least three backticks that is longer than the longest run of
/// backticks in `text`, so that the text cannot close it.
fn fence(text: &str) -> String {
    let mut longest = 0;
    let mut run = 0;
    for character in text.chars() {
        run = if character == '`' { run + 1 } else { 0 };
        longest = longest.max(run);
    }
    "`".repeat(longest.max(2) + 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A fence has three backticks, or one more than the longest run of backticks in the text.
    #[test]
    fn a_fence_outlasts_the_backticks_it_encloses() {
        assert_eq!(fence("p(1)"), "```");
        assert_eq!(fence("p(\"a ```` b\")"), "`````");
    }
}
