//! The documents a session has open.

use std::{collections::HashMap, path::PathBuf};

use crate::document::Document;

/// The open documents, keyed by the URIs that the editor uses for them.
///
/// The server keeps no other state: a document is parsed when it changes,
/// checked again when another document changes whose file its check looked for,
/// and every request reads it from here.
#[derive(Debug, Default)]
pub(crate) struct Workspace {
    /// The documents, by URI.
    documents: HashMap<String, OpenDocument>,
}

/// An open document, with the version that the editor gave its text.
#[derive(Debug)]
struct OpenDocument {
    /// The document, parsed and checked.
    document: Document,
    /// The editor's version of the document's text.
    version: i32,
}

impl Workspace {
    /// Creates an empty workspace.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Stores the text of an opened or edited document with the editor's version of it,
    /// parses and checks it, and checks again the other open documents that depend on it
    /// (see [check_users](Self::check_users)).
    ///
    /// Returns the URIs of the documents that were checked: this one first, then the others
    /// in the order of their URIs.
    /// A `@use` in a document reads another open document's text, if there is one,
    /// rather than the file on disk.
    /// If the text does not parse, the document keeps the types of its previous text,
    /// as [inherit_types](Document::inherit_types) describes.
    pub(crate) fn set(
        &mut self,
        uri: impl Into<String>,
        text: String,
        version: i32,
    ) -> Vec<String> {
        let uri = uri.into();
        let document = self.check(&uri, text);
        self.documents
            .insert(uri.clone(), OpenDocument { document, version });

        let users = self.check_users(&uri);
        std::iter::once(uri).chain(users).collect()
    }

    /// Removes a closed document, and checks again the other open documents that depend on it
    /// (see [check_users](Self::check_users)), whose `@use`s read the file on disk instead.
    ///
    /// Returns the URIs of the documents that were checked, in order.
    pub(crate) fn remove(&mut self, uri: &str) -> Vec<String> {
        self.documents.remove(uri);
        self.check_users(uri)
    }

    /// Returns the document a URI addresses, if it is open.
    pub(crate) fn get(&self, uri: &str) -> Option<&Document> {
        self.documents.get(uri).map(|open| &open.document)
    }

    /// Returns the editor's version of an open document's text.
    pub(crate) fn version(&self, uri: &str) -> Option<i32> {
        self.documents.get(uri).map(|open| open.version)
    }

    /// Parses and checks a text as the document at `uri`, against the other open documents.
    ///
    /// If the text does not parse, the document keeps the types of the document at `uri` that
    /// it replaces.
    fn check(&self, uri: &str, text: String) -> Document {
        let open: Vec<(PathBuf, &str)> = self
            .documents
            .iter()
            .filter(|(other, _)| other.as_str() != uri)
            .filter_map(|(other, open)| Some((file_path(other)?, open.document.text())))
            .collect();
        let mut document = Document::new(text, file_path(uri), &open);
        if let Some(previous) = self.documents.get(uri) {
            document.inherit_types(&previous.document);
        }

        document
    }

    /// Checks again every open document other than `changed` whose check looked for a module
    /// at the file of `changed`, with its text and version, and returns their URIs in order.
    ///
    /// The check of a document reads another document only where a `@use` looks for a module,
    /// so the checks of the others do not depend on `changed`.
    /// Neither does any check depend on a document without a file.
    fn check_users(&mut self, changed: &str) -> Vec<String> {
        let Some(path) = file_path(changed) else {
            return Vec::new();
        };

        let mut users: Vec<(String, String)> = self
            .documents
            .iter()
            .filter(|(uri, open)| uri.as_str() != changed && open.document.depends_on(&path))
            .map(|(uri, open)| (uri.clone(), open.document.text().to_owned()))
            .collect();
        users.sort_unstable_by(|(one, _), (other, _)| one.cmp(other));

        for (uri, text) in &users {
            let document = self.check(uri, text.clone());
            if let Some(open) = self.documents.get_mut(uri) {
                open.document = document;
            }
        }

        users.into_iter().map(|(uri, _)| uri).collect()
    }
}

/// Returns the file system path of a `file://` URI, with its escapes decoded.
///
/// Returns `None` for another scheme, for a file on another machine, or for a malformed
/// escape.
/// A document without a path has no directory relative to which its modules are found.
fn file_path(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let slash = rest.find('/')?;
    let (authority, path) = rest.split_at(slash);
    if !(authority.is_empty() || authority.eq_ignore_ascii_case("localhost")) {
        return None;
    }
    let decoded = percent_decode(path)?;
    // A Windows drive path arrives as `/c:/…`, where the leading slash belongs to the URI,
    // not to the path.
    let bytes = decoded.as_bytes();
    if bytes.len() >= 3 && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' {
        return Some(PathBuf::from(&decoded[1..]));
    }
    Some(PathBuf::from(decoded))
}

/// Decodes the `%xx` escapes of a text as UTF-8 bytes.
///
/// Returns `None` if an escape is malformed or the result is not UTF-8,
/// so that a path is never guessed.
fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                let hex = std::str::from_utf8(bytes.get(index + 1..index + 3)?).ok()?;
                decoded.push(u8::from_str_radix(hex, 16).ok()?);
                index += 3;
            }
            byte => {
                decoded.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(decoded).ok()
}

#[cfg(test)]
mod tests {
    use nemo_physical::diagnostics::{Code, Diagnostic, Severity};

    use super::*;

    /// Setting a document's text again replaces its index, and removing the document closes
    /// it.
    #[test]
    fn a_document_is_reparsed_when_it_changes() {
        let mut workspace = Workspace::new();
        workspace.set("file:///a.rls", "p(1) .\n".to_string(), 1);
        assert_eq!(
            workspace
                .get("file:///a.rls")
                .expect("it is open")
                .symbols()
                .occurrences("p", &[])
                .count(),
            1
        );

        workspace.set("file:///a.rls", "q(1) .\n".to_string(), 2);
        let document = workspace.get("file:///a.rls").expect("it is still open");
        assert_eq!(document.symbols().occurrences("p", &[]).count(), 0);
        assert_eq!(document.symbols().occurrences("q", &[]).count(), 1);
        assert_eq!(workspace.version("file:///a.rls"), Some(2));

        workspace.remove("file:///a.rls");
        assert!(workspace.get("file:///a.rls").is_none());
    }

    /// A `@use` resolves to an open document whose file does not exist on disk.
    #[test]
    fn a_use_resolves_to_an_open_document() {
        // Neither file exists on disk. The module is the text that the editor holds,
        // and the document that uses it is checked against that text.
        let mut workspace = Workspace::new();
        workspace.set(TC, OFFERS_REACH.to_string(), 1);
        workspace.set(MAIN, USES_REACH.to_string(), 1);
        let document = workspace.get(MAIN).expect("it is open");
        assert!(
            document.diagnostics().is_empty(),
            "{:?}",
            document.diagnostics()
        );
    }

    /// The URI of a program that uses the module `tc`.
    const MAIN: &str = "file:///nowhere/main.rls";

    /// The URI of the module `tc` beside [MAIN].
    const TC: &str = "file:///nowhere/tc.rls";

    /// A program that uses the predicate `reach` of the module `tc`.
    const USES_REACH: &str =
        "link(1, 2) .\n@use tc { edge: link } as t .\nout(?x) :- t::reach(?x, ?y) .\n";

    /// A module that offers `reach`.
    const OFFERS_REACH: &str = "@input edge .\n@output reach .\nreach(?x, ?y) :- edge(?x, ?y) .\n";

    /// Returns the codes of an open document's diagnostics.
    fn codes(workspace: &Workspace, uri: &str) -> Vec<Code> {
        workspace
            .get(uri)
            .expect("it is open")
            .diagnostics()
            .iter()
            .map(Diagnostic::code)
            .collect()
    }

    /// A program is checked again when the module that it uses is opened, edited and closed,
    /// and keeps its own text and version.
    #[test]
    fn a_program_is_checked_again_when_its_module_changes() {
        let mut workspace = Workspace::new();
        workspace.set(MAIN, USES_REACH.to_string(), 1);
        assert_eq!(codes(&workspace, MAIN), [nemo::codes::NO_SUCH_MODULE]);

        // Opening the module checks the program against the module's text.
        let checked = workspace.set(TC, OFFERS_REACH.to_string(), 1);
        assert_eq!(checked, [TC, MAIN]);
        assert_eq!(codes(&workspace, MAIN), []);

        // A module that does not offer `reach` fails the program, and one that offers it does
        // not.
        let checked = workspace.set(
            TC,
            "@input edge .\n@output step .\nstep(?x, ?y) :- edge(?x, ?y) .\n".to_string(),
            2,
        );
        assert_eq!(checked, [TC, MAIN]);
        let problems = workspace.get(MAIN).expect("it is open").diagnostics();
        assert!(
            problems
                .iter()
                .any(|problem| problem.severity() == Severity::Error),
            "{problems:?}"
        );
        workspace.set(TC, OFFERS_REACH.to_string(), 3);
        assert_eq!(codes(&workspace, MAIN), []);

        // Closing the module leaves the program with the file on disk, which does not exist.
        let checked = workspace.remove(TC);
        assert_eq!(checked, [MAIN]);
        assert_eq!(codes(&workspace, MAIN), [nemo::codes::NO_SUCH_MODULE]);

        let program = workspace.get(MAIN).expect("it is open");
        assert_eq!(program.text(), USES_REACH);
        assert_eq!(workspace.version(MAIN), Some(1));
    }

    /// A document that changes is checked once, and of the other documents only those are
    /// checked again that looked for its file, also from a `@module` block.
    #[test]
    fn only_the_documents_that_looked_for_a_file_are_checked_again() {
        let block = "file:///nowhere/block.rls";
        let plain = "file:///nowhere/plain.rls";
        let mut workspace = Workspace::new();
        workspace.set(MAIN, USES_REACH.to_string(), 1);
        workspace.set(
            block,
            "link(1, 2) .\n@module m {\n    @use tc { edge: link } as t .\n}\n".to_string(),
            1,
        );
        workspace.set(plain, "p(1) .\n".to_string(), 1);

        assert_eq!(
            workspace.set(TC, OFFERS_REACH.to_string(), 1),
            [TC, block, MAIN]
        );
        assert_eq!(workspace.set(plain, "p(2) .\n".to_string(), 2), [plain]);
        assert_eq!(workspace.set(MAIN, USES_REACH.to_string(), 2), [MAIN]);
        assert_eq!(workspace.remove(TC), [block, MAIN]);
    }

    /// A program is checked again when a module changes that its module uses.
    #[test]
    fn a_program_is_checked_again_when_a_module_of_its_module_changes() {
        let inner = "file:///nowhere/inner.rls";
        let mut workspace = Workspace::new();
        workspace.set(
            TC,
            "@use inner {} as i .\n@output reach .\nreach(?x, ?y) :- i::step(?x, ?y) .\n"
                .to_string(),
            1,
        );
        workspace.set(
            MAIN,
            "@use tc {} as t .\nout(?x) :- t::reach(?x, ?y) .\n".to_string(),
            1,
        );
        assert_eq!(codes(&workspace, MAIN), [nemo::codes::NO_SUCH_MODULE]);

        let checked = workspace.set(inner, "@output step . step(1, 2) .\n".to_string(), 1);
        assert_eq!(checked, [inner, MAIN, TC]);
        assert_eq!(codes(&workspace, MAIN), []);
    }

    /// A program is checked again when a file appears where it looked for one and found none:
    /// its module, and a file that can hold a block of the module's name.
    #[test]
    fn a_program_is_checked_again_when_a_file_appears_where_it_looked() {
        let in_directory = "file:///nowhere/lib/tc.rls";
        let beside_directory = "file:///nowhere/lib.rls";
        let uses =
            "link(1, 2) .\n@use lib::tc { edge: link } as t .\nout(?x) :- t::reach(?x, ?y) .\n";
        let mut workspace = Workspace::new();
        workspace.set(MAIN, uses.to_string(), 1);
        assert_eq!(codes(&workspace, MAIN), [nemo::codes::NO_SUCH_MODULE]);

        let checked = workspace.set(in_directory, OFFERS_REACH.to_string(), 1);
        assert_eq!(checked, [in_directory, MAIN]);
        assert_eq!(codes(&workspace, MAIN), []);

        // A block `tc` in the file `lib.rls` has the name of the file `tc.rls` in `lib`.
        let block = format!("@module tc {{\n{OFFERS_REACH}}}\n");
        let checked = workspace.set(beside_directory, block, 1);
        assert_eq!(checked, [beside_directory, MAIN]);
        assert_eq!(codes(&workspace, MAIN), [nemo::codes::AMBIGUOUS_MODULE]);
    }

    /// A local `file://` URI resolves to its decoded path, and any other URI to no path.
    #[test]
    fn file_uris_resolve_to_paths() {
        assert_eq!(
            file_path("file:///c:/rules/my%20program.rls"),
            Some(PathBuf::from("c:/rules/my program.rls"))
        );
        assert_eq!(
            file_path("file:///home/alex/closure.rls"),
            Some(PathBuf::from("/home/alex/closure.rls"))
        );
        assert_eq!(
            file_path("file://localhost/etc/a.rls"),
            Some(PathBuf::from("/etc/a.rls"))
        );
        assert_eq!(file_path("untitled:Untitled-1"), None, "no scheme, no path");
        assert_eq!(file_path("file://server/share/a.rls"), None, "not local");
        assert_eq!(file_path("file:///bad%zz"), None, "a malformed escape");
    }
}
