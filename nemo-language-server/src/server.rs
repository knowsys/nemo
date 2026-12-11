//! The protocol layer of the language server.
//!
//! It only translates between the protocol's types and the types of the other modules.
//! What a Nemo program means is known to [Workspace] and the documents it keeps,
//! so this module can be replaced to use another protocol framework without losing any
//! of that.

use std::{
    collections::HashMap,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nemo_physical::diagnostics::{Diagnostic as Report, Severity};
use tokio::sync::RwLock;
use tower_lsp_server::{
    Client, LanguageServer,
    jsonrpc::{self, Result},
    ls_types::{
        CompletionItem, CompletionItemKind, CompletionOptions, CompletionParams,
        CompletionResponse, CompletionTextEdit, Diagnostic, DiagnosticRelatedInformation,
        DiagnosticSeverity, DidChangeTextDocumentParams, DidCloseTextDocumentParams,
        DidOpenTextDocumentParams, DocumentFormattingParams, DocumentHighlight,
        DocumentHighlightKind, DocumentHighlightParams, DocumentSymbol, DocumentSymbolParams,
        DocumentSymbolResponse, Documentation, GotoDefinitionParams, GotoDefinitionResponse, Hover,
        HoverContents, HoverParams, HoverProviderCapability, InitializeParams, InitializeResult,
        InlayHint, InlayHintKind, InlayHintLabel, InlayHintParams, InsertTextFormat, Location,
        MarkupContent, MarkupKind, MessageType, NumberOrString, OneOf, Position,
        PrepareRenameResponse, Range, ReferenceParams, RenameOptions, RenameParams,
        ServerCapabilities, ServerInfo, SymbolKind, TextDocumentPositionParams,
        TextDocumentSyncCapability, TextDocumentSyncKind, TextEdit, Uri, WorkspaceEdit,
    },
};

use crate::{
    completion::{self, Category, Insert, Suggestion},
    document::Document,
    hover,
    symbols::{Entry, Kind, Use},
    workspace::Workspace,
};

/// The language server, which keeps the open documents and reports to the client.
#[derive(Debug)]
pub struct Server {
    /// The connection to the client, on which diagnostics and log messages are sent.
    client: Client,
    /// The open documents.
    workspace: Arc<RwLock<Workspace>>,
    /// Whether the client accepts completions that are snippets, as it says when it
    /// initializes.
    snippets: AtomicBool,
}

impl Server {
    /// Creates a server that reports to `client`.
    pub fn new(client: Client) -> Self {
        Self {
            client,
            workspace: Arc::new(RwLock::new(Workspace::new())),
            snippets: AtomicBool::new(false),
        }
    }

    /// Stores the new text of a document with its `version`, and publishes the diagnostics of
    /// every document that the workspace checked: this one, and the other open documents
    /// whose check can read it.
    async fn refresh(&self, uri: Uri, text: String, version: i32) {
        let mut workspace = self.workspace.write().await;
        let checked = workspace.set(uri.as_str(), text, version);
        self.publish(publications(&workspace, &checked)).await;
    }

    /// Sends diagnostics to the client.
    ///
    /// The caller holds the workspace's write lock until they are sent,
    /// so that diagnostics are sent in the order of the checks that found them.
    /// A document that is checked again keeps its version,
    /// so the client cannot tell its older diagnostics from its newer ones by the version.
    async fn publish(&self, publications: Vec<Publication>) {
        for publication in publications {
            self.client
                .publish_diagnostics(
                    publication.uri,
                    publication.diagnostics,
                    Some(publication.version),
                )
                .await;
        }
    }
}

impl LanguageServer for Server {
    async fn initialize(&self, params: InitializeParams) -> Result<InitializeResult> {
        let snippets = params
            .capabilities
            .text_document
            .and_then(|document| document.completion)
            .and_then(|completion| completion.completion_item)
            .and_then(|item| item.snippet_support)
            .unwrap_or(false);
        self.snippets.store(snippets, Ordering::Relaxed);
        Ok(InitializeResult {
            capabilities: ServerCapabilities {
                // With full sync, each edit sends the whole text. Parsing the whole text on
                // each edit is fast enough, and incremental sync would gain nothing while the
                // parser is not incremental.
                text_document_sync: Some(TextDocumentSyncCapability::Kind(
                    TextDocumentSyncKind::FULL,
                )),
                document_symbol_provider: Some(OneOf::Left(true)),
                hover_provider: Some(HoverProviderCapability::Simple(true)),
                definition_provider: Some(OneOf::Left(true)),
                references_provider: Some(OneOf::Left(true)),
                document_highlight_provider: Some(OneOf::Left(true)),
                document_formatting_provider: Some(OneOf::Left(true)),
                rename_provider: Some(OneOf::Right(RenameOptions {
                    // The editor asks what may be renamed before it asks for a new name,
                    // so a rename on something that cannot be renamed is refused at once.
                    prepare_provider: Some(true),
                    work_done_progress_options: Default::default(),
                })),
                completion_provider: Some(CompletionOptions {
                    // The marker at the start of a word decides what the word can be,
                    // so typing a marker opens the list of completions.
                    trigger_characters: Some(["@", "?", "!", "$", "#"].map(String::from).to_vec()),
                    ..CompletionOptions::default()
                }),
                inlay_hint_provider: Some(OneOf::Left(true)),
                ..ServerCapabilities::default()
            },
            server_info: Some(ServerInfo {
                name: String::from("nemo-language-server"),
                version: Some(String::from(env!("CARGO_PKG_VERSION"))),
            }),
            // Left unset, which means the protocol's default of UTF-16,
            // in which [Utf16Lines](nemo::diagnostics::Utf16Lines) counts.
            offset_encoding: None,
        })
    }

    async fn shutdown(&self) -> Result<()> {
        Ok(())
    }

    async fn did_open(&self, params: DidOpenTextDocumentParams) {
        let document = params.text_document;
        self.refresh(document.uri, document.text, document.version)
            .await;
    }

    async fn did_change(&self, params: DidChangeTextDocumentParams) {
        // With full sync, a change contains the whole text and no range. A client that sends
        // ranges anyway ignores what this server announced. Taking a range's text as the whole
        // document would replace the document with a fragment, so only the last change
        // without a range is used.
        let whole = params
            .content_changes
            .into_iter()
            .rfind(|change| change.range.is_none());
        let Some(change) = whole else {
            self.client
                .log_message(
                    MessageType::WARNING,
                    "an edit arrived as a range, but this server syncs whole documents",
                )
                .await;
            return;
        };
        self.refresh(
            params.text_document.uri,
            change.text,
            params.text_document.version,
        )
        .await;
    }

    async fn did_close(&self, params: DidCloseTextDocumentParams) {
        let uri = params.text_document.uri;
        let mut workspace = self.workspace.write().await;
        let checked = workspace.remove(uri.as_str());
        // Publishing no diagnostics makes the editor clear those of the closed document.
        self.client.publish_diagnostics(uri, Vec::new(), None).await;
        self.publish(publications(&workspace, &checked)).await;
    }

    async fn document_symbol(
        &self,
        params: DocumentSymbolParams,
    ) -> Result<Option<DocumentSymbolResponse>> {
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(params.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let symbols = outline(document, document.symbols().outline());
        Ok(Some(DocumentSymbolResponse::Nested(symbols)))
    }

    async fn hover(&self, params: HoverParams) -> Result<Option<Hover>> {
        let position = params.text_document_position_params;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(position.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let offset = document.offset(position.position.line, position.position.character);
        let Some((text, span)) = hover::describe(document, offset) else {
            return Ok(None);
        };
        Ok(Some(Hover {
            contents: HoverContents::Markup(MarkupContent {
                kind: MarkupKind::Markdown,
                value: text,
            }),
            range: Some(range(document, span)),
        }))
    }

    async fn goto_definition(
        &self,
        params: GotoDefinitionParams,
    ) -> Result<Option<GotoDefinitionResponse>> {
        let position = params.text_document_position_params;
        let uri = position.text_document.uri;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(uri.as_str()) else {
            return Ok(None);
        };
        let Some(occurrence) = at(document, position.position) else {
            return Ok(None);
        };
        // In a rule language, the definitions of a predicate are the facts and rule heads
        // that derive its rows.
        let locations: Vec<Location> = document
            .symbols()
            .definitions(&occurrence.name, &occurrence.module)
            .map(|definition| Location {
                uri: uri.clone(),
                range: range(document, definition.span),
            })
            .collect();
        if locations.is_empty() {
            return Ok(None);
        }
        Ok(Some(GotoDefinitionResponse::Array(locations)))
    }

    async fn references(&self, params: ReferenceParams) -> Result<Option<Vec<Location>>> {
        let position = params.text_document_position;
        let uri = position.text_document.uri;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(uri.as_str()) else {
            return Ok(None);
        };
        let Some(occurrence) = at(document, position.position) else {
            return Ok(None);
        };
        let include_declaration = params.context.include_declaration;
        let locations: Vec<Location> = document
            .symbols()
            .occurrences(&occurrence.name, &occurrence.module)
            .filter(|other| include_declaration || other.used != Use::Derives)
            .map(|other| Location {
                uri: uri.clone(),
                range: range(document, other.span),
            })
            .collect();
        Ok(Some(locations))
    }

    async fn completion(&self, params: CompletionParams) -> Result<Option<CompletionResponse>> {
        let position = params.text_document_position;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(position.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let offset = document.offset(position.position.line, position.position.character);
        let completion =
            completion::complete(document, offset, self.snippets.load(Ordering::Relaxed));
        // Each suggestion replaces the typed word, with the marker it starts with,
        // which the editor's own idea of a word may leave out.
        let (start, end) = completion.replaced;
        let (start_line, start_character) = document.position(start);
        let (end_line, end_character) = document.position(end);
        let replaced = Range::new(
            Position::new(start_line, start_character),
            Position::new(end_line, end_character),
        );
        let items = completion
            .suggestions
            .into_iter()
            .map(|suggestion| item(suggestion, replaced))
            .collect();
        Ok(Some(CompletionResponse::Array(items)))
    }

    async fn document_highlight(
        &self,
        params: DocumentHighlightParams,
    ) -> Result<Option<Vec<DocumentHighlight>>> {
        let position = params.text_document_position_params;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(position.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let Some(occurrence) = at(document, position.position) else {
            return Ok(None);
        };
        let highlights: Vec<DocumentHighlight> = document
            .symbols()
            .occurrences(&occurrence.name, &occurrence.module)
            .filter_map(|other| {
                let span = document.name_span(&other.name, other.span)?;
                Some(DocumentHighlight {
                    range: range(document, span),
                    kind: Some(match other.used {
                        Use::Derives => DocumentHighlightKind::WRITE,
                        Use::Reads => DocumentHighlightKind::READ,
                    }),
                })
            })
            .collect();
        Ok(Some(highlights))
    }

    async fn inlay_hint(&self, params: InlayHintParams) -> Result<Option<Vec<InlayHint>>> {
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(params.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let start = document.offset(params.range.start.line, params.range.start.character);
        let end = document.offset(params.range.end.line, params.range.end.character);
        let hints = document
            .hints()
            .iter()
            .filter(|hint| start <= hint.offset && hint.offset < end)
            .map(|hint| {
                let (line, character) = document.position(hint.offset);
                InlayHint {
                    position: Position::new(line, character),
                    label: InlayHintLabel::String(hint.label.clone()),
                    kind: Some(InlayHintKind::PARAMETER),
                    text_edits: None,
                    tooltip: None,
                    padding_left: None,
                    padding_right: Some(true),
                    data: None,
                }
            })
            .collect();
        Ok(Some(hints))
    }

    async fn prepare_rename(
        &self,
        params: TextDocumentPositionParams,
    ) -> Result<Option<PrepareRenameResponse>> {
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(params.text_document.uri.as_str()) else {
            return Ok(None);
        };
        let Some(occurrence) = at(document, params.position) else {
            return Ok(None);
        };
        let Some(span) = document.name_span(&occurrence.name, occurrence.span) else {
            return Ok(None);
        };
        Ok(Some(PrepareRenameResponse::RangeWithPlaceholder {
            range: range(document, span),
            placeholder: occurrence.name.clone(),
        }))
    }

    async fn rename(&self, params: RenameParams) -> Result<Option<WorkspaceEdit>> {
        let position = params.text_document_position;
        let uri = position.text_document.uri;
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(uri.as_str()) else {
            return Ok(None);
        };
        let Some(occurrence) = at(document, position.position) else {
            return Ok(None);
        };

        // Either every occurrence of the name is renamed or none is,
        // since renaming only some of them would change the program's meaning.
        let mut edits = Vec::new();
        for other in document
            .symbols()
            .occurrences(&occurrence.name, &occurrence.module)
        {
            let Some(span) = document.name_span(&other.name, other.span) else {
                return Err(jsonrpc::Error::invalid_params(format!(
                    "`{}` cannot be renamed: one of its occurrences could not be \
                     found inside the statement that holds it",
                    occurrence.name
                )));
            };
            edits.push(TextEdit {
                range: range(document, span),
                new_text: params.new_name.clone(),
            });
        }
        Ok(Some(WorkspaceEdit {
            changes: Some(HashMap::from([(uri, edits)])),
            ..WorkspaceEdit::default()
        }))
    }

    async fn formatting(&self, params: DocumentFormattingParams) -> Result<Option<Vec<TextEdit>>> {
        let workspace = self.workspace.read().await;
        let Some(document) = workspace.get(params.text_document.uri.as_str()) else {
            return Ok(None);
        };
        // A document with an error is not formatted,
        // since printing only the statements that parsed would delete the rest of it.
        if document
            .diagnostics()
            .iter()
            .any(|report| report.severity() == Severity::Error)
        {
            return Ok(None);
        }
        let edits = crate::format::edits(document.statements(), document.text())
            .into_iter()
            .map(|edit| TextEdit {
                range: range(document, edit.span),
                new_text: edit.text,
            })
            .collect();
        Ok(Some(edits))
    }
}

/// The diagnostics of an open document, for the version of its text that was checked.
struct Publication {
    /// The document.
    uri: Uri,
    /// The diagnostics, in the protocol's types.
    diagnostics: Vec<Diagnostic>,
    /// The editor's version of the text, with which the client discards diagnostics of an older
    /// version.
    version: i32,
}

/// Returns the diagnostics to publish for the open documents with the given URIs, in order.
///
/// A report whose labels all lie in other files, such as an error inside a module that
/// a document uses, belongs to those files, and is not published for the document.
fn publications(workspace: &Workspace, uris: &[String]) -> Vec<Publication> {
    let mut publications = Vec::new();
    for key in uris {
        // Each key of the workspace is the text of a URI that the client sent,
        // so it parses again.
        let (Ok(uri), Some(document), Some(version)) = (
            Uri::from_str(key),
            workspace.get(key),
            workspace.version(key),
        ) else {
            continue;
        };

        let diagnostics = document
            .diagnostics()
            .iter()
            .filter(|report| {
                report.labels().is_empty()
                    || report
                        .labels()
                        .iter()
                        .any(|label| document.holds(label.span))
            })
            .map(|report| translate(document, &uri, report))
            .collect();
        publications.push(Publication {
            uri,
            diagnostics,
            version,
        });
    }
    publications
}

/// Returns a suggestion as a completion item that replaces the range `replaced`.
fn item(suggestion: Suggestion, replaced: Range) -> CompletionItem {
    let (new_text, format) = match suggestion.insert {
        Insert::Text(text) => (text, InsertTextFormat::PLAIN_TEXT),
        Insert::Snippet(text) => (text, InsertTextFormat::SNIPPET),
    };
    CompletionItem {
        kind: Some(match suggestion.category {
            Category::Predicate => CompletionItemKind::STRUCT,
            Category::Variable => CompletionItemKind::VARIABLE,
            Category::Parameter => CompletionItemKind::CONSTANT,
            Category::Function => CompletionItemKind::FUNCTION,
            Category::Keyword => CompletionItemKind::KEYWORD,
            Category::Format => CompletionItemKind::ENUM_MEMBER,
            Category::OptionName => CompletionItemKind::PROPERTY,
            Category::Type => CompletionItemKind::TYPE_PARAMETER,
            Category::Module => CompletionItemKind::MODULE,
        }),
        detail: suggestion.detail,
        documentation: suggestion.documentation.map(|value| {
            Documentation::MarkupContent(MarkupContent {
                kind: MarkupKind::Markdown,
                value,
            })
        }),
        // The editor sorts by this text, so the rank orders the kinds of suggestions.
        sort_text: Some(format!("{}{}", suggestion.rank, suggestion.label)),
        insert_text_format: Some(format),
        text_edit: Some(CompletionTextEdit::Edit(TextEdit {
            range: replaced,
            new_text,
        })),
        label: suggestion.label,
        ..CompletionItem::default()
    }
}

/// Returns the occurrence of a name at a protocol position, if there is one.
fn at(document: &Document, position: Position) -> Option<&crate::symbols::Occurrence> {
    let offset = document.offset(position.line, position.character);
    document.symbols().at(offset)
}

/// Returns outline entries as the protocol's document symbols, with the entries inside a
/// `@module` block as the block's children.
fn outline(document: &Document, entries: &[Entry]) -> Vec<DocumentSymbol> {
    entries
        .iter()
        .map(|entry| {
            let range = range(document, entry.span);
            #[allow(deprecated)]
            DocumentSymbol {
                name: entry.name.clone(),
                detail: entry.detail.clone(),
                kind: match entry.kind {
                    Kind::Fact => SymbolKind::CONSTANT,
                    Kind::Rule => SymbolKind::FUNCTION,
                    Kind::Directive => SymbolKind::NAMESPACE,
                    Kind::Module => SymbolKind::MODULE,
                },
                tags: None,
                deprecated: None,
                range,
                selection_range: range,
                children: (!entry.children.is_empty()).then(|| outline(document, &entry.children)),
            }
        })
        .collect()
}

/// Returns a span as the protocol's range.
fn range(document: &Document, span: nemo::model::Span) -> Range {
    let ((start_line, start_character), (end_line, end_character)) = document.range(span);
    Range {
        start: Position::new(start_line, start_character),
        end: Position::new(end_line, end_character),
    }
}

/// Returns a report as a protocol diagnostic.
///
/// The first label in this document gives the diagnostic's range,
/// and the other labels in this document become related information.
fn translate(document: &Document, uri: &Uri, report: &Report) -> Diagnostic {
    // A label pointing into another file has no range in this one, and
    // giving it one anyway would put the report somewhere it does not
    // belong. Its message survives, in the text.
    let mut labels = report
        .labels()
        .iter()
        .filter(|label| document.holds(label.span));
    let anchor = labels.next().map(|label| label.span);
    let related: Vec<DiagnosticRelatedInformation> = labels
        .map(|label| DiagnosticRelatedInformation {
            location: Location {
                uri: uri.clone(),
                range: range(document, label.span),
            },
            message: label.message.clone(),
        })
        .collect();

    Diagnostic {
        // A report without labels is about the file rather than a place in it,
        // and the protocol can only place it at the start.
        range: anchor.map_or_else(
            || Range::new(Position::new(0, 0), Position::new(0, 0)),
            |span| range(document, span),
        ),
        severity: Some(match report.severity() {
            Severity::Error => DiagnosticSeverity::ERROR,
            Severity::Warning => DiagnosticSeverity::WARNING,
        }),
        code: Some(NumberOrString::String(report.code().to_string())),
        code_description: None,
        source: Some(String::from("nemo")),
        message: message(report),
        related_information: (!related.is_empty()).then_some(related),
        tags: None,
        data: None,
    }
}

/// Returns the text of a report: its message, the message of its first label,
/// and its notes and hints.
///
/// A first label without a message adds nothing.
fn message(report: &Report) -> String {
    let mut message = report.message().to_owned();
    if let Some(label) = report.labels().first()
        && !label.message.is_empty()
    {
        message.push_str(&format!(": {}", label.message));
    }
    for note in report.notes() {
        message.push_str(&format!("\nnote: {note}"));
    }
    for hint in report.hints() {
        message.push_str(&format!("\nhelp: {hint}"));
    }
    message
}
