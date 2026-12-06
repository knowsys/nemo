//! The source texts registered with an engine: the texts that programs were read from,
//! and the module instances made of them.
//!
//! A span points into its text by a source id.
//! A module instance is registered as a source of its own,
//! so that a span says which instance a statement belongs to.
//!
//! A source is either *kept* or *transient*.
//! A kept source stays registered.
//! A transient source was registered for one call,
//! and [sweep](Sources::sweep) drops it once nothing points into it.

use std::{
    collections::{BTreeMap, HashSet},
    sync::{Arc, OnceLock},
};

use nemo_physical::diagnostics::{Diagnostic, Location};

use crate::{
    engine::Engine,
    model::{Program, SourceId, Span, Statement, UseDirective},
    pipeline::Pipeline,
};

/// A source text registered with an engine, as [Engine::sources] lists it.
#[derive(Debug, Clone, Copy)]
pub struct RegisteredSource<'a> {
    /// The source id of the spans that point into the text.
    pub file: SourceId,
    /// The name that diagnostics show for the text, such as its path.
    pub name: &'a str,
    /// The text.
    pub text: &'a str,
}

/// The source texts registered with an engine.
#[derive(Debug, Default)]
pub(crate) struct Sources {
    /// The registered source texts, by source id.
    files: BTreeMap<SourceId, SourceFile>,
    /// The source id that the next registered source gets.
    ///
    /// It is larger than every source id given before, also to a source that was dropped since,
    /// and than the source id of every statement that the engine was given
    /// (see [reserve_files](Sources::reserve_files)).
    next: u32,
}

/// One registered source text, with the name that diagnostics show for it.
#[derive(Debug)]
struct SourceFile {
    /// The name that diagnostics show, as given to [Sources::add], such as a path.
    name: Arc<str>,
    /// The text, shared by the instances of a module file.
    text: Arc<str>,
    /// The byte offsets at which the text's lines start,
    /// computed when first needed and shared like the text.
    lines: Arc<OnceLock<Box<[usize]>>>,
    /// The `@use` directive that made a module instance,
    /// or `None` for a text added with [Sources::add].
    instance: Option<UseDirective>,
    /// Whether the source was registered for one call,
    /// and is dropped once nothing points into it.
    transient: bool,
}

impl SourceFile {
    /// Returns the line and column where a span starts, as [Span::line_column] counts them.
    ///
    /// The line is looked up in the text's line index.
    fn line_column(&self, span: Span) -> (u32, u32) {
        let text = &*self.text;
        let lines = self
            .lines
            .get_or_init(|| Span::line_starts(text).into_boxed_slice());
        span.line_column_in(text, lines)
    }
}

/// Returns the source id after the one with the given index.
fn after(index: u32) -> u32 {
    index.checked_add(1).expect("file counts stay below u32")
}

impl Sources {
    /// Registers a source text under a name, and returns the source id for its spans.
    ///
    /// Registering a name again adds a new source under a new id.
    /// Ids are never reused,
    /// so the spans of an earlier version of a file that is read again stay valid.
    /// Neither is an id assigned that [reserve_files](Self::reserve_files) reserved,
    /// for the spans of a program whose text is not registered.
    /// The source stays registered.
    pub(crate) fn add(&mut self, name: impl Into<String>, text: impl Into<String>) -> SourceId {
        self.register(name.into(), text.into(), false)
    }

    /// Registers a source text for one call, as [add](Self::add) does,
    /// except that [sweep](Self::sweep) drops the source once nothing points into it.
    pub(crate) fn add_transient(
        &mut self,
        name: impl Into<String>,
        text: impl Into<String>,
    ) -> SourceId {
        self.register(name.into(), text.into(), true)
    }

    /// Registers a source text under a name, and returns the source id for its spans.
    fn register(&mut self, name: String, text: String, transient: bool) -> SourceId {
        self.push(SourceFile {
            name: Arc::from(name),
            text: Arc::from(text),
            lines: Arc::default(),
            instance: None,
            transient,
        })
    }

    /// Registers a module instance of the registered file `file`,
    /// made by the `@use` directive `directive`.
    ///
    /// The instance has the file's name and text, under a source id of its own.
    /// It is transient.
    ///
    /// # Panics
    ///
    /// Panics if the file is not registered.
    pub(crate) fn add_instance(&mut self, file: SourceId, directive: UseDirective) -> SourceId {
        let source = self.source(file).expect("instances copy registered files");
        let (name, text, lines) = (
            source.name.clone(),
            source.text.clone(),
            source.lines.clone(),
        );

        self.push(SourceFile {
            name,
            text,
            lines,
            instance: Some(directive),
            transient: true,
        })
    }

    /// Returns the chain of `@use` directives that instantiated a file as a module instance,
    /// outermost first, or an empty chain for a text added with [add](Self::add).
    pub(crate) fn instances(&self, file: SourceId) -> Vec<&UseDirective> {
        let mut chain = Vec::new();
        let mut current = Some(file);
        while let Some(directive) = current
            .and_then(|file| self.source(file))
            .and_then(|source| source.instance.as_ref())
        {
            chain.push(directive);
            current = directive.span.map(|span| span.file);
        }

        chain.reverse();
        chain
    }

    /// Returns a diagnostic about a statement at `span`, labeled with the `@use` directives
    /// that instantiated the statement if it belongs to a module instance.
    ///
    /// The labels distinguish the same problem in two instances of a module.
    pub(crate) fn label_instances(&self, diagnostic: Diagnostic, span: Option<Span>) -> Diagnostic {
        self.instance_labels(span)
            .into_iter()
            .fold(diagnostic, |diagnostic, (span, label)| {
                diagnostic.with_label(span, label)
            })
    }

    /// Returns the spans of the `@use` directives that instantiated a statement at `span`,
    /// outermost first, each with a label naming its instance.
    ///
    /// Returns no spans for a statement of the main program, and for one without a span.
    pub(crate) fn instance_labels(&self, span: Option<Span>) -> Vec<(Span, String)> {
        let Some(span) = span else {
            return Vec::new();
        };

        self.instances(span.file)
            .into_iter()
            .filter_map(|directive| {
                Some((directive.span?, format!("in module `{}`", directive.alias)))
            })
            .collect()
    }

    /// Reserves the source ids of a program's statements,
    /// so that no source registered later gets one of them.
    ///
    /// The text of a program need not be registered.
    /// The spans of its statements then point into no registered source,
    /// and a source registered under their source id would be taken for the program's text.
    pub(crate) fn reserve_files(&mut self, program: &Program) {
        for statement in &program.statements {
            if let Some(span) = statement.span() {
                self.next = self.next.max(after(span.file.index()));
            }
        }
    }

    /// Adds a source under the next source id, and returns the id.
    fn push(&mut self, source: SourceFile) -> SourceId {
        let id = SourceId::new(self.next);
        self.next = after(self.next);
        self.files.insert(id, source);
        id
    }

    /// Drops every transient source that none of the spans in `used` points into.
    ///
    /// A module instance that is kept points into the file of the `@use` directive that made
    /// it, which is kept too.
    pub(crate) fn sweep(&mut self, used: impl IntoIterator<Item = Span>) {
        let mut used: HashSet<SourceId> = used.into_iter().map(|span| span.file).collect();

        // An instance's file leads to the files of the instances around it.
        let mut pending: Vec<SourceId> = used.iter().copied().collect();
        while let Some(file) = pending.pop() {
            let directive = self
                .source(file)
                .and_then(|source| source.instance.as_ref());
            if let Some(span) = directive.and_then(|directive| directive.span)
                && used.insert(span.file)
            {
                pending.push(span.file);
            }
        }

        self.files
            .retain(|file, source| !source.transient || used.contains(file));
    }

    /// Returns the name of a source file, or `None` if the file is not registered.
    pub(crate) fn file_name(&self, file: SourceId) -> Option<&str> {
        self.source(file).map(|source| &*source.name)
    }

    /// Returns the text of a source file, or `None` if the file is not registered.
    pub(crate) fn text(&self, file: SourceId) -> Option<&str> {
        self.source(file).map(|source| &*source.text)
    }

    /// Returns the line and column where a span starts, as [Span::line_column] counts them,
    /// or `None` if its file is not registered.
    pub(crate) fn line_column(&self, span: Span) -> Option<(u32, u32)> {
        self.source(span.file)
            .map(|source| source.line_column(span))
    }

    /// Returns the location where a span starts: the name of its file, the line and the column.
    /// Returns `None` if its file is not registered.
    pub(crate) fn location(&self, span: Span) -> Option<Location> {
        let source = self.source(span.file)?;
        let (line, column) = source.line_column(span);

        Some(Location {
            source: Some(source.name.clone()),
            line,
            column,
        })
    }

    /// Returns a diagnostic in which every label whose file is registered has its location:
    /// the name of the file, and the line and column where the label's span starts.
    pub(crate) fn locate(&self, diagnostic: Diagnostic) -> Diagnostic {
        diagnostic.with_locations(|span| self.location(span))
    }

    /// Returns every registered source.
    pub(crate) fn iter(&self) -> impl Iterator<Item = RegisteredSource<'_>> {
        self.files.iter().map(|(&file, source)| RegisteredSource {
            file,
            name: &source.name,
            text: &source.text,
        })
    }

    /// Returns the source text a span covers,
    /// or `None` if its file is not registered or the span lies outside its text.
    pub(crate) fn span_text(&self, span: Span) -> Option<&str> {
        self.source(span.file)?
            .text
            .get(span.start as usize..span.end as usize)
    }

    /// Returns the registered source a source id addresses.
    fn source(&self, file: SourceId) -> Option<&SourceFile> {
        self.files.get(&file)
    }
}

impl Engine {
    /// Drops every transient source that nothing the engine holds points into,
    /// and nothing in `staged` and `given`, the pipeline and the given programs of a program
    /// that a method is about to set or check.
    ///
    /// The engine holds the pipeline of its program, whose statement versions point into the
    /// files of their spans, the programs it was given, which a change of a setting links again,
    /// and the reports, which point into the files of their labels.
    pub(in crate::engine) fn sweep_sources(&mut self, staged: &Pipeline, given: &[Program]) {
        let loaded = self.loaded.as_ref();
        let pipelines = loaded
            .map(|loaded| &loaded.pipeline)
            .into_iter()
            .chain([staged])
            .flat_map(Pipeline::spans);
        let programs = loaded
            .map_or(&[][..], |loaded| loaded.given.as_slice())
            .iter()
            .chain(given)
            .flat_map(|program| &program.statements)
            .filter_map(Statement::span);
        let labels = self
            .reports
            .all()
            .iter()
            .flat_map(|report| report.labels().iter().map(|label| label.span));
        self.sources.sweep(pipelines.chain(programs).chain(labels));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::ModuleName;

    /// Returns the directive `@use alias as alias .`, written at `span`.
    fn using(alias: &str, span: Option<Span>) -> UseDirective {
        UseDirective {
            module: ModuleName {
                parents: 0,
                segments: vec![alias.to_owned()],
            },
            bindings: Vec::new(),
            values: Vec::new(),
            alias: alias.to_owned(),
            span,
        }
    }

    /// Returns a span at the start of a file.
    fn start_of(file: SourceId) -> Span {
        Span {
            file,
            start: 0,
            end: 1,
        }
    }

    /// A module instance knows the chain of `@use` directives that made it,
    /// and has the name and text of its file.
    #[test]
    fn an_instance_knows_the_uses_that_made_it() {
        let mut sources = Sources::default();
        let main = sources.add("main.rls", "@use a as one .");
        let module = sources.add("a.rls", "@use b as two .");
        let inner = sources.add("b.rls", "p(1) .");
        let one = sources.add_instance(module, using("one", Some(start_of(main))));
        let two = sources.add_instance(inner, using("two", Some(start_of(one))));
        let aliases: Vec<&str> = sources
            .instances(two)
            .iter()
            .map(|directive| directive.alias.as_str())
            .collect();
        assert_eq!(aliases, ["one", "two"]);
        assert_eq!(sources.file_name(two), Some("b.rls"));
        assert_eq!(sources.text(two), Some("p(1) ."));

        // The file itself is not an instance.
        assert!(sources.instances(inner).is_empty());
    }

    /// A sweep drops the transient sources that no span in use points into.
    /// It keeps those that one points into, with the files of the `@use` directives around an
    /// instance, and every source that is not transient.
    #[test]
    fn a_sweep_drops_the_transient_sources_that_nothing_points_into() {
        let mut sources = Sources::default();
        let kept = sources.add("kept.rls", "p(1) .");
        let main = sources.add_transient("main.rls", "@use a as one .");
        let module = sources.add_transient("a.rls", "p(1) .");
        let instance = sources.add_instance(module, using("one", Some(start_of(main))));
        let reported = sources.add_transient("reported.rls", "p(1) .");
        let unused = sources.add_transient("unused.rls", "p(1) .");

        sources.sweep([start_of(instance), start_of(reported)]);
        let registered: Vec<SourceId> = sources.iter().map(|source| source.file).collect();
        assert_eq!(registered, [kept, main, instance, reported]);
        assert_eq!(sources.text(module), None);
        assert_eq!(sources.text(unused), None);

        // The instance has its text still, and the id of a dropped source is not given again.
        assert_eq!(sources.text(instance), Some("p(1) ."));
        let next = sources.add("next.rls", "p(2) .");
        assert!(next.index() > unused.index());
    }

    /// The line and column of every position, including those past the end of the text,
    /// agree with a scan of the text, also in a module instance.
    #[test]
    fn line_columns_agree_with_a_scan_of_the_text() {
        let mut sources = Sources::default();
        let text = "p(1) .\n\nq(\"äö\") . r(2) .\r\n  s(3) .";
        let file = sources.add("program.rls", text);
        let instance = sources.add_instance(file, using("one", None));
        let length = u32::try_from(text.len()).expect("the text is short");
        for start in 0..=length + 2 {
            let span = Span {
                file,
                start,
                end: start,
            };
            let scanned = Some(span.line_column(text));
            assert_eq!(sources.line_column(span), scanned, "at byte {start}");
            assert_eq!(
                sources.line_column(Span {
                    file: instance,
                    ..span
                }),
                scanned,
                "an instance shares the text's lines"
            );
        }
    }
}
