//! The reports of an engine, which are warnings and non-fatal errors,
//! and the note that quotes a statement that was built in code.
//!
//! Every label of a report has its location if its file is registered,
//! since the functions that add a report or a label locate it in the engine's [Sources].
//!
//! A call that wants its own reports apart from the earlier ones takes a [ReportMark] when
//! it begins. The reports *since* the mark are then the call's own.

use std::fmt::Display;

use nemo_physical::diagnostics::Diagnostic;

use crate::{engine::sources::Sources, model::Span};

/// A position in an engine's reports, after the reports made when it was taken.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReportMark(usize);

impl ReportMark {
    /// The position before every report.
    pub(crate) const FIRST: ReportMark = ReportMark(0);
}

/// The reports that an engine collected so far.
#[derive(Debug, Default)]
pub(crate) struct Reports(Vec<Diagnostic>);

impl Reports {
    /// Adds a diagnostic to the reports, with the location of every label that points into
    /// one of `sources`.
    pub(crate) fn add(&mut self, diagnostic: Diagnostic, sources: &Sources) {
        self.0.push(sources.locate(diagnostic));
    }

    /// Returns the position after the reports made so far.
    pub(crate) fn mark(&self) -> ReportMark {
        ReportMark(self.0.len())
    }

    /// Takes the reports made since `mark` out of the reports, and returns them.
    pub(crate) fn take_since(&mut self, mark: ReportMark) -> Vec<Diagnostic> {
        self.0.split_off(mark.0.min(self.0.len()))
    }

    /// Drops the reports made before `mark` was taken.
    ///
    /// The marks taken before this call are invalid afterwards.
    pub(crate) fn forget_before(&mut self, mark: ReportMark) {
        self.0.drain(..mark.0.min(self.0.len()));
    }

    /// Labels the reports made since `mark` with the `@use` directives that instantiated a
    /// statement at `span`, if it belongs to a module instance of `sources`.
    pub(crate) fn label_instances_since(
        &mut self,
        mark: ReportMark,
        span: Option<Span>,
        sources: &Sources,
    ) {
        let labels = sources.instance_labels(span);
        if labels.is_empty() {
            return;
        }

        for report in self.take_since(mark) {
            let report = labels.iter().fold(report, |report, (span, label)| {
                report.with_label(*span, label.clone())
            });
            self.add(report, sources);
        }
    }

    /// Quotes a statement that was built in code in the reports made since `mark`,
    /// as [quote_built_statement] does.
    pub(crate) fn quote_built_statement_since(
        &mut self,
        mark: ReportMark,
        span: Option<Span>,
        statement: &dyn Display,
    ) {
        if span.is_some() {
            return;
        }

        for report in self.take_since(mark) {
            self.0.push(quote_built_statement(report, span, statement));
        }
    }

    /// Replaces each report made since `mark` by what `present` makes of it,
    /// and drops each result that repeats a report made since `known`,
    /// which is at `mark` or before it.
    ///
    /// Several statements of the compiled program can come from one statement
    /// of the written program, so a translation can report one problem once per copy.
    pub(crate) fn present_since(
        &mut self,
        mark: ReportMark,
        known: ReportMark,
        mut present: impl FnMut(Diagnostic) -> Diagnostic,
    ) {
        debug_assert!(
            known.0 <= mark.0,
            "the known reports include the presented ones"
        );
        for report in self.take_since(mark) {
            let report = present(report);
            if !self.0[known.0..].contains(&report) {
                self.0.push(report);
            }
        }
    }

    /// Replaces each report made since `mark` by what `present` makes of it, and keeps repeats.
    ///
    /// Reasoning can report the same problem more than once.
    pub(crate) fn map_since(
        &mut self,
        mark: ReportMark,
        present: impl FnMut(Diagnostic) -> Diagnostic,
    ) {
        let presented = self.take_since(mark).into_iter().map(present);
        self.0.extend(presented);
    }

    /// Returns the reports collected so far.
    pub(crate) fn all(&self) -> &[Diagnostic] {
        &self.0
    }
}

/// Returns a diagnostic about a statement that was built in code, with a note that quotes
/// the statement.
///
/// `span` is the statement's span, and `statement` writes its text.
/// A statement without a span has no place in a text that a label could point at,
/// so the diagnostic would not say which statement it is about.
/// A diagnostic that has a label, and one about a statement that was read from a text,
/// are returned as they are.
pub(crate) fn quote_built_statement(
    diagnostic: Diagnostic,
    span: Option<Span>,
    statement: &dyn Display,
) -> Diagnostic {
    if span.is_some() || !diagnostic.labels().is_empty() {
        return diagnostic;
    }

    // A rule is printed with its attributes on lines of their own.
    let printed = statement.to_string().replace('\n', " ");
    diagnostic.with_note(format!("in `{printed}`"))
}

#[cfg(test)]
mod tests {
    use nemo_physical::diagnostics::Code;

    use super::*;

    use crate::model::{Program, Rule, Statement};

    /// A reported diagnostic is kept among the reports, and a mark separates the later ones.
    #[test]
    fn reports_accumulate_and_are_taken_since_a_mark() {
        let sources = Sources::default();
        let mut reports = Reports::default();
        reports.add(Diagnostic::warning(Code::new(999), "first"), &sources);
        let mark = reports.mark();
        reports.add(Diagnostic::warning(Code::new(999), "second"), &sources);
        assert_eq!(reports.all().len(), 2);

        let taken = reports.take_since(mark);
        assert_eq!(taken.len(), 1);
        assert_eq!(reports.all().len(), 1);
    }

    /// A diagnostic about a statement built in code quotes the statement, on one line.
    /// A diagnostic that has a label stays as it is,
    /// and so does one about a statement that was read from a text.
    #[test]
    fn a_diagnostic_about_a_statement_built_in_code_quotes_it() {
        let mut sources = Sources::default();
        let file = sources.add("program.rls", "edge(1) .");
        let (parsed, problems) = Program::parse_with_file("edge(1) .", file);
        assert!(problems.is_empty(), "{problems:?}");
        let read = &parsed.statements[0];
        let place = read.span().expect("the parser sets the span");

        let mut named =
            Rule::parse("#[name(\"r\")] reach(?x) :- edge(?x) .").expect("the rule parses");
        named.span = None;
        let built = Statement::Rule(named);
        let problem = || Diagnostic::error(Code::new(1), "refused");

        let quoted = quote_built_statement(problem(), built.span(), &built);
        assert_eq!(
            quoted.notes(),
            ["in `#[name(\"r\")] reach(?x) :- edge(?x) .`"]
        );

        let labelled = problem().with_label(place, "here");
        assert_eq!(
            quote_built_statement(labelled.clone(), built.span(), &built),
            labelled
        );
        assert_eq!(
            quote_built_statement(problem(), read.span(), read),
            problem()
        );
    }
}
