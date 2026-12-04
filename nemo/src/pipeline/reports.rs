//! The pipeline's reports, which are warnings and non-fatal errors,
//! and what is added to diagnostics about statement versions: the labels of module instances,
//! and the quote of a statement that was built in code.
//!
//! Every label of a report has its location if its file is registered,
//! since the functions that add a report or a label [locate](Pipeline::locate) it.
//!
//! A call that wants its own reports apart from the earlier ones takes a [ReportMark] when
//! it begins. The reports *since* the mark are then the call's own.

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    model::Span,
    pipeline::{Pipeline, StatementId},
};

/// A position in a pipeline's reports, after the reports made when it was taken.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReportMark(usize);

impl ReportMark {
    /// The position before every report.
    pub(crate) const FIRST: ReportMark = ReportMark(0);
}

impl Pipeline {
    /// Adds a diagnostic to the reports.
    pub fn report(&mut self, diagnostic: Diagnostic) {
        let diagnostic = self.locate(diagnostic);
        self.reports.push(diagnostic);
    }

    /// Returns the position after the reports made so far.
    pub(crate) fn mark_reports(&self) -> ReportMark {
        ReportMark(self.reports.len())
    }

    /// Takes the reports made since `mark` out of the reports, and returns them.
    pub(crate) fn take_reports(&mut self, mark: ReportMark) -> Vec<Diagnostic> {
        self.reports.split_off(mark.0.min(self.reports.len()))
    }

    /// Drops the reports made before `mark` was taken.
    ///
    /// The marks taken before this call are invalid afterwards.
    pub(crate) fn forget_reports_before(&mut self, mark: ReportMark) {
        self.reports.drain(..mark.0.min(self.reports.len()));
    }

    /// Returns a diagnostic about a statement version, labeled with the `@use` directives that
    /// instantiated the statement if it belongs to a module instance.
    ///
    /// The labels distinguish the same problem in two instances of a module.
    pub(crate) fn label_instances(
        &self,
        diagnostic: Diagnostic,
        statement: StatementId,
    ) -> Diagnostic {
        self.instance_labels(statement)
            .into_iter()
            .fold(diagnostic, |diagnostic, (span, label)| {
                diagnostic.with_label(span, label)
            })
    }

    /// Labels the reports made since `mark` with the `@use` directives that
    /// instantiated a statement version, if it belongs to a module instance.
    pub(crate) fn label_instances_in_reports(&mut self, mark: ReportMark, statement: StatementId) {
        let labels = self.instance_labels(statement);
        if labels.is_empty() {
            return;
        }

        for report in self.take_reports(mark) {
            let report = labels.iter().fold(report, |report, (span, label)| {
                report.with_label(*span, label.clone())
            });
            let report = self.locate(report);
            self.reports.push(report);
        }
    }

    /// Returns a diagnostic about a statement version that was built in code,
    /// with a note that quotes the statement.
    ///
    /// Such a statement has no place in a text that a label could point at,
    /// so the diagnostic would not say which statement it is about.
    /// A diagnostic that has a label, and one about a statement that was read from a text,
    /// are returned as they are.
    pub(crate) fn quote_built_statement(
        &self,
        diagnostic: Diagnostic,
        statement: StatementId,
    ) -> Diagnostic {
        let statement = self.statement(statement);
        if statement.span().is_some() || !diagnostic.labels().is_empty() {
            return diagnostic;
        }

        // A rule is printed with its attributes on lines of their own.
        let printed = statement.to_string().replace('\n', " ");
        diagnostic.with_note(format!("in `{printed}`"))
    }

    /// Quotes a statement version that was built in code in the reports made since `mark`,
    /// as [quote_built_statement](Self::quote_built_statement) does.
    pub(crate) fn quote_built_statement_in_reports(
        &mut self,
        mark: ReportMark,
        statement: StatementId,
    ) {
        if self.statement(statement).span().is_some() {
            return;
        }

        for report in self.take_reports(mark) {
            let report = self.quote_built_statement(report, statement);
            self.reports.push(report);
        }
    }

    /// Replaces each report made since `mark` by what `present` makes of it,
    /// and drops each result that repeats a report made since `known`,
    /// which is at `mark` or before it.
    ///
    /// Several statements of the compiled program can come from one statement
    /// of the written program, so a translation can report one problem once per copy.
    pub(crate) fn present_reports(
        &mut self,
        mark: ReportMark,
        known: ReportMark,
        mut present: impl FnMut(Diagnostic) -> Diagnostic,
    ) {
        debug_assert!(
            known.0 <= mark.0,
            "the known reports include the presented ones"
        );
        for report in self.take_reports(mark) {
            let report = present(report);
            if !self.reports[known.0..].contains(&report) {
                self.reports.push(report);
            }
        }
    }

    /// Replaces each report made since `mark` by what `present` makes of it, and keeps repeats.
    ///
    /// Reasoning can report the same problem more than once.
    pub(crate) fn map_reports(
        &mut self,
        mark: ReportMark,
        present: impl FnMut(Diagnostic) -> Diagnostic,
    ) {
        let presented = self.take_reports(mark).into_iter().map(present);
        self.reports.extend(presented);
    }

    /// Returns the spans of the `@use` directives that instantiated a statement version,
    /// outermost first, each with a label naming its instance.
    ///
    /// Returns no spans for a statement of the main program.
    fn instance_labels(&self, statement: StatementId) -> Vec<(Span, String)> {
        let Some(span) = self.statement(statement).span() else {
            return Vec::new();
        };

        self.instances(span.file)
            .into_iter()
            .filter_map(|directive| {
                Some((directive.span?, format!("in module `{}`", directive.alias)))
            })
            .collect()
    }

    /// Returns the reports collected so far.
    pub fn reports(&self) -> &[Diagnostic] {
        &self.reports
    }
}
