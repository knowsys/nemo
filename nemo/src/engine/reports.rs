//! The reports of an engine, which are the warnings and errors that its calls found,
//! and the note that quotes a statement that was built in code.
//!
//! Every label of a report has its location if its file is registered,
//! since the functions that add a report or a label locate it in the engine's [Sources].
//!
//! A problem that a statement which did not parse may cause does not become a report.
//! The place that finds the problem marks it (see [missing](crate::diagnostics::missing)).
//!
//! A call that wants its own reports apart from the earlier ones takes a [ReportMark] when
//! it begins. The reports *since* the mark are then the call's own,
//! also when earlier reports are dropped in between.
//! A call that fails with the errors that it reported takes them out of the reports
//! (see [take_errors_since](Reports::take_errors_since)).
//!
//! A report about reading an import belongs to the import,
//! and stays while the import's rows are stored (see [own_since](Reports::own_since)).
//! A report about what a run derived belongs to the table that the run gave rows,
//! and stays while the table's derived rows do
//! (see [drop_run_reports](Reports::drop_run_reports)).
//! A report of linking a program stays until the program is linked again
//! (see [forget_before](Reports::forget_before)),
//! and one about a value set for a parameter that the program does not declare stays until
//! the next method that stages the program.

use std::fmt::Display;

use nemo_physical::{
    diagnostics::{Diagnostic, Severity},
    management::TableId,
};

use crate::{engine::sources::Sources, model::Span};

/// A point in an engine's reports: the reports made after it was taken are those since it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ReportMark(u64);

impl ReportMark {
    /// The point before every report.
    pub(crate) const FIRST: ReportMark = ReportMark(0);
}

/// The reports that an engine collected so far.
#[derive(Debug, Default)]
pub(crate) struct Reports {
    /// The reports, in the order in which they were made.
    diagnostics: Vec<Diagnostic>,
    /// Per report, what it belongs to and when it was made.
    entries: Vec<Entry>,
    /// The number of reports made so far.
    made: u64,
}

/// What the reports keep about a report beside its diagnostic.
#[derive(Debug, Clone, Copy)]
struct Entry {
    /// What the report belongs to.
    owner: Owner,
    /// The number of reports made before it,
    /// which places it after the marks taken before it, whichever reports are dropped.
    number: u64,
}

/// What a report belongs to, which says how long it stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Owner {
    /// The program that the report is about.
    Program,
    /// The linking of the program: reading its modules and copying them into it.
    Linking,
    /// A value that is set for a parameter that the program does not declare.
    UnusedValue,
    /// The import whose directive is at this position among the statements of the engine's
    /// staged program.
    Import(usize),
    /// What a run did to give this table its rows: the applications of a rule,
    /// or the fetches of an import with a `where` clause.
    Run(TableId),
}

impl Reports {
    /// Adds a diagnostic to the reports, with the location of every label that points into
    /// one of `sources`.
    pub(crate) fn add(&mut self, diagnostic: Diagnostic, sources: &Sources) {
        self.make(sources.locate(diagnostic), Owner::Program);
    }

    /// Adds a report about what a run did to give `table` its rows, as [add](Self::add) does.
    pub(crate) fn add_run_report(
        &mut self,
        diagnostic: Diagnostic,
        table: TableId,
        sources: &Sources,
    ) {
        self.make(sources.locate(diagnostic), Owner::Run(table));
    }

    /// Adds a report about a value that is set for a parameter that the program does not
    /// declare, as [add](Self::add) does.
    pub(crate) fn add_unused_value_report(&mut self, diagnostic: Diagnostic, sources: &Sources) {
        self.make(sources.locate(diagnostic), Owner::UnusedValue);
    }

    /// Adds a new report that belongs to `owner`,
    /// unless the diagnostic is marked as one that a reported problem may cause.
    fn make(&mut self, diagnostic: Diagnostic, owner: Owner) {
        if diagnostic.has_reported_cause() {
            return;
        }

        let number = self.made;
        self.made += 1;
        self.push(diagnostic, Entry { owner, number });
    }

    /// Puts a report after the others.
    fn push(&mut self, diagnostic: Diagnostic, entry: Entry) {
        self.diagnostics.push(diagnostic);
        self.entries.push(entry);
    }

    /// Returns the point after the reports made so far.
    pub(crate) fn mark(&self) -> ReportMark {
        ReportMark(self.made)
    }

    /// Returns the position of the first report made since `mark`.
    fn position(&self, mark: ReportMark) -> usize {
        self.entries.partition_point(|entry| entry.number < mark.0)
    }

    /// Takes the reports made since `mark` out of the reports, and returns them.
    pub(crate) fn take_since(&mut self, mark: ReportMark) -> Vec<Diagnostic> {
        self.take_entries_since(mark)
            .into_iter()
            .map(|(diagnostic, _)| diagnostic)
            .collect()
    }

    /// Takes the errors made since `mark` out of the reports, and returns them in the order
    /// in which they were made.
    ///
    /// The warnings stay, in their order.
    pub(crate) fn take_errors_since(&mut self, mark: ReportMark) -> Vec<Diagnostic> {
        let mut errors = Vec::new();
        for (diagnostic, entry) in self.take_entries_since(mark) {
            if diagnostic.severity() == Severity::Error {
                errors.push(diagnostic);
            } else {
                self.push(diagnostic, entry);
            }
        }

        errors
    }

    /// Takes the reports made since `mark` out of the reports, and returns them with their
    /// entries.
    fn take_entries_since(&mut self, mark: ReportMark) -> Vec<(Diagnostic, Entry)> {
        let at = self.position(mark);
        let diagnostics = self.diagnostics.split_off(at);
        let entries = self.entries.split_off(at);
        diagnostics.into_iter().zip(entries).collect()
    }

    /// Keeps the reports for which `keep` holds, with the changes it makes to their entries,
    /// and drops the others.
    fn retain(&mut self, mut keep: impl FnMut(&mut Entry) -> bool) {
        for (diagnostic, mut entry) in self.take_entries_since(ReportMark::FIRST) {
            if keep(&mut entry) {
                self.push(diagnostic, entry);
            }
        }
    }

    /// Makes the reports made since `mark` that belong to the program belong to the import
    /// whose directive is at `statement` among the statements of the engine's staged program.
    pub(crate) fn own_since(&mut self, mark: ReportMark, statement: usize) {
        let at = self.position(mark);
        for entry in &mut self.entries[at..] {
            if entry.owner == Owner::Program {
                entry.owner = Owner::Import(statement);
            }
        }
    }

    /// Follows the imports to the positions of their directives in a new staged program:
    /// `moved` returns the new position of the directive at a position,
    /// or `None` if the import's rows are not kept, which drops the import's reports.
    pub(crate) fn move_owners(&mut self, moved: impl Fn(usize) -> Option<usize>) {
        self.retain(|entry| match entry.owner {
            Owner::Import(statement) => match moved(statement) {
                Some(statement) => {
                    entry.owner = Owner::Import(statement);
                    true
                }
                None => false,
            },
            _ => true,
        });
    }

    /// Makes the reports made since `mark` that belong to the program belong to its linking.
    pub(crate) fn own_by_linking_since(&mut self, mark: ReportMark) {
        let at = self.position(mark);
        for entry in &mut self.entries[at..] {
            if entry.owner == Owner::Program {
                entry.owner = Owner::Linking;
            }
        }
    }

    /// Drops the reports about the program that were made before `mark` was taken,
    /// and those of its linking too if the program was `linked` again since.
    pub(crate) fn forget_before(&mut self, mark: ReportMark, linked: bool) {
        self.retain(|entry| {
            entry.number >= mark.0
                || match entry.owner {
                    Owner::Program | Owner::UnusedValue => false,
                    Owner::Linking => !linked,
                    Owner::Import(_) | Owner::Run(_) => true,
                }
        });
    }

    /// Drops the reports about unused parameter values that were made before `mark` was taken.
    pub(crate) fn forget_unused_values_before(&mut self, mark: ReportMark) {
        self.retain(|entry| entry.number >= mark.0 || entry.owner != Owner::UnusedValue);
    }

    /// Drops the reports about what the runs did to give the tables that `dropped` selects
    /// their rows.
    pub(crate) fn drop_run_reports(&mut self, dropped: impl Fn(TableId) -> bool) {
        self.retain(|entry| !matches!(entry.owner, Owner::Run(table) if dropped(table)));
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

        for (report, entry) in self.take_entries_since(mark) {
            let report = labels.iter().fold(report, |report, (span, label)| {
                report.with_label(*span, label.clone())
            });
            self.push(sources.locate(report), entry);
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

        for (report, entry) in self.take_entries_since(mark) {
            self.push(quote_built_statement(report, span, statement), entry);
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
        let reports = self.take_entries_since(mark);
        let known = self.position(known);
        for (report, entry) in reports {
            let report = present(report);
            if !self.diagnostics[known..].contains(&report) {
                self.push(report, entry);
            }
        }
    }

    /// Replaces each report made since `mark` by what `present` makes of it, and keeps repeats.
    ///
    /// Reasoning can report the same problem more than once.
    pub(crate) fn map_since(
        &mut self,
        mark: ReportMark,
        mut present: impl FnMut(Diagnostic) -> Diagnostic,
    ) {
        for (report, entry) in self.take_entries_since(mark) {
            self.push(present(report), entry);
        }
    }

    /// Returns the reports collected so far.
    pub(crate) fn all(&self) -> &[Diagnostic] {
        &self.diagnostics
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
