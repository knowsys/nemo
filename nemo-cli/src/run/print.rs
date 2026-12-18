//! Printing the results to standard output as facts.

use std::io::{BufWriter, Write};

use nemo::engine::{Engine, PredicateCursor};
use nemo_physical::diagnostics::Diagnostic;

use crate::{
    arguments::Mode,
    run::{Part, Run, selection::Selection},
    stdout,
};

impl Run<'_> {
    /// Prints the results to standard output as facts in term syntax, one per row.
    ///
    /// The printed text parses back as a program, apart from the facts of a module's predicate,
    /// which is written as its path ([Engine::predicate_text]).
    ///
    /// `mode` selects the predicates by role, except for [Mode::Keep],
    /// which selects the predicates that the program
    /// [declares with `@output`](Engine::declared_outputs).
    /// If there are none, it selects the program's [outputs](Engine::outputs) instead:
    /// its exports, or, if it has none, the predicates that its rules or facts define.
    /// A program whose results are printed declares the predicates it is about with `@output`,
    /// while its exports may be files that serve another purpose.
    pub(super) fn print(&self, engine: &mut Engine, mode: Mode) -> Result<(), Diagnostic> {
        let predicates = match mode {
            Mode::Keep => {
                let declared = engine.declared_outputs();
                if declared.is_empty() {
                    engine.outputs()
                } else {
                    declared
                }
            }
            mode => Selection::of(mode).reaches(engine),
        };

        let stdout = std::io::stdout().lock();
        let mut out = BufWriter::new(stdout);
        for predicate in &predicates {
            // A printed fact can be passed to `--trace` as it is,
            // unless its predicate is of a module that another module uses.
            let name = engine.predicate_text(predicate);
            let mut cursor = engine.cursor(predicate)?;
            while !cursor.is_done() {
                let chunk = engine.read_rows(&mut cursor, PredicateCursor::DEFAULT_LIMIT)?;
                for row in chunk.rows() {
                    let terms: Vec<String> = row
                        .iter()
                        .map(|value| engine.term_text(value.as_ref()))
                        .collect();
                    self.begin(Part::Results);
                    if let Err(error) = writeln!(out, "{name}({}) .", terms.join(", ")) {
                        return stdout::interrupted(error);
                    }
                }
            }
        }
        out.flush().or_else(stdout::interrupted)
    }
}
