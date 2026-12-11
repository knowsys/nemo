//! Parsed programs, which can be inspected and put together without an engine.

use std::sync::Arc;

use pyo3::{exceptions::PyIndexError, prelude::*, types::PyList};

use nemo::diagnostics::render::SourceTexts;

use crate::errors::{Diagnostic, resolve};

/// One parsed text, which programs have their statements from.
#[derive(Debug)]
struct Source {
    /// The name that diagnostics show for the text.
    name: String,
    /// The text.
    text: String,
    /// The statements that parsed, whose spans are in file 0.
    statements: Vec<nemo::model::Statement>,
    /// The diagnostics of parsing.
    diagnostics: Vec<Diagnostic>,
}

/// One statement of a program: a fact, a rule, a directive or a `@module` block.
///
/// `str()` gives the statement in Nemo syntax.
#[pyclass(frozen, module = "nmo")]
#[derive(Debug, Clone)]
pub struct Statement {
    /// The text that the statement was parsed from.
    source: Arc<Source>,
    /// The position of the statement among those of its text.
    index: usize,
}

impl Statement {
    /// Returns the parsed statement.
    fn model(&self) -> &nemo::model::Statement {
        &self.source.statements[self.index]
    }
}

#[pymethods]
impl Statement {
    /// Returns the statement in Nemo syntax, printed from the parsed statement rather than
    /// copied from the original text.
    fn __str__(&self) -> String {
        self.model().to_string()
    }

    /// Returns the statement as `Statement("p(1) .")`.
    fn __repr__(&self) -> String {
        format!("Statement({:?})", self.model().to_string())
    }
}

/// A program: a sequence of statements, with the diagnostics of parsing them.
///
/// Parsing never fails: a statement that does not parse becomes a diagnostic,
/// and the other statements form the program.
/// A program is a sequence of its statements: it has a length, an index and an iterator,
/// `a + b` is the program of the statements of `a` followed by those of `b`,
/// and `Program(statements)` is the program of the given statements.
/// So a program is changed by making another from its statements,
/// which `Engine.set_program` then takes.
/// Each statement keeps the text that it was parsed from, which diagnostics point into.
/// Inspecting a program needs no engine and reads no data.
#[pyclass(frozen, module = "nmo")]
#[derive(Debug)]
pub struct Program {
    /// The texts that the program has its statements from, in the order in which they joined.
    sources: Vec<Arc<Source>>,
    /// The statements, in order.
    statements: Vec<Statement>,
}

impl Program {
    /// Returns the program of the given statements,
    /// with the texts `first` and then those that the statements come from, each once.
    fn of(statements: Vec<Statement>, first: impl IntoIterator<Item = Arc<Source>>) -> Self {
        let mut sources: Vec<Arc<Source>> = Vec::new();
        let from_statements = statements
            .iter()
            .map(|statement| Arc::clone(&statement.source));
        for source in first.into_iter().chain(from_statements) {
            if !sources.iter().any(|known| Arc::ptr_eq(known, &source)) {
                sources.push(source);
            }
        }

        Self {
            sources,
            statements,
        }
    }

    /// Returns the name and the text of each text that the program has statements from.
    pub fn texts(&self) -> Vec<(String, String)> {
        self.sources
            .iter()
            .map(|source| (source.name.clone(), source.text.clone()))
            .collect()
    }

    /// Returns where each statement is found: the position of its text among the
    /// [texts](Self::texts), and its position among the statements that the text parses to.
    pub fn places(&self) -> Vec<(usize, usize)> {
        let text = |statement: &Statement| {
            self.sources
                .iter()
                .position(|source| Arc::ptr_eq(source, &statement.source))
                .expect("the program holds the text of each of its statements")
        };

        self.statements
            .iter()
            .map(|statement| (text(statement), statement.index))
            .collect()
    }

    /// Returns the parsed program, whose spans are in file 0 of each statement's own text.
    fn model(&self) -> nemo::model::Program {
        nemo::model::Program::new(
            self.statements
                .iter()
                .map(|statement| statement.model().clone())
                .collect(),
        )
    }
}

#[pymethods]
impl Program {
    /// Makes the program of the given statements, in their order.
    ///
    /// Its diagnostics are those of the texts that the statements were parsed from.
    #[new]
    fn new(statements: &Bound<'_, PyAny>) -> PyResult<Self> {
        let mut listed = Vec::new();
        for statement in statements.try_iter()? {
            listed.push(statement?.extract::<PyRef<'_, Statement>>()?.clone());
        }

        Ok(Self::of(listed, None))
    }

    /// Parses a program file, named after its path, as `parse` does.
    ///
    /// Raises `OSError` if the file cannot be read.
    #[staticmethod]
    pub fn parse_file(path: &str) -> PyResult<Self> {
        let text = std::fs::read_to_string(path)?;
        Ok(Self::parse(text, path))
    }

    /// Parses program text, which diagnostics refer to as `name`.
    ///
    /// It never raises: `diagnostics` lists what did not parse,
    /// and `ok` says whether parsing found no errors.
    #[staticmethod]
    #[pyo3(signature = (text, name = "<program>"))]
    pub fn parse(text: String, name: &str) -> Self {
        let (model, diagnostics) = nemo::model::Program::parse(&text);
        let sources = SourceTexts::detached(name, text.clone());
        let diagnostics = diagnostics
            .into_iter()
            .map(|diagnostic| resolve(&sources.locate(diagnostic), &sources))
            .collect();
        let source = Arc::new(Source {
            name: name.to_owned(),
            text,
            statements: model.statements,
            diagnostics,
        });
        let statements = (0..source.statements.len())
            .map(|index| Statement {
                source: Arc::clone(&source),
                index,
            })
            .collect();

        Self {
            sources: vec![source],
            statements,
        }
    }

    /// Returns the diagnostics of parsing the program's texts, both errors and warnings.
    #[getter]
    fn diagnostics(&self) -> Vec<Diagnostic> {
        self.sources
            .iter()
            .flat_map(|source| source.diagnostics.iter().cloned())
            .collect()
    }

    /// Returns whether the program's texts parsed without errors.
    #[getter]
    pub fn ok(&self) -> bool {
        self.sources
            .iter()
            .flat_map(|source| &source.diagnostics)
            .all(|diagnostic| diagnostic.severity != "error")
    }

    /// Returns the predicates that the program's atoms name, each with its number of arguments,
    /// sorted.
    ///
    /// A predicate written with two numbers of arguments is listed twice.
    #[getter]
    fn predicates(&self) -> Vec<(String, usize)> {
        self.model().predicates()
    }

    /// Returns the number of statements.
    fn __len__(&self) -> usize {
        self.statements.len()
    }

    /// Returns the statement at `index`, counted from the end if it is negative.
    ///
    /// Raises `IndexError` if the program has no such statement.
    fn __getitem__(&self, index: isize) -> PyResult<Statement> {
        let length = self.statements.len();
        let position = if index < 0 {
            length.checked_sub(index.unsigned_abs())
        } else {
            Some(index.unsigned_abs())
        };

        position
            .and_then(|position| self.statements.get(position))
            .cloned()
            .ok_or_else(|| PyIndexError::new_err("program index out of range"))
    }

    /// Returns an iterator over the statements, in order.
    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let statements = PyList::new(py, self.statements.iter().cloned())?;
        statements.as_any().try_iter().map(Bound::into_any)
    }

    /// Returns the program of this program's statements followed by those of `other`.
    fn __add__(&self, other: &Self) -> Self {
        let statements = self
            .statements
            .iter()
            .chain(&other.statements)
            .cloned()
            .collect();
        let sources = self.sources.iter().chain(&other.sources).cloned();

        Self::of(statements, sources)
    }

    /// Returns the program in Nemo syntax, printed from the parsed statements rather than
    /// copied from the original texts.
    fn __str__(&self) -> String {
        self.model().to_string()
    }

    /// Returns the program as `Program("name", N statements)`,
    /// or as `Program(M texts, N statements)` if its statements are from several texts.
    fn __repr__(&self) -> String {
        let statements = self.statements.len();
        match self.sources.as_slice() {
            [source] => format!("Program({:?}, {statements} statements)", source.name),
            sources => format!("Program({} texts, {statements} statements)", sources.len()),
        }
    }
}
