//! Parsed programs, which can be inspected and joined without an engine.

use std::rc::Rc;

use js_sys::Array;
use wasm_bindgen::prelude::*;

use nemo::diagnostics::render::SourceTexts;

use crate::diagnostics::{self, Diagnostic};

/// The name that diagnostics show for a program that was given without a name.
pub(crate) const UNNAMED: &str = "<program>";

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

/// A program: a sequence of statements, with the diagnostics of parsing them.
///
/// Parsing never fails: a statement that does not parse becomes a diagnostic,
/// and the other statements form the program.
/// `concat` makes the program of the statements of two programs,
/// each of which keeps the text that it was parsed from, which diagnostics point into.
/// Inspecting a program needs no engine and reads no data.
#[wasm_bindgen]
#[derive(Debug, Clone)]
pub struct NemoProgram {
    /// The texts that the program has its statements from, in the order in which they joined.
    sources: Vec<Rc<Source>>,
    /// Where each statement is found: the position of its text among the sources,
    /// and its position among the statements of the text.
    statements: Vec<(usize, usize)>,
}

impl NemoProgram {
    /// Registers the program's texts with an engine and parses them there,
    /// so that the engine's diagnostics point into the texts.
    ///
    /// Returns the program with the diagnostics of parsing,
    /// or the error of a text that the engine refuses.
    pub(crate) fn attach(
        &self,
        engine: &mut nemo::engine::Engine,
    ) -> Result<
        (nemo::model::Program, Vec<nemo::diagnostics::Diagnostic>),
        nemo::diagnostics::Diagnostic,
    > {
        let mut parsed = Vec::with_capacity(self.sources.len());
        let mut diagnostics = Vec::new();
        let mut incomplete = false;
        for source in &self.sources {
            let (program, problems) =
                engine.parse_program_text(source.name.clone(), source.text.clone())?;
            incomplete |= program.incomplete;
            parsed.push(program.statements);
            diagnostics.extend(problems);
        }
        let statements = self
            .statements
            .iter()
            .map(|&(text, statement)| parsed[text][statement].clone())
            .collect();
        let program = nemo::model::Program {
            incomplete,
            ..nemo::model::Program::new(statements)
        };

        Ok((program, diagnostics))
    }

    /// Returns the parsed program, whose spans are in file 0 of each statement's own text.
    fn model(&self) -> nemo::model::Program {
        nemo::model::Program::new(
            self.statements
                .iter()
                .map(|&(text, statement)| self.sources[text].statements[statement].clone())
                .collect(),
        )
    }
}

#[wasm_bindgen]
impl NemoProgram {
    /// Parses program text, which diagnostics refer to as `name`, or as `<program>` without
    /// a name.
    ///
    /// It never throws: `diagnostics` lists what did not parse,
    /// and `ok` says whether parsing found no errors.
    #[wasm_bindgen(js_name = "parse")]
    pub fn parse(text: String, name: Option<String>) -> NemoProgram {
        let name = name.unwrap_or_else(|| String::from(UNNAMED));
        let (model, diagnostics) = nemo::model::Program::parse(&text);
        let sources = SourceTexts::detached(name.clone(), text.clone());
        let diagnostics = diagnostics
            .into_iter()
            .map(|diagnostic| diagnostics::resolve(&sources.locate(diagnostic), &sources))
            .collect();
        let statements = (0..model.statements.len())
            .map(|statement| (0, statement))
            .collect();
        NemoProgram {
            sources: vec![Rc::new(Source {
                name,
                text,
                statements: model.statements,
                diagnostics,
            })],
            statements,
        }
    }

    /// Returns the program of this program's statements followed by those of `other`.
    ///
    /// `engine.setProgram(engine.program().concat(more))` adds statements to an engine's
    /// program.
    pub fn concat(&self, other: &NemoProgram) -> NemoProgram {
        let mut sources = self.sources.clone();
        let mut statements = self.statements.clone();
        for &(text, statement) in &other.statements {
            let source = &other.sources[text];
            let position = sources
                .iter()
                .position(|known| Rc::ptr_eq(known, source))
                .unwrap_or_else(|| {
                    sources.push(Rc::clone(source));
                    sources.len() - 1
                });
            statements.push((position, statement));
        }
        // A text of which no statement parsed still has its diagnostics.
        for source in &other.sources {
            if !sources.iter().any(|known| Rc::ptr_eq(known, source)) {
                sources.push(Rc::clone(source));
            }
        }

        NemoProgram {
            sources,
            statements,
        }
    }

    /// Returns the diagnostics of parsing the program's texts, as plain objects.
    #[wasm_bindgen(getter, unchecked_return_type = "Diagnostic[]")]
    pub fn diagnostics(&self) -> JsValue {
        let diagnostics: Vec<Diagnostic> = self
            .sources
            .iter()
            .flat_map(|source| source.diagnostics.iter().cloned())
            .collect();
        diagnostics::to_js(&diagnostics)
    }

    /// Returns whether the program's texts parsed without errors.
    #[wasm_bindgen(getter)]
    pub fn ok(&self) -> bool {
        self.sources
            .iter()
            .flat_map(|source| &source.diagnostics)
            .all(|diagnostic| diagnostic.severity != "error")
    }

    /// Returns the predicates that the program's atoms name, as `[name, arguments]` pairs,
    /// sorted.
    ///
    /// A predicate written with two numbers of arguments is listed twice.
    #[wasm_bindgen(getter, unchecked_return_type = "[string, number][]")]
    pub fn predicates(&self) -> Array {
        self.model()
            .predicates()
            .into_iter()
            .map(|(name, arity)| {
                JsValue::from(Array::of2(
                    &JsValue::from_str(&name),
                    &JsValue::from_f64(arity as f64),
                ))
            })
            .collect()
    }

    /// Returns the number of statements.
    #[wasm_bindgen(getter, js_name = "statementCount")]
    pub fn statement_count(&self) -> usize {
        self.statements.len()
    }

    /// Returns the program in Nemo syntax, printed from the parsed statements rather than
    /// copied from the original texts.
    #[wasm_bindgen(js_name = "toString")]
    pub fn to_string_js(&self) -> String {
        self.model().to_string()
    }
}
