//! The response: a proof over the written program, converted to the types of [crate::trace].

use std::collections::HashMap;

use nemo_physical::{management::TableId, storage::StorageValue, value::DataValue};

use crate::{
    engine::{Engine, stores::decode_stored},
    model::{Identifier, Span, Statement, Term, TermKind},
    pipeline::{
        CellContent, Justification, ProofCell, ProofDag, ProofNode, ProofNodeId, StatementId,
    },
    trace::{
        AggregateSummary, Derivation, SourceLocation, TraceNode, TracePart, TracedFact,
        VariableBinding, WrittenRule, WrittenStatement, fact_text,
    },
};

/// The builder of a trace response from a proof over the written program,
/// which also renders stored values and written terms.
pub(crate) struct Responder<'a> {
    /// The traced engine.
    engine: &'a Engine,
    /// The text of each written ground term in the proofs that evaluates,
    /// as the engine writes its value.
    canonical_constants: HashMap<Term, String>,
}

impl<'a> Responder<'a> {
    /// Creates a responder.
    ///
    /// `canonical_constants` maps written ground terms to the text of their values,
    /// as [render_constants](crate::engine::Engine::render_constants) returns them.
    pub(crate) fn new(engine: &'a Engine, canonical_constants: HashMap<Term, String>) -> Self {
        Self {
            engine,
            canonical_constants,
        }
    }

    /// Returns the text of a fact from decoded values.
    fn fact(&self, table: TableId, values: &[DataValue]) -> String {
        let terms: Vec<String> = values
            .iter()
            .map(|value| self.engine.term_text(value.as_ref()))
            .collect();
        let predicate = self.engine.stores.manager.name(table);

        fact_text(&self.engine.predicate_text(predicate), &terms)
    }

    /// Returns the text of a stored value.
    pub(crate) fn rendered(&self, value: StorageValue) -> String {
        let value = decode_stored(&self.engine.stores.dictionary, value);
        self.engine.term_text(value)
    }

    /// Returns the text of a cell.
    ///
    /// A value and an evaluated ground term are written as the engine writes values,
    /// and any other term is as written.
    fn cell(&self, cell: &ProofCell) -> String {
        match cell.content() {
            CellContent::Value(value) => self.engine.term_text(value.as_ref()),
            CellContent::Term(term) => self.term(term),
        }
    }

    /// Returns the text of a written term.
    ///
    /// An evaluated ground term is written as the engine writes its value,
    /// and any other term is as written.
    pub(crate) fn term(&self, term: &Term) -> String {
        self.canonical_constants
            .get(term)
            .cloned()
            .unwrap_or_else(|| term.to_string())
    }

    /// Returns the text of a fact from its cells.
    fn fact_of(&self, predicate: &str, cells: &[ProofCell]) -> String {
        let terms: Vec<String> = cells.iter().map(|cell| self.cell(cell)).collect();

        fact_text(&self.engine.predicate_text(predicate), &terms)
    }

    /// Returns the part of a response that some nodes of a proof make.
    ///
    /// `listed` gives the position of each rule listed so far, by its statement.
    /// The part lists the rules that the nodes apply and that are not in `listed` yet,
    /// and adds them to `listed`.
    pub(super) fn trace_part(
        &self,
        nodes: &[ProofNode],
        listed: &mut HashMap<StatementId, usize>,
    ) -> TracePart {
        let mut rules = Vec::new();
        let nodes = nodes
            .iter()
            .map(|node| {
                let fact = self.fact_of(&node.predicate, &node.cells);
                let Justification::Derived(instance) = &node.justification else {
                    return TraceNode {
                        fact,
                        derivation: None,
                    };
                };

                let next = listed.len();
                let rule = *listed
                    .entry(instance.statement)
                    .or_insert_with_key(|statement| {
                        rules.push(written_rule(self.engine, *statement));
                        next
                    });
                TraceNode {
                    fact,
                    derivation: Some(Derivation {
                        rule,
                        step: instance.step,
                        assignment: instance
                            .assignment
                            .iter()
                            .map(|binding| VariableBinding {
                                variable: binding.variable.to_string(),
                                value: self.cell(&binding.cell),
                            })
                            .collect(),
                        premises: instance
                            .premises
                            .iter()
                            .map(|premise| premise.index())
                            .collect(),
                        absences: instance
                            .absences
                            .iter()
                            .map(|absent| self.fact_of(&absent.predicate, &absent.cells))
                            .collect(),
                        aggregate: instance.matches.map(|matches| AggregateSummary { matches }),
                        nondeterministic: instance.nondeterministic,
                    }),
                }
            })
            .collect();
        TracePart { nodes, rules }
    }

    /// Returns the requested facts, given by table and decoded values,
    /// each with its node in `roots`.
    pub(super) fn traced(
        &self,
        facts: &[(TableId, Vec<DataValue>)],
        roots: &[Option<ProofNodeId>],
    ) -> Vec<TracedFact> {
        facts
            .iter()
            .zip(roots)
            .map(|((table, values), node)| TracedFact {
                fact: self.fact(*table, values),
                node: node.map(ProofNodeId::index),
            })
            .collect()
    }
}

/// Returns the written ground terms in a proof, which the responder evaluates.
pub(super) fn constants(proof: &ProofDag) -> Vec<Term> {
    let constant = |cell: &ProofCell| match cell.content() {
        CellContent::Term(term) if term.is_ground() => Some(term.clone()),
        _ => None,
    };
    let mut constants = Vec::new();
    for node in proof.nodes() {
        constants.extend(node.cells.iter().filter_map(constant));
        if let Justification::Derived(instance) = &node.justification {
            constants.extend(
                instance
                    .assignment
                    .iter()
                    .filter_map(|binding| constant(&binding.cell)),
            );
            constants.extend(
                instance
                    .absences
                    .iter()
                    .flat_map(|absent| absent.cells.iter().filter_map(constant)),
            );
        }
    }

    constants
}

/// Returns a span as a [SourceLocation], or `None` if its file is not registered.
fn source_location(engine: &Engine, span: Span) -> Option<SourceLocation> {
    let (line, column) = engine.sources.line_column(span)?;

    Some(SourceLocation {
        file: engine.sources.file_name(span.file)?.to_owned(),
        start: span.start,
        end: span.end,
        line,
        column,
    })
}

/// Returns a written statement as a [WrittenRule],
/// with its id, text, `#[name]`, source, and the `@use` directives that instantiated it.
///
/// # Panics
///
/// Panics for a statement that is not in the written program.
pub(crate) fn written_rule(engine: &Engine, statement: StatementId) -> WrittenRule {
    let written = engine.pipeline().statement(statement);
    let name = match written {
        Statement::Rule(rule) => rule.attributes.iter().find_map(|attribute| {
            matches!(&attribute.name, Identifier::Bare(bare) if bare == "name")
                .then(|| attribute.arguments.first())
                .flatten()
                .and_then(|argument| match &argument.kind {
                    TermKind::String(text) => Some(text.clone()),
                    _ => None,
                })
        }),
        _ => None,
    };
    let instances = written
        .span()
        .map(|span| engine.sources.instances(span.file))
        .unwrap_or_default()
        .into_iter()
        .map(|using| WrittenStatement {
            text: using.to_string(),
            source: using.span.and_then(|span| source_location(engine, span)),
        })
        .collect();

    WrittenRule {
        rule: engine
            .loaded
            .as_ref()
            .and_then(|loaded| loaded.pipeline.written_index(statement))
            .expect("rule references name written statements"),
        text: engine
            .loaded
            .as_ref()
            .map_or_else(
                || written.clone(),
                |loaded| loaded.instances.with_paths(written),
            )
            .to_string(),
        name,
        source: written
            .span()
            .and_then(|span| source_location(engine, span)),
        instances,
    }
}
