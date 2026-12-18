//! The derivations that a query traces: proofs over the written program,
//! which the [proof search](crate::engine::trace::proof) finds for the facts that the query
//! asks for.
//!
//! A fact has the one derivation that the search found for it.
//! Only a fact of a head atom with an aggregate has more: one for each match of its group.

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic, management::TableId, storage::StorageValue, value::DataValue,
};

use crate::{
    analysis::is_volatile,
    engine::{
        Engine,
        trace::{
            proof::{FoundProofs, WrittenGroupProof, WrittenProof},
            query::request::WrittenHead,
        },
    },
    model::{Rule, Statement, TermKind, VariableKind, Walk},
    pipeline::{
        CellContent, Justification, ProofCell, ProofDag, ProofNode, ProofNodeId, RuleInstance,
    },
};

/// The largest number of matches that a query traces of the group of one fact.
const MAX_MATCHES: usize = 1_000;

/// The largest number of matches that a query traces of the groups of all facts together.
const MAX_ALL_MATCHES: usize = 10_000;

/// One fact of the proofs that a query traced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct ProvenFact {
    /// The position of the proof among those of the query.
    proof: usize,
    /// The fact's node in the proof.
    node: ProofNodeId,
}

/// The derivations of a fact by one rule.
#[derive(Debug, Clone)]
pub(super) struct FactDerivations {
    /// The fact once for each derivation, with the premises of that derivation.
    pub(super) per_derivation: Vec<ProvenFact>,
    /// Whether `per_derivation` leaves out a derivation of the fact by the rule.
    pub(super) cut: bool,
}

/// What identifies a fact.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FactKey {
    /// The resolved name of the fact's predicate.
    predicate: String,
    /// The fact's columns.
    cells: Vec<ProofCell>,
}

/// A row of a table.
struct StoredRow {
    /// The table.
    table: TableId,
    /// The row's values.
    values: Vec<StorageValue>,
}

/// The derivations that a query traced so far.
#[derive(Default)]
pub(super) struct Derivations {
    /// The outcomes of the search, so that a fact that several traces need is proven once.
    found: FoundProofs,
    /// The proofs that the query traced, at the positions that a [ProvenFact] names.
    proofs: Vec<ProofDag>,
    /// The derivations of each fact of a head atom with an aggregate that [of](Self::of)
    /// returned, by fact.
    groups: HashMap<FactKey, FactDerivations>,
    /// The number of matches in `groups`.
    matches: usize,
}

impl Derivations {
    /// Traces rows of a table, and returns the fact of each,
    /// or `None` for a row that has no proof.
    pub(super) fn trace(
        &mut self,
        engine: &mut Engine,
        table: TableId,
        rows: &[Vec<StorageValue>],
    ) -> Result<Vec<Option<ProvenFact>>, Diagnostic> {
        let WrittenProof { proof, requested } = self.found.proof_of_rows(engine, table, rows)?;
        let position = self.proofs.len();
        self.proofs.push(proof);

        let facts = requested.into_iter().map(|node| {
            node.map(|node| ProvenFact {
                proof: position,
                node,
            })
        });
        Ok(facts.collect())
    }

    /// Returns the columns of a fact, with the value of each written term that has one.
    ///
    /// A column whose value the run never had keeps its written term.
    pub(super) fn cells(&self, engine: &Engine, fact: ProvenFact) -> Vec<ProofCell> {
        let evaluator = engine.term_evaluator();

        self.node(fact)
            .cells
            .iter()
            .map(|cell| match cell.content() {
                CellContent::Term(term) if term.is_ground() => evaluator
                    .evaluate(term)
                    .map_or_else(|_| cell.clone(), ProofCell::value),
                _ => cell.clone(),
            })
            .collect()
    }

    /// Returns the written rule that derived a fact, with the head atom that the fact is an
    /// instance of, or `None` for a fact that no rule derived.
    pub(super) fn deriving_head(&self, engine: &Engine, fact: ProvenFact) -> Option<WrittenHead> {
        let node = self.node(fact);
        let Justification::Derived(instance) = &node.justification else {
            return None;
        };
        let Statement::Rule(rule) = engine.pipeline().statement(instance.statement) else {
            return None;
        };

        let head =
            (0..rule.head.len()).find(|&head| is_instance(engine, rule, head, node, instance))?;
        Some(WrittenHead {
            statement: instance.statement,
            head,
        })
    }

    /// Returns whether a fact was derived by the written rule of `head`,
    /// as an instance of that head atom.
    pub(super) fn is_derived_by(
        &self,
        engine: &Engine,
        fact: ProvenFact,
        head: WrittenHead,
    ) -> bool {
        let node = self.node(fact);
        let Justification::Derived(instance) = &node.justification else {
            return false;
        };
        let Statement::Rule(rule) = engine.pipeline().statement(head.statement) else {
            return false;
        };

        instance.statement == head.statement && is_instance(engine, rule, head.head, node, instance)
    }

    /// Returns the derivations of a fact that a written rule derived as an instance of the given
    /// head atom: one for each match of the fact's group if the atom has an aggregate,
    /// and otherwise the traced one alone.
    ///
    /// Of a group, at most [MAX_MATCHES] matches are traced for one fact,
    /// and [MAX_ALL_MATCHES] for all facts together.
    /// The result is cut if the group has a match beyond these bounds,
    /// or a match with a premise that has no proof.
    /// If no match of the group was traced, the result has the traced derivation alone.
    /// In that case it is cut if the bound for all facts is reached,
    /// if the engine does not store the facts of the predicate with every argument,
    /// or if a column of the fact has no value.
    pub(super) fn of(
        &mut self,
        engine: &mut Engine,
        fact: ProvenFact,
        head: WrittenHead,
    ) -> Result<FactDerivations, Diagnostic> {
        let traced = FactDerivations {
            per_derivation: vec![fact],
            cut: false,
        };
        let aggregated = match engine.pipeline().statement(head.statement) {
            Statement::Rule(rule) => {
                rule.head[head.head].any_term(|term| matches!(term.kind, TermKind::Aggregate(_)))
            }
            _ => false,
        };
        if !aggregated {
            return Ok(traced);
        }

        let node = self.node(fact);
        let key = FactKey {
            predicate: node.predicate.clone(),
            cells: node.cells.clone(),
        };
        if let Some(known) = self.groups.get(&key) {
            return Ok(known.clone());
        }

        let limit = MAX_MATCHES.min(MAX_ALL_MATCHES.saturating_sub(self.matches));
        let stored = stored_row(engine, &key).filter(|_| limit > 0);
        let Some(StoredRow { table, values }) = stored else {
            return Ok(FactDerivations {
                cut: true,
                ..traced
            });
        };

        let WrittenGroupProof { proof, cut } =
            self.found.proof_of_matches(engine, table, &values, limit)?;
        let position = self.proofs.len();
        let matches: Vec<ProvenFact> = proof
            .roots()
            .iter()
            .map(|&node| ProvenFact {
                proof: position,
                node,
            })
            .collect();
        self.proofs.push(proof);

        self.matches += matches.len();
        let derivations = FactDerivations {
            per_derivation: if matches.is_empty() {
                traced.per_derivation
            } else {
                matches
            },
            cut,
        };
        self.groups.insert(key, derivations.clone());
        Ok(derivations)
    }

    /// Returns the premise of a derived fact at the positive literal with the given index,
    /// or `None` if the proof has none there.
    pub(super) fn premise(&self, fact: ProvenFact, position: usize) -> Option<ProvenFact> {
        match &self.node(fact).justification {
            Justification::Derived(instance) => {
                let &node = instance.premises.get(position)?;
                Some(ProvenFact { node, ..fact })
            }
            Justification::Input => None,
        }
    }

    /// Returns the proof node of a fact.
    fn node(&self, fact: ProvenFact) -> &ProofNode {
        self.proofs[fact.proof].node(fact.node)
    }
}

/// Returns whether a fact is an instance of a rule's head atom with the given index,
/// under the instance of the rule that derived it.
///
/// The fact is an instance if each of its columns has the value of the atom's term there,
/// for the terms that are a variable with a value in the instance,
/// or a ground term that calls no nondeterministic function.
fn is_instance(
    engine: &Engine,
    rule: &Rule,
    head: usize,
    fact: &ProofNode,
    instance: &RuleInstance,
) -> bool {
    let atom = &rule.head[head];
    if engine.translation.resolve(&atom.predicate).as_deref() != Some(fact.predicate.as_str()) {
        return false;
    }

    let assignment = instance.assignment_by_variable();
    let evaluator = engine.term_evaluator();
    let terms = engine.translation.positional(atom);
    terms
        .iter()
        .zip(&fact.cells)
        .all(|(term, cell)| match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                assignment.get(variable).is_none_or(|value| value == cell)
            }
            _ if term.is_ground() && !is_volatile(term) => {
                match (evaluator.evaluate(term), cell.content()) {
                    (Ok(value), CellContent::Value(found)) => value == *found,
                    _ => true,
                }
            }
            _ => true,
        })
}

/// Returns the row of a fact in the table of its predicate,
/// or `None` if the engine does not store the facts of the predicate with every argument,
/// or if one of the fact's columns has no value.
fn stored_row(engine: &Engine, fact: &FactKey) -> Option<StoredRow> {
    let table = engine.stored_facts_table(&fact.predicate)?.table;
    let values = encoded(engine, &fact.cells)?;

    Some(StoredRow { table, values })
}

/// Returns the columns of a fact as the engine's dictionary encodes them,
/// or `None` if one of them has no value or a value that the dictionary does not hold.
pub(super) fn encoded(engine: &Engine, cells: &[ProofCell]) -> Option<Vec<StorageValue>> {
    cells
        .iter()
        .map(|cell| {
            let value: &DataValue = match cell.content() {
                CellContent::Value(value) => value,
                CellContent::Term(_) => return None,
            };
            engine.stores.dictionary.probe(value.as_ref())
        })
        .collect()
}
