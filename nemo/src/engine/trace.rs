//! Tracing why facts hold: the proof search over the stored tables,
//! and the derivation-structure queries of [trace::query](crate::trace::query).
//!
//! Both resolve the requested facts with [ground_facts](Engine::ground_facts).

pub(super) mod proof;
pub(super) mod query;

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, management::TableId, value::DataValue};

use crate::{
    analysis::{TermResolver, terms::collect_blank_nodes},
    diagnostics::{EngineError, TraceError},
    engine::{Engine, compile::translation::TermEvaluator, stores::Registered},
    model::{Fact, Identifier, Term, TermKind},
};

impl Engine {
    /// Returns the wall time in nanoseconds of the rule applications that stored facts of a
    /// predicate, given by its resolved name, or 0 if no rule derived any.
    pub(super) fn derivation_time(&self, predicate: &str) -> u64 {
        self.stores
            .predicates
            .get(predicate)
            .and_then(|registered| self.run.derivation_time.get(&registered.table))
            .copied()
            .unwrap_or(0)
    }

    /// Resolves facts to their tables and values,
    /// with the checks that a fact of the program gets: its name, its arity and its values.
    ///
    /// Nothing is stored or registered.
    /// A fact is an error if its predicate is unknown, was introduced by a pipeline stage,
    /// or is not stored with all its facts.
    /// The first error is returned.
    pub(super) fn ground_facts(
        &self,
        facts: &[Fact],
    ) -> Result<Vec<(TableId, Vec<DataValue>)>, Diagnostic> {
        for fact in facts {
            if let Some(name) = self.translation.resolve(&fact.predicate) {
                self.whole_predicate(&name)?;
            }
        }

        let evaluator = self.term_evaluator();
        facts
            .iter()
            .map(|fact| self.ground_fact(&evaluator, fact))
            .collect()
    }

    /// Resolves one fact into its predicate's table and its values,
    /// with the checks that a fact of the program gets.
    ///
    /// The fact's predicate is one that is kept in full.
    fn ground_fact(
        &self,
        evaluator: &TermEvaluator<'_>,
        fact: &Fact,
    ) -> Result<(TableId, Vec<DataValue>), Diagnostic> {
        let positional = evaluator.positional_fact(fact)?;
        let fact = positional.as_ref().unwrap_or(fact);
        let name = evaluator.resolve(&fact.predicate, fact.span)?;
        let Some(&Registered { table, width }) = self.stores.predicates.get(&name) else {
            return Err(EngineError::UnknownPredicate { predicate: name }.diagnostic());
        };

        // A predicate kept in full has a table column for each argument.
        if fact.terms.len() != width {
            let written = fact.to_string();
            return Err(TraceError::FactArity {
                predicate: name,
                arity: width.into(),
                fact: written.strip_suffix(" .").unwrap_or(&written).to_owned(),
                found: fact.terms.len().into(),
            }
            .diagnostic());
        }

        // A label the program never mentioned has no null.
        let mut labels = Vec::new();
        collect_blank_nodes(fact, &mut labels);
        if let Some(label) = labels
            .into_iter()
            .find(|label| !evaluator.knows_blank_node(label))
        {
            return Err(TraceError::UnknownBlankNode {
                label: label.to_owned(),
            }
            .diagnostic());
        }

        let values = fact
            .terms
            .iter()
            .map(|term| evaluator.evaluate(term))
            .collect::<Result<Vec<_>, _>>()?;
        Ok((table, values))
    }

    /// Evaluates the terms of a node query's selection of facts of a predicate, given by its
    /// resolved name.
    ///
    /// A selection of a predicate whose facts the engine stores all of gets the checks that a
    /// traced fact gets.
    /// The terms of any other selection are evaluated as the program's constants are,
    /// and a blank node is refused, since it names a stored null and such a predicate's facts
    /// are derived anew.
    pub(super) fn ground_selection(
        &self,
        predicate: &str,
        terms: Vec<Term>,
    ) -> Result<Vec<DataValue>, Diagnostic> {
        if self.whole_predicate(predicate).is_ok() {
            let fact = Fact::new(Identifier::Iri(predicate.to_owned()), terms);
            let mut grounded = self.ground_facts(&[fact])?;
            let (_, values) = grounded.pop().expect("one fact grounds to one row");
            return Ok(values);
        }
        if let Some(label) = terms.iter().find_map(|term| match &term.kind {
            TermKind::BlankNode(label) => Some(label.clone()),
            _ => None,
        }) {
            return Err(TraceError::UnknownBlankNode { label }.diagnostic());
        }

        let evaluator = self.term_evaluator();
        terms.iter().map(|term| evaluator.evaluate(term)).collect()
    }

    /// Returns the text of written ground terms, as the engine writes their values,
    /// evaluated as the validator evaluates the constants of the program.
    ///
    /// A constant that fails to evaluate is left out.
    pub(super) fn render_constants(&self, constants: Vec<Term>) -> HashMap<Term, String> {
        let evaluator = self.term_evaluator();
        constants
            .into_iter()
            .filter_map(|constant| {
                let value = evaluator.evaluate(&constant).ok()?;
                let text = self.term_text(value.as_ref());
                Some((constant, text))
            })
            .collect()
    }

    /// Checks that the engine can trace facts: a program is loaded,
    /// reasoning has processed every update, and the last run reached the fixpoint.
    pub(in crate::engine) fn traceable(&self) -> Result<(), Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }
        if !self.run.dirty.is_empty() {
            return Err(TraceError::PendingUpdates.diagnostic());
        }
        if !self.run.fixpoint {
            return Err(TraceError::Unfinished.diagnostic());
        }

        Ok(())
    }

    /// Returns an evaluator of the terms of the loaded program.
    ///
    /// It evaluates in the context of the latest run, as the run's own facts were evaluated,
    /// and reports problems as the validation of a written program does.
    fn term_evaluator(&self) -> TermEvaluator<'_> {
        TermEvaluator::new(
            &self.translation,
            &self.stores.dictionary,
            &self.pipeline,
            self.run.contexts.latest(),
        )
    }
}
