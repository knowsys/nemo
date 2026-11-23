//! Tracing why facts hold: the proof search over the stored tables,
//! and the derivation-structure queries of [trace::query](crate::trace::query).
//!
//! Both resolve the requested facts with [ground_facts](Engine::ground_facts).

pub(super) mod proof;
pub(super) mod query;

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, management::TableId, value::DataValue};

use crate::{
    diagnostics::{EngineError, TraceError},
    engine::{Engine, compile::translation},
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
        &mut self,
        facts: &[Fact],
    ) -> Result<Vec<(TableId, Vec<DataValue>)>, Diagnostic> {
        for fact in facts {
            if let Some(name) = self.translation.resolve(&fact.predicate) {
                self.complete_predicate(&name)?;
            }
        }

        let state = std::mem::take(&mut self.translation);

        // The facts are evaluated in the context of the latest run, as its own facts were.
        let context = self.run.contexts.latest();
        let (stores, setup, _) =
            self.translation_parts(translation::ValidationPurpose::Validate, context);
        let mut validator = translation::Validator::new(stores, setup, state, Vec::new());
        let mut resolved = Vec::with_capacity(facts.len());
        let mut problem = None;
        for fact in facts {
            match validator.trace_fact(fact) {
                Ok(entry) => resolved.push(entry),
                Err(refusal) => {
                    problem = Some(refusal);
                    break;
                }
            }
        }

        let (state, _) = validator.finish();
        self.translation = state;
        match problem {
            Some(problem) => Err(problem),
            None => Ok(resolved),
        }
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
        &mut self,
        predicate: &str,
        terms: Vec<Term>,
    ) -> Result<Vec<DataValue>, Diagnostic> {
        if self.kept_whole(predicate).is_some() {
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

        let state = std::mem::take(&mut self.translation);
        let context = self.run.contexts.latest();
        let (stores, setup, _) =
            self.translation_parts(translation::ValidationPurpose::Validate, context);
        let validator = translation::Validator::new(stores, setup, state, Vec::new());
        let values: Result<Vec<DataValue>, Diagnostic> =
            terms.iter().map(|term| validator.evaluate(term)).collect();
        let (state, _) = validator.finish();
        self.translation = state;
        values
    }

    /// Returns written ground terms in canonical term syntax,
    /// evaluated as the validator evaluates the constants of the program.
    ///
    /// A constant that fails to evaluate is left out.
    pub(super) fn render_constants(&mut self, constants: Vec<Term>) -> HashMap<Term, String> {
        if constants.is_empty() {
            return HashMap::new();
        }

        let state = std::mem::take(&mut self.translation);
        let context = self.run.contexts.latest();
        let (stores, setup, _) =
            self.translation_parts(translation::ValidationPurpose::Validate, context);
        let validator = translation::Validator::new(stores, setup, state, Vec::new());
        let values: Vec<_> = constants
            .into_iter()
            .filter_map(|constant| {
                let value = validator.evaluate(&constant).ok()?;
                Some((constant, value))
            })
            .collect();
        let (state, _) = validator.finish();
        self.translation = state;

        values
            .into_iter()
            .map(|(constant, value)| {
                let text = self.term_text(value.as_ref());
                (constant, text)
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
}
