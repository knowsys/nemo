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
    engine::{
        Engine, compile::translation::TermEvaluator, link::instance_name, stores::Registered,
    },
    model::{Fact, Identifier, Term, Walk},
};

/// Returns a fact as it is written, without its closing ` .`.
fn written(fact: &Fact) -> String {
    let written = fact.to_string();
    written.strip_suffix(" .").unwrap_or(&written).to_owned()
}

/// Returns an error about a fact that was given from outside the program,
/// with a note in place of each of its labels.
///
/// The positions of such a fact lie in no registered source,
/// so a label would point into the text of another one.
/// The note quotes the term of the fact that the label marks, or the fact alone if the label
/// marks no single term, and ends with the label's message if it has one.
fn about_given_fact(problem: Diagnostic, fact: &Fact) -> Diagnostic {
    let fact_text = written(fact);
    let notes: Vec<String> = problem
        .labels()
        .iter()
        .map(|label| {
            let mut marked = None;
            fact.walk(&mut |term| {
                if marked.is_none() && term.span == Some(label.span) {
                    marked = Some(term);
                }
            });

            let place = match marked {
                Some(term) => format!("at `{term}` in the fact `{fact_text}`"),
                None => format!("in the fact `{fact_text}`"),
            };
            if label.message.is_empty() {
                place
            } else {
                format!("{place}: {}", label.message)
            }
        })
        .collect();

    notes
        .into_iter()
        .fold(problem.without_labels(), |problem, note| {
            problem.with_note(note)
        })
}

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
    /// The facts are given from outside the program, so an error has no label,
    /// and [quotes the fact](about_given_fact) where a label would mark a place in it.
    pub(super) fn ground_facts(
        &self,
        facts: &[Fact],
    ) -> Result<Vec<(TableId, Vec<DataValue>)>, Diagnostic> {
        for fact in facts {
            if let Some(name) = self.given_predicate(&fact.predicate) {
                self.whole_predicate(&name)?;
            }
        }

        let evaluator = self.term_evaluator().reading_null_numbers();
        facts
            .iter()
            .map(|fact| {
                self.ground_fact(&evaluator, fact)
                    .map_err(|problem| about_given_fact(problem, fact))
            })
            .collect()
    }

    /// Returns the resolved name of the predicate that a fact given from outside the program
    /// names, or `None` if the name has a prefix that the program does not declare.
    ///
    /// A qualified name is the path of a module's predicate,
    /// which is the predicate's resolved name in the written program,
    /// whether the module offers the predicate or not.
    pub(super) fn given_predicate(&self, predicate: &Identifier) -> Option<String> {
        match predicate {
            Identifier::Qualified { module, name } => Some(instance_name(module, name)),
            other => self.translation.resolve(other),
        }
    }

    /// Returns whether a predicate, given by its resolved name, has no number of arguments
    /// and an import that no run has read, whose rows can still give it one.
    pub(super) fn awaits_import(&self, predicate: &str) -> bool {
        self.is_unsized(predicate)
            && self
                .unread
                .imports
                .iter()
                .any(|unread| unread.import.predicate == predicate)
    }

    /// Returns whether a fact names a null by a number that no null has yet.
    ///
    /// Reasoning can still create such a null, so the fact is resolved only at the fixpoint.
    pub(super) fn awaits_null(&self, fact: &Fact) -> bool {
        let evaluator = self.term_evaluator().reading_null_numbers();
        let mut labels = Vec::new();
        collect_blank_nodes(fact, &mut labels);

        labels.into_iter().any(|label| evaluator.awaits_null(label))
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
        // The path of a module's predicate is its resolved name in the written program,
        // which the fact names from here on. An error quotes the path as it was given.
        let given = &fact.predicate;
        let of_path = match given {
            Identifier::Qualified { module, name } => Some(Fact {
                predicate: Identifier::Iri(instance_name(module, name)),
                ..fact.clone()
            }),
            _ => None,
        };
        let fact = of_path.as_ref().unwrap_or(fact);

        let positional = evaluator.positional_fact(fact)?;
        let fact = positional.as_ref().unwrap_or(fact);
        let name = evaluator.resolve(&fact.predicate, fact.span)?;
        let Some(&Registered { table, width }) = self.stores.predicates.get(&name) else {
            return Err(EngineError::UnknownPredicate { predicate: name }.diagnostic());
        };

        // A predicate kept in full has a table column for each argument.
        if fact.terms.len() != width {
            let fact = Fact {
                predicate: given.clone(),
                ..fact.clone()
            };
            return Err(TraceError::FactArity {
                predicate: name,
                arity: width.into(),
                fact: written(&fact),
                found: fact.terms.len().into(),
            }
            .diagnostic());
        }

        // A blank node that is neither the number of a null nor a label of the program has
        // no null.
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
    /// The terms are given from outside the program, as the facts of
    /// [ground_facts](Self::ground_facts) are, and an error quotes them as a fact.
    pub(super) fn ground_selection(
        &self,
        predicate: &str,
        terms: Vec<Term>,
    ) -> Result<Vec<DataValue>, Diagnostic> {
        let fact = Fact::new(Identifier::Iri(predicate.to_owned()), terms);
        if self.whole_predicate(predicate).is_ok() {
            let mut grounded = self.ground_facts(std::slice::from_ref(&fact))?;
            let (_, values) = grounded.pop().expect("one fact grounds to one row");
            return Ok(values);
        }
        let mut labels = Vec::new();
        collect_blank_nodes(&fact, &mut labels);
        if let Some(label) = labels.first() {
            return Err(TraceError::UnknownBlankNode {
                label: (*label).to_owned(),
            }
            .diagnostic());
        }

        let evaluator = self.term_evaluator();
        fact.terms
            .iter()
            .map(|term| evaluator.evaluate(term))
            .collect::<Result<_, _>>()
            .map_err(|problem| about_given_fact(problem, &fact))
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
    /// It evaluates in the engine's context, as the runs do,
    /// and reports problems as the validation of a written program does.
    fn term_evaluator(&self) -> TermEvaluator<'_> {
        TermEvaluator::new(&self.translation, &self.stores.dictionary, self.context)
    }
}
