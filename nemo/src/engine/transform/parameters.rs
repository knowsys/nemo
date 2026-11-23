//! The parameter stage: every parameter of a program is replaced by its value.
//!
//! The engine runs the stage before the registered stages, with the values that the validation
//! of the written program resolved, so that no other stage and no translation sees a
//! parameter.
//! A statement that reads a parameter is replaced by one that reads the value in its place,
//! at the position where the parameter is written,
//! and the `@parameter` directives are removed.
//! A proof over a replacing statement is a proof over the statement that it replaces,
//! since replacing a parameter by its value changes no variable and no derived fact.

use std::collections::HashMap;

use nemo_physical::value::DataValue;

use crate::{
    analysis::terms::value_term,
    model::{Directive, Statement, Term, TermKind, VariableKind, Walk},
    pipeline::{Commit, Justification, ProofDag, RecoveryContext, StatementId, Transformation},
};

/// The stage that replaces every parameter of a program by its value.
#[derive(Debug)]
pub(crate) struct SubstituteParameters {
    /// The term that stands for each parameter, by name.
    terms: HashMap<String, Term>,
}

/// What the parameter stage changed: the statement that each replacing statement replaces.
#[derive(Debug, Default)]
pub(crate) struct SubstitutionRecord {
    /// The statements that the stage wrote, mapped to the statements that they replace.
    replaced: HashMap<StatementId, StatementId>,
}

impl SubstituteParameters {
    /// Creates the stage for the given values of the parameters, by name.
    ///
    /// `written` contains the `@parameter` directives of the program.
    /// A value is put in place of its parameter as a term that evaluates to it.
    /// A value with a labeled null has no such term,
    /// and the term that its directive writes takes its place.
    pub(crate) fn new<'s>(
        values: &HashMap<String, DataValue>,
        written: impl IntoIterator<Item = &'s Statement>,
    ) -> Self {
        let mut terms: HashMap<String, Term> = values
            .iter()
            .filter_map(|(name, value)| Some((name.clone(), value_term(value.as_ref())?)))
            .collect();

        // The written terms may read other parameters, whose terms then take their place.
        let mut unwritten: Vec<(String, Term)> = written
            .into_iter()
            .filter_map(|statement| match statement {
                Statement::Directive(Directive::Parameter(parameter))
                    if values.contains_key(&parameter.variable.name)
                        && !terms.contains_key(&parameter.variable.name) =>
                {
                    Some((parameter.variable.name.clone(), parameter.value.clone()?))
                }
                _ => None,
            })
            .collect();
        while !unwritten.is_empty() {
            let before = unwritten.len();
            unwritten.retain_mut(|(name, term)| {
                let mut complete = true;
                term.walk_mut(&mut |term| {
                    if let Some(read) = parameter_name(term) {
                        match terms.get(read) {
                            Some(value) => *term = at(value, term),
                            None => complete = false,
                        }
                    }
                });
                if complete {
                    terms.insert(name.clone(), term.clone());
                }
                !complete
            });

            // The validation refuses a cycle of parameters, so each pass completes one.
            assert!(
                unwritten.len() < before,
                "the parameters' values do not read each other in a cycle"
            );
        }

        Self { terms }
    }
}

/// Returns the name of the parameter that a term is, if it is one.
fn parameter_name(term: &Term) -> Option<&str> {
    match &term.kind {
        TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
            Some(&variable.name)
        }
        _ => None,
    }
}

/// Returns a term for a value in the place of `written`, at its position.
fn at(value: &Term, written: &Term) -> Term {
    Term {
        kind: value.kind.clone(),
        span: written.span,
    }
}

impl Transformation for SubstituteParameters {
    type TransformationRecord = SubstitutionRecord;

    fn name(&self) -> &'static str {
        "parameters"
    }

    fn apply(&self, commit: &mut Commit<'_>) -> SubstitutionRecord {
        let mut record = SubstitutionRecord::default();
        for id in commit.ids() {
            if let Statement::Directive(Directive::Parameter(_)) = commit.statement(id) {
                commit.remove(id);
                continue;
            }

            let mut statement = commit.statement(id).clone();
            let mut substituted = false;
            statement.walk_mut(&mut |term| {
                if let Some(value) = parameter_name(term).and_then(|name| self.terms.get(name)) {
                    *term = at(value, term);
                    substituted = true;
                }
            });
            if substituted {
                let replacing = commit.replace(id, statement);
                record.replaced.insert(replacing, id);
            }
        }

        record
    }

    fn recover_proof(
        &self,
        record: &SubstitutionRecord,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        context.recover_node_by_node(proof, |id, recovered| {
            let node = &recovered.original().nodes()[id.index()];
            let Justification::Derived(instance) = &node.justification else {
                return None;
            };
            let &written = record.replaced.get(&instance.statement)?;

            let mut instance = instance.clone();
            instance.statement = written;
            for premise in &mut instance.premises {
                *premise = recovered.image(*premise);
            }

            let mut node = node.clone();
            node.justification = Justification::Derived(instance);
            Some(node)
        })
    }

    /// The stage changes no predicate's facts, so it keeps every predicate whole.
    fn keeps_whole(&self, _record: &SubstitutionRecord, _predicate: &str) -> bool {
        true
    }
}
