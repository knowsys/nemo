//! Constant folding: the transformation that evaluates the conditions without variables once.
//!
//! A condition of a rule body without variables has one value, whatever the rule matches.
//! After the parameter transformation, this includes every condition that reads only parameters,
//! such as `$enabled = true`.
//! The transformation evaluates each such condition:
//! one that holds is removed from its rule,
//! and a rule with one that is false, or whose evaluation fails, is removed,
//! since it never fires.
//! A rule whose body has nothing but conditions that hold stays as it is,
//! since a rule without a body is written as a fact.
//! A condition that calls a nondeterministic function, such as `RAND()`, has a value of its own
//! in each row, a condition with a blank node needs the null that the program created for
//! it, and one with a type needs the program's `@type` definitions,
//! so none of these is evaluated here.
//!
//! The transformation runs before the registered transformations,
//! which then decide without the rules that never
//! fire, so that such a rule reads no import.
//! It reports nothing: the validation of the written program,
//! which runs before the transformations,
//! reports a condition whose evaluation fails.
//!
//! A proof over a rule without its conditions that hold is a proof over the rule with them,
//! with the same assignment and premises,
//! and a removed rule derives nothing, so it is in no proof.

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    function::{EvaluationContext, TestedType},
    value::{DataValue, ReferencedTypes},
};

use crate::{
    analysis::{self, TermResolver, is_volatile},
    diagnostics::TranslationError,
    model::{
        Identifier, Literal, Operation, Span, Statement, Term, TermKind, TypeExpression, Walk,
    },
    pipeline::{Commit, ProofDag, RecoveryContext, StatementId, Transformation},
};

/// The constant folding transformation (see the module documentation).
#[derive(Debug)]
pub(crate) struct FoldConstants {
    /// The types that the program's `@type` definitions declare, by resolved label.
    referenced_types: ReferencedTypes,
    /// The context in which the conditions are evaluated, which gives functions such as `NOW()`
    /// their values.
    context: EvaluationContext,
}

impl FoldConstants {
    /// The transformation's name.
    pub(crate) const NAME: &'static str = "fold";

    /// Creates the transformation, which evaluates conditions with the types that a program's
    /// `@type` definitions declare, in `context`.
    pub(crate) fn new(referenced_types: ReferencedTypes, context: EvaluationContext) -> Self {
        Self {
            referenced_types,
            context,
        }
    }
}

/// What one application of the transformation notes:
/// the rules that it wrote without their conditions that hold.
#[derive(Debug, Default)]
pub(crate) struct FoldedRules {
    /// The rules that the transformation wrote, mapped to the rules that they replace.
    replaced: HashMap<StatementId, StatementId>,
}

/// The names and declared types with which the transformation evaluates a condition.
struct Constants<'a, 'c> {
    /// The commit, whose base revision's scope resolves names.
    commit: &'a Commit<'c>,
    /// The transformation.
    transformation: &'a FoldConstants,
}

/// Gives a condition's terms the names of the program's scope and its `@type` definitions.
/// The transformation evaluates no condition with a parameter, a blank node or a type.
impl TermResolver for Constants<'_, '_> {
    fn resolve(&self, identifier: &Identifier, _span: Option<Span>) -> Result<String, Diagnostic> {
        self.commit.resolve(identifier)
    }

    fn parameter(&self, _name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        Err(TranslationError::NotGround.at(span))
    }

    fn blank_node(&self, _label: &str) -> DataValue {
        unreachable!("the transformation evaluates no condition with a blank node")
    }

    fn referenced_types(&self) -> &ReferencedTypes {
        &self.transformation.referenced_types
    }

    fn tested_type(
        &self,
        _expression: &TypeExpression,
        _span: Option<Span>,
    ) -> Result<TestedType, Diagnostic> {
        unreachable!("the transformation evaluates no condition with a type")
    }

    fn context(&self) -> EvaluationContext {
        self.transformation.context
    }
}

/// Returns whether a condition holds,
/// or `None` if it has a variable, a parameter, a blank node or a type,
/// or calls a nondeterministic function.
///
/// A condition holds if it evaluates to a value whose effective boolean value is true.
/// One whose evaluation fails does not hold.
fn holds(constants: &Constants<'_, '_>, operation: &Operation) -> Option<bool> {
    let term = Term {
        kind: TermKind::Operation(operation.clone()),
        span: operation.span,
    };
    let open = term.any_term(|term| {
        matches!(
            term.kind,
            TermKind::Variable(_) | TermKind::BlankNode(_) | TermKind::Type(_)
        )
    });
    if open || is_volatile(&term) {
        return None;
    }

    let value = analysis::evaluate(constants, &term).ok();
    Some(value.is_some_and(|value| matches!(value.as_ref().effective_boolean_value(), Ok(true))))
}

impl Transformation for FoldConstants {
    type TransformationRecord = FoldedRules;

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn apply(&self, commit: &mut Commit<'_>) -> FoldedRules {
        let mut record = FoldedRules::default();
        for id in commit.ids() {
            let Statement::Rule(rule) = commit.statement(id) else {
                continue;
            };

            let constants = Constants {
                commit: &*commit,
                transformation: self,
            };
            let mut holding = Vec::new();
            let mut fires = true;
            for (position, literal) in rule.body.iter().enumerate() {
                let Literal::Operation(operation) = literal else {
                    continue;
                };
                match holds(&constants, operation) {
                    Some(true) => holding.push(position),
                    Some(false) => fires = false,
                    None => {}
                }
            }

            if !fires {
                commit.remove(id);
                continue;
            }
            if holding.is_empty() || holding.len() == rule.body.len() {
                continue;
            }

            let mut folded = rule.clone();
            let mut position = 0;
            folded.body.retain(|_| {
                position += 1;
                !holding.contains(&(position - 1))
            });
            let replacing = commit.replace(id, Statement::Rule(folded));
            record.replaced.insert(replacing, id);
        }

        record
    }

    fn recover_proof(
        &self,
        record: &FoldedRules,
        proof: &ProofDag,
        context: &RecoveryContext<'_>,
    ) -> ProofDag {
        context.recover_replaced_statements(proof, &record.replaced)
    }

    /// A rule without its conditions that hold derives what it derived with them,
    /// and a removed rule derived nothing, so the transformation keeps every predicate whole.
    fn keeps_whole(&self, _record: &FoldedRules, _predicate: &str) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        model::Program,
        pipeline::{Pipeline, Transformations},
    };

    /// Runs the transformation over a program, and returns the text of the program that it wrote.
    fn folded(source: &str) -> String {
        let (program, problems) = Program::parse(source);
        assert!(problems.is_empty(), "{source}: {problems:?}");
        let mut pipeline = Pipeline::new(program);
        let mut transformations = Transformations::new();
        transformations.push(FoldConstants::new(
            ReferencedTypes::default(),
            EvaluationContext::now(),
        ));
        let revision = pipeline.apply(&transformations);
        pipeline.program(revision).to_string()
    }

    /// A condition without variables that holds leaves its rule,
    /// and a rule with one that is false or fails is removed.
    #[test]
    fn conditions_without_variables_are_evaluated_once() {
        assert_eq!(
            folded("p(?x) :- q(?x), 2 > 1, ?x > 1 ."),
            "p(?x) :- q(?x), ?x > 1 ."
        );
        assert_eq!(folded("a(1) .\np(?x) :- q(?x), true = false ."), "a(1) .");
        assert_eq!(folded("p(?x) :- q(?x), 1 / 0 > 1 ."), "");
    }

    /// A condition that calls a nondeterministic function stays, as does a rule whose body
    /// has nothing but conditions that hold.
    #[test]
    fn some_conditions_and_rules_stay() {
        for rule in ["p(?x) :- q(?x), RAND() < 2 .", "p(1) :- 2 > 1 ."] {
            assert_eq!(folded(rule), rule);
        }
    }
}
