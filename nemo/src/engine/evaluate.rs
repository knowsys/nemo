//! Evaluation of the compiled program to its fixpoint.
//!
//! The modules:
//! - [read] reads the imports that no run has read yet, before a run applies any rule.
//! - [reason] runs the semi-naive loop over the strata and their rules.
//! - [application] performs one rule application as an operation plan.
//! - [body] builds the plan of a rule body, wherever a body is evaluated.
//! - [extensional] records which revision blocks of a table hold input facts rather than
//!   derived ones.
//! - [contexts] keeps the evaluation context of each run.
//! - [run_state] is what the runs leave in the engine.
//! - `fetch` applies the rules of bound SPARQL imports, which query an endpoint instead of
//!   joining.

pub(super) mod application;
pub(super) mod body;
pub(super) mod contexts;
pub(super) mod extensional;
pub(super) mod fetch;
pub(super) mod read;
pub(super) mod reason;
pub(super) mod run_state;

use nemo_physical::{
    dictionary::Dictionary,
    function::EvaluationContext,
    management::TableManager,
    plan::{OperationPlan, PlanResults},
};

/// What the plans of a rule application execute against:
/// the engine's tables, the dictionary that encodes their values,
/// and the context of the run, in which the plans evaluate expressions.
pub(crate) struct PlanEnvironment<'e> {
    /// The tables.
    pub(crate) manager: &'e mut TableManager,
    /// The dictionary.
    pub(crate) dictionary: &'e mut Dictionary,
    /// The run's evaluation context.
    pub(crate) context: EvaluationContext,
}

impl PlanEnvironment<'_> {
    /// Executes a plan.
    pub(crate) fn execute(&mut self, plan: &OperationPlan) -> PlanResults {
        plan.execute(self.manager, self.dictionary, self.context)
    }
}
