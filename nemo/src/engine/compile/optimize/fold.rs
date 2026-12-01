//! Constant folding over compiled rules.

use nemo_physical::{diagnostics::Diagnostic, function::EvaluationContext};

use crate::{
    diagnostics::TypeError,
    engine::compile::compiled::{CompiledRule, RuleSource},
};

/// Evaluates every ground condition of the rules once, and returns the warnings for the user.
///
/// The condition is then removed, and if it is false or fails, the rule never fires.
/// A failing condition is also reported as a rule that never fires,
/// since it was presumably meant to hold.
/// A false one is not reported, since a parameter may switch a rule off that way.
/// A condition that calls a nondeterministic function, such as `RAND()`, is not folded,
/// and is evaluated per row.
///
/// `sources` has one entry per rule, for the labels of the warnings.
pub(crate) fn fold_constants(
    rules: &mut [CompiledRule],
    sources: &[RuleSource],
) -> Vec<Diagnostic> {
    let mut reports = Vec::new();
    for (rule, source) in rules.iter_mut().zip(sources) {
        let span = source.span;
        let never_fires = &mut rule.never_fires;
        rule.filters.retain(|filter| {
            if !filter.inputs.is_empty() || filter.program.is_nondeterministic() {
                return true;
            }

            match filter
                .program
                .filter(EvaluationContext::now(), &mut Vec::new(), &[])
            {
                Ok(true) => {}
                Ok(false) => *never_fires = true,
                Err(error) => {
                    *never_fires = true;
                    let warning = TypeError::NeverFires.diagnostic();
                    reports.push(match (filter.origin.span(), span) {
                        (Some(condition), _) => warning.with_label(
                            condition,
                            format!("this condition can never be computed: {error}"),
                        ),
                        (None, Some(rule)) => warning.with_label(
                            rule,
                            format!("a condition can never be computed: {error}"),
                        ),
                        (None, None) => {
                            warning.with_note(format!("a condition can never be computed: {error}"))
                        }
                    });
                }
            }

            false
        });
    }

    reports
}
