//! The type analysis: upper bounds on the types of the values in the compiled program's
//! columns.
//!
//! A monotone fixpoint computes, per predicate column,
//! an upper bound on the [types](Type) of the values that it can hold,
//! with tuple and map types refined to their element types up to a fixed depth.
//! The facts and import formats give the initial types, and the rules propagate them:
//! body variables intersect the columns that they join,
//! and heads take the union of what their rules can write.
//!
//! The warnings are proofs against this over-approximation, so they have no false positives:
//! a rule whose body no value can match at some position *cannot* fire,
//! and the program still runs.
//! The declarations are checked against the same over-approximation from the other side.
//! A program runs only if every value that it can write into a declared column provably fits
//! the declaration, and every labeled value that it builds fits the `@type` of its label.
//! Both a write that cannot fit and a write that might not fit are errors:
//! the first violates the declaration, and the second is not shown to fit it.

mod columns;
mod declarations;
mod proofs;

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::TableId,
    value::{LabelTypes, Type},
};

use crate::{
    analysis::PredicateDeclaration,
    diagnostics::TypeError,
    engine::{
        compile::compiled::CompiledRule, compile::import_plan::ImportPlan, stores::Registered,
    },
    model::Span,
};

use self::{
    columns::{each_write, joined_columns, rule_columns},
    declarations::{declaration_violations, nominal},
    proofs::{ProofContext, never_fires_warning},
};

pub(crate) use self::proofs::builtin_hint;

/// What the reports need to know of a rule as it was written:
/// its position, and the names of its variables.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RuleSourceInfo<'a> {
    /// The rule's source position.
    pub(crate) span: Option<Span>,
    /// The written name of each rule column, by [VariableId](super::compiled::VariableId).
    ///
    /// The columns that the compilation introduced have none.
    pub(crate) names: &'a [Option<String>],
}

/// What the program declares about values:
/// the columns of its predicates (`@declare`), and the fields of its labels (`@type`).
pub(crate) struct Declared<'a> {
    /// The declared columns, by predicate name.
    pub(crate) predicates: &'a HashMap<String, PredicateDeclaration>,
    /// The type that each `@type` declares for its label, by resolved label.
    pub(crate) labels: &'a LabelTypes,
}

/// What the analysis reads besides the rules.
pub(crate) struct AnalysisInputs<'a> {
    /// The registered predicates by resolved name.
    pub(crate) predicates: &'a HashMap<String, Registered>,
    /// Per table, the initial column types from the facts, the import formats,
    /// and the rows added later.
    pub(crate) seeds: &'a HashMap<TableId, Vec<Type>>,
    /// What the program declares.
    pub(crate) declared: Declared<'a>,
    /// The imported predicates whose column types are not known before loading,
    /// and the `@input` predicates.
    pub(crate) open: &'a HashSet<String>,
    /// What the loads of imported predicates leave out.
    pub(crate) plan: &'a ImportPlan,
    /// The column types with which the program was analyzed before a change,
    /// if the analysis is of a change.
    ///
    /// An error can then say which types the change widened.
    pub(crate) previous: Option<&'a HashMap<TableId, Vec<Type>>>,
}

/// The name and the arity of each table, for messages and for looking up declarations.
type TableNames<'a> = HashMap<TableId, (&'a str, usize)>;

/// Returns the position among the kept columns of a predicate, counted from 0,
/// of the column of its table at `position`.
///
/// It is the same position, unless the load prunes columns.
fn written_column(plan: &ImportPlan, predicate: &str, arity: usize, position: usize) -> usize {
    plan.stored_layout(predicate, arity)
        .kept_position(position)
        .unwrap_or(position)
}

/// What the analysis found.
pub(crate) struct Analysis {
    /// Per table, the types that each column can hold.
    pub(crate) column_types: HashMap<TableId, Vec<Type>>,
    /// Per rule, the types that each rule column can hold once the rule's conditions have
    /// narrowed them, or nothing for a rule that fetches from an endpoint.
    pub(crate) rule_columns: Vec<Vec<Type>>,
    /// The warnings and errors, in rule order.
    pub(crate) findings: Vec<TypeFinding>,
}

/// A finding of the analysis.
pub(crate) struct TypeFinding {
    /// The index of the rule the finding is about, or `None` for one about no rule.
    pub(crate) rule: Option<usize>,
    /// What the analysis found.
    pub(crate) diagnostic: Diagnostic,
}

/// Runs the analysis, and returns the inferred column types per table and per rule,
/// with the findings.
///
/// The findings are warnings for rules that provably cannot fire,
/// and errors for declarations that the program is not shown to respect.
/// `source` contains what the reports need of each rule, matching `rules` by index.
/// A rule that fetches from an endpoint takes no part,
/// since its import's columns start with every type that an endpoint may return.
pub(crate) fn analyze(
    rules: &[CompiledRule],
    source: &[RuleSourceInfo<'_>],
    inputs: &AnalysisInputs<'_>,
) -> Analysis {
    let AnalysisInputs {
        predicates,
        seeds,
        ref declared,
        open,
        plan,
        ..
    } = *inputs;
    let table_names: TableNames<'_> = predicates
        .iter()
        .map(|(name, &Registered { table, arity })| (table, (name.as_str(), arity)))
        .collect();
    let labels = declared.labels;
    let mut types = initial_types(predicates, seeds, declared.predicates, open, plan, labels);
    let mut problems: Vec<TypeFinding> =
        declared_arity_problems(predicates, declared.predicates, plan)
            .into_iter()
            .map(|diagnostic| TypeFinding {
                rule: None,
                diagnostic,
            })
            .collect();
    grow_to_fixpoint(rules, &mut types, labels);

    // The proofs about each rule.
    let mut rules_columns = Vec::with_capacity(rules.len());
    for (index, (rule, source)) in rules.iter().zip(source).enumerate() {
        if rule.fetches() {
            rules_columns.push(Vec::new());
            continue;
        }

        let columns = rule_columns(rule, &types, labels);
        if rule.never_fires {
            rules_columns.push(columns);
            continue;
        }

        let joined = joined_columns(rule, &types, labels);
        let mut found = Vec::new();
        let context = ProofContext {
            source: *source,
            types: &types,
            table_names: &table_names,
            labels,
            plan,
        };
        match never_fires_warning(rule, &context, &joined, &columns) {
            Some(warning) => found.push(warning),
            None => {
                declaration_violations(
                    rule,
                    *source,
                    &columns,
                    inputs,
                    &types,
                    &table_names,
                    &mut found,
                );
            }
        }

        problems.extend(found.into_iter().map(|diagnostic| TypeFinding {
            rule: Some(index),
            diagnostic,
        }));
        rules_columns.push(columns);
    }

    Analysis {
        column_types: types,
        rule_columns: rules_columns,
        findings: problems,
    }
}

/// Returns the types that each table's columns start from.
///
/// An open predicate, which is an `@input` or an import whose column types are not known
/// before loading, can hold whatever its declaration allows, or anything without one.
/// Every other table starts from the column types of its facts and imports,
/// in which a labeled value with a `@type` counts as the label's type.
fn initial_types(
    predicates: &HashMap<String, Registered>,
    seeds: &HashMap<TableId, Vec<Type>>,
    declarations: &HashMap<String, PredicateDeclaration>,
    open: &HashSet<String>,
    plan: &ImportPlan,
    labels: &LabelTypes,
) -> HashMap<TableId, Vec<Type>> {
    predicates
        .iter()
        .map(|(name, &registered)| {
            let columns =
                initial_columns(name, registered, seeds, declarations, open, plan, labels);
            (registered.table, columns)
        })
        .collect()
}

/// Returns the column types that the analysis starts one predicate's table from.
///
/// An open predicate may hold anything that its declaration allows,
/// and any other predicate what its seeds say.
fn initial_columns(
    name: &str,
    Registered { table, arity }: Registered,
    seeds: &HashMap<TableId, Vec<Type>>,
    declarations: &HashMap<String, PredicateDeclaration>,
    open: &HashSet<String>,
    plan: &ImportPlan,
    labels: &LabelTypes,
) -> Vec<Type> {
    if open.contains(name) {
        // A declaration refers to the kept columns, and a pruned
        // import stores only the delivered ones.
        let declared = declarations.get(name).map(|declaration| {
            plan.layout_of(name, declaration.types.len())
                .deliver(declaration.types.clone())
        });
        return match declared {
            Some(declared) if declared.len() == arity => declared,
            _ => vec![Type::ANY; arity],
        };
    }

    seeds.get(&table).map_or_else(
        || vec![Type::EMPTY; arity],
        |seeds| seeds.iter().map(|seed| nominal(seed, labels)).collect(),
    )
}

/// Returns the column types of a registered predicate, given by its resolved name,
/// that no rule reads or writes: the types that its input gives it.
///
/// # Panics
///
/// Panics if the predicate is not registered.
pub(crate) fn input_column_types(name: &str, inputs: &AnalysisInputs<'_>) -> Vec<Type> {
    initial_columns(
        name,
        inputs.predicates[name],
        inputs.seeds,
        inputs.declared.predicates,
        inputs.open,
        inputs.plan,
        inputs.declared.labels,
    )
}

/// Returns the errors of declarations whose number of columns differs from their predicate's,
/// in source order, so that the first error reported is the first one written.
fn declared_arity_problems(
    predicates: &HashMap<String, Registered>,
    declarations: &HashMap<String, PredicateDeclaration>,
    plan: &ImportPlan,
) -> Vec<Diagnostic> {
    let mut declared: Vec<(&String, &PredicateDeclaration)> = declarations.iter().collect();
    declared.sort_by_key(|(name, declaration)| {
        (
            declaration.span.map(|span| (span.file.index(), span.start)),
            *name,
        )
    });
    let mut problems = Vec::new();
    for (name, declaration) in declared {
        // A registered predicate's arity counts its delivered columns,
        // and a declaration its kept ones (see `ColumnLayout`).
        let Some(&Registered { arity, .. }) = predicates.get(name) else {
            continue;
        };

        let kept = plan.stored_layout(name, arity).kept();
        if kept != declaration.types.len() {
            problems.push(
                TypeError::DeclaredArity {
                    name: name.clone(),
                    declared: declaration.types.len().into(),
                    arity: kept.into(),
                }
                .at(declaration.span),
            );
        }
    }

    problems
}

/// Grows the column types to the fixpoint:
/// each head takes the union of what its rules can write, until nothing grows.
///
/// The refinement depth is capped, so the lattice is finite and this terminates.
fn grow_to_fixpoint(
    rules: &[CompiledRule],
    types: &mut HashMap<TableId, Vec<Type>>,
    labels: &LabelTypes,
) {
    loop {
        let mut changed = false;
        for rule in rules {
            if rule.never_fires || rule.fetches() {
                continue;
            }

            let columns = rule_columns(rule, types, labels);
            each_write(rule, &columns, labels, |table, position, written, _| {
                let target = types
                    .get_mut(&table)
                    .expect("every compiled table is registered");
                let grown = target[position].union(&nominal(written, labels));
                if grown != target[position] {
                    target[position] = grown;
                    changed = true;
                }
            });
        }

        if !changed {
            break;
        }
    }
}
