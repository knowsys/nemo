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
        compile::compiled::CompiledRule,
        compile::import_plan::ImportPlan,
        compile::layout::{DeliveredColumn, KeptColumn},
        stores::Registered,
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

impl AnalysisInputs<'_> {
    /// Returns the types that each table's columns start from.
    ///
    /// An open predicate, which is an `@input` or an import whose column types are not known
    /// before loading, can hold whatever its declaration allows, or anything without one.
    /// Every other table starts from the column types of its facts and imports,
    /// in which a labeled value with a `@type` counts as the label's type.
    fn initial_types(&self) -> HashMap<TableId, Vec<Type>> {
        self.predicates
            .iter()
            .map(|(name, &registered)| (registered.table, self.initial_columns(name, registered)))
            .collect()
    }

    /// Returns the column types that the analysis starts one predicate's table from.
    ///
    /// An open predicate may hold anything that its declaration allows,
    /// and any other predicate what its seeds say.
    fn initial_columns(&self, name: &str, Registered { table, width }: Registered) -> Vec<Type> {
        if self.open.contains(name) {
            // A declaration refers to the kept columns, and a pruned
            // import stores only the delivered ones.
            let declared = self.declared.predicates.get(name).map(|declaration| {
                self.plan
                    .layout_of(name, declaration.types.len())
                    .deliver(declaration.types.clone())
            });
            return match declared {
                Some(declared) if declared.len() == width => declared,
                _ => vec![Type::ANY; width],
            };
        }

        self.seeds.get(&table).map_or_else(
            || vec![Type::EMPTY; width],
            |seeds| {
                seeds
                    .iter()
                    .map(|seed| nominal(seed, self.declared.labels))
                    .collect()
            },
        )
    }

    /// Returns the column types of a registered predicate, given by its resolved name,
    /// that no rule reads or writes: the types that its input gives it.
    ///
    /// # Panics
    ///
    /// Panics if the predicate is not registered.
    pub(crate) fn input_column_types(&self, name: &str) -> Vec<Type> {
        self.initial_columns(name, self.predicates[name])
    }

    /// Returns the errors of declarations whose number of columns differs from their
    /// predicate's, in source order, so that the first error reported is the first one written.
    fn declared_arity_problems(&self) -> Vec<Diagnostic> {
        let mut declared: Vec<(&String, &PredicateDeclaration)> =
            self.declared.predicates.iter().collect();
        declared.sort_by_key(|(name, declaration)| {
            (
                declaration.span.map(|span| (span.file.index(), span.start)),
                *name,
            )
        });
        let mut problems = Vec::new();
        for (name, declaration) in declared {
            let Some(&Registered { width, .. }) = self.predicates.get(name) else {
                continue;
            };

            let arity = self.plan.stored_layout(name, width).arity();
            if arity != declaration.types.len() {
                problems.push(
                    TypeError::DeclaredArity {
                        name: name.clone(),
                        declared: declaration.types.len().into(),
                        arity: arity.into(),
                    }
                    .at(declaration.span),
                );
            }
        }

        problems
    }
}

/// The predicate of a table and the table's width.
#[derive(Clone, Copy)]
struct TableName<'a> {
    /// The predicate's resolved name.
    predicate: &'a str,
    /// The table's number of columns.
    width: usize,
}

impl TableName<'_> {
    /// Returns the kept column of the predicate that a column of its table holds.
    ///
    /// It is the same position, unless the load prunes columns.
    fn written_column(self, plan: &ImportPlan, column: DeliveredColumn) -> KeptColumn {
        plan.stored_layout(self.predicate, self.width)
            .kept_position(column)
            .expect("a column of a predicate's table is one of its delivered columns")
    }
}

/// The predicate of each table, for messages and for looking up declarations.
type TableNames<'a> = HashMap<TableId, TableName<'a>>;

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
        ref declared,
        plan,
        ..
    } = *inputs;
    let table_names: TableNames<'_> = predicates
        .iter()
        .map(|(name, &Registered { table, width })| {
            let predicate = name.as_str();
            (table, TableName { predicate, width })
        })
        .collect();
    let labels = declared.labels;
    let mut types = inputs.initial_types();
    let mut problems: Vec<TypeFinding> = inputs
        .declared_arity_problems()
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
