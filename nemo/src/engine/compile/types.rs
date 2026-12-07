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
//! A rule that builds a structure around a value of its own recursion would build a deeper
//! type in every round.
//! The type of such a structure refers to the table column that the value is read from,
//! in place of a copy of that column's type, so the type of a list contains itself.
//! The analysis therefore keeps the column types in the table that the types refer to,
//! a [ReferencedTypes].
//!
//! The warnings are proofs against this over-approximation, so they have no false positives:
//! a rule whose body no value can match at some position *cannot* fire,
//! and the program still runs.
//! The declarations are checked against the same over-approximation from the other side.
//! A program runs only if every value that it can write into a declared column provably fits
//! the declaration.
//! Both a write that cannot fit and a write that might not fit are errors:
//! the first violates the declaration, and the second is not shown to fit it.

mod columns;
mod declarations;
mod proofs;

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::TableId,
    value::{ReferencedTypes, Type},
};

use crate::{
    analysis::PredicateDeclaration,
    diagnostics::TypeError,
    engine::{
        compile::{compiled::CompiledRule, strata::Recursion},
        stores::Registered,
    },
    model::Span,
};

use self::{
    columns::{AnalyzedRule, condition_tests, each_write, joined_columns, rule_columns},
    declarations::declaration_violations,
    proofs::{
        ProofContext, never_fires_warning, passing_type_tests, type_name_clashes, unshown_casts,
    },
};

pub(crate) use self::proofs::{builtin_hint, builtin_predicate_hint};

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
/// the columns of its predicates (`@declare`), and its type names (`@type`).
pub(crate) struct Declared<'a> {
    /// The declared columns, by predicate name.
    pub(crate) predicates: &'a HashMap<String, PredicateDeclaration>,
    /// The types of the type names.
    pub(crate) referenced: &'a ReferencedTypes,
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
    /// Every other table starts from the column types of its facts and imports.
    fn initial_types(&self) -> HashMap<TableId, Vec<Type>> {
        self.predicates
            .iter()
            .map(|(name, &registered)| (registered.table, self.initial_columns(name, registered)))
            .collect()
    }

    /// Returns the column types that the analysis starts one predicate's table from.
    ///
    /// An open predicate may hold anything that its declaration allows,
    /// and any other predicate what its seeds say,
    /// with the type names that its declaration gives.
    fn initial_columns(&self, name: &str, Registered { table, width }: Registered) -> Vec<Type> {
        let declared = self.declared_columns(name, width);
        if self.open.contains(name) {
            return match declared {
                Some(declared) => declared.to_vec(),
                None => vec![Type::ANY; width],
            };
        }

        self.seeds.get(&table).map_or_else(
            || vec![Type::EMPTY; width],
            |seeds| {
                seeds
                    .iter()
                    .enumerate()
                    .map(|(position, seed)| match declared {
                        Some(declared) => seed.written_into(&declared[position]),
                        None => seed.clone(),
                    })
                    .collect()
            },
        )
    }

    /// Returns the declared column types of a predicate with the given number of columns,
    /// or `None` if it has no declaration with that many.
    fn declared_columns(&self, name: &str, width: usize) -> Option<&[Type]> {
        self.declared
            .predicates
            .get(name)
            .map(|declaration| declaration.types.as_slice())
            .filter(|types| types.len() == width)
    }

    /// Returns the declared column types of each table that has a declaration.
    fn declared_by_table(&self) -> HashMap<TableId, &[Type]> {
        self.predicates
            .iter()
            .filter_map(|(name, &Registered { table, width })| {
                Some((table, self.declared_columns(name, width)?))
            })
            .collect()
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
            let Some(&Registered { width: arity, .. }) = self.predicates.get(name) else {
                continue;
            };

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

/// The predicate of a table.
#[derive(Clone, Copy)]
struct TableName<'a> {
    /// The predicate's resolved name.
    predicate: &'a str,
}

/// The predicate of each table, for messages and for looking up declarations.
type TableNames<'a> = HashMap<TableId, TableName<'a>>;

/// What the analysis found.
pub(crate) struct Analysis {
    /// The types that the types of the program refer to,
    /// with the types that each column of each table can hold.
    pub(crate) types: ReferencedTypes,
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
/// The findings are warnings for rules that provably cannot fire and for tests against a
/// type name that are always true,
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
        ..
    } = *inputs;
    let table_names: TableNames<'_> = predicates
        .iter()
        .map(|(name, &Registered { table, .. })| {
            let predicate = name.as_str();
            (table, TableName { predicate })
        })
        .collect();
    let recursion = Recursion::of(rules);
    let mut table = declared.referenced.clone();
    *table.columns_mut() = inputs.initial_types();
    let mut problems: Vec<TypeFinding> = inputs
        .declared_arity_problems()
        .into_iter()
        .map(|diagnostic| TypeFinding {
            rule: None,
            diagnostic,
        })
        .collect();
    grow_to_fixpoint(rules, &mut table, &recursion, &inputs.declared_by_table());

    // The proofs about each rule.
    let referenced = &table;
    let types = referenced
        .columns()
        .expect("the analysis set the column types");
    let mut rules_columns = Vec::with_capacity(rules.len());
    for (index, (rule, source)) in rules.iter().zip(source).enumerate() {
        if rule.fetches() {
            rules_columns.push(Vec::new());
            continue;
        }

        let analyzed = AnalyzedRule {
            rule,
            index,
            recursion: &recursion,
        };
        let columns = rule_columns(analyzed, referenced);
        if rule.never_fires {
            rules_columns.push(columns);
            continue;
        }

        let joined = joined_columns(analyzed, referenced);
        let context = ProofContext {
            source: *source,
            types,
            table_names: &table_names,
            referenced,
        };

        // The types of a rule with an `asType` call whose value is not shown to fit say
        // nothing about its rows, so nothing else is told about such a rule.
        let mut found = unshown_casts(rule, &context, &columns);
        if found.is_empty() {
            match never_fires_warning(rule, &context, &joined, &columns) {
                Some(warning) => found.push(warning),
                None => {
                    let tests = condition_tests(rule, &joined, referenced);
                    found.extend(type_name_clashes(rule, &context, &joined, &columns));
                    found.extend(passing_type_tests(
                        rule, &context, &joined, &columns, &tests,
                    ));

                    // A clash is reported once, at the rule column that has it,
                    // and the writes are checked without it.
                    let written: Vec<Type> =
                        columns.iter().map(Type::without_name_clashes).collect();
                    declaration_violations(
                        rule,
                        *source,
                        &written,
                        inputs,
                        referenced,
                        &table_names,
                        &mut found,
                    );
                }
            }
        }

        problems.extend(found.into_iter().map(|diagnostic| TypeFinding {
            rule: Some(index),
            diagnostic,
        }));
        rules_columns.push(columns);
    }

    Analysis {
        types: table,
        rule_columns: rules_columns,
        findings: problems,
    }
}

/// Grows the column types in `types` to the fixpoint:
/// each head takes the union of what its rules can write, until nothing grows.
///
/// A value written into a column that `declared` has a type for gets the type names that
/// the declaration gives.
/// The refinement depth is capped, so the lattice is finite and this terminates.
fn grow_to_fixpoint(
    rules: &[CompiledRule],
    types: &mut ReferencedTypes,
    recursion: &Recursion,
    declared: &HashMap<TableId, &[Type]>,
) {
    loop {
        let mut changed = false;
        for (index, rule) in rules.iter().enumerate() {
            if rule.never_fires || rule.fetches() {
                continue;
            }

            let analyzed = AnalyzedRule {
                rule,
                index,
                recursion,
            };
            let columns = rule_columns(analyzed, types);
            let mut writes = Vec::new();
            each_write(rule, &columns, types, |table, position, written, _| {
                let written = written.without_name_clashes();
                let written = match declared.get(&table) {
                    Some(declared) => written.written_into(&declared[position]),
                    None => written,
                };
                writes.push((table, position, written));
            });
            for (table, position, written) in writes {
                let target = &mut types
                    .columns_mut()
                    .get_mut(&table)
                    .expect("every compiled table is registered")[position];
                let grown = target.union(&written);
                if grown != *target {
                    *target = grown;
                    changed = true;
                }
            }
        }

        if !changed {
            break;
        }
    }
}
