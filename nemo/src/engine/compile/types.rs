//! The type analysis: upper bounds on the types of the values in the compiled program's
//! columns.
//!
//! A monotone fixpoint computes, per predicate column,
//! an upper bound on the [types](Type) of the values that it can hold.
//! The type of a column is a set of scalar domains and of places.
//! A tuple or a map is described by the place where the program makes it:
//! a fact, a constant, or an instruction of a rule that builds a structure.
//! The place has the shape of the structure, with what each of its fields can be,
//! which is a set of domains and places again.
//! So the type of a list is a place whose field refers to the place itself,
//! and no type grows with the depth of the values that a recursion builds.
//! The places are kept in the table that the types refer to, a [ReferencedTypes].
//!
//! The facts and import formats give the initial types, and the rules propagate them:
//! a body variable has the places of the columns that it joins that can be places of all
//! of them, and a head takes what its rules can write.
//! A test against a type that the program writes narrows a place exactly, at every level.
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

use std::collections::{BTreeSet, HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::TableId,
    value::{ReferencedTypes, Type},
};

use crate::{
    analysis::PredicateDeclaration,
    diagnostics::{self, TypeError},
    engine::{compile::compiled::CompiledRule, stores::Registered},
    model::Span,
};

use self::{
    columns::{RuleColumns, RulePlaces, condition_tests, each_write, rule_columns, tested_types},
    declarations::{AnalyzedTypes, declaration_violations},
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
    /// Whether the program is [incomplete](crate::model::Program::incomplete).
    pub(crate) incomplete: bool,
}

impl AnalysisInputs<'_> {
    /// Returns a finding that a further fact or declaration of the program could make wrong,
    /// as a problem of something [missing](crate::diagnostics::missing):
    /// with a further fact, a rule that can never fire may fire,
    /// and a type test that every value passes may fail,
    /// and with a declaration of what an input holds, a value may be shown to fit.
    /// The analysis does not tell which of these findings would hold whichever statements the
    /// program gets, so each of them is passed here.
    fn missing(&self, finding: Diagnostic) -> Diagnostic {
        diagnostics::missing(finding, self.incomplete)
    }

    /// Returns the types that each table's columns start from.
    ///
    /// An open predicate, which is an `@input` or an import whose column types are not known
    /// before loading, can hold whatever its declaration allows, or anything without one.
    /// Every other table starts from the column types of its facts and imports.
    ///
    /// A tuple or map that a declaration writes gets a place of its own in `types`,
    /// as the place of a written type.
    fn initial_types(&self, types: &mut ReferencedTypes) -> HashMap<TableId, Vec<Type>> {
        self.predicates
            .iter()
            .map(|(name, &registered)| {
                let columns = self.initial_columns(name, registered, Some(&mut *types));
                (registered.table, columns)
            })
            .collect()
    }

    /// Returns the column types that the analysis starts one predicate's table from.
    ///
    /// An open predicate may hold anything that its declaration allows,
    /// and any other predicate what its seeds say,
    /// with the type names that its declaration gives.
    ///
    /// If `places` is given, a tuple or map that the declaration writes gets a place of its
    /// own there, as the place of a written type.
    /// The seeds have their structures at places already.
    fn initial_columns(
        &self,
        name: &str,
        Registered { table, width }: Registered,
        mut places: Option<&mut ReferencedTypes>,
    ) -> Vec<Type> {
        let declared: Option<Vec<Type>> = self.declared_columns(name, width).map(|declared| {
            declared
                .iter()
                .map(|written| match places.as_deref_mut() {
                    Some(places) => places.placed_written(written),
                    None => written.clone(),
                })
                .collect()
        });
        if self.open.contains(name) {
            return declared.unwrap_or_else(|| vec![Type::ANY; width]);
        }
        let Some(seeds) = self.seeds.get(&table) else {
            return vec![Type::EMPTY; width];
        };
        let Some(declared) = declared else {
            return seeds.clone();
        };

        let referenced = places.as_deref().unwrap_or(self.declared.referenced);
        seeds
            .iter()
            .zip(&declared)
            .map(|(seed, declared)| seed.written_into(declared, referenced))
            .collect()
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
        self.initial_columns(name, self.predicates[name], None)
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
    // Every tuple and map of a written type gets a place of its own.
    let mut table = declared.referenced.clone();
    table.flatten_definitions();
    let initial = inputs.initial_types(&mut table);
    let declared_columns: HashMap<TableId, Vec<Type>> = inputs
        .declared_by_table()
        .into_iter()
        .map(|(id, columns)| {
            let columns = columns
                .iter()
                .map(|column| table.placed_written(column))
                .collect();
            (id, columns)
        })
        .collect();
    *table.columns_mut() = initial;
    for rule in rules {
        for tested in tested_types(rule) {
            table.placed_written(tested);
        }
    }
    let places: Vec<RulePlaces> = rules
        .iter()
        .map(|rule| RulePlaces::of(rule, &mut table))
        .collect();
    let mut problems: Vec<TypeFinding> = inputs
        .declared_arity_problems()
        .into_iter()
        .map(|diagnostic| TypeFinding {
            rule: None,
            diagnostic,
        })
        .collect();
    grow_to_fixpoint(rules, &mut table, &declared_columns, &places);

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

        let RuleColumns {
            joined, columns, ..
        } = rule_columns(rule, &places[index], referenced);

        // A written type can have no value, and the analysis does not read that.
        // The proofs do: a column without values has the empty type for them.
        let read = |columns: Vec<Type>| -> Vec<Type> {
            columns
                .iter()
                .map(|column| column.without_valueless(referenced))
                .collect()
        };
        let (joined, columns) = (read(joined), read(columns));
        if rule.never_fires {
            rules_columns.push(columns);
            continue;
        }

        let context = ProofContext {
            source: *source,
            types,
            table_names: &table_names,
            referenced,
        };

        // The types of a rule with an `asType` call whose value is not shown to fit say
        // nothing about its rows, so nothing else is told about such a rule.
        let mut found: Vec<Diagnostic> = unshown_casts(rule, &context, &columns)
            .into_iter()
            .map(|cast| inputs.missing(cast))
            .collect();
        if found.is_empty() {
            match never_fires_warning(rule, &context, &joined, &columns) {
                Some(warning) => found.push(inputs.missing(warning)),
                None => {
                    let tests = condition_tests(rule, &joined, referenced);
                    found.extend(type_name_clashes(rule, &context, &joined, &columns));
                    let passing = passing_type_tests(rule, &context, &joined, &columns, &tests);
                    found.extend(passing.into_iter().map(|test| inputs.missing(test)));

                    // A clash is reported once, at the rule column that has it,
                    // and the writes are checked without it.
                    let written: Vec<Type> =
                        columns.iter().map(Type::without_name_clashes).collect();
                    declaration_violations(
                        rule,
                        *source,
                        &written,
                        inputs,
                        AnalyzedTypes {
                            referenced,
                            placed: &declared_columns,
                        },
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

    table.forget_read_elements();
    Analysis {
        types: table,
        rule_columns: rules_columns,
        findings: problems,
    }
}

/// Grows the types in `types` to the fixpoint:
/// each head takes the union of what its rules can write, and each place of a rule the
/// union of what the analyses of the rule find for it, until nothing grows.
///
/// A value written into a column that `declared` has a type for gets the type names that
/// the declaration gives.
///
/// The rules are analyzed in passes, each in rule order.
/// An analysis of a rule reads the columns of its body atoms and the places,
/// and with all of them as they were when the rule was last analyzed, it finds the same.
/// So a pass analyzes the rules for which one of these columns or a place has changed since.
///
/// A type that is kept is a set of domains and of references to places, and so is each
/// component of the shapes that a place has. The places are those of the facts, of the
/// written types and of the instructions of the rules that make structures. So there are
/// finitely many types that can be kept, every kept type only grows, and this ends.
fn grow_to_fixpoint(
    rules: &[CompiledRule],
    types: &mut ReferencedTypes,
    declared: &HashMap<TableId, Vec<Type>>,
    places: &[RulePlaces],
) {
    let analyzable = |index: &usize| !rules[*index].never_fires && !rules[*index].fetches();
    let mut readers: HashMap<TableId, Vec<usize>> = HashMap::new();
    for index in (0..rules.len()).filter(analyzable) {
        for atom in &rules[index].body {
            readers.entry(atom.table).or_default().push(index);
        }
    }

    let mut due: BTreeSet<usize> = (0..rules.len()).filter(analyzable).collect();
    let mut analyzed_since_place_change: Vec<usize> = Vec::new();
    loop {
        let mut changed = false;
        types.remember_read_elements();

        // A rule that becomes due before `next` waits for the next pass.
        let mut next = 0;
        while let Some(&index) = due.range(next..).next() {
            due.remove(&index);
            analyzed_since_place_change.push(index);
            next = index + 1;
            let rule = &rules[index];
            let place_changes = types.place_changes();

            // An analysis reads the places of the rule as the analysis before it left them,
            // so the rule is analyzed until its places stay as they are.
            let columns = loop {
                let analysis = rule_columns(rule, &places[index], types);
                if !analysis.keep_made(types) {
                    break analysis.columns;
                }

                changed = true;
            };

            let mut writes = Vec::new();
            each_write(rule, &columns, types, |table, position, written, _| {
                writes.push((table, position, written.without_name_clashes()));
            });

            for (table, position, written) in writes {
                // A column has no shapes of its own: a structure that is written with its
                // shapes, as a constant is, gets the place of its type.
                let written = types.placed(&written);
                let written = match declared.get(&table) {
                    Some(declared) => written.written_into(&declared[position], types),
                    None => written,
                };
                let target = &mut types
                    .columns_mut()
                    .get_mut(&table)
                    .expect("every compiled table is registered")[position];
                let grown = target.union(&written);
                if grown != *target {
                    *target = grown;
                    due.extend(readers.get(&table).into_iter().flatten().copied());
                    changed = true;
                }
            }

            // Any rule may read the changed place,
            // and the rules that are not due are in `analyzed_since_place_change`.
            if types.place_changes() != place_changes {
                due.extend(analyzed_since_place_change.drain(..));
            }
        }

        if !changed {
            break;
        }
    }
}
