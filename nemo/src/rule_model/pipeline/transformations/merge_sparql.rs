//! This module defines [TransformationMergeSparql].

use std::collections::{HashMap, HashSet};

use itertools::Itertools;

use crate::rule_model::{
    components::{
        ComponentIdentity, ComponentSource, IterableVariables,
        atom::Atom,
        import_export::clause::{ImportClause, ImportLiteral},
        literal::Literal,
        rule::Rule,
        statement::Statement,
        term::{
            Term,
            operation::{Operation, operation_kind::OperationKind},
            primitive::{Primitive, ground::GroundTerm, variable::Variable},
        },
    },
    error::ValidationReport,
    origin::Origin,
    pipeline::commit::ProgramCommit,
    programs::{ProgramRead, ProgramWrite, handle::ProgramHandle},
};

use super::ProgramTransformation;

/// A [ProgramTransformation] that merges SPARQL imports against the
/// same endpoint in the same rule.
#[derive(Debug, Default, Copy, Clone)]
pub struct TransformationMergeSparql;

impl ProgramTransformation for TransformationMergeSparql {
    fn apply(self, program: &ProgramHandle) -> Result<ProgramHandle, ValidationReport> {
        let mut commit = program.fork();

        let mut ineligible = HashSet::new();
        for fact in program.facts() {
            ineligible.insert(fact.predicate().clone());
        }

        let mut defining_rules = HashMap::new();
        for rule in program.rules() {
            for atom in rule.head() {
                defining_rules
                    .entry(atom.predicate())
                    .and_modify(|count| *count += 1)
                    .or_insert(1_usize);
            }
        }
        ineligible.extend(
            defining_rules
                .into_iter()
                .filter_map(|(predicate, count)| (count > 1).then_some(predicate)),
        );

        for statement in program.statements() {
            match statement {
                Statement::Rule(rule) => {
                    let mut positive_imports = Vec::default();
                    let mut negative_imports = Vec::default();

                    for import_literal in rule.imports() {
                        match import_literal {
                            ImportLiteral::Positive(clause) => {
                                positive_imports.push(clause.clone());
                            }
                            ImportLiteral::Negative(clause) => {
                                negative_imports.push(clause.clone());
                            }
                        }
                    }

                    if rule
                        .head()
                        .iter()
                        .any(|atom| ineligible.contains(&atom.predicate()))
                        || (positive_imports.is_empty() && negative_imports.is_empty())
                    {
                        // nothing to merge
                        commit.keep(statement);
                        continue;
                    }

                    let equalities = rule
                        .body_operations()
                        .filter_map(try_equality_from_operation)
                        .collect::<HashMap<_, _>>();

                    let positive = merge_and_push_constants(positive_imports, &equalities);
                    let negative = merge_and_push_constants(negative_imports, &equalities);

                    update_import(&mut commit, positive, negative, rule, equalities);
                }
                _ => commit.keep(statement),
            }
        }

        commit.submit()
    }
}

fn try_equality_from_operation(operation: &Operation) -> Option<(Variable, GroundTerm)> {
    if operation.operation_kind() != OperationKind::Equal {
        return None;
    }

    let (left, right) = operation.terms().collect_tuple()?;

    match (left, right) {
        (Term::Primitive(left), Term::Primitive(right)) => match (left, right) {
            (Primitive::Variable(variable), Primitive::Ground(ground_term))
            | (Primitive::Ground(ground_term), Primitive::Variable(variable)) => {
                Some((variable.clone(), ground_term.clone()))
            }
            _ => None,
        },
        _ => None,
    }
}

fn merge_and_push_constants(
    imports: Vec<ImportClause>,
    equalities: &HashMap<Variable, GroundTerm>,
) -> Option<ImportClause> {
    if imports.len() == 1 {
        // nothing to merge, but push constants
        let mut import = imports[0].clone();
        import.push_constants(equalities);

        Some(import)
    } else {
        let mut imports = imports.into_iter();
        let first = imports.next()?;
        imports.try_fold(first, |left, right| {
            ImportClause::try_merge(left, right, equalities)
        })
    }
}

fn update_import(
    commit: &mut ProgramCommit,
    positive: Option<ImportClause>,
    negative: Option<ImportClause>,
    rule: &Rule,
    equalities: HashMap<Variable, GroundTerm>,
) {
    let binding_variables = rule
        .body_positive()
        .flat_map(|atom| atom.variables())
        .cloned()
        .collect::<HashSet<_>>();
    let equality_map = equalities.clone();
    let equalities = HashSet::<_>::from_iter(equalities);
    let positive_output_variables = positive
        .as_ref()
        .map(|import| {
            import
                .output_variables()
                .iter()
                .cloned()
                .collect::<HashSet<_>>()
        })
        .unwrap_or_default();

    let original_id = rule.id();
    let mut rule = rule.clone();

    rule.set_origin(Origin::MergeSparql(original_id));
    rule.imports_mut().clear();

    if let Some(positive) = positive {
        let is_still_incremental = equalities.is_empty()
            || binding_variables
                .intersection(&positive_output_variables)
                .next()
                .is_some();

        // have negative import
        if let Some(ref negative) = negative {
            if let Some(merged) = ImportLiteral::try_merge(
                ImportLiteral::Positive(positive.clone()),
                ImportLiteral::Negative(negative.clone()),
                &equality_map,
            ) {
                // we merged this into the positive part
                if is_still_incremental {
                    rule.imports_mut().push(merged);
                    return commit.add_rule(rule);
                } else {
                    let directive = merged.import_directive().clone();
                    let mut body = Vec::new();

                    for literal in rule.body() {
                        if let Literal::Operation(operation) = literal
                            && let Some(equality) = try_equality_from_operation(operation)
                            && equalities.contains(&equality)
                        {
                            continue;
                        }

                        body.push(literal.clone())
                    }

                    body.push(Literal::Positive(Atom::new(
                        directive.predicate().clone(),
                        merged
                            .variables()
                            .map(|variable| Term::Primitive(Primitive::Variable(variable.clone()))),
                    )));
                    *rule.body_mut() = body;
                    commit.add_import(directive);
                    return commit.add_rule(rule);
                }
            } else {
                // couldn't merge
                if is_still_incremental {
                    // but the positive part is still incremental, keep both
                    rule.imports_mut().push(ImportLiteral::Positive(positive));
                    rule.imports_mut()
                        .push(ImportLiteral::Negative(negative.clone()));
                    return commit.add_rule(rule);
                }
            }
        }

        // we don't have a negative part, or the positive part is no longer incremental after merging

        if is_still_incremental {
            // no negative part, but still incremental
            rule.imports_mut().push(ImportLiteral::Positive(positive));
            return commit.add_rule(rule);
        }

        // we're not incremental anymore

        let directive = positive.import_directive().clone();
        let mut body = Vec::new();

        for literal in rule.body() {
            if let Literal::Operation(operation) = literal
                && let Some(equality) = try_equality_from_operation(operation)
                && equalities.contains(&equality)
            {
                continue;
            }

            body.push(literal.clone())
        }

        body.push(Literal::Positive(Atom::new(
            directive.predicate().clone(),
            positive
                .variables()
                .map(|variable| Term::Primitive(Primitive::Variable(variable.clone()))),
        )));

        if let Some(negative) = negative {
            body.push(Literal::Negative(Atom::new(
                negative.import_directive().predicate().clone(),
                negative
                    .variables()
                    .map(|variable| Term::Primitive(Primitive::Variable(variable.clone()))),
            )));

            commit.add_import(negative.import_directive().clone());
        }

        *rule.body_mut() = body;
        commit.add_import(directive);
    }

    commit.add_rule(rule);
}

#[cfg(test)]
mod test {
    use std::assert_matches;

    use crate::{
        rule_file::RuleFile,
        rule_model::{
            components::{ComponentIdentity, ComponentSource},
            origin::Origin,
            pipeline::transformations::incremental::TransformationIncremental,
            programs::{ProgramRead, handle::ProgramHandle},
        },
    };

    use super::TransformationMergeSparql;

    #[test]
    fn records_origin_of_merged_rule() {
        let program = r#"@import ra :- sparql {endpoint = "http://example.org", query = "SELECT ?a ?b WHERE {?a ?b ?z.}"} .
            @import rb :- sparql {endpoint = "http://example.org", query = "SELECT ?a ?c WHERE {?a ?c ?z.}"} .
            seed(1) .
            out(?a, ?b, ?c) :- seed(?a), ra(?a, ?b), rb(?a, ?c) .
            @output out ."#;
        let handle =
            ProgramHandle::from_file(&RuleFile::new(program.to_string(), String::default()))
                .expect("program parses")
                .into_object();

        let inlined = handle.transform(TransformationIncremental::new()).unwrap();
        let predecessor = inlined.rules().next().unwrap().id();

        let transformed = inlined.transform(TransformationMergeSparql).unwrap();
        let rule = transformed.rules().next().unwrap();

        assert_matches!(rule.origin(), Origin::MergeSparql(id) if id == predecessor);
    }
}
