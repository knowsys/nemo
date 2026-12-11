//! The proofs that a rule's writes fit the `@declare` of the columns they go into.

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    function::Outcome,
    management::TableId,
    value::{DomainSet, ReferencedTypes, Type, ValueDomain},
};

use crate::{
    diagnostics::{AboutPredicate, TypeError},
    engine::compile::{
        compiled::CompiledRule,
        types::{
            AnalysisInputs, RuleSourceInfo, TableNames,
            columns::{each_write, read},
            proofs::{builtin_hint, variable_name},
        },
    },
    values::TypeSyntax,
};

/// Adds to `problems` an error for each write of a rule that may fire
/// whose values are not shown to fit a declaration.
///
/// These are values outside the `@declare` of the column they go into.
/// A write that shares no value with the declaration violates it outright,
/// and a write that shares some values is not shown to fit.
/// The error of such a write names the values that are not shown to fit.
/// The error says where the values come from.
/// `columns` contains the types of the rule's columns.
pub(super) fn declaration_violations(
    rule: &CompiledRule,
    source: RuleSourceInfo<'_>,
    columns: &[Type],
    inputs: &AnalysisInputs<'_>,
    analyzed: AnalyzedTypes<'_>,
    table_names: &TableNames<'_>,
    problems: &mut Vec<Diagnostic>,
) {
    let AnalyzedTypes { referenced, placed } = analyzed;
    let declared = &inputs.declared;
    let context = WriteContext {
        rule,
        source,
        columns,
        inputs,
        referenced,
        types: referenced
            .columns()
            .expect("the analysis keeps the column types in the table"),
        table_names,
    };
    each_write(
        rule,
        columns,
        referenced,
        |table, position, written, origin| {
            if written.is_empty() {
                return;
            }

            let name = table_names[&table].predicate;
            let column = declared
                .predicates
                .get(name)
                .and_then(|declaration| declaration.types.get(position));
            if let Some(column) = column
                && !written.is_subset(column, referenced)
            {
                let declared = Declared {
                    column,
                    placed: placed
                        .get(&table)
                        .and_then(|columns| columns.get(position))
                        .unwrap_or(column),
                };
                problems.push(context.outside_declaration(name, written, declared, origin));
            }
        },
    );
}

/// The types that the analysis found, with the declared types as it reads them.
#[derive(Clone, Copy)]
pub(super) struct AnalyzedTypes<'a> {
    /// What the types refer to, with the types of the table columns.
    pub(super) referenced: &'a ReferencedTypes,
    /// The declared column types of each table that has a declaration,
    /// with every tuple and map of them at a place of a written type.
    pub(super) placed: &'a HashMap<TableId, Vec<Type>>,
}

/// The declared type of a column.
#[derive(Clone, Copy)]
struct Declared<'a> {
    /// The type as the declaration writes it.
    column: &'a Type,
    /// The type with every tuple and map of it at a place of a written type.
    placed: &'a Type,
}

/// What the explanation of a rule's write needs:
/// the rule, the types of its columns, and the types that the analysis inferred.
struct WriteContext<'a> {
    /// The rule.
    rule: &'a CompiledRule,
    /// What the reports need to know of the rule as it was written.
    source: RuleSourceInfo<'a>,
    /// The types that each of the rule's columns can hold.
    columns: &'a [Type],
    /// What the analysis reads besides the rules.
    inputs: &'a AnalysisInputs<'a>,
    /// What the types refer to.
    referenced: &'a ReferencedTypes,
    /// The inferred column types per table.
    types: &'a HashMap<TableId, Vec<Type>>,
    /// The name and the arity of each table.
    table_names: &'a TableNames<'a>,
}

impl WriteContext<'_> {
    /// Returns the error for a write of `written` into a column of the predicate `name`,
    /// which its declaration gives the type `declared`, and which `written` is not within.
    ///
    /// `origin` is the rule column that the write takes its values from, if there is one.
    fn outside_declaration(
        &self,
        name: &str,
        written: &Type,
        declared: Declared<'_>,
        origin: Option<usize>,
    ) -> Diagnostic {
        let referenced = self.referenced;
        let column = declared.column;
        let written_syntax = TypeSyntax::within(written, referenced).to_string();
        let declared_syntax = TypeSyntax::within(column, referenced).to_string();

        // Values under a type name that does not fit the declared one are refused,
        // whatever the values are, and no condition makes them fit.
        let name_of_value = origin.and_then(|origin| self.source.names.get(origin)?.as_deref());
        let renaming = match name_of_value {
            Some(value) => format!(
                "if `?{value}` is meant to be a `{declared_syntax}` here, write \
                 `asType(?{value}, {declared_syntax})`"
            ),
            None => format!(
                "if the value is meant to be a `{declared_syntax}` here, write \
                 `asType(…, {declared_syntax})`"
            ),
        };
        let met = declared.placed.intersect_within(written, referenced);
        if met.name_clash_within(referenced).is_some() {
            return TypeError::RuleWritesOutside {
                written: written_syntax,
                name: name.to_owned(),
                declared: declared_syntax,
            }
            .at(self.source.span)
            .with_predicate(name)
            .with_hint(renaming);
        }
        if written.without_type_names().is_subset(column, referenced) {
            // Some of the values are under a type name that does not fit the declared one.
            let problem = TypeError::RuleMayWriteOutside {
                written: written_syntax,
                name: name.to_owned(),
                declared: declared_syntax,
            }
            .at(self.source.span)
            .with_predicate(name)
            .with_hint(renaming);
            return match origin {
                Some(origin) => self.explain_column(problem, origin, column, false),
                None => problem,
            };
        }

        if written.overlaps(column, referenced) {
            let outside = written.part_outside(column, referenced);
            let problem = TypeError::RuleMayWriteOutside {
                written: outside.map_or(written_syntax, |outside| {
                    TypeSyntax::within(&outside, referenced).to_string()
                }),
                name: name.to_owned(),
                declared: declared_syntax,
            }
            .at(self.source.span)
            .with_predicate(name);

            // A declaration of what an input holds may show that the values fit.
            let problem = self.inputs.missing(problem);
            return match origin {
                Some(origin) => self.explain(problem, origin, column),
                None => problem,
            };
        }

        let mut problem = TypeError::RuleWritesOutside {
            written: written_syntax,
            name: name.to_owned(),
            declared: declared_syntax,
        }
        .at(self.source.span)
        .with_predicate(name);

        // No condition makes such a write fit, so it gets no hint,
        // only the note on where its values come from.
        if let Some(origin) = origin {
            problem = self.explain_column(problem, origin, column, false);
        }

        // If the declared type has no tuples, and a tuple arrives whose label is close
        // to a builtin's name, the label was probably meant as a call.
        if !column.domains().contains(ValueDomain::Tuple)
            && let Some(hint) = builtin_hint(&referenced.resolved(written))
        {
            problem = problem.with_hint(hint);
        }

        problem
    }

    /// Adds to a problem where the values of rule column `column` come from that `required`
    /// does not contain, and a hint at a condition that establishes the type.
    ///
    /// For a variable, the note names the body column that the variable is read from.
    /// For a computed column, there is a note for each input that is not shown to be what the
    /// expression needs to produce the required type.
    /// The hints come only if inputs of the needed types are enough to make the result fit.
    fn explain(&self, problem: Diagnostic, column: usize, required: &Type) -> Diagnostic {
        self.explain_column(problem, column, required, true)
    }

    /// Adds to a problem the [explanation](Self::explain) of one column,
    /// with hints only if `hinting` is set.
    fn explain_column(
        &self,
        mut problem: Diagnostic,
        column: usize,
        required: &Type,
        hinting: bool,
    ) -> Diagnostic {
        let rule = self.rule;
        let referenced = self.referenced;
        if column < rule.variables {
            if let Some(note) = self.origin_note(column, required) {
                problem = problem.with_note(note);
            }
            if hinting
                && let Some(hint) = establishing_hint(
                    self.source,
                    column,
                    &self.columns[column],
                    required,
                    referenced,
                )
            {
                problem = problem.with_hint(hint);
            }

            return problem;
        }

        let computed = &rule.computed[column - rule.variables];
        let held = read(self.columns, &computed.inputs);

        // What the expression needs of each input, whatever the input can hold,
        // and whether inputs narrowed to that make the result fit.
        let open = vec![Type::ANY; held.len()];
        let needed = computed
            .program
            .narrow(&open, referenced, &Outcome::Within(required.clone()));
        let narrowed: Vec<Type> = held
            .iter()
            .zip(&needed)
            .map(|(held, needed)| held.intersect_within(needed, referenced))
            .collect();
        let fits = |inputs: &[Type]| {
            computed
                .program
                .infer(inputs, referenced)
                .bound()
                .is_subset(required, referenced)
        };
        let sufficient = fits(&narrowed);
        if !sufficient {
            // The needed types do not make the result fit,
            // so look for one input whose type test does.
            for (position, &input) in computed.inputs.iter().enumerate() {
                for (domains, ..) in &ESTABLISHING {
                    let tested = narrowed[position]
                        .intersect_within(&Type::of_domains(*domains), referenced);
                    if tested.is_empty() || narrowed[position].is_subset(&tested, referenced) {
                        continue;
                    }

                    let mut trial = narrowed.clone();
                    trial[position] = tested;
                    if fits(&trial) {
                        let established = Type::of_domains(*domains);
                        return self.explain_column(problem, input, &established, hinting);
                    }
                }
            }
        }

        for ((&input, held), needed) in computed.inputs.iter().zip(&held).zip(&needed) {
            if !held.is_subset(needed, referenced) {
                problem = self.explain_column(problem, input, needed, hinting && sufficient);
            }
        }

        problem
    }

    /// Returns the note on where the values of a written rule column come from that `declared`
    /// does not contain.
    ///
    /// For a variable, the note names the first body column that the variable is read from
    /// whose type is not within the declared type.
    /// It also gives the type that this column had before the analyzed change, if that type fit.
    /// Returns `None` for a computed column, whose expression gives its values,
    /// and for a variable whose body columns all lie within the declared type.
    fn origin_note(&self, column: usize, declared: &Type) -> Option<String> {
        let WriteContext {
            rule,
            source,
            inputs,
            referenced,
            types,
            table_names,
            ..
        } = *self;
        if column >= rule.variables {
            return None;
        }

        rule.body.iter().find_map(|atom| {
            atom.variables
                .iter()
                .enumerate()
                .filter(|&(_, &variable)| variable == column)
                .find_map(|(position, _)| {
                    let held = &types[&atom.table][position];
                    if held.is_subset(declared, referenced) {
                        return None;
                    }

                    let table = table_names[&atom.table];
                    let mut note = format!(
                        "{} is argument {} of `{}`, which has values of type {}",
                        variable_name(source, column),
                        position + 1,
                        table.predicate,
                        TypeSyntax::within(held, referenced)
                    );
                    let before = inputs
                        .previous
                        .and_then(|previous| previous.get(&atom.table))
                        .and_then(|previous| previous.get(position))
                        .filter(|before| before.is_subset(declared, referenced));
                    if let Some(before) = before {
                        note.push_str(&format!(
                            ", and had values of type {} before this change",
                            TypeSyntax::within(before, referenced)
                        ));
                    }

                    Some(note)
                })
        })
    }
}

/// The type tests that a hint can offer, each with the domains that it keeps,
/// and with the conversion into these domains where one is sure to produce them.
const ESTABLISHING: [(DomainSet, &str, Option<&str>); 18] = [
    (DomainSet::INTEGER, "ISINTEGER", Some("INT")),
    (DomainSet::EXACT, "ISDECIMAL", None),
    (DomainSet::NUMERIC, "ISNUMERIC", None),
    (DomainSet::DOUBLE, "ISDOUBLE", Some("DOUBLE")),
    (DomainSet::FLOAT, "ISFLOAT", Some("FLOAT")),
    (DomainSet::STRING, "ISSTRING", Some("STR")),
    (DomainSet::LANGUAGE_STRING, "ISLANGSTRING", None),
    (DomainSet::IRI, "ISIRI", Some("IRI")),
    (DomainSet::BOOLEAN, "ISBOOLEAN", None),
    (DomainSet::DATE_TIME, "ISDATETIME", Some("DATETIME")),
    (DomainSet::DATE, "ISDATE", Some("DATE")),
    (DomainSet::TIME, "ISTIME", Some("TIME")),
    (DomainSet::DURATION, "ISDURATION", Some("DURATION")),
    (
        DomainSet::DAY_TIME_DURATION,
        "ISDAYTIMEDURATION",
        Some("DAYTIMEDURATION"),
    ),
    (DomainSet::YEAR_MONTH_DURATION, "ISYEARMONTHDURATION", None),
    (DomainSet::NULL, "ISNULL", None),
    (DomainSet::TUPLE, "ISTUPLE", None),
    (DomainSet::MAP, "ISMAP", None),
];

/// Returns the hint for a variable written where it is not shown to fit a required type:
/// a condition that keeps only values of that type, and a conversion into it if one exists.
///
/// The condition keeps at least the values of the required type that the variable can hold,
/// and at most the values of the required type.
/// It is the first of these that exists:
/// - the test of the required type itself;
/// - the first test of [ESTABLISHING] whose domains lie between the two;
/// - tests combined with `OR` that cover what the variable can hold of the type.
///
/// A type with tuples or maps is tested by `isType`, unless it takes equations to write.
/// `held` is the type of the variable at rule column `column`.
/// Returns `None` for a variable without a written name,
/// and for a required type that no condition establishes.
fn establishing_hint(
    source: RuleSourceInfo<'_>,
    column: usize,
    held: &Type,
    required: &Type,
    referenced: &ReferencedTypes,
) -> Option<String> {
    let name = source.names.get(column)?.as_deref()?;
    if required.tuple_shapes().is_some() || required.map_shapes().is_some() {
        let written = TypeSyntax::within(required, referenced).to_string();
        return (!written.contains(" where "))
            .then(|| format!("add a condition such as `isType(?{name}, {written})`"));
    }

    let allowed = required.domains();
    let kept = referenced.domains_of(held) & allowed;
    let fitting = |domains: DomainSet| kept.is_subset(domains) && domains.is_subset(allowed);
    let single = ESTABLISHING
        .iter()
        .find(|(domains, ..)| *domains == allowed)
        .filter(|(domains, ..)| fitting(*domains))
        .or_else(|| ESTABLISHING.iter().find(|(domains, ..)| fitting(*domains)));
    if let Some((_, test, conversion)) = single {
        return Some(match conversion {
            Some(conversion) => format!(
                "add a condition such as `{test}(?{name})`, or convert with `{conversion}(?{name})`"
            ),
            None => format!("add a condition such as `{test}(?{name})`"),
        });
    }

    // No single test fits, so several tests cover what the variable can hold of the type.
    let mut covered = DomainSet::EMPTY;
    let mut tests = Vec::new();
    for (domains, test, _) in &ESTABLISHING {
        if domains.is_subset(allowed) && domains.intersects(kept) && !kept.is_subset(covered) {
            covered |= *domains;
            tests.push(format!("{test}(?{name})"));
        }
    }

    (tests.len() > 1 && kept.is_subset(covered))
        .then(|| format!("add a condition such as `OR({})`", tests.join(", ")))
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::Operator;

    /// Every type test and conversion that a hint offers is a builtin.
    #[test]
    fn the_establishing_tests_are_builtins() {
        for (_, test, conversion) in &ESTABLISHING {
            assert!(Operator::from_name(test).is_some(), "{test}");
            if let Some(conversion) = conversion {
                assert!(Operator::from_name(conversion).is_some(), "{conversion}");
            }
        }
    }
}
