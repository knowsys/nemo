//! The types that a check's type analysis inferred.

use std::collections::HashMap;

use nemo_physical::value::{ReferencedTypes, Type};

use crate::{
    analysis::NameScope,
    engine::{compile::compiled::CompiledProgram, stores::Registered},
    model::{Identifier, Span},
    values::TypeSyntax,
};

use super::RuleTypes;

/// The types that the type analysis of [check_program](crate::engine::Engine::check_program)
/// inferred: what each predicate's columns can hold,
/// and what each rule's variables can hold once the rule's conditions narrowed them.
///
/// [type_syntax](Self::type_syntax) writes a type in declaration syntax.
#[derive(Debug, Clone)]
pub struct InferredTypes {
    /// The scope that the program's names are resolved in.
    scope: NameScope,
    /// The column types of the program's predicates, by resolved name.
    predicates: HashMap<String, Vec<Type>>,
    /// The variable types of the rules with a source position, in program order.
    rules: Vec<RuleTypes>,
    /// What the types refer to: the column types of every predicate,
    /// and the definitions of the program's type names.
    referenced: ReferencedTypes,
}

impl InferredTypes {
    /// Collects the types that a check inferred for a program:
    /// the column types of the `written` program's predicates, given by resolved name,
    /// and the variable types of its compiled rules.
    ///
    /// `scope` is the written program's name scope,
    /// and `tables` the predicates that the check registered.
    /// A check prunes no import, so every column of an import is stored and typed.
    pub(crate) fn of_check<'a>(
        scope: NameScope,
        written: impl Iterator<Item = &'a str>,
        tables: &HashMap<String, Registered>,
        compiled: &CompiledProgram,
    ) -> Self {
        let predicates = written
            .filter_map(|name| {
                let Registered { table, .. } = tables.get(name)?;
                let types = compiled.types.columns_of(*table)?;
                Some((name.to_owned(), types.to_vec()))
            })
            .collect();

        Self {
            scope,
            predicates,
            rules: rule_types(compiled),
            referenced: compiled.types.clone(),
        }
    }

    /// Returns the types that each column of a predicate can hold.
    ///
    /// The name is resolved against the program's `@base` and `@prefix` declarations.
    /// Returns `None` for a name the program does not use.
    pub fn predicate(&self, name: &Identifier) -> Option<&[Type]> {
        let name = self.scope.resolve(name, None).ok()?;
        self.predicates.get(&name).map(Vec::as_slice)
    }

    /// Returns the variable types of the rules, in program order:
    /// one entry per written rule that has a source position.
    pub fn rules(&self) -> &[RuleTypes] {
        &self.rules
    }

    /// Returns the display of one of these types in declaration syntax.
    ///
    /// A type that contains itself, such as the type of a list, is written with an equation:
    /// `T where T = nil() | cons(int, T)`.
    pub fn type_syntax<'a>(&'a self, datatype: &'a Type) -> TypeSyntax<'a> {
        TypeSyntax::within(datatype, &self.referenced)
    }
}

/// Returns the variable types of a compiled program's rules, one entry per source position.
///
/// The pipeline stages may replace one written rule by several,
/// in which each variable of the written rule keeps its name,
/// so a variable's type is the union of its types in all of them.
fn rule_types(compiled: &CompiledProgram) -> Vec<RuleTypes> {
    let mut rules: Vec<(Span, Vec<(String, Type)>)> = Vec::new();
    for (source, columns) in compiled.sources.iter().zip(&compiled.rule_columns) {
        let names = &source.names;

        // A rule that fetches from an endpoint has no columns to report.
        let Some(span) = source.span.filter(|_| !columns.is_empty()) else {
            continue;
        };

        let position = match rules.iter().position(|(other, _)| *other == span) {
            Some(position) => position,
            None => {
                rules.push((span, Vec::new()));
                rules.len() - 1
            }
        };
        let variables = &mut rules[position].1;
        for (name, datatype) in names.iter().zip(columns) {
            let Some(name) = name else {
                continue;
            };

            match variables.iter_mut().find(|(other, _)| other == name) {
                Some((_, known)) => *known = known.union(datatype),
                None => variables.push((name.clone(), datatype.clone())),
            }
        }
    }

    rules
        .into_iter()
        .map(|(span, variables)| RuleTypes::new(span, variables))
        .collect()
}
