//! The translation state that the engine keeps from one translation to the next.

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::TableId,
    value::{DataValue, LabelTypes, Type},
};

use crate::{
    analysis::{self, NameScope, NormalizationContext, PredicateDeclaration, TermResolver},
    diagnostics::TranslationError,
    engine::compile::import_plan::ImportPlan,
    model::{Atom, Identifier, Span, Term, TypeExpression},
    pipeline::ProgramNames,
};

/// The translation state that outlives one translation.
///
/// Later translations start from it, such as those of
/// [extend](crate::engine::Engine::extend) and of rows added through
/// [import_rows](crate::engine::Engine::import_rows).
/// - The parts that statements determine (prefixes, base, declarations, `@type` definitions
///   and their types, and inputs) are rebuilt from the full list of statements in every
///   translation, and [clear_statement_state](Self::clear_statement_state) empties them
///   beforehand.
/// - The values of the parameters are those that the validation of the written program gave
///   them. The program that is translated has these values in place of its parameters,
///   so its translation is given them and does not evaluate a parameter again.
/// - The other parts (`seeds`, `open`, `plan` and `scratch`) describe what the tables already
///   store. Preloaded facts and imports are not read again and cannot derive these parts
///   again, so they persist.
#[derive(Debug, Default, Clone)]
pub(crate) struct TranslationState {
    /// The name scope of the program: its base IRI and its prefixes.
    pub(crate) scope: NameScope,
    /// The values of the global parameters, by name.
    ///
    /// A term that is given to the engine after the load, such as a fact to trace,
    /// reads a parameter with the value that the load gave it.
    pub(crate) globals: HashMap<String, DataValue>,
    /// The declared column types, by resolved predicate name.
    pub(crate) declarations: HashMap<String, PredicateDeclaration>,
    /// The `@type` definitions, by resolved label.
    pub(crate) type_definitions: HashMap<String, TypeExpression>,
    /// The types that the `@type` definitions declare, by resolved label.
    pub(crate) label_types: LabelTypes,
    /// Per table, the initial column types from the facts and import formats.
    pub(crate) seeds: HashMap<TableId, Vec<Type>>,
    /// The imported predicates whose column types are not known before loading,
    /// and the `@input` predicates.
    pub(crate) open: HashSet<String>,
    /// The resolved `@input` predicates.
    pub(crate) inputs: HashSet<String>,
    /// What the loads of imported predicates left out.
    pub(crate) plan: ImportPlan,
    /// Per predicate of an import with atoms in its `where` clause,
    /// the scratch table through which its fetches deduplicate their rows.
    ///
    /// It is registered once, and reused across translations while its arity stays the same.
    pub(crate) scratch: HashMap<String, TableId>,
}

impl TranslationState {
    /// Empties the parts that statements alone determine,
    /// and keeps the parts that stored data determines.
    ///
    /// The next translation of the full list of statements rebuilds the emptied parts.
    pub(crate) fn clear_statement_state(&mut self) {
        self.scope = NameScope::default();
        self.declarations.clear();
        self.type_definitions.clear();
        self.label_types = LabelTypes::default();
        self.inputs.clear();
    }

    /// Resolves an identifier against the declared prefixes and base, outside a translation.
    ///
    /// Returns `None` if the prefix is unknown or the identifier names a module.
    pub(crate) fn resolve(&self, identifier: &Identifier) -> Option<String> {
        self.scope.lookup(identifier)
    }

    /// Resolves an identifier written at `span` against the declared prefixes and base.
    ///
    /// Fails for a prefix that is not declared, and for a module-qualified name,
    /// which linking resolves for a program that uses modules.
    pub(crate) fn resolve_at(
        &self,
        identifier: &Identifier,
        span: Option<Span>,
    ) -> Result<String, Diagnostic> {
        self.scope
            .lookup(identifier)
            .ok_or_else(|| match identifier {
                Identifier::Prefixed { prefix, .. } => TranslationError::UndeclaredPrefix {
                    prefix: prefix.clone(),
                }
                .at(span),
                // A qualified name that reaches translation belongs to no module instance,
                // since linking resolves the names of a program that uses modules.
                Identifier::Qualified { module, name } => {
                    TranslationError::QualifiedWithoutModules {
                        module: module.clone(),
                        name: name.clone(),
                    }
                    .at(span)
                }
                Identifier::Bare(_) | Identifier::Iri(_) => {
                    unreachable!("bare and absolute names always resolve")
                }
            })
    }

    /// Returns the value of the parameter `$name`, used at `span`.
    ///
    /// Fails for a parameter that has no value.
    pub(crate) fn parameter_value(
        &self,
        name: &str,
        span: Option<Span>,
    ) -> Result<DataValue, Diagnostic> {
        self.globals.get(name).cloned().ok_or_else(|| {
            TranslationError::UndefinedParameter {
                name: name.to_owned(),
            }
            .at(span)
        })
    }

    /// Returns what the normalization of a statement reads:
    /// `resolver` for its terms, the declarations and prefixes of this state,
    /// and `text` for the text written at a span, which a hint can quote.
    pub(crate) fn normalization_context<'a>(
        &'a self,
        resolver: &'a dyn TermResolver,
        text: &'a dyn Fn(Span) -> Option<String>,
    ) -> NormalizationContext<'a> {
        NormalizationContext {
            resolver,
            declarations: &self.declarations,
            prefixes: self.scope.prefixes(),
            text,
        }
    }

    /// Returns the resolved name of an identifier of the loaded program,
    /// or the identifier as written if it does not [resolve](Self::resolve).
    pub(crate) fn resolved_name(&self, identifier: &Identifier) -> String {
        self.resolve(identifier)
            .unwrap_or_else(|| identifier.to_string())
    }

    /// Returns the terms of an atom that was translated, in declaration order.
    ///
    /// A named argument is placed at its declared column,
    /// and a column that the atom leaves out becomes an anonymous variable.
    /// An atom without named arguments, or of a predicate without a declaration,
    /// keeps its terms.
    pub(crate) fn positional(&self, atom: &Atom) -> Vec<Term> {
        analysis::positional(atom, &self.scope, &self.declarations)
    }
}

impl ProgramNames for TranslationState {
    fn resolve(&self, identifier: &Identifier) -> Option<String> {
        TranslationState::resolve(self, identifier)
    }

    fn positional(&self, atom: &Atom) -> Vec<Term> {
        TranslationState::positional(self, atom)
    }
}
