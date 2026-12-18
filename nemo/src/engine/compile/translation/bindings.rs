//! The checks of the predicates that a program's `@use`s bind to the inputs of modules.
//!
//! A module is checked on its own, for every value of the declared types of its inputs,
//! so a predicate bound to an input must fit the input:
//! it must have the input's number of arguments, and hold values of the input's types only.
//! A value without a type name fits a type name that stands for its type,
//! and a value under another type name does not.

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{ReferencedTypes, Type},
};

use crate::{
    analysis::PredicateArguments,
    diagnostics::ModuleError,
    engine::{compile::translation::Validator, link::InputBinding, stores::Registered},
    model::{Span, Statement},
    values::TypeSyntax,
};

impl Validator<'_> {
    /// Checks that each predicate bound to an input has the input's number of arguments,
    /// before the statements are translated, so that a mismatch is reported at the `@use`.
    ///
    /// The number of arguments of the bound predicate is the one that the statements outside
    /// the module's copy fix, since the copy's atoms over the input are the module's own.
    /// The copy of a module whose binding does not fit is not translated
    /// (see [unfit_copies](Validator::unfit_copies)).
    pub(super) fn check_binding_arities(
        &mut self,
        statements: &[&Statement],
    ) -> Result<(), Diagnostic> {
        for binding in self.setup.bindings {
            let Some(arity) = binding.arity else {
                continue;
            };
            let Some(predicate) = self.state.resolve(&binding.predicate) else {
                continue;
            };

            let outside = statements
                .iter()
                .copied()
                .filter(|statement| !self.in_copy(statement.span(), binding.at));
            let arguments = PredicateArguments::of(outside, |name| self.state.resolve(name));
            if let Some(bound) = arguments.arity(&predicate)
                && bound != arity
            {
                let problem = ModuleError::BindingArity {
                    predicate: binding.predicate.to_string(),
                    arity: bound.into(),
                    input: binding.input.to_string(),
                    declared: arity.into(),
                }
                .at(binding.at);
                self.report_or_fail(declared_here(problem, binding))?;
                self.unfit_copies.extend(binding.at);
            }
        }

        Ok(())
    }

    /// Checks that each predicate bound to an input with declared columns holds values of
    /// the declared types only, by the types that the type analysis inferred,
    /// and returns the `@use`s whose bindings do not fit.
    pub(super) fn check_binding_types(
        &mut self,
        types: &ReferencedTypes,
    ) -> Result<Vec<Span>, Diagnostic> {
        let mut unfit = Vec::new();
        for binding in self.setup.bindings {
            let Some(columns) = &binding.columns else {
                continue;
            };
            let Some(held) = self.held_types(binding, columns.len(), types) else {
                continue;
            };

            for (position, column) in columns.iter().enumerate() {
                let Ok(declared) = self
                    .state
                    .declared_type(&column.datatype, binding.declared_at)
                else {
                    continue;
                };
                if held[position].is_subset(&declared, types) {
                    continue;
                }

                let shown = |datatype: &Type| {
                    TypeSyntax::within(datatype, types)
                        .to_string()
                        .replace(&binding.type_scope, &format!("{}::", binding.alias))
                };
                let problem = ModuleError::BindingOutsideInput {
                    predicate: binding.predicate.to_string(),
                    column: position + 1,
                    held: shown(&held[position]),
                    input: binding.input.to_string(),
                    declared: shown(&declared),
                }
                .at(binding.at);

                // If the predicate holds some values of the declared type, a declaration
                // of what an `@input` of the program holds may show that it holds no others.
                let problem = if held[position].overlaps(&declared, types) {
                    self.state.scope.missing(problem)
                } else {
                    problem
                };
                self.report_or_fail(declared_here(problem, binding))?;
                if let Some(at) = binding.at {
                    unfit.push(at);
                }
                break;
            }
        }

        Ok(unfit)
    }

    /// Returns whether a statement at `span` belongs to the copy of a module that the `@use`
    /// at `used` made, or to a copy inside it.
    pub(super) fn in_copy(&self, span: Option<Span>, used: Option<Span>) -> bool {
        let (Some(span), Some(used)) = (span, used) else {
            return false;
        };

        self.stores
            .sources
            .instances(span.file)
            .iter()
            .any(|directive| directive.span == Some(used))
    }

    /// Returns the types of the values that the predicate bound to an input may hold,
    /// or `None` if it has no table of the input's number of arguments.
    fn held_types(
        &self,
        binding: &InputBinding,
        arity: usize,
        types: &ReferencedTypes,
    ) -> Option<Vec<Type>> {
        let predicate = self.state.resolve(&binding.predicate)?;
        let &Registered { table, width } = self.stores.predicates.get(&predicate)?;
        if width != arity {
            return None;
        }

        types.columns_of(table).map(<[Type]>::to_vec)
    }
}

/// Returns a problem with a binding, labeled at the module's declaration of the input.
fn declared_here(problem: Diagnostic, binding: &InputBinding) -> Diagnostic {
    match binding.declared_at {
        Some(span) => problem.with_label(span, "the module declares the input here"),
        None => problem,
    }
}
