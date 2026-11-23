//! Parameters: resolving the `@parameter` directives of a program into values,
//! and the parameters that a check has no value for.

use std::collections::HashSet;

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, Type},
};

use crate::{
    analysis::{check_value_types, terms::collect_globals},
    diagnostics::{TranslationError, TypeError},
    engine::compile::translation::Validator,
    model::{ParameterDirective, Span, Term, TermKind, VariableKind},
    values::TypeSyntax,
};

/// The parameters that a check has no value for.
///
/// They are the parameters declared without a value, those with a problem that the check
/// reported, and those whose value reads one of these.
/// A check reads such a parameter as any value of its declared type.
#[derive(Debug, Default)]
pub(crate) struct ParametersWithoutValue {
    /// The names of the parameters, without the `$`.
    names: HashSet<String>,
    /// The parameters among them whose declared type the check refused,
    /// which it reads as any value.
    untyped: HashSet<String>,
}

impl ParametersWithoutValue {
    /// Returns whether there is no such parameter.
    pub(crate) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Returns whether the check has no value for the parameter with the given name.
    pub(crate) fn contains(&self, name: &str) -> bool {
        self.names.contains(name)
    }

    /// Returns whether the declared type of a parameter stands for its values in the check.
    pub(crate) fn keeps_type(&self, name: &str) -> bool {
        !self.untyped.contains(name)
    }

    /// Records a parameter as one that the check has no value for.
    fn insert(&mut self, name: &str) {
        self.names.insert(name.to_owned());
    }

    /// Records a parameter as one that the check has no value for,
    /// and whose declared type the check refused.
    fn insert_untyped(&mut self, name: &str) {
        self.insert(name);
        self.untyped.insert(name.to_owned());
    }
}

impl Validator<'_> {
    /// Resolves the parameter declarations to a fixpoint,
    /// since a parameter's value may read other parameters, declared in any order.
    ///
    /// A parameter has a problem if it is declared twice, if its declared type is refused,
    /// or if its value reads an undeclared parameter, fails to evaluate, is outside the
    /// declared type, or reads the parameter itself, directly or through other parameters.
    /// Each problem is handled as [report_or_fail](Self::report_or_fail) describes.
    /// A parameter without a value is a problem too, except in a check.
    ///
    /// A check has no value for a parameter that is declared without one,
    /// for a parameter with a problem, and for a parameter whose value reads one of these.
    /// These are recorded in [unvalued](Self::unvalued).
    /// A parameter that the state already gives a value keeps it,
    /// as a parameter of the loaded program does in the validation of an extension.
    pub(super) fn resolve_parameters(
        &mut self,
        parameters: Vec<&ParameterDirective>,
    ) -> Result<(), Diagnostic> {
        for parameter in &parameters {
            let name = &parameter.variable.name;
            let declarations = parameters
                .iter()
                .filter(|other| other.variable.name == *name)
                .count();
            if declarations > 1 && !self.unvalued.contains(name) {
                self.report_or_fail(
                    TranslationError::DuplicateParameter { name: name.clone() }.at(parameter.span),
                )?;
                self.unvalued.insert(name);
            }
        }

        for parameter in &parameters {
            let name = &parameter.variable.name;
            let Some(value) = &parameter.value else {
                continue;
            };
            if self.unvalued.contains(name) {
                continue;
            }

            let mut reads = Vec::new();
            collect_globals(value, &mut reads);
            let undefined = reads.into_iter().find(|read| {
                !self.state.globals.contains_key(*read)
                    && !parameters.iter().any(|other| other.variable.name == *read)
            });
            if let Some(read) = undefined {
                self.report_or_fail(
                    TranslationError::UndefinedParameter {
                        name: read.to_owned(),
                    }
                    .at(parameter_span(value, read).or(parameter.span)),
                )?;
                self.unvalued.insert(name);
            }
        }

        // A parameter of a loaded program keeps the value that its load gave it.
        let mut pending: Vec<&ParameterDirective> = parameters
            .into_iter()
            .filter(|parameter| {
                let name = &parameter.variable.name;
                !self.unvalued.contains(name) && !self.state.globals.contains_key(name)
            })
            .collect();
        while !pending.is_empty() {
            let mut waiting = Vec::with_capacity(pending.len());
            for &parameter in &pending {
                if !self.resolve_parameter(parameter)? {
                    waiting.push(parameter);
                }
            }

            if waiting.len() == pending.len() {
                // Every parameter left waits for another one of them.
                let parameter = parameter_on_cycle(&waiting);
                self.report_or_fail(
                    TranslationError::ParameterCycle {
                        name: parameter.variable.name.clone(),
                    }
                    .at(parameter.span),
                )?;
                for parameter in &waiting {
                    self.unvalued.insert(&parameter.variable.name);
                }

                break;
            }

            pending = waiting;
        }

        Ok(())
    }

    /// Resolves a parameter if every parameter that its value reads is resolved.
    ///
    /// Returns whether the parameter is settled: it has its value,
    /// or it is recorded as a parameter that a check has no value for.
    /// Returns `false` for a parameter that waits for another one.
    fn resolve_parameter(&mut self, parameter: &ParameterDirective) -> Result<bool, Diagnostic> {
        let name = &parameter.variable.name;
        let Some(value) = &parameter.value else {
            if !self.is_check() {
                self.report_or_fail(
                    TranslationError::ParameterWithoutValue { name: name.clone() }
                        .at(parameter.span),
                )?;
            }

            self.unvalued.insert(name);
            return Ok(true);
        };

        let mut reads = Vec::new();
        collect_globals(value, &mut reads);
        if reads.iter().any(|read| self.unvalued.contains(read)) {
            self.unvalued.insert(name);
            return Ok(true);
        }
        if !reads
            .iter()
            .all(|read| self.state.globals.contains_key(*read))
        {
            return Ok(false);
        }

        match self.parameter_value(parameter, value) {
            Ok(grounded) => {
                self.state.globals.insert(name.clone(), grounded);
            }
            Err(problem) => {
                self.report_or_fail(problem)?;
                self.unvalued.insert(name);
            }
        }

        Ok(true)
    }

    /// Returns the value of a parameter whose value reads only resolved parameters.
    ///
    /// Fails for a value that does not evaluate or is outside the parameter's declared type.
    /// Also fails for a declared type that is refused,
    /// and records that the parameter's type cannot stand for its values.
    fn parameter_value(
        &mut self,
        parameter: &ParameterDirective,
        value: &Term,
    ) -> Result<DataValue, Diagnostic> {
        let grounded = self.evaluate(value)?;
        check_value_types(
            &self.state.label_types,
            grounded.as_ref(),
            value.span.or(parameter.span),
        )?;

        // A typed parameter whose value is provably outside its declared type is an error.
        if let Some(datatype) = &parameter.datatype {
            let declared = match self.declared_type(datatype, parameter.span) {
                Ok(declared) => declared,
                Err(problem) => {
                    self.unvalued.insert_untyped(&parameter.variable.name);
                    return Err(problem);
                }
            };
            if !declared.admits(grounded.as_ref(), &self.state.label_types) {
                let supplied = Type::of_value(grounded.as_ref());
                return Err(TypeError::ParameterOutsideType {
                    name: parameter.variable.name.clone(),
                    declared: TypeSyntax::of(&declared).to_string(),
                    supplied: TypeSyntax::of(&supplied).to_string(),
                }
                .at(value.span.or(parameter.span)));
            }
        }

        Ok(grounded)
    }

    /// Returns the value of a global parameter.
    pub(super) fn global(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        self.state.globals.get(name).cloned().ok_or_else(|| {
            TranslationError::UndefinedParameter {
                name: name.to_owned(),
            }
            .at(span)
        })
    }
}

/// Returns the source position of the first use of a parameter in a term.
fn parameter_span(term: &Term, name: &str) -> Option<Span> {
    match &term.kind {
        TermKind::Variable(variable)
            if variable.kind == VariableKind::Global && variable.name == name =>
        {
            term.span
        }
        _ => term
            .subterms()
            .find_map(|subterm| parameter_span(subterm, name)),
    }
}

/// Returns a parameter on a cycle among the `pending` parameters,
/// which cannot be resolved since each of them reads another of them.
///
/// # Panics
///
/// Panics if a parameter has no value or reads none of the others.
fn parameter_on_cycle<'p>(pending: &[&'p ParameterDirective]) -> &'p ParameterDirective {
    let mut visited: Vec<&'p str> = Vec::new();
    let mut current = pending[0];
    while !visited.contains(&current.variable.name.as_str()) {
        visited.push(&current.variable.name);
        let value = current
            .value
            .as_ref()
            .expect("a parameter without a value is refused before");
        let mut reads = Vec::new();
        collect_globals(value, &mut reads);
        current = reads
            .into_iter()
            .find_map(|name| {
                pending
                    .iter()
                    .copied()
                    .find(|other| other.variable.name == name)
            })
            .expect("an unresolved parameter reads another unresolved one");
    }

    current
}
