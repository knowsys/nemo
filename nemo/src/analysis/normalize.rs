//! Normalized rules: a rule with its named arguments placed and its positive body desugared,
//! in the form that the compilation reads.
//!
//! In a normalized body, every column of a positive atom has a variable of its own:
//! a universal variable that no earlier column of the atom has, or an anonymous one.
//! What the atom writes at a column besides such a variable becomes a condition on the
//! column's variable, which is a [hidden](Hidden) variable:
//!
//! - a constant or a parameter, the term identical to its value;
//! - a variable written again in the atom, the term identical to that of its first column;
//! - an expression or a pattern, an equality with the column's variable.
//!   A ground term that calls a nondeterministic function is an expression here,
//!   so that it is called once per row.
//!
//! The equalities of expressions and patterns are resolved with the body's own operations.
//! An equality whose expression reads only variables that the atoms bind is a *binding*.
//! A pattern is destructured into a guard on its shape and one equality per position.
//! The other operations go through the *binding fixpoint*:
//! an equality between an unbound variable and an expression over bound variables is an
//! *assignment*, which binds the variable, and the operations are passed over in order until a
//! pass finds no further assignment.
//! Every operation that is left is a *filter*, which reads bound variables only:
//! an operation with a variable that nothing binds is an error.
//!
//! The conditions of a normalized body are in the order in which they are compiled:
//! the conditions of the atoms' columns, then the bindings, the assignments and the filters.
//! The head and the negated atoms keep their terms, with named arguments placed.

use std::collections::{HashMap, HashSet};

use nemo_physical::{
    diagnostics::Diagnostic,
    value::{DataValue, NameKind},
};

use crate::{
    analysis::{
        NameScope, PredicateDeclaration, TermResolver, constant_value,
        hidden::Hidden,
        terms::{destructure, is_pattern, is_structured, mentions},
    },
    diagnostics::{ParseError, TranslationError},
    model::{
        Atom, Fact, Identifier, Literal, Operation, Operator, Rule, Span, Term, TermKind, Variable,
        VariableKind, Walk,
    },
};

/// What the normalization of a program's statements reads besides the statements.
pub(crate) struct NormalizationContext<'a> {
    /// What the terms of the program stand for.
    pub(crate) resolver: &'a dyn TermResolver,
    /// The declared columns, by resolved predicate name.
    pub(crate) declarations: &'a HashMap<String, PredicateDeclaration>,
    /// The name scope of the program.
    pub(crate) scope: &'a NameScope,
    /// The text written at a span, which a hint can quote.
    pub(crate) text: &'a dyn Fn(Span) -> Option<String>,
}

/// The part of a rule's text that a filter comes from,
/// so that a message about the filter can point at it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FilterOrigin {
    /// A condition written in the body.
    Condition(Option<Span>),
    /// A structured pattern in a body atom,
    /// for the test of its shape or for the equality of one of its positions with a variable.
    Pattern(Option<Span>),
    /// A constant or a parameter as the argument of an atom.
    Constant(Option<Span>),
    /// An expression as the argument of an atom.
    Expression(Option<Span>),
    /// A variable written again in the same atom.
    Repeated(Option<Span>),
}

impl FilterOrigin {
    /// Returns the position of the part of the text.
    pub(crate) fn span(self) -> Option<Span> {
        match self {
            Self::Condition(span)
            | Self::Pattern(span)
            | Self::Constant(span)
            | Self::Expression(span)
            | Self::Repeated(span) => span,
        }
    }
}

/// A rule in normal form (see the module documentation).
///
/// Only [normalize] creates one.
#[derive(Debug, Clone)]
pub(crate) struct NormalizedRule {
    /// The head atoms, with named arguments placed.
    head: Vec<Atom>,
    /// The positive body and its conditions.
    body: NormalizedBody,
    /// The negated atoms, with named arguments placed, in body order.
    negated: Vec<Atom>,
}

impl NormalizedRule {
    /// Returns the head atoms.
    pub(crate) fn head(&self) -> &[Atom] {
        &self.head
    }

    /// Returns the positive body and its conditions.
    pub(crate) fn body(&self) -> &NormalizedBody {
        &self.body
    }

    /// Returns the negated atoms, in body order.
    pub(crate) fn negated(&self) -> &[Atom] {
        &self.negated
    }

    /// Returns the rule that the normal form writes,
    /// which means what the normalized rule means:
    /// the positive atoms, the conditions as operations, and the negated atoms.
    #[cfg(test)]
    pub(crate) fn to_rule(&self) -> Rule {
        let mut body: Vec<Literal> = self
            .body
            .atoms
            .iter()
            .cloned()
            .map(Literal::Positive)
            .collect();
        body.extend(
            self.body
                .conditions
                .iter()
                .map(|condition| Literal::Operation(condition.operation())),
        );
        body.extend(self.negated.iter().cloned().map(Literal::Negative));

        Rule::new(self.head.clone(), body)
    }
}

/// The positive body of a normalized rule: its atoms and their conditions.
#[derive(Debug, Clone)]
pub(crate) struct NormalizedBody {
    /// The positive atoms, each with a variable of its own at every column.
    pub(crate) atoms: Vec<Atom>,
    /// The conditions, in the order in which they are compiled.
    pub(crate) conditions: Vec<Condition>,
}

/// A condition of a normalized body.
#[derive(Debug, Clone)]
pub(crate) enum Condition {
    /// The column variable holds the term identical to a constant's or a parameter's value.
    Constant {
        /// The column variable.
        variable: String,
        /// The constant or the parameter as written.
        term: Term,
        /// Its value.
        value: DataValue,
    },
    /// The column variable holds the term identical to that of an earlier column of the atom,
    /// since the variable at that column is written again.
    Repeated {
        /// The column variable.
        variable: String,
        /// The variable written again.
        first: String,
        /// The position of the repetition.
        span: Option<Span>,
    },
    /// The column variable of an expression argument equals the expression,
    /// whose variables the atoms bind.
    Binding {
        /// The column variable.
        target: String,
        /// The expression.
        expression: Term,
    },
    /// The variable is bound to the value of the expression,
    /// whose variables are bound by the atoms and the earlier assignments.
    Assignment {
        /// The bound variable.
        variable: String,
        /// The expression.
        expression: Term,
    },
    /// A condition that every match must satisfy.
    Filter {
        /// The condition.
        operation: Operation,
        /// The part of the rule's text that it comes from.
        origin: FilterOrigin,
    },
}

impl Condition {
    /// Returns the operation that writes the condition.
    #[cfg(test)]
    fn operation(&self) -> Operation {
        let equality = |left: Term, right: Term, span: Option<Span>| Operation {
            operator: Operator::Equal,
            arguments: vec![left, right],
            span,
        };

        match self {
            Condition::Constant { variable, term, .. } => {
                equality(variable_term(variable, term.span), term.clone(), term.span)
            }
            Condition::Repeated {
                variable,
                first,
                span,
            } => equality(
                variable_term(variable, *span),
                variable_term(first, *span),
                *span,
            ),
            Condition::Binding { target, expression } => equality(
                variable_term(target, expression.span),
                expression.clone(),
                expression.span,
            ),
            Condition::Assignment {
                variable,
                expression,
            } => equality(
                variable_term(variable, expression.span),
                expression.clone(),
                expression.span,
            ),
            Condition::Filter { operation, .. } => operation.clone(),
        }
    }
}

/// Returns a universal variable as a term at `span`.
fn variable_term(name: &str, span: Option<Span>) -> Term {
    Term {
        kind: TermKind::Variable(Variable::universal(name.to_owned())),
        span,
    }
}

/// Normalizes a rule.
///
/// Fails for a named argument that its predicate's declaration does not allow,
/// for an existential variable in the body, for a constant that is not valid,
/// for a pattern that cannot be destructured,
/// and for an operation that reads a variable which nothing binds.
pub(crate) fn normalize(
    rule: &Rule,
    context: &NormalizationContext<'_>,
) -> Result<NormalizedRule, Diagnostic> {
    let placed = place_rule_arguments(rule, context)?;
    let rule = placed.as_ref().unwrap_or(rule);

    let mut atoms = Vec::new();
    let mut operations = Vec::new();
    let mut negated = Vec::new();
    for literal in &rule.body {
        match literal {
            Literal::Positive(atom) => atoms.push(atom),
            Literal::Negative(atom) => negated.push(atom.clone()),
            Literal::Operation(operation) => operations.push(operation),
        }
    }

    let body = normalize_body(&atoms, operations, context.resolver)?;
    Ok(NormalizedRule {
        head: rule.head.clone(),
        body,
        negated,
    })
}

/// Normalizes the positive atoms and the operations of a body,
/// whose atoms have their named arguments placed.
///
/// Fails for an existential variable in an atom, for a constant that is not valid,
/// for a pattern that cannot be destructured,
/// and for an operation that reads a variable which nothing binds.
pub(crate) fn normalize_body(
    atoms: &[&Atom],
    operations: Vec<&Operation>,
    resolver: &dyn TermResolver,
) -> Result<NormalizedBody, Diagnostic> {
    let mut normalizer = BodyNormalizer {
        resolver,
        bound: HashSet::new(),
        columns: 0,
        deferred: Vec::new(),
        conditions: Vec::new(),
    };

    let mut normalized = Vec::with_capacity(atoms.len());
    for atom in atoms {
        let mut written: Vec<&str> = Vec::new();
        let mut terms = Vec::with_capacity(atom.terms.len());
        for term in &atom.terms {
            terms.push(normalizer.column(term, &mut written)?);
        }

        normalized.push(Atom {
            predicate: atom.predicate.clone(),
            terms,
            labels: None,
            span: atom.span,
        });
    }

    let conditions = normalizer.resolve(operations)?;
    Ok(NormalizedBody {
        atoms: normalized,
        conditions,
    })
}

/// The state of the normalization of one body.
struct BodyNormalizer<'a> {
    /// What the terms of the program stand for.
    resolver: &'a dyn TermResolver,
    /// The variables bound so far, by name.
    bound: HashSet<String>,
    /// The number of column variables created for constants, parameters and repetitions.
    columns: usize,
    /// The equalities created for the expression arguments of the atoms.
    deferred: Vec<Operation>,
    /// The conditions of the atoms' columns.
    conditions: Vec<Condition>,
}

impl BodyNormalizer<'_> {
    /// Returns the variable at one column of a positive atom,
    /// and adds the condition that the term written there puts on it.
    ///
    /// `written` contains the universal variables of the atom's earlier columns.
    fn column<'t>(
        &mut self,
        term: &'t Term,
        written: &mut Vec<&'t str>,
    ) -> Result<Term, Diagnostic> {
        match &term.kind {
            TermKind::Variable(variable) if variable.kind == VariableKind::Universal => {
                if !written.contains(&variable.name.as_str()) {
                    written.push(&variable.name);
                    self.bound.insert(variable.name.clone());
                    return Ok(term.clone());
                }

                // A variable repeated within one atom gets a column variable of its own,
                // which must be identical to the first occurrence.
                let fresh = self.fresh_column();
                self.conditions.push(Condition::Repeated {
                    variable: fresh.clone(),
                    first: variable.name.clone(),
                    span: term.span,
                });
                Ok(variable_term(&fresh, term.span))
            }

            // Each `_` is a variable of its own, which nothing reads.
            TermKind::Variable(variable) if variable.kind == VariableKind::Anonymous => {
                Ok(term.clone())
            }
            TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
                // A parameter becomes a column constrained to its value.
                let value = self.resolver.parameter(&variable.name, term.span)?;
                Ok(self.constant(term, value))
            }
            TermKind::Variable(_) => Err(TranslationError::Unsupported {
                what: String::from("an existential variable in a rule body"),
            }
            .at(term.span)),
            // An expression argument, or a pattern whose only variables are anonymous.
            _ if mentions(term, VariableKind::Universal) || is_pattern(term) => {
                Ok(self.deferred(term))
            }

            // A ground term gets a column variable constrained to its value,
            // unless it calls a nondeterministic function, which is called once per row.
            _ => match constant_value(self.resolver, term)? {
                Some(value) => Ok(self.constant(term, value)),
                None => Ok(self.deferred(term)),
            },
        }
    }

    /// Returns a hidden column variable that a deferred equality with a term constrains.
    ///
    /// An expression is compared once the binding fixpoint has bound its inputs,
    /// and a pattern is destructured.
    fn deferred(&mut self, term: &Term) -> Term {
        let name = Hidden::Expression(self.deferred.len()).name();
        self.bound.insert(name.clone());
        self.deferred.push(Operation {
            operator: Operator::Equal,
            arguments: vec![variable_term(&name, term.span), term.clone()],
            span: term.span,
        });
        variable_term(&name, term.span)
    }

    /// Returns a column variable constrained to the value of a constant or a parameter.
    fn constant(&mut self, term: &Term, value: DataValue) -> Term {
        let fresh = self.fresh_column();
        self.conditions.push(Condition::Constant {
            variable: fresh.clone(),
            term: term.clone(),
            value,
        });
        variable_term(&fresh, term.span)
    }

    /// Returns the name of a new column variable, which is bound by its atom.
    fn fresh_column(&mut self) -> String {
        let name = Hidden::Column(self.columns).name();
        self.columns += 1;
        self.bound.insert(name.clone());
        name
    }

    /// Resolves the body's operations together with the equalities that the atoms deferred,
    /// and returns every condition of the body (see the module documentation).
    ///
    /// The guard of a pattern comes before its equalities, so that among the filters of one
    /// layer, it rejects a row of another shape before an accessor could fail on it.
    /// Every operation is kept with the part of the rule's text that it comes from:
    /// a written condition, an expression argument, or a pattern.
    fn resolve(mut self, operations: Vec<&Operation>) -> Result<Vec<Condition>, Diagnostic> {
        let mut conditions = std::mem::take(&mut self.conditions);

        let deferred = std::mem::take(&mut self.deferred);
        let mut synthesized = Vec::new();
        let mut patterns = Vec::new();
        let mut plain = Vec::new();
        for operation in deferred {
            let target = &operation.arguments[0];
            let expression = &operation.arguments[1];
            if let TermKind::Variable(variable) = &target.kind
                && self.is_bound(expression)
            {
                conditions.push(Condition::Binding {
                    target: variable.name.clone(),
                    expression: expression.clone(),
                });
                continue;
            }

            if is_structured(expression) {
                destructure(target, expression, &mut synthesized)?;
                patterns.resize(synthesized.len(), FilterOrigin::Pattern(expression.span));
            } else {
                plain.push(operation);
            }
        }

        let mut pending: Vec<(Operation, FilterOrigin)> = operations
            .into_iter()
            .map(|operation| (operation.clone(), FilterOrigin::Condition(operation.span)))
            .collect();
        pending.extend(plain.into_iter().map(|operation| {
            let origin = FilterOrigin::Expression(operation.span);
            (operation, origin)
        }));
        pending.extend(synthesized.into_iter().zip(patterns));

        loop {
            let mut remaining = Vec::with_capacity(pending.len());
            let mut progressed = false;
            for (operation, origin) in pending {
                match self.assignment(&operation) {
                    Some(condition) => {
                        conditions.push(condition);
                        progressed = true;
                    }
                    None => remaining.push((operation, origin)),
                }
            }

            pending = remaining;
            if !progressed {
                break;
            }
        }

        if let Some(problem) = self.unbound_variable(&pending) {
            return Err(problem);
        }

        conditions.extend(
            pending
                .into_iter()
                .map(|(operation, origin)| Condition::Filter { operation, origin }),
        );
        Ok(conditions)
    }

    /// Returns the assignment that an operation is, and binds its variable,
    /// or returns `None` if the operation is no assignment.
    ///
    /// An assignment is an equality with an unbound universal variable on one side,
    /// and only bound variables on the other side.
    fn assignment(&mut self, operation: &Operation) -> Option<Condition> {
        if operation.operator != Operator::Equal || operation.arguments.len() != 2 {
            return None;
        }

        // Either side may be the unbound variable.
        for (target, expression) in [(0usize, 1usize), (1, 0)] {
            let target = &operation.arguments[target];
            let expression = &operation.arguments[expression];
            let TermKind::Variable(variable) = &target.kind else {
                continue;
            };
            if variable.kind != VariableKind::Universal
                || self.bound.contains(&variable.name)
                || !self.is_bound(expression)
            {
                continue;
            }

            self.bound.insert(variable.name.clone());
            return Some(Condition::Assignment {
                variable: variable.name.clone(),
                expression: expression.clone(),
            });
        }

        None
    }

    /// Returns the error for an unbound variable that the operations read which the binding
    /// fixpoint left over, or `None` if they read bound variables only.
    ///
    /// The error is about the first unbound variable that none of the operations would assign.
    /// An equality with an unbound variable on one side would assign the variable if its other
    /// side were bound, so such a variable is unbound only because another one is.
    /// If there is no other one, as for equalities that would assign each other's variables,
    /// the error is about the first unbound variable.
    fn unbound_variable(&self, pending: &[(Operation, FilterOrigin)]) -> Option<Diagnostic> {
        let assigned: HashSet<&str> = pending
            .iter()
            .filter(|(operation, _)| {
                operation.operator == Operator::Equal && operation.arguments.len() == 2
            })
            .flat_map(|(operation, _)| &operation.arguments)
            .filter_map(|side| self.unbound_name(side))
            .collect();

        let mut unbound: Vec<(&Term, &str)> = Vec::new();
        for (operation, _) in pending {
            operation.walk(&mut |term| {
                if let Some(name) = self.unbound_name(term) {
                    unbound.push((term, name));
                }
            });
        }

        let (term, name) = unbound
            .iter()
            .find(|(_, name)| !assigned.contains(name))
            .or(unbound.first())?;
        Some(
            TranslationError::UnsafeVariable {
                role: String::from("variable"),
                variable: (*name).to_owned(),
            }
            .at(term.span),
        )
    }

    /// Returns the name of a term that is a universal variable which nothing binds,
    /// or `None` for any other term.
    fn unbound_name<'t>(&self, term: &'t Term) -> Option<&'t str> {
        match &term.kind {
            TermKind::Variable(variable)
                if variable.kind == VariableKind::Universal
                    && !self.bound.contains(&variable.name) =>
            {
                Some(&variable.name)
            }
            _ => None,
        }
    }

    /// Returns whether every variable of a term is bound.
    ///
    /// A parameter stands for its value, so it is always bound.
    /// A term with an aggregate is never bound.
    fn is_bound(&self, term: &Term) -> bool {
        !term.any_term(|term| match &term.kind {
            TermKind::Variable(variable) => match variable.kind {
                VariableKind::Universal => !self.bound.contains(&variable.name),
                VariableKind::Global => false,
                _ => true,
            },
            TermKind::Aggregate(_) => true,
            _ => false,
        })
    }
}

/// Returns the rule with named arguments resolved to declared positions,
/// or `None` if the rule uses no named arguments.
pub(crate) fn place_rule_arguments(
    rule: &Rule,
    context: &NormalizationContext<'_>,
) -> Result<Option<Rule>, Diagnostic> {
    let named = |atom: &Atom| atom.labels.is_some();
    let touched = rule.head.iter().any(named)
        || rule.body.iter().any(|literal| match literal {
            Literal::Positive(atom) | Literal::Negative(atom) => named(atom),
            Literal::Operation(_) => false,
        });
    if !touched {
        return Ok(None);
    }

    let mut rule = rule.clone();
    for atom in &mut rule.head {
        place_atom_arguments(atom, false, context)?;
    }

    for literal in &mut rule.body {
        if let Literal::Positive(atom) | Literal::Negative(atom) = literal {
            place_atom_arguments(atom, true, context)?;
        }
    }

    Ok(Some(rule))
}

/// Returns the fact with named arguments resolved to declared positions,
/// or `None` if the fact uses no named arguments.
pub(crate) fn place_fact_arguments(
    fact: &Fact,
    context: &NormalizationContext<'_>,
) -> Result<Option<Fact>, Diagnostic> {
    let Some(labels) = &fact.labels else {
        return Ok(None);
    };

    Ok(Some(Fact {
        predicate: fact.predicate.clone(),
        terms: place_arguments(
            &fact.predicate,
            &fact.terms,
            labels,
            fact.span,
            false,
            context,
        )?,
        labels: None,
        span: fact.span,
    }))
}

/// Rewrites one atom's named arguments into declaration order.
fn place_atom_arguments(
    atom: &mut Atom,
    body: bool,
    context: &NormalizationContext<'_>,
) -> Result<(), Diagnostic> {
    if let Some(labels) = atom.labels.take() {
        atom.terms = place_arguments(
            &atom.predicate,
            &atom.terms,
            &labels,
            atom.span,
            body,
            context,
        )?;
    }

    Ok(())
}

/// Resolves named arguments to their declared positions,
/// and returns the terms in declaration order.
///
/// `labels` are the names of the arguments in `terms`,
/// and `body` says whether the atom is in a rule body.
/// A column that a body atom leaves out becomes an anonymous variable.
/// Leaving one out anywhere else is an error, since a fact or a head gives every column a
/// value.
/// An atom built in code with another number of names than terms names some of its arguments
/// and not others, which is an error as it is in the text.
fn place_arguments(
    predicate: &Identifier,
    terms: &[Term],
    labels: &[String],
    span: Option<Span>,
    body: bool,
    context: &NormalizationContext<'_>,
) -> Result<Vec<Term>, Diagnostic> {
    if labels.len() != terms.len() {
        return Err(ParseError::MixedArguments.at(span));
    }

    let name = context.resolver.resolve(predicate, span)?;
    let Some(declaration) = context.declarations.get(&name) else {
        let problem = TranslationError::NamedArgumentsUndeclared {
            predicate: predicate.to_string(),
        }
        .at(span);
        let problem = context.scope.missing(problem);
        return Err(hint_prefixed_name(problem, labels, terms, context));
    };

    let mut placed: Vec<Option<Term>> = vec![None; declaration.names.len()];
    for (label, term) in labels.iter().zip(terms) {
        let Some(position) = declaration.position(label) else {
            let problem = TranslationError::UnknownArgument {
                predicate: predicate.to_string(),
                argument: label.clone(),
            }
            .at(term.span.or(span));
            return Err(hint_prefixed_name(problem, labels, terms, context));
        };
        if placed[position].is_some() {
            return Err(TranslationError::ArgumentGivenTwice {
                argument: label.clone(),
            }
            .at(term.span.or(span)));
        }

        placed[position] = Some(term.clone());
    }

    placed
        .into_iter()
        .enumerate()
        .map(|(position, term)| match term {
            Some(term) => Ok(term),
            None if body => Ok(Term {
                kind: TermKind::Variable(Variable {
                    kind: VariableKind::Anonymous,
                    name: String::new(),
                }),
                span,
            }),
            None => {
                let argument = declaration.names[position].as_deref().map_or_else(
                    || format!("argument {}", position + 1),
                    |name| format!("argument `{name}`"),
                );
                Err(TranslationError::ArgumentNotGiven {
                    argument,
                    predicate: predicate.to_string(),
                }
                .at(span))
            }
        })
        .collect()
}

/// Adds a hint to a problem with named arguments if a label is a declared prefix
/// and its value is a valid local name, as in `wd: 42`.
///
/// The space makes such an argument a named argument rather than a prefixed name.
fn hint_prefixed_name(
    problem: Diagnostic,
    labels: &[String],
    terms: &[Term],
    context: &NormalizationContext<'_>,
) -> Diagnostic {
    let mistaken = labels.iter().zip(terms).find_map(|(label, term)| {
        // The local name is the term as written, since a number's value may be written in
        // another form, such as `7` for `007`, which would name another IRI.
        let local = match &term.kind {
            TermKind::Number(_) | TermKind::Constant(Identifier::Bare(_)) => term
                .span
                .and_then(|span| (context.text)(span))
                .unwrap_or_else(|| term.to_string()),
            _ => return None,
        };
        (context.scope.prefixes().contains_key(label) && NameKind::Local.admits(&local))
            .then_some((label, local))
    });
    let Some((label, local)) = mistaken else {
        return problem;
    };

    problem.with_hint(format!(
        "write `{label}:{local}` without spaces for the prefixed name"
    ))
}

#[cfg(test)]
mod tests;
