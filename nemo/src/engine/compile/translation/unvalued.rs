//! Parameters without a value, as a check and the validation of a written program treat them.
//!
//! A program may leave a parameter for whoever runs it to supply, as `@parameter $limit: int .`
//! does, and a module leaves one for each `@use` of it.
//! A check looks at the program on its own and has no value for such a parameter.
//! The validation of a written program reports such a parameter as an error,
//! and has no value for it either.
//! Neither has a value for a parameter with a problem, such as a value outside its declared
//! type, which it reports, or for a parameter whose value reads a parameter without a value.
//! Both treat each of these parameters as an input instead:
//! a one-column predicate that may contain any value of the parameter's declared type,
//! as an `@input` predicate may contain any rows its declaration allows.
//! Every statement that reads the parameter is then checked as for any value it may take.
//! A validation finds these parameters when it resolves the parameters.
//! Before it validates the statements, [rewrite_unvalued] rewrites them to this end,
//! with a [hidden](Hidden::Parameter) predicate and variable for each such parameter.

use std::collections::HashSet;

use crate::{
    analysis::hidden::Hidden,
    engine::compile::translation::parameters::ParametersWithoutValue,
    model::{
        ArgumentDeclaration, Atom, Directive, Identifier, InputDirective, Literal, Rule, Statement,
        Substitution, Term, TermKind, Variable, VariableKind, Walk,
    },
    pipeline::StatementId,
};

/// Rewrites the statements of a program for its validation, each with its id,
/// so that the parameters that the validation has no value for are treated as inputs.
///
/// - The parameter's directive becomes an `@input` of a hidden predicate,
///   typed by the parameter's declared type.
///   The input is untyped if the parameter declares no type or the validation refused the
///   type.
///   The other directives of a parameter declared twice are left out.
/// - A rule that reads the parameter reads a hidden variable instead,
///   which an extra body atom over that predicate binds.
/// - A fact that reads the parameter becomes such a rule.
/// - An import that reads the parameter becomes an untyped `@input` of its predicate,
///   since what the import would read is unknown.
///   The other imports into that predicate are left out,
///   since the input may already contain any value.
/// - An export that reads the parameter is left out.
///
/// The rewritten statements keep their ids, and their terms their source positions,
/// so that diagnostics point at the program as written.
pub(super) fn rewrite_unvalued(
    statements: Vec<(StatementId, Statement)>,
    unvalued: &ParametersWithoutValue,
) -> Vec<(StatementId, Statement)> {
    if unvalued.is_empty() {
        return statements;
    }

    let as_inputs = input_predicates(&statements, unvalued);
    let mut given = HashSet::new();

    statements
        .into_iter()
        .filter_map(|(id, statement)| {
            let rewritten = rewrite_statement(statement, unvalued, &as_inputs, &mut given)?;
            Some((id, rewritten))
        })
        .collect()
}

/// Returns the predicates of the imports that read a parameter without a value,
/// which the validation treats as inputs.
fn input_predicates(
    statements: &[(StatementId, Statement)],
    unvalued: &ParametersWithoutValue,
) -> HashSet<Identifier> {
    statements
        .iter()
        .filter_map(|(_, statement)| match statement {
            Statement::Directive(Directive::Import(import)) if reads(statement, unvalued) => {
                Some(import.predicate.clone())
            }
            _ => None,
        })
        .collect()
}

/// Returns whether a component reads one of the given parameters.
fn reads(component: &impl Walk, parameters: &ParametersWithoutValue) -> bool {
    component.any_term(|term| global(term).is_some_and(|name| parameters.contains(name)))
}

/// Returns the name of the parameter that a term is, if it is one.
fn global(term: &Term) -> Option<&str> {
    match &term.kind {
        TermKind::Variable(variable) if variable.kind == VariableKind::Global => {
            Some(&variable.name)
        }
        _ => None,
    }
}

/// Returns a statement as the validation reads it, or `None` if the validation leaves it out.
///
/// `as_inputs` are the predicates the validation treats as inputs (see [input_predicates]),
/// and `given` the predicates given their `@input` so far.
fn rewrite_statement(
    statement: Statement,
    unvalued: &ParametersWithoutValue,
    as_inputs: &HashSet<Identifier>,
    given: &mut HashSet<Identifier>,
) -> Option<Statement> {
    match statement {
        Statement::Directive(Directive::Import(import))
            if as_inputs.contains(&import.predicate) =>
        {
            let first = given.insert(import.predicate.clone());
            first.then_some(Statement::Directive(Directive::Input(InputDirective {
                predicate: import.predicate,
                columns: None,
                span: import.span,
            })))
        }
        Statement::Directive(Directive::Parameter(parameter))
            if unvalued.contains(&parameter.variable.name) =>
        {
            let name = &parameter.variable.name;
            let predicate = hidden_predicate(name);
            let first = given.insert(predicate.clone());
            let datatype = parameter.datatype.filter(|_| unvalued.keeps_type(name));
            first.then_some(Statement::Directive(Directive::Input(InputDirective {
                predicate,
                columns: datatype.map(|datatype| {
                    vec![ArgumentDeclaration {
                        name: None,
                        datatype,
                    }]
                }),
                span: parameter.span,
            })))
        }
        statement if !reads(&statement, unvalued) => Some(statement),
        Statement::Rule(rule) => Some(Statement::Rule(rewrite_rule(rule, unvalued))),
        Statement::Fact(fact) => {
            let rule = Rule {
                attributes: Vec::new(),
                head: vec![Atom {
                    predicate: fact.predicate,
                    terms: fact.terms,
                    labels: fact.labels,
                    span: fact.span,
                }],
                body: Vec::new(),
                span: fact.span,
            };
            Some(Statement::Rule(rewrite_rule(rule, unvalued)))
        }
        Statement::Directive(Directive::Export(_)) => None,
        // Any other statement that reads the parameter is an `@define`, which is kept for
        // translation to ignore with a warning, as a load does.
        // Linking expanded every `@use`, so none is left.
        statement => Some(statement),
    }
}

/// Returns a rule that reads hidden variables in place of the parameters without a value,
/// each bound by an extra body atom over the parameter's hidden predicate.
fn rewrite_rule(mut rule: Rule, unvalued: &ParametersWithoutValue) -> Rule {
    let mut read: Vec<String> = Vec::new();
    rule.walk(&mut |term| {
        if let Some(name) = global(term)
            && unvalued.contains(name)
            && !read.iter().any(|known| known == name)
        {
            read.push(name.to_owned());
        }
    });
    let substitution: Substitution = read
        .iter()
        .map(|name| (Variable::global(name.as_str()), hidden_variable(name)))
        .collect();
    substitution.apply(&mut rule);
    rule.body.extend(read.iter().map(|name| {
        Literal::Positive(Atom {
            predicate: hidden_predicate(name),
            terms: vec![hidden_variable(name)],
            labels: None,
            span: None,
        })
    }));
    rule
}

/// Returns the hidden predicate that holds the values of a parameter without a value.
fn hidden_predicate(name: &str) -> Identifier {
    Identifier::Iri(Hidden::Parameter(name).name())
}

/// Returns the hidden variable through which a rule reads a parameter without a value.
fn hidden_variable(name: &str) -> Term {
    Term::variable(Variable::universal(Hidden::Parameter(name).name()))
}
