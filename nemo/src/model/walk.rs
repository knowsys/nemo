//! Walking the terms of components, nested terms included.
//!
//! The *subterms* of a term are an operation's arguments, the arguments of a function term,
//! a tuple's elements, a map's keys and values, and an aggregate's input and value.
//! The name of an import's or an export's option names the option, not a value of the program,
//! and the keywords of an option's value are matched by their spelling,
//! so walks leave both out.

use crate::model::{
    Aggregate, Atom, Attribute, DefineDirective, Directive, ExportDirective, Fact, ImportDirective,
    Literal, Operation, OptionValue, ParameterDirective, Program, Rule, Statement, Term, TermKind,
    UseDirective, Variable, VariableKind,
};

/// A component whose terms can be visited in place, nested terms included.
///
/// # Example
///
/// ```
/// use nemo::model::{Rule, Walk};
///
/// let rule = Rule::parse("p(?x) :- q(?x, ?y), ?y > 3 .").expect("the rule parses");
/// let variables: Vec<String> = rule
///     .variables()
///     .iter()
///     .map(|variable| variable.to_string())
///     .collect();
/// assert_eq!(variables, ["?x", "?x", "?y", "?y"]);
/// ```
pub trait Walk {
    /// Calls `visit` on every term of the component, each before its subterms.
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term));

    /// Calls `visit` on every term of the component, mutably, each after its subterms.
    ///
    /// A term that `visit` replaces is not walked again.
    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term));

    /// Returns whether some term of the component, nested terms included, passes the test.
    fn any_term(&self, mut test: impl FnMut(&Term) -> bool) -> bool {
        let mut found = false;
        self.walk(&mut |term| found = found || test(term));
        found
    }

    /// Returns every variable that the component mentions, with repetitions.
    ///
    /// These are the variables among its terms,
    /// and the variables in the scopes of its aggregates.
    /// The variable that a `@parameter` declares and the parameters of a `@define`
    /// are not terms, so they are left out.
    fn variables(&self) -> Vec<&Variable> {
        let mut variables = Vec::new();
        self.walk(&mut |term| match &term.kind {
            TermKind::Variable(variable) => variables.push(variable),
            TermKind::Aggregate(Aggregate { scope, .. }) => variables.extend(scope),
            _ => {}
        });
        variables
    }
}

impl Term {
    /// Returns the term's immediate subterms.
    pub fn subterms(&self) -> Box<dyn Iterator<Item = &Term> + '_> {
        match &self.kind {
            TermKind::Operation(operation) => Box::new(operation.arguments.iter()),
            TermKind::Function { arguments, .. } | TermKind::Tuple(arguments) => {
                Box::new(arguments.iter())
            }
            TermKind::Map { pairs, .. } => {
                Box::new(pairs.iter().flat_map(|(key, value)| [key, value]))
            }
            TermKind::Aggregate(aggregate) => Box::new(
                aggregate
                    .input
                    .iter()
                    .chain(aggregate.value.iter())
                    .map(|term| &**term),
            ),
            _ => Box::new(std::iter::empty()),
        }
    }

    /// Returns whether the term contains no aggregate and no variable other than a global one.
    ///
    /// Global variables are parameters, so they have a fixed value.
    pub fn is_ground(&self) -> bool {
        !self.any_term(|term| match &term.kind {
            TermKind::Variable(variable) => variable.kind != VariableKind::Global,
            TermKind::Aggregate(_) => true,
            _ => false,
        })
    }

    /// Returns the term's immediate subterms, mutably.
    pub fn subterms_mut(&mut self) -> Box<dyn Iterator<Item = &mut Term> + '_> {
        match &mut self.kind {
            TermKind::Operation(operation) => Box::new(operation.arguments.iter_mut()),
            TermKind::Function { arguments, .. } | TermKind::Tuple(arguments) => {
                Box::new(arguments.iter_mut())
            }
            TermKind::Map { pairs, .. } => {
                Box::new(pairs.iter_mut().flat_map(|(key, value)| [key, value]))
            }
            TermKind::Aggregate(aggregate) => Box::new(
                aggregate
                    .input
                    .iter_mut()
                    .chain(aggregate.value.iter_mut())
                    .map(|term| &mut **term),
            ),
            _ => Box::new(std::iter::empty()),
        }
    }
}

impl Walk for Term {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        visit(self);
        for subterm in self.subterms() {
            subterm.walk(visit);
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        for subterm in self.subterms_mut() {
            subterm.walk_mut(visit);
        }

        visit(self);
    }
}

/// Implements [Walk] for a component by walking the listed parts.
macro_rules! walk_parts {
    ($type:ty, $component:ident => $parts:expr, $parts_mut:expr) => {
        impl Walk for $type {
            fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
                let $component = self;
                for part in $parts {
                    part.walk(visit);
                }
            }

            fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
                let $component = self;
                for part in $parts_mut {
                    part.walk_mut(visit);
                }
            }
        }
    };
}

walk_parts!(Operation, operation => &operation.arguments, &mut operation.arguments);
walk_parts!(Atom, atom => &atom.terms, &mut atom.terms);
walk_parts!(Fact, fact => &fact.terms, &mut fact.terms);
walk_parts!(Attribute, attribute => &attribute.arguments, &mut attribute.arguments);
walk_parts!(Program, program => &program.statements, &mut program.statements);

impl Walk for Aggregate {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        for term in self.input.iter().chain(self.value.iter()) {
            term.walk(visit);
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        for term in self.input.iter_mut().chain(self.value.iter_mut()) {
            term.walk_mut(visit);
        }
    }
}

impl Walk for Literal {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        match self {
            Literal::Positive(atom) | Literal::Negative(atom) => atom.walk(visit),
            Literal::Operation(operation) => operation.walk(visit),
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        match self {
            Literal::Positive(atom) | Literal::Negative(atom) => atom.walk_mut(visit),
            Literal::Operation(operation) => operation.walk_mut(visit),
        }
    }
}

// The walks of rules and directives destructure them,
// so that a new field is a compile error until the walks decide about it.

impl Walk for Rule {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        let Rule {
            attributes,
            head,
            body,
            span: _,
        } = self;
        for attribute in attributes {
            attribute.walk(visit);
        }

        for atom in head {
            atom.walk(visit);
        }

        for literal in body {
            literal.walk(visit);
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        let Rule {
            attributes,
            head,
            body,
            span: _,
        } = self;
        for attribute in attributes {
            attribute.walk_mut(visit);
        }

        for atom in head {
            atom.walk_mut(visit);
        }

        for literal in body {
            literal.walk_mut(visit);
        }
    }
}

impl Walk for Directive {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        match self {
            Directive::Import(ImportDirective {
                predicate: _,
                variables: _,
                format: _,
                options,
                guards,
                bindings,
                conditions,
                checked_only: _,
                span: _,
            }) => {
                for option in options {
                    if let OptionValue::Term(value) = &option.value {
                        value.walk(visit);
                    }
                }

                for (_, value) in guards {
                    value.walk(visit);
                }

                for atom in bindings {
                    atom.walk(visit);
                }

                for condition in conditions {
                    condition.walk(visit);
                }
            }
            Directive::Export(ExportDirective {
                predicate: _,
                format: _,
                options,
                guards,
                span: _,
            }) => {
                for option in options {
                    if let OptionValue::Term(value) = &option.value {
                        value.walk(visit);
                    }
                }

                for (_, value) in guards {
                    value.walk(visit);
                }
            }
            Directive::Parameter(ParameterDirective {
                variable: _,
                datatype: _,
                value,
                span: _,
            }) => {
                if let Some(value) = value {
                    value.walk(visit);
                }
            }
            Directive::Use(UseDirective {
                module: _,
                bindings: _,
                values,
                alias: _,
                span: _,
            }) => {
                for (_, value) in values {
                    value.walk(visit);
                }
            }
            Directive::Define(DefineDirective {
                name: _,
                parameters: _,
                body,
                span: _,
            }) => body.walk(visit),
            Directive::Base(_)
            | Directive::Prefix(_)
            | Directive::Output(_)
            | Directive::Input(_)
            | Directive::Declare(_)
            | Directive::Type(_)
            | Directive::Extern(_) => {}
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        match self {
            Directive::Import(ImportDirective {
                predicate: _,
                variables: _,
                format: _,
                options,
                guards,
                bindings,
                conditions,
                checked_only: _,
                span: _,
            }) => {
                for option in options {
                    if let OptionValue::Term(value) = &mut option.value {
                        value.walk_mut(visit);
                    }
                }

                for (_, value) in guards {
                    value.walk_mut(visit);
                }

                for atom in bindings {
                    atom.walk_mut(visit);
                }

                for condition in conditions {
                    condition.walk_mut(visit);
                }
            }
            Directive::Export(ExportDirective {
                predicate: _,
                format: _,
                options,
                guards,
                span: _,
            }) => {
                for option in options {
                    if let OptionValue::Term(value) = &mut option.value {
                        value.walk_mut(visit);
                    }
                }

                for (_, value) in guards {
                    value.walk_mut(visit);
                }
            }
            Directive::Parameter(ParameterDirective {
                variable: _,
                datatype: _,
                value,
                span: _,
            }) => {
                if let Some(value) = value {
                    value.walk_mut(visit);
                }
            }
            Directive::Use(UseDirective {
                module: _,
                bindings: _,
                values,
                alias: _,
                span: _,
            }) => {
                for (_, value) in values {
                    value.walk_mut(visit);
                }
            }
            Directive::Define(DefineDirective {
                name: _,
                parameters: _,
                body,
                span: _,
            }) => body.walk_mut(visit),
            Directive::Base(_)
            | Directive::Prefix(_)
            | Directive::Output(_)
            | Directive::Input(_)
            | Directive::Declare(_)
            | Directive::Type(_)
            | Directive::Extern(_) => {}
        }
    }
}

impl Walk for Statement {
    fn walk<'a>(&'a self, visit: &mut impl FnMut(&'a Term)) {
        match self {
            Statement::Fact(fact) => fact.walk(visit),
            Statement::Rule(rule) => rule.walk(visit),
            Statement::Directive(directive) => directive.walk(visit),
            Statement::Module(block) => {
                for statement in &block.statements {
                    statement.walk(visit);
                }
            }
        }
    }

    fn walk_mut(&mut self, visit: &mut impl FnMut(&mut Term)) {
        match self {
            Statement::Fact(fact) => fact.walk_mut(visit),
            Statement::Rule(rule) => rule.walk_mut(visit),
            Statement::Directive(directive) => directive.walk_mut(visit),
            Statement::Module(block) => {
                for statement in &mut block.statements {
                    statement.walk_mut(visit);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::VariableKind;

    /// A walk reaches the variables at every depth of nesting, the scope of an aggregate
    /// included.
    #[test]
    fn walks_reach_into_every_nesting() {
        let rule =
            Rule::parse("p(?a, #sum(?b per ?c)) :- q(?d, (?e, f(?g)), {k: ?h}), ?i > ABS(?j) .")
                .expect("the rule parses");
        let mut names: Vec<String> = rule
            .variables()
            .iter()
            .filter(|variable| variable.kind == VariableKind::Universal)
            .map(|variable| variable.name.clone())
            .collect();
        names.sort();
        assert_eq!(names, ["a", "b", "c", "d", "e", "g", "h", "i", "j"]);
    }

    /// [walk](Walk::walk) visits a term before its subterms,
    /// and [walk_mut](Walk::walk_mut) visits it after them.
    #[test]
    fn walks_visit_terms_before_their_subterms_and_mutably_after() {
        let term = Term::parse("f(?x, g(?y))").expect("the term parses");
        let mut order = Vec::new();
        term.walk(&mut |term| order.push(term.to_string()));
        assert_eq!(order, ["f(?x, g(?y))", "?x", "g(?y)", "?y"]);

        let mut term = term;
        let mut order = Vec::new();
        term.walk_mut(&mut |term| order.push(term.to_string()));
        assert_eq!(order, ["?x", "?y", "g(?y)", "f(?x, g(?y))"]);
    }

    /// The walk of a directive visits the terms of its option values,
    /// but neither the option names nor keywords.
    #[test]
    fn directives_walk_the_terms_of_their_options_only() {
        let program = Program::parse(
            "@import p from csv { resource: \"p.csv\", format: (int, skip), limit: $n } .",
        )
        .0;
        let mut seen = Vec::new();
        program.walk(&mut |term| seen.push(term.to_string()));
        assert_eq!(seen, ["\"p.csv\"", "$n"]);
    }
}
