//! Programs: sequences of statements.

use std::fmt::{self, Display, Formatter};

use crate::{
    analysis::NameScope,
    model::{Identifier, Literal, Span, Statement, span_ignoring_eq},
};

/// A Nemo program, which is a sequence of statements.
///
/// # Example
///
/// A program parsed from text equals the same program built from components,
/// since equality ignores spans:
///
/// ```
/// use nemo::{
///     atom,
///     model::{Fact, Program, Rule, Term},
/// };
///
/// let text = "parent(alice, bob) . ancestor(?x, ?y) :- parent(?x, ?y) .";
/// let (parsed, diagnostics) = Program::parse(text);
/// assert!(diagnostics.is_empty());
///
/// let built = Program::builder()
///     .fact(Fact::new(
///         "parent",
///         vec![Term::constant("alice"), Term::constant("bob")],
///     ))
///     .rule(
///         Rule::builder()
///             .head(atom!(ancestor(?x, ?y)))
///             .body(atom!(parent(?x, ?y)))
///             .build(),
///     )
///     .build();
/// assert_eq!(parsed, built);
/// assert_eq!(built.to_string(), text.replace(" . ", " .\n"));
/// ```
#[derive(Debug, Clone, Default)]
pub struct Program {
    /// The statements, in source order.
    pub statements: Vec<Statement>,
    /// The source position, or `None` for a component built programmatically.
    pub span: Option<Span>,
    /// Whether the text that the program was parsed from has an error,
    /// so that the program may lack statements of the text.
    ///
    /// [check_program](crate::engine::Engine::check_program) does not report that such a
    /// program lacks something that a statement could give it.
    /// [set_program](crate::engine::Engine::set_program) sets the statements that the
    /// program has, and the engine's program is then not incomplete.
    /// Whoever builds a program from statements of an incomplete program sets this field,
    /// since that program may lack statements too.
    /// Equality ignores the field, as it ignores the span.
    pub incomplete: bool,
}

span_ignoring_eq!(Program: statements);

impl Program {
    /// Creates a program from its statements, without a source position.
    pub fn new(statements: Vec<Statement>) -> Self {
        Self {
            statements,
            span: None,
            incomplete: false,
        }
    }

    /// Returns the predicates of the program's facts and of the atoms of its rules,
    /// each with its arity, sorted and without repeats.
    ///
    /// Each predicate is named as its [Identifier] is displayed,
    /// without resolving prefixes.
    /// The predicates of directives are left out,
    /// and so are those of `@module` blocks, which belong to the modules they define.
    /// A predicate written with two different arities appears once for each.
    pub fn predicates(&self) -> Vec<(String, usize)> {
        let mut predicates = Vec::new();
        for statement in &self.statements {
            match statement {
                Statement::Fact(fact) => {
                    predicates.push((fact.predicate.to_string(), fact.terms.len()));
                }
                Statement::Rule(rule) => {
                    let body = rule.body.iter().filter_map(|literal| match literal {
                        Literal::Positive(atom) | Literal::Negative(atom) => Some(atom),
                        Literal::Operation(_) => None,
                    });
                    for atom in rule.head.iter().chain(body) {
                        predicates.push((atom.predicate.to_string(), atom.terms.len()));
                    }
                }
                Statement::Directive(_) | Statement::Module(_) => {}
            }
        }

        predicates.sort();
        predicates.dedup();
        predicates
    }

    /// Returns the resolved name of the predicate that the program writes as `identifier`,
    /// as [predicates](crate::engine::Engine::predicates) lists it:
    /// its name with the program's `@base` and `@prefix` declarations applied.
    ///
    /// A bare name is appended to the program's `@base`, if it declares one,
    /// and a prefixed name expands the prefix that the program's `@prefix` declares.
    /// Returns `None` for a prefix that the program does not declare,
    /// and for a module-qualified name, which only an [engine](crate::engine::Engine::set_program)
    /// resolves, by the program's `@use` directives.
    ///
    /// # Example
    ///
    /// ```
    /// use nemo::model::{Identifier, Program};
    ///
    /// let (program, _) = Program::parse("@prefix ex: <https://example.org/> . ex:p(1) .");
    /// let written = Identifier::Prefixed {
    ///     prefix: "ex".into(),
    ///     name: "p".into(),
    /// };
    /// assert_eq!(program.resolve(&written).as_deref(), Some("https://example.org/p"));
    /// ```
    pub fn resolve(&self, identifier: &Identifier) -> Option<String> {
        NameScope::of(&self.statements).lookup(identifier)
    }
}

impl Display for Program {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        for (index, statement) in self.statements.iter().enumerate() {
            if index > 0 {
                f.write_str("\n")?;
            }

            write!(f, "{statement}")?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The predicates are those of facts and of the atoms of rules, negated ones included,
    /// and the predicates of directives are left out.
    #[test]
    fn predicates_are_those_the_atoms_name() {
        let (program, diagnostics) = Program::parse(
            "@output reach .\nedge(1, 2) .\n\
             reach(?x, ?y) :- edge(?x, ?y), ~blocked(?x), ?x < ?y .\n",
        );
        assert!(diagnostics.is_empty(), "{diagnostics:?}");
        assert_eq!(
            program.predicates(),
            vec![
                (String::from("blocked"), 1),
                (String::from("edge"), 2),
                (String::from("reach"), 2),
            ]
        );
    }
}
