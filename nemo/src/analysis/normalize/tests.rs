//! The normal form of rules, as text: what [normalize] makes of written rules.

use std::collections::HashMap;

use nemo_physical::{
    diagnostics::Diagnostic,
    function::{EvaluationContext, TestedType},
    value::{DataValue, ReferencedTypes, Type},
};

use crate::{
    analysis::{
        NameScope, PredicateDeclaration, TermResolver,
        normalize::{Condition, FilterOrigin, NormalizationContext, normalize},
    },
    codes,
    diagnostics::TranslationError,
    model::{Identifier, Span, Statement, TypeExpression},
    testing::parse,
};

/// What the terms of a test program stand for: the names of its own scope,
/// the parameters that a test gives values, and no `@type` definitions.
struct WrittenTerms {
    /// The scope of the program.
    scope: NameScope,
    /// The values of the parameters, by name.
    parameters: HashMap<String, DataValue>,
    /// No `@type` definitions.
    referenced_types: ReferencedTypes,
}

impl TermResolver for WrittenTerms {
    fn resolve(&self, identifier: &Identifier, span: Option<Span>) -> Result<String, Diagnostic> {
        self.scope.resolve(identifier, span)
    }

    fn parameter(&self, name: &str, span: Option<Span>) -> Result<DataValue, Diagnostic> {
        self.parameters.get(name).cloned().ok_or_else(|| {
            TranslationError::UndefinedParameter {
                name: name.to_owned(),
            }
            .at(span)
        })
    }

    fn blank_node(&self, _label: &str) -> DataValue {
        DataValue::null(0)
    }

    fn referenced_types(&self) -> &ReferencedTypes {
        &self.referenced_types
    }

    fn tested_type(
        &self,
        _expression: &TypeExpression,
        _span: Option<Span>,
    ) -> Result<TestedType, Diagnostic> {
        unreachable!("the test programs have no type in a term")
    }

    fn context(&self) -> EvaluationContext {
        EvaluationContext::now()
    }
}

/// Returns the normal form of the last rule of a program, with the given declarations and
/// parameters, as text, in which a hidden name is written with `#` for its mark.
fn normalized_with(
    source: &str,
    declarations: HashMap<String, PredicateDeclaration>,
    parameters: HashMap<String, DataValue>,
) -> Result<String, Diagnostic> {
    let program = parse(source);
    let terms = WrittenTerms {
        scope: NameScope::of(&program.statements),
        parameters,
        referenced_types: ReferencedTypes::default(),
    };
    let no_text = |_: Span| None;
    let context = NormalizationContext {
        resolver: &terms,
        declarations: &declarations,
        prefixes: terms.scope.prefixes(),
        text: &no_text,
    };
    let rule = program
        .statements
        .iter()
        .rev()
        .find_map(|statement| match statement {
            Statement::Rule(rule) => Some(rule),
            _ => None,
        })
        .expect("the program has a rule");

    let normalized = normalize(rule, &context)?;
    Ok(normalized.to_rule().to_string().replace('\u{0}', "#"))
}

/// Returns the normal form of the last rule of a program without declarations or parameters.
fn normalized(source: &str) -> String {
    normalized_with(source, HashMap::new(), HashMap::new())
        .unwrap_or_else(|problem| panic!("{source}: {problem:?}"))
}

#[test]
fn a_rule_in_normal_form_stays_as_it_is() {
    assert_eq!(
        normalized("p(?x, ?y) :- q(?x, ?z), r(?z, ?y), ?x < ?y ."),
        "p(?x, ?y) :- q(?x, ?z), r(?z, ?y), ?x < ?y ."
    );
}

/// Constants and variables written again in an atom get column variables of their own,
/// constrained to be identical to the term written there.
#[test]
fn constants_and_repeated_variables_become_identity_conditions() {
    assert_eq!(
        normalized("p(?x) :- q(?x, 5, ?x) ."),
        "p(?x) :- q(?x, ?#column0, ?#column1), ?#column0 = 5, ?#column1 = ?x ."
    );
}

/// A variable that an earlier atom binds is joined, not repeated.
#[test]
fn a_variable_of_another_atom_is_a_join() {
    assert_eq!(
        normalized("p(?x) :- q(?x), r(?x, ?x) ."),
        "p(?x) :- q(?x), r(?x, ?#column0), ?#column0 = ?x ."
    );
}

#[test]
fn a_parameter_in_an_atom_becomes_an_identity_condition() {
    let parameters = HashMap::from([(String::from("limit"), DataValue::integer(3))]);
    let text = normalized_with(
        "@parameter $limit = 3 . p(?x) :- q(?x, $limit) .",
        HashMap::new(),
        parameters,
    )
    .expect("normalizes");
    assert_eq!(text, "p(?x) :- q(?x, ?#column0), ?#column0 = $limit .");
}

/// An expression argument whose variables the atoms bind is a binding of its column.
#[test]
fn an_expression_over_bound_variables_is_a_binding() {
    assert_eq!(
        normalized("p(?x) :- q(?x), r(?x + 1) ."),
        "p(?x) :- q(?x), r(?#expression0), ?#expression0 = ?x + 1 ."
    );
}

/// Assignments come in the order in which the binding fixpoint binds their variables,
/// whatever order they are written in, and the other operations follow as filters.
#[test]
fn assignments_come_in_binding_order() {
    let program = "p(?z) :- q(?x), ?z = ?y + 1, ?x > 0, ?y = ?x * 2 .";
    assert_eq!(
        normalized(program),
        "p(?z) :- q(?x), ?y = ?x * 2, ?z = ?y + 1, ?x > 0 ."
    );
}

/// A pattern in an atom is destructured: a guard on the shape,
/// and an assignment of each of its variables.
#[test]
fn a_pattern_is_destructured() {
    let program = "p(?z) :- r(f(?z)) .";
    let text = normalized(program);
    assert!(
        text.starts_with("p(?z) :- r(?#expression0), ?z = "),
        "the pattern's variable is assigned first: {text}"
    );

    let parsed = parse(program);
    let Statement::Rule(rule) = &parsed.statements[0] else {
        panic!("a rule")
    };
    let terms = WrittenTerms {
        scope: NameScope::default(),
        parameters: HashMap::new(),
        referenced_types: ReferencedTypes::default(),
    };
    let no_text = |_: Span| None;
    let declarations = HashMap::new();
    let context = NormalizationContext {
        resolver: &terms,
        declarations: &declarations,
        prefixes: terms.scope.prefixes(),
        text: &no_text,
    };
    let normalized = normalize(rule, &context).expect("normalizes");
    let kinds: Vec<&str> = normalized
        .body()
        .conditions
        .iter()
        .map(|condition| match condition {
            Condition::Assignment { .. } => "assignment",
            Condition::Filter {
                origin: FilterOrigin::Pattern(_),
                ..
            } => "pattern filter",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, ["assignment", "pattern filter"]);
}

/// Named arguments are placed at their declared columns,
/// and a column that a body atom leaves out gets an anonymous variable.
#[test]
fn named_arguments_are_placed() {
    let declarations = HashMap::from([(
        String::from("q"),
        PredicateDeclaration {
            types: vec![Type::ANY, Type::ANY],
            names: vec![Some(String::from("id")), Some(String::from("name"))],
            span: None,
        },
    )]);
    let text = normalized_with("p(?n) :- q(name: ?n) .", declarations, HashMap::new())
        .expect("normalizes");
    assert_eq!(text, "p(?n) :- q(_, ?n) .");
}

/// The head and the negated atoms keep their terms.
#[test]
fn heads_and_negated_atoms_keep_their_terms() {
    assert_eq!(
        normalized("p(?x, ?x + 1, 3) :- q(?x), ~r(?x, 5) ."),
        "p(?x, ?x + 1, 3) :- q(?x), ~r(?x, 5) ."
    );
}

#[test]
fn an_existential_variable_in_the_body_is_refused() {
    let problem = normalized_with("p(?x) :- q(?x, !y) .", HashMap::new(), HashMap::new())
        .expect_err("refused");
    assert_eq!(problem.code(), codes::UNSUPPORTED, "{problem:?}");
}

/// Returns the variable that the normalization of the last rule of a program refuses as
/// unbound.
fn unbound(source: &str) -> String {
    let problem =
        normalized_with(source, HashMap::new(), HashMap::new()).expect_err("a variable is unbound");
    assert_eq!(
        problem.code(),
        codes::UNSAFE_VARIABLE,
        "{source}: {problem:?}"
    );
    let variable = problem.field("variable").expect("the error names it");
    variable.to_owned()
}

/// An operation that reads a variable that nothing binds is an error about that variable,
/// and not about the variable that the operation would assign, in whatever order the
/// operations are written, and also if a negated atom has the variable.
#[test]
fn the_unbound_variable_is_the_one_that_no_operation_assigns() {
    for source in [
        "r(?x) :- a(?x), ?y > 3 .",
        "r(?x, ?z) :- a(?x), ?z = ?y + 1 .",
        "r(?x, ?z) :- a(?x), ?y + 1 = ?z .",
        "r(?x, ?w) :- a(?x), ?z = ?y + 1, ?w = ?z + 1 .",
        "r(?x, ?w) :- a(?x), ?w = ?z + 1, ?z = ?y + 1 .",
        "r(?x) :- a(?x, ?y + 1) .",
        "r(?x, ?z) :- a(?x), ~e(?x, ?y), ?z = ?y + 1 .",
    ] {
        assert_eq!(unbound(source), "y", "{source}");
    }
}

/// Equalities that would assign each other's variables are an error about the first of the
/// variables.
#[test]
fn equalities_that_would_assign_each_other_leave_the_first_variable_unbound() {
    assert_eq!(
        unbound("r(?x, ?a) :- a(?x), ?a = ?b + 1, ?b = ?a + 1 ."),
        "a"
    );
}
