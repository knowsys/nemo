//! The written program: the program as loaded, before the transformations rewrite it.
//!
//! Results, traces and diagnostics refer to statements by *statement index*:
//! a statement's position in the written program, counted from 0,
//! which the program's pipeline gives for a statement
//! ([written_index](crate::pipeline::Pipeline::written_index)).
//! The indices follow from the program alone,
//! so statements that are added after those of a program leave its indices as they are.
//! The transformations rewrite the program into the compiled program,
//! and results are mapped back onto the written statements.
//! No user wrote a predicate that a transformation made,
//! so a diagnostic names the written predicate that the transformation's statement stands for
//! instead.
//! Whether a predicate is intensional or extensional also follows the written program,
//! however the transformations rewrote its rules.

use std::collections::{HashMap, HashSet};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::{NameScope, PredicateArguments},
    model::{Directive, Identifier, Span, Statement},
    pipeline::Pipeline,
};

/// What the written program of a pipeline establishes about its predicates.
#[derive(Debug, Clone)]
pub(crate) struct WrittenProgram {
    /// Every predicate the written statements name, by resolved name,
    /// with what they establish about it.
    predicates: HashMap<String, WrittenPredicate>,
    /// The arguments of the predicates, as the written statements fix them.
    arguments: PredicateArguments,
    /// The predicates the written statements declare with `@output`, in declaration order.
    declared_outputs: Vec<String>,
    /// The program's outputs: the predicates the written statements declare with `@output` or
    /// export, in declaration order, or, if they declare none, the intensional predicates,
    /// sorted by name.
    outputs: Vec<String>,
    /// The protected predicates (see [is_protected](Self::is_protected)).
    protected: HashSet<String>,
    /// The predicates that the transformations made.
    transformation_made: TransformationMadePredicates,
}

/// The predicates that transformations made of a written program,
/// each with the written predicate that diagnostics name in its place.
#[derive(Debug, Clone)]
pub(crate) struct TransformationMadePredicates(Vec<TransformationMade>);

/// A predicate that a transformation made, as a diagnostic names it.
#[derive(Debug, Clone)]
struct TransformationMade {
    /// The names under which a diagnostic may refer to the predicate:
    /// as the transformation wrote it, and resolved.
    spellings: Vec<String>,
    /// The resolved name of the written predicate that diagnostics name in its place.
    written: String,
}

/// What the written statements establish about one predicate.
#[derive(Debug, Clone, Copy, Default)]
struct WrittenPredicate {
    /// Whether it is intensional: a written rule has it in a head, or a written fact gives it
    /// facts.
    intensional: bool,
    /// Whether it is extensional: a written import or `@input` gives it facts.
    extensional: bool,
    /// Whether a written fact gives it facts.
    facts: bool,
}

/// How a statement uses a predicate.
#[derive(Debug, Clone, Copy)]
enum PredicateUse {
    /// The statement reads or declares it.
    Read,
    /// The statement is a rule that derives into it.
    Derived,
    /// The statement is a fact of it.
    Fact,
    /// The statement is an import or an `@input` of it.
    Input,
}

impl WrittenProgram {
    /// Collects the written program of a pipeline,
    /// and the predicates that the transformations made on the way to its latest revision.
    pub(crate) fn new(pipeline: &Pipeline) -> Self {
        let texts = || {
            pipeline
                .statements(pipeline.written())
                .map(|(_, statement)| statement)
        };
        let scope = NameScope::of(texts());
        let declared_outputs = scope.declared_outputs(texts());
        let outputs_and_exports = scope.outputs_and_exports(texts());
        let outputs = if outputs_and_exports.is_empty() {
            let mut outputs: Vec<String> =
                scope.intensional_predicates(texts()).into_iter().collect();
            outputs.sort();
            outputs
        } else {
            outputs_and_exports
        };
        let protected = scope.protected_predicates(&texts().collect::<Vec<_>>(), pipeline.kept());
        let mut predicates = HashMap::new();
        for statement in texts() {
            note_statement(&mut predicates, &scope, statement);
        }
        let arguments = PredicateArguments::of(texts(), |name| scope.resolve(name, None).ok());
        let made = pipeline
            .statements(pipeline.latest())
            .filter(|&(id, _)| pipeline.written_index(id).is_none())
            .map(|(_, statement)| statement);
        let transformation_made =
            TransformationMadePredicates::among(texts(), made, &scope, &predicates);

        Self {
            predicates,
            arguments,
            declared_outputs,
            outputs,
            protected,
            transformation_made,
        }
    }

    /// Returns the predicates that the statements of another program define beyond this one's.
    ///
    /// `pipeline` is the pipeline of this written program.
    /// `statements` are those of a program that the engine wrote in its place:
    /// each has the span of the written statement that it copies or stands for.
    pub(crate) fn made_by<'a>(
        &self,
        pipeline: &'a Pipeline,
        statements: impl Iterator<Item = &'a Statement>,
    ) -> TransformationMadePredicates {
        let written = || {
            pipeline
                .statements(pipeline.written())
                .map(|(_, statement)| statement)
        };
        TransformationMadePredicates::among(
            written(),
            statements,
            &NameScope::of(written()),
            &self.predicates,
        )
    }

    /// Returns whether the written program names a predicate, by its
    /// resolved name.
    pub(crate) fn names(&self, predicate: &str) -> bool {
        self.predicates.contains_key(predicate)
    }

    /// Returns the resolved names of the written program's predicates.
    pub(crate) fn predicates(&self) -> impl Iterator<Item = &str> {
        self.predicates.keys().map(String::as_str)
    }

    /// Returns whether a predicate is protected: every transformation keeps all of its facts.
    ///
    /// The protected predicates are those that the written statements declare `@output` or
    /// export, or, if they declare none, the intensional predicates,
    /// those that the statements declare `@input`,
    /// and those that the engine is told to [keep](crate::engine::Engine::keep_predicates).
    pub(crate) fn is_protected(&self, predicate: &str) -> bool {
        self.protected.contains(predicate)
    }

    /// Returns whether a predicate is intensional: whether a written rule or fact gives it
    /// facts.
    pub(crate) fn is_intensional(&self, predicate: &str) -> bool {
        self.predicates
            .get(predicate)
            .is_some_and(|predicate| predicate.intensional)
    }

    /// Returns whether a predicate is extensional: whether a written import or `@input` gives
    /// it facts.
    pub(crate) fn is_extensional(&self, predicate: &str) -> bool {
        self.predicates
            .get(predicate)
            .is_some_and(|predicate| predicate.extensional)
    }

    /// Returns whether a written fact, import, or `@input` gives a predicate facts,
    /// which the engine stores before it applies a rule.
    pub(crate) fn has_input_facts(&self, predicate: &str) -> bool {
        self.predicates
            .get(predicate)
            .is_some_and(|predicate| predicate.facts || predicate.extensional)
    }

    /// Returns the predicates the written statements declare with `@output`,
    /// in declaration order.
    pub(crate) fn declared_outputs(&self) -> &[String] {
        &self.declared_outputs
    }

    /// Returns the program's outputs: the predicates the written statements declare with
    /// `@output` or export, in declaration order,
    /// or, if they declare none, the intensional predicates, sorted by name.
    pub(crate) fn outputs(&self) -> &[String] {
        &self.outputs
    }

    /// Returns a predicate's number of arguments, if the written statements fix it
    /// (see [PredicateArguments]).
    pub(crate) fn arity(&self, predicate: &str) -> Option<usize> {
        self.arguments.arity(predicate)
    }

    /// Returns a diagnostic that names written predicates only
    /// (see [TransformationMadePredicates::present]).
    pub(crate) fn present(&self, diagnostic: Diagnostic) -> Diagnostic {
        self.transformation_made.present(diagnostic)
    }
}

impl TransformationMadePredicates {
    /// Returns the predicates that the statements `made` define beyond those of the `written`
    /// statements, each with the written predicate that diagnostics name in its place.
    ///
    /// A statement that a transformation wrote has the span of the written statement that it stands
    /// for.
    /// The predicate that it defines, if the written program does not have it,
    /// is named as the predicate of that written statement:
    /// that of a fact or an import, or that of a rule's one head.
    /// `scope` and `predicates` are those of the written statements.
    fn among<'a>(
        written: impl Iterator<Item = &'a Statement>,
        made: impl Iterator<Item = &'a Statement>,
        scope: &NameScope,
        predicates: &HashMap<String, WrittenPredicate>,
    ) -> Self {
        let mut at: HashMap<Span, &Statement> = HashMap::new();
        for statement in written {
            if let Some(span) = statement.span() {
                at.entry(span).or_insert(statement);
            }
        }

        let mut found: Vec<TransformationMade> = Vec::new();
        for statement in made {
            let Some(stood_for) = statement.span().and_then(|span| at.get(&span)) else {
                continue;
            };
            let Some(written) =
                defined(stood_for).and_then(|identifier| scope.resolve(identifier, None).ok())
            else {
                continue;
            };
            let Some(identifier) = defined(statement) else {
                continue;
            };
            let Ok(name) = scope.resolve(identifier, None) else {
                continue;
            };
            if predicates.contains_key(&name)
                || found.iter().any(|made| made.spellings.contains(&name))
            {
                continue;
            }

            let mut spellings = vec![identifier.to_string()];
            if !spellings.contains(&name) {
                spellings.push(name);
            }
            found.push(TransformationMade { spellings, written });
        }

        Self(found)
    }

    /// Returns a diagnostic that names written predicates only.
    ///
    /// Each predicate that a transformation made is named as the written predicate that its
    /// statement stands for: in each field that names it, and in the text where it is quoted.
    pub(crate) fn present(&self, diagnostic: Diagnostic) -> Diagnostic {
        if self.0.is_empty() {
            return diagnostic;
        }

        let fields: Vec<(&'static str, String)> = diagnostic
            .fields()
            .iter()
            .filter_map(|field| {
                let made = self
                    .0
                    .iter()
                    .find(|made| made.spellings.contains(&field.value))?;
                Some((field.name, made.written.clone()))
            })
            .collect();
        let diagnostic = fields
            .into_iter()
            .fold(diagnostic, |diagnostic, (name, written)| {
                diagnostic.with_field(name, written)
            });

        diagnostic.map_text(|text| {
            let mut text = text.to_owned();
            for made in &self.0 {
                for spelling in &made.spellings {
                    text = text.replace(&format!("`{spelling}`"), &format!("`{}`", made.written));
                }
            }

            text
        })
    }
}

/// Notes every predicate a written statement names, and what the statement
/// establishes about it.
fn note_statement(
    predicates: &mut HashMap<String, WrittenPredicate>,
    scope: &NameScope,
    statement: &Statement,
) {
    let mut note = |identifier: &Identifier, usage: PredicateUse| {
        let Ok(name) = scope.resolve(identifier, None) else {
            return;
        };

        let predicate: &mut WrittenPredicate = predicates.entry(name).or_default();
        predicate.intensional |= matches!(usage, PredicateUse::Derived | PredicateUse::Fact);
        predicate.extensional |= matches!(usage, PredicateUse::Input);
        predicate.facts |= matches!(usage, PredicateUse::Fact);
    };
    match statement {
        Statement::Fact(fact) => {
            note(&fact.predicate, PredicateUse::Fact);
            return;
        }
        Statement::Rule(rule) => {
            for atom in &rule.head {
                note(&atom.predicate, PredicateUse::Derived);
            }

            for atom in rule.body.iter().filter_map(|literal| literal.atom()) {
                note(&atom.predicate, PredicateUse::Read);
            }
        }
        Statement::Directive(Directive::Import(import)) => {
            note(&import.predicate, PredicateUse::Input);
            for atom in &import.bindings {
                note(&atom.predicate, PredicateUse::Read);
            }
        }
        Statement::Directive(Directive::Input(input)) => {
            note(&input.predicate, PredicateUse::Input);
        }
        Statement::Directive(_) | Statement::Module(_) => {}
    }

    // Every other predicate the statement names, as a declaration or an
    // output does.
    statement.visit_predicates(|predicate| note(predicate, PredicateUse::Read));
}

/// Returns the predicate that a statement gives facts:
/// that of a fact or an import, or that of a rule's one head.
fn defined(statement: &Statement) -> Option<&Identifier> {
    match statement {
        Statement::Fact(fact) => Some(&fact.predicate),
        Statement::Directive(Directive::Import(import)) => Some(&import.predicate),
        Statement::Rule(rule) => match rule.head.as_slice() {
            [head] => Some(&head.predicate),
            _ => None,
        },
        Statement::Directive(_) | Statement::Module(_) => None,
    }
}
