//! The written program: the program as loaded, before the pipeline stages rewrite it.
//!
//! Results, traces and diagnostics refer to statements by *statement index*:
//! a statement's position in the written program, counted from 0.
//! It is not the pipeline's [StatementId].
//! The indices follow from the program text alone, and an extension appends to them.
//! The pipeline stages rewrite the program into the compiled program,
//! and results are mapped back onto the written statements.
//! No user wrote a predicate that a stage made,
//! so a diagnostic names the written predicate that the stage's statement stands for instead.
//! Whether a predicate is intensional or extensional also follows the written program,
//! however the stages rewrote its rules.

use std::collections::{HashMap, HashSet};

use nemo_physical::diagnostics::Diagnostic;

use crate::{
    analysis::NameScope,
    model::{Atom, Directive, Identifier, Span, Statement},
    pipeline::{Pipeline, RevisionId, StatementId},
};

/// The written program of a loaded engine.
#[derive(Debug, Clone)]
pub(crate) struct WrittenProgram {
    /// The written revision.
    revision: RevisionId,
    /// The written statements, in order: a statement's position is its statement index.
    statements: Vec<StatementId>,
    /// Per written statement, its statement index.
    indices: HashMap<StatementId, usize>,
    /// Every predicate the written statements name, by resolved name,
    /// with what they establish about it.
    predicates: HashMap<String, WrittenPredicate>,
    /// The program's outputs: the predicates the written statements declare `@output` or
    /// export, in declaration order, or, if they declare none, the intensional predicates,
    /// sorted by name.
    outputs: Vec<String>,
    /// The protected predicates (see [is_protected](Self::is_protected)).
    protected: HashSet<String>,
    /// The predicates that the pipeline stages made, each with the written predicate that
    /// diagnostics name in its place.
    stage_made: Vec<StageMade>,
}

/// A predicate that a pipeline stage made, as a diagnostic names it.
#[derive(Debug, Clone)]
struct StageMade {
    /// The names under which a diagnostic may refer to the predicate:
    /// as the stage wrote it, and resolved.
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
    /// Its number of columns, if a written atom gives them by position.
    arity: Option<usize>,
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
    /// Collects the written program from the revision `written`,
    /// and the predicates that the pipeline stages made on the way to `revision`.
    pub(crate) fn new(pipeline: &Pipeline, written: RevisionId, revision: RevisionId) -> Self {
        let statements: Vec<StatementId> = pipeline.statements(written).map(|(id, _)| id).collect();
        let indices = statements
            .iter()
            .enumerate()
            .map(|(index, &id)| (id, index))
            .collect();
        let texts = || pipeline.statements(written).map(|(_, statement)| statement);
        let scope = NameScope::of(texts());
        let declared = scope.declared_outputs(texts());
        let outputs = if declared.is_empty() {
            let mut outputs: Vec<String> =
                scope.intensional_predicates(texts()).into_iter().collect();
            outputs.sort();
            outputs
        } else {
            declared
        };
        let protected =
            scope.protected_predicates(&texts().collect::<Vec<_>>(), pipeline.kept(written));
        let mut predicates = HashMap::new();
        for statement in texts() {
            note_statement(&mut predicates, &scope, statement);
        }
        let stage_made = stage_made(pipeline, written, revision, &scope, &predicates);

        Self {
            revision: written,
            statements,
            indices,
            predicates,
            outputs,
            protected,
            stage_made,
        }
    }

    /// Returns the written revision.
    pub(crate) fn revision(&self) -> RevisionId {
        self.revision
    }

    /// Returns the statement index of a written statement,
    /// or `None` for a statement a stage made.
    pub(crate) fn index_of(&self, statement: StatementId) -> Option<usize> {
        self.indices.get(&statement).copied()
    }

    /// Returns the statement with the given statement index,
    /// or `None` for an index beyond the written program.
    pub(crate) fn statement(&self, index: usize) -> Option<StatementId> {
        self.statements.get(index).copied()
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

    /// Returns the intensional predicates: those that a written rule or fact gives facts.
    pub(crate) fn intensional(&self) -> impl Iterator<Item = &str> {
        self.predicates
            .iter()
            .filter(|(_, predicate)| predicate.intensional)
            .map(|(name, _)| name.as_str())
    }

    /// Returns whether a predicate is protected: every pipeline stage keeps all of its facts.
    ///
    /// The protected predicates are those that the written statements declare `@output` or
    /// export, or, if they declare none, the intensional predicates,
    /// those that the statements declare `@input`,
    /// and those that the engine is told to [keep](crate::engine::Engine::keep).
    pub(crate) fn is_protected(&self, predicate: &str) -> bool {
        self.protected.contains(predicate)
    }

    /// Returns the protected predicates (see [is_protected](Self::is_protected)).
    pub(crate) fn protected(&self) -> impl Iterator<Item = &str> {
        self.protected.iter().map(String::as_str)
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

    /// Returns the program's outputs: the predicates the written statements declare `@output`
    /// or export, in declaration order,
    /// or, if they declare none, the intensional predicates, sorted by name.
    pub(crate) fn outputs(&self) -> &[String] {
        &self.outputs
    }

    /// Returns a predicate's number of columns, if a written atom gives them by position.
    pub(crate) fn arity(&self, predicate: &str) -> Option<usize> {
        self.predicates.get(predicate)?.arity
    }

    /// Returns a diagnostic that names written predicates only.
    ///
    /// Each predicate that a stage made is named as the written predicate that its statement
    /// stands for: in each field that names it, and in the text where it is quoted.
    pub(crate) fn present(&self, diagnostic: Diagnostic) -> Diagnostic {
        if self.stage_made.is_empty() {
            return diagnostic;
        }

        let fields: Vec<(&'static str, String)> = diagnostic
            .fields()
            .iter()
            .filter_map(|field| {
                let made = self
                    .stage_made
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
            for made in &self.stage_made {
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
    let mut note = |identifier: &Identifier, usage: PredicateUse, arity: Option<usize>| {
        let Ok(name) = scope.resolve(identifier, None) else {
            return;
        };

        let predicate: &mut WrittenPredicate = predicates.entry(name).or_default();
        predicate.intensional |= matches!(usage, PredicateUse::Derived | PredicateUse::Fact);
        predicate.extensional |= matches!(usage, PredicateUse::Input);
        predicate.facts |= matches!(usage, PredicateUse::Fact);
        predicate.arity = predicate.arity.or(arity);
    };
    let by_position = |atom: &Atom| atom.labels.is_none().then_some(atom.terms.len());
    match statement {
        Statement::Fact(fact) => {
            let arity = fact.labels.is_none().then_some(fact.terms.len());
            note(&fact.predicate, PredicateUse::Fact, arity);
            return;
        }
        Statement::Rule(rule) => {
            for atom in &rule.head {
                note(&atom.predicate, PredicateUse::Derived, by_position(atom));
            }

            for atom in rule.body.iter().filter_map(|literal| literal.atom()) {
                note(&atom.predicate, PredicateUse::Read, by_position(atom));
            }
        }
        Statement::Directive(Directive::Import(import)) => {
            let arity = (!import.bindings.is_empty()).then_some(import.variables.len());
            note(&import.predicate, PredicateUse::Input, arity);
            for atom in &import.bindings {
                note(&atom.predicate, PredicateUse::Read, by_position(atom));
            }
        }
        Statement::Directive(Directive::Input(input)) => {
            note(&input.predicate, PredicateUse::Input, None);
        }
        Statement::Directive(_) => {}
    }

    // Every other predicate the statement names, as a declaration or an
    // output does.
    statement.visit_predicates(|predicate| note(predicate, PredicateUse::Read, None));
}

/// Returns the predicates that the pipeline stages made on the way from the revision `written`
/// to `revision`, each with the written predicate that diagnostics name in its place.
///
/// A statement that a stage wrote has the span of the written statement that it stands for.
/// The predicate that it defines, if the written program does not have it,
/// is named as the predicate of that written statement:
/// that of a fact or an import, or that of a rule's one head.
fn stage_made(
    pipeline: &Pipeline,
    written: RevisionId,
    revision: RevisionId,
    scope: &NameScope,
    predicates: &HashMap<String, WrittenPredicate>,
) -> Vec<StageMade> {
    let written_ids: HashSet<StatementId> =
        pipeline.statements(written).map(|(id, _)| id).collect();
    let mut at: HashMap<Span, &Statement> = HashMap::new();
    for (_, statement) in pipeline.statements(written) {
        if let Some(span) = statement.span() {
            at.entry(span).or_insert(statement);
        }
    }

    let mut made: Vec<StageMade> = Vec::new();
    for (id, statement) in pipeline.statements(revision) {
        if written_ids.contains(&id) {
            continue;
        }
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
        if predicates.contains_key(&name) || made.iter().any(|made| made.spellings.contains(&name))
        {
            continue;
        }

        let mut spellings = vec![identifier.to_string()];
        if !spellings.contains(&name) {
            spellings.push(name);
        }
        made.push(StageMade { spellings, written });
    }

    made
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
        Statement::Directive(_) => None,
    }
}
