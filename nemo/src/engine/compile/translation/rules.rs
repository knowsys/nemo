//! Rules: compiling a rule's normal form for execution.

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, function::StackProgram};

use crate::{
    analysis::{NormalizedRule, terms::collect_aggregates},
    codes,
    diagnostics::TranslationError,
    engine::{
        compile::compiled::{
            CompiledAggregate, CompiledRule, ExistentialHead, HeadAtom, NegatedAtom,
        },
        compile::translation::{
            Validator,
            compiler::{RuleCompilation, RuleCompiler},
            unsupported,
        },
    },
    model::{Atom, Literal, Rule, Span, TermKind, VariableKind, Walk},
};

/// A rule's compiled head: its ordinary atoms,
/// its aggregate head if it has one,
/// and its existential head if it has `!`-variables.
struct CompiledHead {
    /// The ordinary head atoms.
    atoms: Vec<HeadAtom>,
    /// The aggregate head, if any.
    aggregate: Option<CompiledAggregate>,
    /// The existential head, if any.
    existential: Option<ExistentialHead>,
}

/// Returns whether an atom has an aggregate anywhere in its terms.
fn aggregates(atom: &Atom) -> bool {
    let mut found = Vec::new();
    for term in &atom.terms {
        collect_aggregates(term, &mut found);
    }

    !found.is_empty()
}

/// Returns whether an existential variable is one of an atom's terms, or inside one.
///
/// An existential variable in an aggregate's `per` list does not count,
/// since that list names the variables that distinguish the aggregate's contributions.
/// Such a variable is an error of the aggregate, not a value that the rule creates.
fn creates_values(atom: &Atom) -> bool {
    atom.any_term(|term| {
        matches!(&term.kind, TermKind::Variable(variable)
            if variable.kind == VariableKind::Existential)
    })
}

/// Returns the error about a variable that the body of a rule does not bind with a note,
/// if the variable occurs in a negated atom of the rule, which does not bind it.
///
/// Any other error is returned as it is.
fn note_negated_variable(problem: Diagnostic, rule: &Rule) -> Diagnostic {
    let Some(name) = problem
        .field("variable")
        .filter(|_| problem.code() == codes::UNSAFE_VARIABLE)
    else {
        return problem;
    };
    let negated = rule.body.iter().any(|literal| match literal {
        Literal::Negative(atom) => atom
            .variables()
            .iter()
            .any(|variable| variable.kind == VariableKind::Universal && variable.name == name),
        _ => false,
    });
    if !negated {
        return problem;
    }

    let note = format!("`?{name}` occurs in a negated atom, which does not bind it");
    problem.with_note(note)
}

impl<'a> Validator<'a> {
    /// Compiles one rule for execution, from its normal form,
    /// and returns it with the written names of its rule columns.
    pub(super) fn rule(
        &mut self,
        rule: &Rule,
    ) -> Result<(CompiledRule, Vec<Option<String>>), Diagnostic> {
        self.normalize(rule)
            .and_then(|normalized| compile_rule(&normalized, self))
            .map_err(|problem| note_negated_variable(problem, rule))
    }
}

/// Compiles a normalized rule into the tables and with the column layouts that `context`
/// gives, and returns it with the written names of its rule columns.
///
/// Fails for a predicate used with another number of columns than before,
/// for a variable that the body does not bind where a value is needed,
/// and for a head, an aggregate or a negated atom that a rule cannot have.
pub(crate) fn compile_rule(
    rule: &NormalizedRule,
    context: &mut dyn RuleCompilation,
) -> Result<(CompiledRule, Vec<Option<String>>), Diagnostic> {
    let mut compiler = RuleCompiler::new(context);
    let negated = compiler.body(rule)?;
    let head = compiler.head(rule.head())?;
    let nondeterministic = nondeterministic(&compiler, &negated, head.aggregate.as_ref());
    let names = compiler.source_names(compiler.variables + compiler.computed.len());

    let compiled = CompiledRule {
        variables: compiler.variables,
        // Replaced once every rule is compiled.
        // Until then, the variables are in order of first occurrence.
        order: (0..compiler.variables).collect(),
        body: compiler.body,
        filters: compiler.filters,
        bindings: compiler.bindings,
        computed: compiler.computed,
        negated,
        heads: head.atoms,
        aggregate: head.aggregate,
        existential: head.existential,
        never_fires: compiler.never_fires,
        nondeterministic,
        fetch: None,
    };

    Ok((compiled, names))
}

/// Returns whether any program the rule evaluates calls a nondeterministic function
/// (such as `RAND()`).
fn nondeterministic(
    compiler: &RuleCompiler<'_>,
    negated: &[NegatedAtom],
    aggregate: Option<&CompiledAggregate>,
) -> bool {
    compiler
        .filters
        .iter()
        .chain(negated.iter().flat_map(|atom| &atom.filters))
        .map(|filter| &filter.program)
        .chain(compiler.bindings.iter().map(|binding| &binding.program))
        .chain(compiler.computed.iter().map(|column| &column.program))
        .chain(
            aggregate
                .iter()
                .flat_map(|aggregate| &aggregate.post)
                .map(|post| &post.program),
        )
        .any(StackProgram::is_nondeterministic)
}

impl RuleCompiler<'_> {
    /// Compiles a normalized rule's body, and returns its negated atoms.
    ///
    /// The positive atoms come first, then the conditions,
    /// so that the conditions and the negated atoms see every variable that the positive atoms
    /// bind, wherever they are written.
    /// The negated atoms come last,
    /// and their columns are split into those shared with the body and their own.
    fn body(&mut self, rule: &NormalizedRule) -> Result<Vec<NegatedAtom>, Diagnostic> {
        for atom in &rule.body().atoms {
            self.body_atom(atom)?;
        }

        if self.body.is_empty() {
            self.unit_atom()?;
        }

        for condition in &rule.body().conditions {
            self.condition(condition)?;
        }

        let mut negated = Vec::new();
        let mut foreign: HashMap<String, Option<Span>> = HashMap::new();
        for atom in rule.negated() {
            negated.push(self.negated_atom(atom, &mut foreign)?);
        }

        Ok(negated)
    }

    /// Compiles a rule's head.
    ///
    /// In a rule with existential variables, the head atoms that have one are the existential
    /// head.
    /// The other atoms are ordinary head atoms, which receive a row for every new body match,
    /// and take only the terms that an atom of the existential head takes.
    /// No atom of such a rule may have aggregates.
    /// In any other rule, at most one atom may have aggregates.
    fn head(&mut self, atoms: &[Atom]) -> Result<CompiledHead, Diagnostic> {
        let mut head = CompiledHead {
            atoms: Vec::new(),
            aggregate: None,
            existential: None,
        };
        if atoms.iter().any(creates_values) {
            let mut frontier = Vec::new();
            let mut existentials: HashMap<String, usize> = HashMap::new();
            let mut inserts = Vec::new();
            for atom in atoms {
                if aggregates(atom) {
                    return Err(unsupported(
                        "an aggregate in an existential rule",
                        atom.span,
                    ));
                }

                if creates_values(atom) {
                    inserts.push(self.existential_atom(atom, &mut frontier, &mut existentials)?);
                } else {
                    // Compiled like an atom of the existential head, into a frontier of its
                    // own that is dropped, so that it refuses what such an atom refuses.
                    self.existential_atom(atom, &mut Vec::new(), &mut HashMap::new())?;
                    head.atoms.push(self.head_atom(atom)?);
                }
            }

            head.existential = Some(ExistentialHead {
                frontier,
                existentials: existentials.len(),
                inserts,
            });
        } else {
            for atom in atoms {
                if !aggregates(atom) {
                    head.atoms.push(self.head_atom(atom)?);
                } else if head.aggregate.is_some() {
                    return Err(TranslationError::SeveralAggregates.at(atom.span));
                } else {
                    head.aggregate = Some(self.aggregate_head(atom)?);
                }
            }
        }

        Ok(head)
    }
}
