//! The check that a proof is valid over a revision, which debug builds make on every trace.
//!
//! A proof is *valid over a revision* if:
//!
//! - every input node is a fact of a predicate that the revision's facts, imports or `@input`
//!   declarations provide;
//! - every derived node names a rule or an import of the revision,
//!   and is an instance of it under the node's assignment:
//!   its fact is an instance of a head atom, it has one premise per positive literal,
//!   which is an instance of that literal, and one absent fact per negated literal,
//!   which is an instance of that literal.
//!   A summarized aggregate may leave its premises out.
//!
//! A node that leaves out how its fact holds is valid.
//!
//! The check compares what the proof states and evaluates nothing.
//! A fact is an instance of an atom if they have the same predicate and width,
//! and each variable that the assignment binds has the value of the fact's column,
//! where both are values.
//! So the constants of a statement, its computed terms and its conditions are not checked.

use std::collections::{HashMap, HashSet};

use crate::{
    engine::Engine,
    model::{Atom, Directive, Literal, Rule, Statement, Term, TermKind, Variable, VariableKind},
    pipeline::{
        CellContent, Justification, ProofCell, ProofDag, ProofNode, RevisionId, RuleInstance,
        StatementId, applied_rule,
    },
};

/// The check of the proofs over one revision of an engine's program.
struct Checker<'a> {
    /// The engine.
    engine: &'a Engine,
    /// The statements of the revision.
    statements: HashSet<StatementId>,
    /// The resolved names of the predicates with input facts.
    inputs: HashSet<String>,
}

/// Returns why a proof is not valid over a revision, or `None` if it is valid.
///
/// The first node that is not valid is named by its position.
pub(super) fn defect(engine: &Engine, proof: &ProofDag, revision: RevisionId) -> Option<String> {
    let checker = Checker::over(engine, revision);

    proof
        .nodes()
        .iter()
        .enumerate()
        .find_map(|(position, node)| {
            let reason = checker.node_defect(proof, node)?;
            Some(format!(
                "node {position}, a fact of `{}`, {reason}",
                node.predicate
            ))
        })
}

impl<'a> Checker<'a> {
    /// Prepares the check over a revision.
    fn over(engine: &'a Engine, revision: RevisionId) -> Self {
        let mut statements = HashSet::new();
        let mut inputs: HashSet<String> = HashSet::new();
        for (id, statement) in engine.pipeline().statements(revision) {
            statements.insert(id);
            let predicate = match statement {
                Statement::Fact(fact) => &fact.predicate,
                Statement::Directive(Directive::Import(import)) => &import.predicate,
                Statement::Directive(Directive::Input(input)) => &input.predicate,
                _ => continue,
            };
            if let Some(name) = engine.translation.resolve(predicate) {
                inputs.insert(name);
            }
        }

        Self {
            engine,
            statements,
            inputs,
        }
    }

    /// Returns why a node is not valid, or `None` if it is valid.
    fn node_defect(&self, proof: &ProofDag, node: &ProofNode) -> Option<String> {
        match &node.justification {
            Justification::Input => (!self.inputs.contains(&node.predicate))
                .then(|| String::from("is an input fact of a predicate without input facts")),
            Justification::Derived(instance) => self.instance_defect(proof, node, instance),
            Justification::LeftOut => None,
        }
    }

    /// Returns why a derived node is not an instance of its statement,
    /// or `None` if it is one.
    fn instance_defect(
        &self,
        proof: &ProofDag,
        node: &ProofNode,
        instance: &RuleInstance,
    ) -> Option<String> {
        if !self.statements.contains(&instance.statement) {
            return Some(String::from(
                "is derived by a statement that is not in the revision",
            ));
        }
        let statement = self.engine.pipeline().statement(instance.statement);
        if !matches!(
            statement,
            Statement::Rule(_) | Statement::Directive(Directive::Import(_))
        ) {
            return Some(format!(
                "is derived by `{statement}`, which is neither a rule nor an import"
            ));
        }
        let rule = applied_rule(statement);

        let assignment: HashMap<&Variable, &ProofCell> = instance
            .assignment
            .iter()
            .map(|binding| (&binding.variable, &binding.cell))
            .collect();
        let fits = |atom: &Atom, predicate: &str, cells: &[ProofCell]| {
            self.name(atom) == predicate
                && is_instance(
                    &self.engine.translation.positional(atom),
                    cells,
                    &assignment,
                )
        };
        if !rule
            .head
            .iter()
            .any(|atom| fits(atom, &node.predicate, &node.cells))
        {
            return Some(format!("is not an instance of a head of `{rule}`"));
        }

        let positives = literals(&rule, true);
        let summarized = instance.matches.is_some() && instance.premises.is_empty();
        if !summarized && instance.premises.len() != positives.len() {
            return Some(format!(
                "has {} premises for the {} positive literals of `{rule}`",
                instance.premises.len(),
                positives.len()
            ));
        }
        for (&premise, atom) in instance.premises.iter().zip(&positives) {
            let premise = proof.node(premise);
            if !fits(atom, &premise.predicate, &premise.cells) {
                return Some(format!(
                    "has a premise that is not an instance of `{atom}` in `{rule}`"
                ));
            }
        }

        let negatives = literals(&rule, false);
        if instance.absences.len() != negatives.len() {
            return Some(format!(
                "has {} absent facts for the {} negated literals of `{rule}`",
                instance.absences.len(),
                negatives.len()
            ));
        }
        for (absent, atom) in instance.absences.iter().zip(&negatives) {
            if !fits(atom, &absent.predicate, &absent.cells) {
                return Some(format!(
                    "has an absent fact that is not an instance of `~{atom}` in `{rule}`"
                ));
            }
        }

        None
    }

    /// Returns the resolved name of an atom's predicate.
    fn name(&self, atom: &Atom) -> String {
        self.engine.translation.resolved_name(&atom.predicate)
    }
}

/// Returns the atoms of a rule's positive literals, or of its negated literals, in body order.
fn literals(rule: &Rule, positive: bool) -> Vec<&Atom> {
    rule.body
        .iter()
        .filter_map(|literal| match literal {
            Literal::Positive(atom) if positive => Some(atom),
            Literal::Negative(atom) if !positive => Some(atom),
            _ => None,
        })
        .collect()
}

/// Returns whether a fact with the given cells is an instance of an atom with the given terms
/// under an assignment.
///
/// They have the same width, and each universal variable that the assignment binds
/// has the value of the fact's column, where both are values.
fn is_instance(
    terms: &[Term],
    cells: &[ProofCell],
    assignment: &HashMap<&Variable, &ProofCell>,
) -> bool {
    terms.len() == cells.len()
        && terms.iter().zip(cells).all(|(term, cell)| {
            let TermKind::Variable(variable) = &term.kind else {
                return true;
            };
            if variable.kind != VariableKind::Universal {
                return true;
            }

            assignment
                .get(variable)
                .is_none_or(|bound| match (bound.content(), cell.content()) {
                    (CellContent::Value(bound), CellContent::Value(value)) => bound == value,
                    _ => true,
                })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{engine::trace::proof::FoundProofs, model::Fact, testing::run};

    /// The program of the tests: a path of two edges.
    const PATH: &str = "edge(a, b) . edge(b, c) .\n\
        reach(?x, ?y) :- edge(?x, ?y) .\n\
        reach(?x, ?z) :- reach(?x, ?y), edge(?y, ?z) .";

    /// Returns an engine at the fixpoint of [PATH], with the proof of `reach(a, c)`.
    ///
    /// The proof's nodes are `edge(a, b)`, `reach(a, b)`, `edge(b, c)` and `reach(a, c)`,
    /// in this order.
    fn traced() -> (Engine, ProofDag) {
        let mut engine = run(PATH);
        let fact = Fact::parse("reach(a, c) .").expect("the fact parses");
        let facts = engine
            .ground_facts(&[fact])
            .expect("the fact is of the program");
        let mut found = FoundProofs::default();
        found.search(&mut engine, &facts).expect("the search runs");
        let proof = found.written(&engine).proof;
        assert_eq!(proof.nodes().len(), 4);

        (engine, proof)
    }

    /// Returns a proof with the nodes of `proof`, of which `change` has changed the one at
    /// `position`.
    fn changed(proof: &ProofDag, position: usize, change: impl Fn(&mut ProofNode)) -> ProofDag {
        let mut result = ProofDag::new();
        for (index, node) in proof.nodes().iter().enumerate() {
            let mut node = node.clone();
            if index == position {
                change(&mut node);
            }
            result.push(node);
        }

        result
    }

    /// Returns the statement instance of a derived node, to change it.
    fn instance_of(node: &mut ProofNode) -> &mut RuleInstance {
        let Justification::Derived(instance) = &mut node.justification else {
            panic!("the node is derived")
        };

        instance
    }

    /// Returns the written revision of a loaded engine.
    fn written(engine: &Engine) -> RevisionId {
        engine.pipeline().written()
    }

    /// The proof that a trace finds is valid over the written program.
    #[test]
    fn a_traced_proof_is_valid() {
        let (engine, proof) = traced();
        assert_eq!(defect(&engine, &proof, written(&engine)), None);
    }

    /// A premise must be an instance of the literal at its position.
    #[test]
    fn premises_in_another_order_are_a_defect() {
        let (engine, proof) = traced();
        let swapped = changed(&proof, 3, |node| instance_of(node).premises.reverse());
        let reason = defect(&engine, &swapped, written(&engine)).expect("a defect");
        assert!(
            reason.starts_with("node 3, a fact of `reach`, has a premise that is not an instance"),
            "{reason}"
        );
    }

    /// Every positive literal needs its premise.
    #[test]
    fn a_missing_premise_is_a_defect() {
        let (engine, proof) = traced();
        let shortened = changed(&proof, 3, |node| {
            instance_of(node).premises.pop();
        });
        let reason = defect(&engine, &shortened, written(&engine)).expect("a defect");
        assert!(
            reason.contains("has 1 premises for the 2 positive literals"),
            "{reason}"
        );
    }

    /// The fact must have the values that the assignment gives the variables of the head.
    #[test]
    fn a_fact_that_contradicts_the_assignment_is_a_defect() {
        let (engine, proof) = traced();
        let rebound = changed(&proof, 1, |node| {
            let instance = instance_of(node);
            instance.assignment[1].cell = instance.assignment[0].cell.clone();
        });
        let reason = defect(&engine, &rebound, written(&engine)).expect("a defect");
        assert!(
            reason.starts_with("node 1, a fact of `reach`, is not an instance of a head"),
            "{reason}"
        );
    }

    /// Only a predicate with input facts has input nodes.
    #[test]
    fn an_input_fact_of_a_derived_predicate_is_a_defect() {
        let (engine, proof) = traced();
        let loaded = changed(&proof, 1, |node| node.justification = Justification::Input);
        let reason = defect(&engine, &loaded, written(&engine)).expect("a defect");
        assert_eq!(
            reason,
            "node 1, a fact of `reach`, is an input fact of a predicate without input facts"
        );
    }

    /// A node may leave out how its fact holds.
    #[test]
    fn a_node_that_leaves_out_how_its_fact_holds_is_valid() {
        let (engine, proof) = traced();
        let cut = changed(&proof, 1, |node| {
            node.justification = Justification::LeftOut
        });
        assert_eq!(defect(&engine, &cut, written(&engine)), None);
    }

    /// A node must be derived by a statement of the revision that the proof is over.
    #[test]
    fn a_statement_of_another_revision_is_a_defect() {
        let (mut engine, proof) = traced();
        let pipeline = &mut engine
            .loaded
            .as_mut()
            .expect("a program is loaded")
            .pipeline;
        let mut commit = pipeline.commit("facts");
        for id in commit.ids() {
            if matches!(commit.statement(id), Statement::Rule(_)) {
                commit.remove(id);
            }
        }
        let facts_only = commit.finish();
        let reason = defect(&engine, &proof, facts_only).expect("a defect");
        assert_eq!(
            reason,
            "node 1, a fact of `reach`, is derived by a statement that is not in the revision"
        );
    }
}
