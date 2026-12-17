//! Proofs over a revision: facts, each with the statement instance that derives it.

use std::{
    collections::HashMap,
    hash::{BuildHasher, RandomState},
};

use nemo_physical::value::DataValue;

use crate::{
    model::{Term, Variable},
    pipeline::StatementId,
};

/// The id of a node of a proof, which is its position among the proof's nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ProofNodeId(usize);

impl ProofNodeId {
    /// Creates an id from its position.
    pub(crate) fn new(index: usize) -> Self {
        Self(index)
    }

    /// Returns the position of the node among the proof's nodes.
    pub fn index(self) -> usize {
        self.0
    }
}

/// One column of a fact in a proof.
///
/// A cell is a value that the evaluation computed, or a written term.
/// A transformation can copy a cell and [create](Self::written) one from a written term.
/// It cannot read one, since a proof transformation does not depend on values.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProofCell {
    /// What the cell holds.
    content: CellContent,
}

/// What a [ProofCell] holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum CellContent {
    /// A value the evaluation computed.
    Value(DataValue),
    /// A written term: a constant, still to be evaluated, or a variable
    /// whose value the evaluation never computed.
    Term(Term),
}

impl ProofCell {
    /// Creates the cell of a written term.
    ///
    /// The term is a constant of a written atom,
    /// or a variable whose value the evaluation never computed.
    pub fn written(term: Term) -> Self {
        Self {
            content: CellContent::Term(term),
        }
    }

    /// Creates the cell of a value that the evaluation computed.
    pub(crate) fn value(value: DataValue) -> Self {
        Self {
            content: CellContent::Value(value),
        }
    }

    /// Returns what the cell holds.
    pub(crate) fn content(&self) -> &CellContent {
        &self.content
    }
}

/// One fact of a proof, and how it holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProofNode {
    /// The fact's predicate, by its resolved name.
    pub predicate: String,
    /// The fact's columns.
    pub cells: Vec<ProofCell>,
    /// How the fact holds.
    pub justification: Justification,
}

/// How a fact of a proof holds.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Justification {
    /// The fact belongs to the input: the program states or imports it.
    Input,
    /// The fact follows from premises by an instance of a statement.
    Derived(RuleInstance),
    /// The proof leaves out how the fact holds.
    ///
    /// A proof that follows derivations for a bounded number of levels ends at such facts.
    LeftOut,
}

/// An instance of a statement, which derives a fact from premises.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RuleInstance {
    /// The statement: a rule, or an import that its binding atoms restrict.
    pub statement: StatementId,
    /// The step of the rule application that derived the fact.
    ///
    /// Steps number the engine's rule applications in order, and step 0 is the input facts.
    pub step: u64,
    /// The values that the evaluation computed for the statement's variables,
    /// in the order in which the statement mentions them.
    pub assignment: Vec<ProofBinding>,
    /// One premise per positive literal, in order,
    /// or none for a summarized aggregate.
    pub premises: Vec<ProofNodeId>,
    /// One absent fact per negated literal, in order.
    pub absences: Vec<AbsentFact>,
    /// For an aggregate, the number of distinct body matches that it ranged over.
    pub matches: Option<usize>,
    /// Whether a head column calls a nondeterministic function, such as `RAND()`,
    /// whose value cannot be reproduced.
    pub nondeterministic: bool,
}

impl RuleInstance {
    /// Returns the assignment as a map from each variable to its value.
    pub fn assignment_by_variable(&self) -> HashMap<Variable, ProofCell> {
        self.assignment
            .iter()
            .map(|binding| (binding.variable.clone(), binding.cell.clone()))
            .collect()
    }
}

/// The value of one variable of a statement instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProofBinding {
    /// The variable.
    pub variable: Variable,
    /// Its value.
    pub cell: ProofCell,
}

/// A fact that a negated literal of a statement instance requires to be absent.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AbsentFact {
    /// The fact's predicate, by its resolved name.
    pub predicate: String,
    /// The fact's columns.
    ///
    /// A variable that only the negated literal mentions stays as written,
    /// and then no fact that matches the columns holds.
    pub cells: Vec<ProofCell>,
}

/// A proof: the facts it is for, and every fact that they follow from,
/// as a directed acyclic graph.
///
/// A fact that several statement instances use is one node, which each of them names.
/// A node's premises come before it, so the nodes can be read in order.
/// Equal nodes are stored once: [push](Self::push) returns the id of the node that is there
/// already.
/// So a transformation may walk a proof like a tree and add what it finds,
/// and the result still shares what is equal.
#[derive(Debug, Clone, Default)]
pub struct ProofDag {
    /// The nodes.
    nodes: Vec<ProofNode>,
    /// The nodes of the facts that the proof is for, in the order in which they were added.
    roots: Vec<ProofNodeId>,
    /// The ids of the nodes with each hash, by which an equal node is found.
    index: HashMap<u64, Vec<ProofNodeId>>,
    /// The hasher of the index.
    hasher: RandomState,
}

impl ProofDag {
    /// Creates an empty proof.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the nodes, each after its premises.
    pub fn nodes(&self) -> &[ProofNode] {
        &self.nodes
    }

    /// Returns a node.
    ///
    /// # Panics
    ///
    /// Panics if the proof has no node with the id.
    pub fn node(&self, id: ProofNodeId) -> &ProofNode {
        &self.nodes[id.index()]
    }

    /// Returns the nodes of the facts that the proof is for.
    pub fn roots(&self) -> &[ProofNodeId] {
        &self.roots
    }

    /// Adds a node unless an equal one is there, and returns the node's id.
    ///
    /// # Panics
    ///
    /// Panics if the node names a premise that the proof does not contain.
    pub fn push(&mut self, node: ProofNode) -> ProofNodeId {
        if let Justification::Derived(instance) = &node.justification {
            assert!(
                instance
                    .premises
                    .iter()
                    .all(|premise| premise.index() < self.nodes.len()),
                "a node is added after its premises"
            );
        }

        let hash = self.hasher.hash_one(&node);
        let equal = self.index.get(&hash).and_then(|candidates| {
            candidates
                .iter()
                .copied()
                .find(|&candidate| self.nodes[candidate.index()] == node)
        });
        if let Some(id) = equal {
            return id;
        }

        let id = ProofNodeId::new(self.nodes.len());
        self.nodes.push(node);
        self.index.entry(hash).or_default().push(id);
        id
    }

    /// Returns the proof without the nodes that no root reaches,
    /// with the same roots in the same order.
    pub fn pruned(&self) -> ProofDag {
        let mut reached = vec![false; self.nodes.len()];
        let mut pending: Vec<ProofNodeId> = self.roots.clone();
        while let Some(id) = pending.pop() {
            if std::mem::replace(&mut reached[id.index()], true) {
                continue;
            }
            if let Justification::Derived(instance) = &self.node(id).justification {
                pending.extend(instance.premises.iter().copied());
            }
        }

        let mut pruned = ProofDag::new();
        let mut moved: Vec<Option<ProofNodeId>> = vec![None; self.nodes.len()];
        for (index, node) in self.nodes.iter().enumerate() {
            if !reached[index] {
                continue;
            }

            let mut node = node.clone();
            if let Justification::Derived(instance) = &mut node.justification {
                for premise in &mut instance.premises {
                    *premise = moved[premise.index()].expect("a premise comes before its node");
                }
            }
            moved[index] = Some(pruned.push(node));
        }
        for root in &self.roots {
            pruned.add_root(moved[root.index()].expect("a root is reached"));
        }

        pruned
    }

    /// Marks a node as the node of a fact that the proof is for.
    ///
    /// # Panics
    ///
    /// Panics if the proof has no node with the id.
    pub fn add_root(&mut self, node: ProofNodeId) {
        assert!(
            node.index() < self.nodes.len(),
            "a root is a node of the proof"
        );
        self.roots.push(node);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::model::Variable;

    /// Returns an input fact `p(value)`.
    fn input(value: &str) -> ProofNode {
        ProofNode {
            predicate: String::from("p"),
            cells: vec![ProofCell::written(Term::constant(value))],
            justification: Justification::Input,
        }
    }

    /// Returns a fact `q(value)` derived from `premises`.
    fn derived(value: &str, premises: Vec<ProofNodeId>) -> ProofNode {
        ProofNode {
            predicate: String::from("q"),
            cells: vec![ProofCell::written(Term::constant(value))],
            justification: Justification::Derived(RuleInstance {
                statement: StatementId(0),
                step: 1,
                assignment: vec![ProofBinding {
                    variable: Variable::universal("x"),
                    cell: ProofCell::written(Term::constant(value)),
                }],
                premises,
                absences: Vec::new(),
                matches: None,
                nondeterministic: false,
            }),
        }
    }

    /// An equal node is stored once.
    #[test]
    fn an_equal_node_is_one_node() {
        let mut proof = ProofDag::new();
        let first = proof.push(input("a"));
        let again = proof.push(input("a"));
        let other = proof.push(input("b"));

        assert_eq!(first, again);
        assert_ne!(first, other);
        assert_eq!(proof.nodes().len(), 2);
    }

    /// Returns the fact of a node, as `predicate(term)`.
    fn fact(proof: &ProofDag, id: ProofNodeId) -> String {
        let node = proof.node(id);
        let CellContent::Term(term) = node.cells[0].content() else {
            unreachable!("the tests write their cells")
        };

        format!("{}({term})", node.predicate)
    }

    /// Returns the facts of a node's premises.
    fn premises(proof: &ProofDag, id: ProofNodeId) -> Vec<String> {
        let Justification::Derived(instance) = &proof.node(id).justification else {
            return Vec::new();
        };

        instance
            .premises
            .iter()
            .map(|&premise| fact(proof, premise))
            .collect()
    }

    /// Pruning keeps the nodes that the roots reach, in their order, and the roots in theirs.
    #[test]
    fn pruning_keeps_what_the_roots_reach() {
        let mut proof = ProofDag::new();
        let unreached = proof.push(input("a"));
        let b = proof.push(input("b"));
        let c = proof.push(input("c"));
        let left = proof.push(derived("left", vec![c, b]));
        proof.push(derived("dropped", vec![unreached]));
        let right = proof.push(derived("right", vec![b]));
        proof.add_root(right);
        proof.add_root(left);

        let pruned = proof.pruned();
        let facts: Vec<String> = (0..pruned.nodes().len())
            .map(|index| fact(&pruned, ProofNodeId::new(index)))
            .collect();
        assert_eq!(facts, ["p(b)", "p(c)", "q(left)", "q(right)"]);

        let roots: Vec<String> = pruned.roots().iter().map(|&id| fact(&pruned, id)).collect();
        assert_eq!(roots, ["q(right)", "q(left)"]);
        assert_eq!(premises(&pruned, pruned.roots()[0]), ["p(b)"]);
        assert_eq!(premises(&pruned, pruned.roots()[1]), ["p(c)", "p(b)"]);
    }
}
