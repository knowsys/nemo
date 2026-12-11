//! Recovering proofs: the applications of transformations that the pipeline keeps,
//! and what a transformation may use when it maps a proof back onto the program it read.

mod instance;

pub(crate) use self::instance::{applied_rule, instantiate, ordered};

use std::{
    any::Any,
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

use crate::{
    model::{Atom, Identifier, Literal, Statement, Term, Variable},
    pipeline::{
        AbsentFact, Justification, Pipeline, ProofCell, ProofDag, ProofNode, ProofNodeId,
        RuleInstance, StatementId, transformation::ErasedTransformation,
    },
};

/// The names of a program's predicates and the columns of its atoms,
/// as the engine that holds the program resolved them.
pub(crate) trait ProgramNames {
    /// Returns the resolved name of a predicate,
    /// or `None` if its prefix is unknown or it names a module.
    fn resolve(&self, identifier: &Identifier) -> Option<String>;

    /// Returns the terms of an atom in declaration order.
    ///
    /// A named argument is placed at its declared column,
    /// and a column that the atom leaves out becomes an anonymous variable.
    fn positional(&self, atom: &Atom) -> Vec<Term>;
}

/// One application of a transformation: the transformation, the record that it returned,
/// and the statements that it wrote.
pub(crate) struct TransformationApplication {
    /// The transformation.
    transformation: Arc<dyn ErasedTransformation>,
    /// The record that the transformation returned from the application.
    record: Box<dyn Any + Send + Sync>,
    /// The statements of the revision that the application wrote
    /// which the revision that it read does not have.
    created: HashSet<StatementId>,
    /// Whether the revision that the application wrote has other statements than the one
    /// that it read, by writing statements or by removing them.
    changed: bool,
}

impl fmt::Debug for TransformationApplication {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransformationApplication")
            .field("transformation", &self.transformation.name())
            .field("created", &self.created)
            .finish_non_exhaustive()
    }
}

impl TransformationApplication {
    /// Creates the application of a transformation that returned `record` and wrote `created`,
    /// and that `changed` the program it read or left it as it was.
    pub(crate) fn new(
        transformation: Arc<dyn ErasedTransformation>,
        record: Box<dyn Any + Send + Sync>,
        created: HashSet<StatementId>,
        changed: bool,
    ) -> Self {
        Self {
            transformation,
            record,
            created,
            changed,
        }
    }

    /// Returns whether the application changed the program that it read,
    /// by writing statements or by removing them.
    pub(crate) fn changed_program(&self) -> bool {
        self.changed
    }

    /// Returns the name of the transformation that was applied.
    pub(crate) fn transformation_name(&self) -> &'static str {
        self.transformation.name()
    }

    /// Returns the record that the transformation returned from the application,
    /// or `None` if the transformation's records are not of type `R`.
    pub(crate) fn record<R: Any>(&self) -> Option<&R> {
        self.record.downcast_ref()
    }

    /// Returns whether the program that the application wrote derives every fact of a
    /// predicate, given by its resolved name, that the program it read derives.
    pub(crate) fn keeps_whole(&self, predicate: &str) -> bool {
        self.transformation
            .keeps_whole(self.record.as_ref(), predicate)
    }

    /// Returns a proof over the program that the application wrote
    /// as a proof over the program that it read.
    ///
    /// `names` has the names of the program.
    pub(crate) fn recover_proof(
        &self,
        proof: &ProofDag,
        pipeline: &Pipeline,
        names: &dyn ProgramNames,
    ) -> ProofDag {
        let context = RecoveryContext {
            pipeline,
            names,
            created: &self.created,
        };

        self.transformation
            .recover_proof(self.record.as_ref(), proof, &context)
    }
}

/// What a transformation may use when it [recovers](crate::pipeline::Transformation::recover_proof)
/// a proof of one of its applications.
pub struct RecoveryContext<'a> {
    /// The pipeline, for the statements.
    pipeline: &'a Pipeline,
    /// The names of the program.
    names: &'a dyn ProgramNames,
    /// The statements that the application wrote.
    created: &'a HashSet<StatementId>,
}

impl fmt::Debug for RecoveryContext<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecoveryContext")
            .field("created", &self.created)
            .finish_non_exhaustive()
    }
}

impl RecoveryContext<'_> {
    /// Returns a statement of the pipeline.
    pub fn statement(&self, id: StatementId) -> &Statement {
        self.pipeline.statement(id)
    }

    /// Returns whether the application wrote a statement,
    /// which the program that it read does not have.
    pub fn wrote(&self, statement: StatementId) -> bool {
        self.created.contains(&statement)
    }

    /// Returns the resolved name of a predicate,
    /// or `None` if its prefix is unknown or it names a module.
    pub fn resolve(&self, identifier: &Identifier) -> Option<String> {
        self.names.resolve(identifier)
    }

    /// Returns the terms of an atom in declaration order.
    ///
    /// A named argument is placed at its declared column,
    /// and a column that the atom leaves out becomes an anonymous variable.
    pub fn positional(&self, atom: &Atom) -> Vec<Term> {
        self.names.positional(atom)
    }

    /// Returns the fact of an atom under an assignment, as a fact of the input.
    ///
    /// A variable becomes its value if the assignment has one, and stays as written otherwise.
    /// A compound term, such as `STRLANG(?org, "en")`, gets the values of its variables
    /// if the assignment has all of them, and stays as written otherwise.
    pub fn input_fact(&self, atom: &Atom, assignment: &HashMap<Variable, ProofCell>) -> ProofNode {
        ProofNode {
            predicate: self.predicate(atom),
            cells: instantiate(&self.names.positional(atom), assignment),
            justification: Justification::Input,
        }
    }

    /// Returns an instance of a rule of the program that the application read.
    ///
    /// The instance has the rule's variables of `assignment`, in the order in which the rule
    /// mentions them, the given premises, and the rule's negated literals under the
    /// assignment as absent facts.
    /// `recovered` is the instance of a statement that the application wrote which the new
    /// instance stands for, and the new instance has its step, its aggregate summary and its
    /// nondeterminism.
    /// It is `None` for a fact that a statement of the application states or imports,
    /// and the new instance then has step 0.
    ///
    /// # Panics
    ///
    /// Panics if the statement is neither a rule nor an import.
    pub fn statement_instance(
        &self,
        statement: StatementId,
        assignment: &HashMap<Variable, ProofCell>,
        premises: Vec<ProofNodeId>,
        recovered: Option<&RuleInstance>,
    ) -> RuleInstance {
        let rule = applied_rule(self.statement(statement));
        let absences = rule
            .body
            .iter()
            .filter_map(|literal| match literal {
                Literal::Negative(atom) => Some(AbsentFact {
                    predicate: self.predicate(atom),
                    cells: instantiate(&self.names.positional(atom), assignment),
                }),
                _ => None,
            })
            .collect();

        RuleInstance {
            statement,
            step: recovered.map_or(0, |recovered| recovered.step),
            assignment: ordered(&rule, assignment),
            premises,
            absences,
            matches: recovered.and_then(|recovered| recovered.matches),
            nondeterministic: recovered.is_some_and(|recovered| recovered.nondeterministic),
        }
    }

    /// Recovers a proof node by node, premises first.
    ///
    /// `recover` is called for each node with the nodes recovered so far.
    /// It returns the node that the given node becomes,
    /// or `None` to keep the node with its premises replaced by what they became.
    /// The result has a root for each root of `proof`, in order,
    /// and only the nodes that its roots reach.
    pub fn recover_node_by_node<F>(&self, proof: &ProofDag, mut recover: F) -> ProofDag
    where
        F: FnMut(ProofNodeId, &mut RecoveredNodes<'_>) -> Option<ProofNode>,
    {
        let mut recovered = RecoveredNodes {
            original: proof,
            images: Vec::with_capacity(proof.nodes().len()),
            result: ProofDag::new(),
        };
        for (index, node) in proof.nodes().iter().enumerate() {
            let id = ProofNodeId::new(index);
            let image = match recover(id, &mut recovered) {
                Some(image) => image,
                None => recovered.kept(node),
            };
            let image = recovered.result.push(image);
            recovered.images.push(image);
        }
        for &root in proof.roots() {
            let image = recovered.image(root);
            recovered.result.add_root(image);
        }

        recovered.result.pruned()
    }

    /// Recovers a proof over statements that the transformation put in place of statements that
    /// derive the same facts from the same premises, such as a statement with a value in place of a
    /// parameter, or an import with one more condition.
    ///
    /// `replaced` maps each statement that the transformation wrote to the statement that it
    /// replaced.
    /// A node that a written statement derived becomes a node of the replaced statement,
    /// with the same assignment and premises.
    pub fn recover_replaced_statements(
        &self,
        proof: &ProofDag,
        replaced: &HashMap<StatementId, StatementId>,
    ) -> ProofDag {
        self.recover_node_by_node(proof, |id, recovered| {
            let node = &recovered.original().nodes()[id.index()];
            let Justification::Derived(instance) = &node.justification else {
                return None;
            };
            let &original = replaced.get(&instance.statement)?;

            let mut instance = instance.clone();
            instance.statement = original;
            for premise in &mut instance.premises {
                *premise = recovered.image(*premise);
            }

            let mut node = node.clone();
            node.justification = Justification::Derived(instance);
            Some(node)
        })
    }

    /// Returns the resolved name of an atom's predicate.
    fn predicate(&self, atom: &Atom) -> String {
        self.names
            .resolve(&atom.predicate)
            .unwrap_or_else(|| atom.predicate.to_string())
    }
}

/// A proof that is recovered node by node, as far as it is recovered.
#[derive(Debug)]
pub struct RecoveredNodes<'p> {
    /// The proof that is recovered.
    original: &'p ProofDag,
    /// The node that each node of `original` became, as far as they are recovered.
    images: Vec<ProofNodeId>,
    /// The recovered proof so far.
    result: ProofDag,
}

impl<'p> RecoveredNodes<'p> {
    /// Returns the proof that is recovered.
    pub fn original(&self) -> &'p ProofDag {
        self.original
    }

    /// Returns the node that a node of the original proof became.
    ///
    /// # Panics
    ///
    /// Panics if the node is not recovered yet: if it is the node that is recovered now,
    /// or comes after it.
    pub fn image(&self, node: ProofNodeId) -> ProofNodeId {
        self.images[node.index()]
    }

    /// Returns a node of the recovered proof, such as the [image](Self::image) of a node.
    ///
    /// # Panics
    ///
    /// Panics if the recovered proof has no such node.
    pub fn recovered(&self, node: ProofNodeId) -> &ProofNode {
        self.result.node(node)
    }

    /// Adds a node to the recovered proof, and returns its id.
    ///
    /// It adds a node that a recovered node needs and the original proof does not have,
    /// such as a fact of the input.
    pub fn add(&mut self, node: ProofNode) -> ProofNodeId {
        self.result.push(node)
    }

    /// Returns a node of the original proof with its premises replaced by what they became.
    fn kept(&self, node: &ProofNode) -> ProofNode {
        let mut node = node.clone();
        if let Justification::Derived(instance) = &mut node.justification {
            for premise in &mut instance.premises {
                *premise = self.image(*premise);
            }
        }

        node
    }
}
