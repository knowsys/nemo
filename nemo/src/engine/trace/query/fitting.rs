//! The answer to a shaped request: the facts whose derivations fit the request's tree.
//!
//! A fact fits a node if the node's selection has it,
//! and, for an expanded node, if the node's rule derived the fact through the node's head atom
//! from premises that fit the node's children.
//! A fact of a head atom with an aggregate fits if the premises of one match of its group fit.
//! The root has the stored facts of its predicate that fit it,
//! and a child has the premises by which the facts of its parent fit.
//! A node that lists a negated literal's predicate has the stored facts of that predicate,
//! and constrains no other node.

use std::{
    collections::{HashMap, HashSet},
    rc::Rc,
};

use nemo_physical::{diagnostics::Diagnostic, management::TableId, storage::StorageValue};

use crate::{
    engine::{
        Engine,
        trace::query::{
            MAX_TRACED,
            derivations::{Derivations, ProvenFact},
            facts::{NodeFacts, StoredFacts},
            page,
            request::QueryTree,
        },
    },
    pipeline::CellContent,
};

/// The number of facts that are traced together.
const BATCH: usize = 32;

/// How a fact fits a node.
#[derive(Debug, Clone)]
struct Fit {
    /// The fact once for each of its derivations that fits an expanded node.
    derivations: Rc<[ProvenFact]>,
    /// Whether derivations of the fact were left out or are undecided,
    /// which may fit the node as well.
    cut: bool,
}

/// Whether a fact fits a node.
#[derive(Debug, Clone)]
enum FitOutcome {
    /// The fact fits.
    Fits(Fit),
    /// The fact does not fit, whichever of its matches are traced.
    Differs,
    /// The fact fits by none of the derivations that were traced,
    /// and other derivations of it or of a premise were left out.
    Undecided,
}

/// A fact at a node of the tree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct NodeFact {
    /// The node's index in the tree.
    node: usize,
    /// The fact.
    fact: ProvenFact,
}

/// The fitting of derivations to the tree of one request.
struct TreeFitting<'t> {
    /// The request's tree.
    tree: &'t QueryTree,
    /// The derivations traced so far.
    derivations: Derivations,
    /// Whether each traced fact fits a node, by the node and the fact.
    fits: HashMap<NodeFact, FitOutcome>,
    /// The facts of each node.
    facts: Vec<NodeFacts>,
    /// The facts that were added to a node together with their premises.
    added: HashSet<NodeFact>,
}

/// Returns the facts of each node of a tree, by node.
///
/// The result is `None` for a root that is not expanded and for a node that lists a negated
/// literal's predicate: the facts of both are the stored ones of their predicates.
pub(super) fn fitting_facts(
    engine: &mut Engine,
    tree: &QueryTree,
) -> Result<Vec<Option<NodeFacts>>, Diagnostic> {
    if tree.nodes[0].expanded.is_none() {
        return Ok(vec![None]);
    }

    let facts = facts_of_expanded_tree(engine, tree)?;
    let facts = facts
        .into_iter()
        .zip(&tree.nodes)
        .map(|(facts, node)| (!node.listing).then_some(facts));
    Ok(facts.collect())
}

/// Returns the facts of each node of a tree whose root is expanded.
///
/// The root's facts are traced in the order in which they are stored,
/// until every slice that the request asks for is full,
/// and at most [MAX_TRACED] of them beyond the start of the root's slice.
fn facts_of_expanded_tree(
    engine: &mut Engine,
    tree: &QueryTree,
) -> Result<Vec<NodeFacts>, Diagnostic> {
    let mut fitting = TreeFitting {
        tree,
        derivations: Derivations::default(),
        fits: HashMap::new(),
        facts: tree.nodes.iter().map(|_| NodeFacts::default()).collect(),
        added: HashSet::new(),
    };
    let root = &tree.nodes[0];
    let Some(stored) = StoredFacts::of(engine, &root.predicate) else {
        return Ok(fitting.facts);
    };

    let selected = root
        .selection
        .as_ref()
        .map(|selection| stored.selected(engine, selection));
    let rows = |engine: &Engine, start: usize, count: usize| -> Vec<Vec<StorageValue>> {
        match &selected {
            Some(rows) => rows.iter().skip(start).take(count).cloned().collect(),
            None => stored.rows(engine, start, count),
        }
    };

    let bound = MAX_TRACED.saturating_add(page(tree, 0).start);
    let mut traced = 0;
    loop {
        if traced >= bound || fitting.is_full() {
            if !rows(engine, traced, 1).is_empty() {
                fitting.facts.iter_mut().for_each(NodeFacts::cut);
            }
            break;
        }

        let rows = rows(engine, traced, BATCH.min(bound - traced));
        if rows.is_empty() {
            break;
        }
        traced += rows.len();
        fitting.add_fitting(engine, stored.table(), &rows)?;
    }

    // A child comes after its parent among the nodes.
    let mut facts = fitting.facts;
    for node in 0..facts.len() {
        if facts[node].is_cut() {
            for &child in &tree.nodes[node].children {
                facts[child].cut();
            }
        }
    }

    Ok(facts)
}

impl TreeFitting<'_> {
    /// Returns whether the nodes have the facts that the request asks for:
    /// the root has a fact beyond the end of its slice,
    /// and so has every other node whose slice starts after its first fact,
    /// unless it lists a negated literal's predicate.
    fn is_full(&self) -> bool {
        self.facts.iter().enumerate().all(|(node, facts)| {
            let page = page(self.tree, node);
            let asked = node == 0 || page.start > 0 && !self.tree.nodes[node].listing;

            !asked || facts.exceeds(page)
        })
    }

    /// Traces rows of the root's table, and adds those whose derivations fit the tree,
    /// in the order of the rows.
    ///
    /// A fact that is [undecided](FitOutcome::Undecided) is not added,
    /// and the root says that more facts exist.
    /// So does the root for a row that has no proof.
    fn add_fitting(
        &mut self,
        engine: &mut Engine,
        table: TableId,
        rows: &[Vec<StorageValue>],
    ) -> Result<(), Diagnostic> {
        for fact in self.derivations.trace(engine, table, rows)? {
            let Some(fact) = fact else {
                self.facts[0].cut();
                continue;
            };
            match self.fit(engine, 0, fact)? {
                FitOutcome::Fits(_) => self.add(engine, fact),
                FitOutcome::Differs => {}
                FitOutcome::Undecided => self.facts[0].cut(),
            }
        }

        Ok(())
    }

    /// Returns whether a fact fits a node.
    fn fit(
        &mut self,
        engine: &mut Engine,
        node: usize,
        fact: ProvenFact,
    ) -> Result<FitOutcome, Diagnostic> {
        let at_node = NodeFact { node, fact };
        if let Some(known) = self.fits.get(&at_node) {
            return Ok(known.clone());
        }

        let outcome = if self.is_selected(engine, node, fact) {
            self.fitting_derivations(engine, node, fact)?
        } else {
            FitOutcome::Differs
        };
        self.fits.insert(at_node, outcome.clone());

        Ok(outcome)
    }

    /// Returns whether a fact of a node's selection fits the node:
    /// whether the node is not expanded,
    /// or the node's rule derived the fact through the node's head atom,
    /// by derivations whose premises fit the node's children.
    fn fitting_derivations(
        &mut self,
        engine: &mut Engine,
        node: usize,
        fact: ProvenFact,
    ) -> Result<FitOutcome, Diagnostic> {
        let Some(head) = self.tree.nodes[node].expanded else {
            return Ok(FitOutcome::Fits(Fit {
                derivations: Rc::new([]),
                cut: false,
            }));
        };
        if !self.derivations.is_derived_by(engine, fact, head) {
            return Ok(FitOutcome::Differs);
        }

        let fact_derivations = self.derivations.of(engine, fact, head)?;
        let mut derivations = Vec::new();
        let mut cut = fact_derivations.cut;
        for derivation in fact_derivations.per_derivation {
            match self.derivation_fits(engine, node, derivation)? {
                FitOutcome::Fits(_) => derivations.push(derivation),
                FitOutcome::Differs => {}
                FitOutcome::Undecided => cut = true,
            }
        }

        Ok(if !derivations.is_empty() {
            FitOutcome::Fits(Fit {
                derivations: derivations.into(),
                cut,
            })
        } else if cut {
            FitOutcome::Undecided
        } else {
            FitOutcome::Differs
        })
    }

    /// Returns whether a derivation fits a node:
    /// whether each of its premises fits the node's child at its position.
    ///
    /// It does not fit if one premise does not, also if another premise is undecided.
    fn derivation_fits(
        &mut self,
        engine: &mut Engine,
        node: usize,
        derivation: ProvenFact,
    ) -> Result<FitOutcome, Diagnostic> {
        let tree = self.tree;
        let mut undecided = false;
        for (position, &child) in tree.premise_children(node).iter().enumerate() {
            let Some(premise) = self.derivations.premise(derivation, position) else {
                return Ok(FitOutcome::Differs);
            };
            match self.fit(engine, child, premise)? {
                FitOutcome::Fits(_) => {}
                FitOutcome::Differs => return Ok(FitOutcome::Differs),
                FitOutcome::Undecided => undecided = true,
            }
        }

        Ok(if undecided {
            FitOutcome::Undecided
        } else {
            FitOutcome::Fits(Fit {
                derivations: Rc::from([derivation]),
                cut: false,
            })
        })
    }

    /// Returns whether a node's selection has a fact, which it does if there is no selection.
    ///
    /// A fact with a column whose value the run never had is in no selection.
    fn is_selected(&self, engine: &Engine, node: usize, fact: ProvenFact) -> bool {
        let Some(selection) = &self.tree.nodes[node].selection else {
            return true;
        };
        let cells = self.derivations.cells(engine, fact);

        selection.iter().any(|selected| {
            selected.iter().zip(&cells).all(|(selected, cell)| {
                matches!(cell.content(), CellContent::Value(value) if value == selected)
            })
        })
    }

    /// Adds a fact that fits the root to the root's facts,
    /// and its premises to those of the nodes below.
    fn add(&mut self, engine: &Engine, root: ProvenFact) {
        let mut pending = vec![NodeFact {
            node: 0,
            fact: root,
        }];
        while let Some(at_node) = pending.pop() {
            if !self.added.insert(at_node) {
                continue;
            }
            let NodeFact { node, fact } = at_node;

            let cells = self.derivations.cells(engine, fact);
            self.facts[node].add(cells);

            let Some(FitOutcome::Fits(fit)) = self.fits.get(&at_node) else {
                unreachable!("a fact is added after it was found to fit")
            };
            // `pending` gives out the entry that was added last,
            // so the derivations are added in reverse.
            for &derivation in fit.derivations.iter().rev() {
                for (position, &child) in self.tree.premise_children(node).iter().enumerate() {
                    if fit.cut {
                        self.facts[child].cut();
                    }
                    let premise = self.derivations.premise(derivation, position);
                    pending.extend(premise.map(|fact| NodeFact { node: child, fact }));
                }
            }
        }
    }
}
