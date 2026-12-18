//! The response: the facts of every node with their entry ids and slice,
//! the written rules around its predicate, and its expansion.
//!
//! The nodes are a flat list for a shaped request, and a tree for an expanded one.

use std::{
    collections::{HashMap, HashSet},
    ops::ControlFlow,
};

use nemo_physical::{
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
};

use crate::{
    engine::{
        Engine,
        trace::{
            proof::Responder,
            query::{
                derivations::encoded,
                facts::FactPage,
                request::{Neighborhood, QueryTree, TreeNode, WrittenHead},
            },
        },
    },
    model::{Atom, Directive, Identifier, Literal, Statement},
    pipeline::StatementId,
    trace::query::{
        MetaInformation, NodeResponse, PageInfo, PredicateWithParameters, QueryRule, TableEntries,
        TableEntry, TreeChildren, TreeForTableResponse,
    },
};

/// The part of the response that both kinds of query return for one node.
struct NodeAnswer {
    /// The node's predicate.
    predicate: String,
    /// The node's facts.
    table_entries: TableEntries,
    /// The derivation time of its predicate.
    meta_information: MetaInformation,
    /// The rules reading its predicate.
    possible_rules_above: Vec<QueryRule>,
    /// The rules writing its predicate.
    possible_rules_below: Vec<QueryRule>,
}

/// The assembly of the answers of one query's nodes.
pub(super) struct ResponseAssembly<'a> {
    /// The queried engine.
    engine: &'a Engine,
    /// The query's tree.
    tree: &'a QueryTree,
    /// The requested slice of each node's facts, by node.
    pages: &'a [FactPage],
    /// Per predicate, the written rules around it.
    neighborhoods: &'a HashMap<String, Neighborhood>,
    /// The renderer of the facts' columns.
    responder: Responder<'a>,
}

impl<'a> ResponseAssembly<'a> {
    /// Prepares the assembly over a query's tree and the slices of its nodes' facts.
    pub(super) fn new(
        engine: &'a Engine,
        tree: &'a QueryTree,
        pages: &'a [FactPage],
        neighborhoods: &'a HashMap<String, Neighborhood>,
    ) -> Self {
        Self {
            engine,
            tree,
            pages,
            neighborhoods,
            responder: Responder::new(engine, HashMap::new()),
        }
    }

    /// Returns the nodes in a flat list, parents before children.
    pub(super) fn flat(&self) -> Vec<NodeResponse> {
        let mut nodes = Vec::new();
        let mut stack = vec![0usize];
        while let Some(index) = stack.pop() {
            let node = &self.tree.nodes[index];
            let answer = self.answer(index);
            nodes.push(NodeResponse {
                address_in_tree: node.address.clone(),
                predicate: answer.predicate,
                table_entries: answer.table_entries,
                meta_information: answer.meta_information,
                possible_rules_above: answer.possible_rules_above,
                possible_rules_below: answer.possible_rules_below,
            });
            stack.extend(node.children.iter().rev());
        }

        nodes
    }

    /// Returns the nodes as a tree, from the node at the given index.
    pub(super) fn tree(&self, index: usize) -> TreeForTableResponse {
        let node = &self.tree.nodes[index];
        let answer = self.answer(index);

        TreeForTableResponse {
            predicate: answer.predicate,
            table_entries: answer.table_entries,
            meta_information: answer.meta_information,
            possible_rules_above: answer.possible_rules_above,
            possible_rules_below: answer.possible_rules_below,
            child_information: node
                .expanded
                .map(|WrittenHead { statement, head }| TreeChildren {
                    rule: self.rule(statement, head),
                    children: node
                        .children
                        .iter()
                        .map(|&child| self.tree(child))
                        .collect(),
                }),
        }
    }

    /// Returns one node's answer: the slice of its facts,
    /// with their entry ids where the engine stores them, and the rules around its predicate.
    ///
    /// A listing has no rules around it, since no rule reads or writes it as a premise.
    fn answer(&self, index: usize) -> NodeAnswer {
        let node: &TreeNode = &self.tree.nodes[index];
        let page = &self.pages[index];
        let rows: Vec<Option<Vec<StorageValue>>> = page
            .facts
            .iter()
            .map(|fact| encoded(self.engine, fact))
            .collect();
        let ids = self.entry_ids(&node.predicate, rows.iter().flatten());
        let entries: Vec<TableEntry> = page
            .facts
            .iter()
            .zip(&rows)
            .map(|(fact, row)| TableEntry {
                entry_id: row.as_ref().and_then(|row| ids.get(row).copied()),
                term_tuple: fact.iter().map(|cell| self.responder.cell(cell)).collect(),
            })
            .collect();
        let (above, below, nanos) = match self.neighborhoods.get(&node.predicate) {
            Some(neighborhood) if !node.listing => (
                self.rules_above(&neighborhood.above),
                self.rules_below(&neighborhood.below),
                self.engine.derivation_time(&node.predicate),
            ),
            _ => (Vec::new(), Vec::new(), 0),
        };

        NodeAnswer {
            predicate: node.predicate.clone(),
            table_entries: TableEntries {
                pagination: PageInfo {
                    start: page.start,
                    more_entries_exist: page.more,
                },
                entries,
            },
            meta_information: MetaInformation {
                execution_time: nanos / 1_000_000,
            },
            possible_rules_above: above,
            possible_rules_below: below,
        }
    }

    /// Returns the rules that read a predicate, once with each of their head atoms.
    fn rules_above(&self, statements: &[StatementId]) -> Vec<QueryRule> {
        let mut seen = HashSet::new();

        statements
            .iter()
            .filter(|&&statement| seen.insert(statement))
            .flat_map(|&statement| {
                let heads = match self.engine.pipeline().statement(statement) {
                    Statement::Rule(rule) => rule.head.len(),
                    _ => 1,
                };
                (0..heads).map(move |head| self.rule(statement, head))
            })
            .collect()
    }

    /// Returns the rules that write a predicate, once with each head atom that writes it.
    fn rules_below(&self, writers: &[WrittenHead]) -> Vec<QueryRule> {
        let mut seen = HashSet::new();

        writers
            .iter()
            .filter(|&&writer| seen.insert(writer))
            .map(|&WrittenHead { statement, head }| self.rule(statement, head))
            .collect()
    }

    /// Returns a written rule with one of its head atoms.
    ///
    /// The rule is a rule statement or a bound import.
    /// A bound import's predicate is its head, and its binding atoms are its body.
    fn rule(&self, statement: StatementId, head: usize) -> QueryRule {
        let written = self.engine.pipeline().statement(statement);
        let (relevant, body) = match written {
            Statement::Rule(rule) => (
                self.atom(&rule.head[head], ""),
                rule.body
                    .iter()
                    .filter_map(|literal| match literal {
                        Literal::Positive(atom) => Some(self.atom(atom, "")),
                        Literal::Negative(atom) => Some(self.atom(atom, "~")),
                        _ => None,
                    })
                    .collect(),
            ),
            Statement::Directive(Directive::Import(import)) => (
                PredicateWithParameters {
                    name: self.name(&import.predicate),
                    parameters: import
                        .variables
                        .iter()
                        .map(|variable| format!("?{variable}"))
                        .collect(),
                },
                import
                    .bindings
                    .iter()
                    .map(|atom| self.atom(atom, ""))
                    .collect(),
            ),
            _ => unreachable!("neighborhoods hold rules and bound imports"),
        };

        QueryRule {
            id: self
                .engine
                .loaded
                .as_ref()
                .and_then(|loaded| loaded.pipeline.written_index(statement))
                .expect("neighborhoods name written statements"),
            relevant_head_predicate: relevant,
            relevant_head_predicate_index: head,
            body_predicates: body,
            string_representation: written.to_string(),
        }
    }

    /// Returns a written atom, with its predicate's resolved name after `prefix`,
    /// and its terms as written, in declaration order.
    fn atom(&self, atom: &Atom, prefix: &str) -> PredicateWithParameters {
        PredicateWithParameters {
            name: format!("{prefix}{}", self.name(&atom.predicate)),
            parameters: self
                .engine
                .translation
                .positional(atom)
                .iter()
                .map(ToString::to_string)
                .collect(),
        }
    }

    /// Returns the resolved name of a predicate.
    fn name(&self, predicate: &Identifier) -> String {
        self.engine.translation.resolved_name(predicate)
    }

    /// Returns the entry ids of the given rows of a predicate,
    /// which are their positions among the rows of the predicate's table, found in one walk.
    ///
    /// A row has none if the facts of the predicate have no entry ids
    /// (see [entry_id_table](Engine::entry_id_table)), or if the table does not have the row.
    fn entry_ids<'r>(
        &self,
        predicate: &str,
        rows: impl Iterator<Item = &'r Vec<StorageValue>>,
    ) -> HashMap<Vec<StorageValue>, usize> {
        let Some(registered) = self.engine.entry_id_table(predicate) else {
            return HashMap::new();
        };
        let table: TableId = registered.table;
        let now = Revision(self.engine.run.step.max(1));
        let identity = &ColumnOrder::identity(registered.width);
        let mut ids: HashMap<Vec<StorageValue>, usize> = HashMap::new();
        let wanted: HashSet<&[StorageValue]> = rows.map(Vec::as_slice).collect();
        if wanted.is_empty() {
            return HashMap::new();
        }
        let mut position = 0usize;
        let mut remaining = wanted.len();
        self.engine
            .stores
            .manager
            .for_each_row_from(table, Revision(0)..now, identity, 0, |row| {
                if remaining > 0 && wanted.contains(row) {
                    ids.entry(row.to_vec()).or_insert(position);
                    remaining -= 1;
                }

                position += 1;
                if remaining == 0 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            });
        ids
    }
}
