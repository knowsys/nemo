//! The request: the query's tree, validated against the written program.
//!
//! Each node has facts of one predicate of the written program.
//! A node may be expanded by a written rule and one of the rule's heads.
//! An expanded node has one child per positive body literal of the rule, in body order,
//! followed by one *listing* per negated literal, which lists facts of the negated predicate.
//! A node may select facts, by their terms or by their entry ids, and may ask for a slice of
//! its facts.

use std::{collections::HashMap, ops::ControlFlow};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, Revision, TableId},
    storage::StorageValue,
};

use crate::{
    diagnostics::{EngineError, TraceError},
    engine::Engine,
    model::{Atom, Directive, Literal, Rule, Statement, Term, TermKind, VariableKind, Walk},
    pipeline::StatementId,
    trace::query::{EntriesQuery, EntryQuery, Pagination, QueryChildren, QueryNode},
};

/// One head of a written statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct WrittenHead {
    /// The statement, a rule or a bound import.
    pub(super) statement: StatementId,
    /// The index of the head among the statement's heads.
    pub(super) head: usize,
}

/// One node of a query's tree.
#[derive(Debug)]
pub(super) struct TreeNode {
    /// The path of child indices from the root.
    pub(super) address: Vec<usize>,
    /// The node's predicate, by resolved name.
    pub(super) predicate: String,
    /// The predicate's number of columns.
    pub(super) arity: usize,
    /// The facts that the request selects, as rows encoded by the engine's dictionary,
    /// or `None` if it selects none, and the node may have any fact of its predicate.
    pub(super) selection: Option<Vec<Vec<StorageValue>>>,
    /// The requested slice.
    pub(super) page: Option<Pagination>,
    /// The written rule that expands the node, and the head that derives its facts.
    pub(super) expanded: Option<WrittenHead>,
    /// The children, one per positive literal of the expanding rule,
    /// then one listing per negated literal.
    pub(super) children: Vec<usize>,
    /// Whether the node lists a negated literal's predicate.
    pub(super) listing: bool,
}

/// A query's tree over the written program.
#[derive(Debug, Default)]
pub(super) struct QueryTree {
    /// The nodes, the root first.
    pub(super) nodes: Vec<TreeNode>,
}

/// The rules of the written program around one predicate.
#[derive(Debug, Default)]
pub(super) struct Neighborhood {
    /// The written rules and bound imports that read it, positively or negated.
    pub(super) above: Vec<StatementId>,
    /// The heads of the written rules and bound imports that write it.
    pub(super) below: Vec<WrittenHead>,
}

/// Returns, per predicate of the written program, by resolved name, the written rules around
/// it.
pub(super) fn neighborhoods(engine: &Engine) -> HashMap<String, Neighborhood> {
    let written = &engine
        .loaded
        .as_ref()
        .expect("a query checked for a program")
        .written;

    // Each mention: the predicate, and the head that writes it or the statement that reads it.
    let mut found: Vec<(String, Option<WrittenHead>, Option<StatementId>)> = Vec::new();
    for (statement, written_statement) in engine.pipeline.statements(written.revision()) {
        let (heads, body): (Vec<&Atom>, Vec<&Atom>) = match written_statement {
            Statement::Rule(rule) => (
                rule.head.iter().collect(),
                rule.body.iter().filter_map(Literal::atom).collect(),
            ),
            Statement::Directive(Directive::Import(import)) if import.is_bound() => {
                // The import's own predicate is written by its fetch.
                if let Some(name) = engine.translation.resolve(&import.predicate) {
                    found.push((name, Some(WrittenHead { statement, head: 0 }), None));
                }

                (Vec::new(), import.bindings.iter().collect())
            }
            _ => continue,
        };
        for (head, atom) in heads.into_iter().enumerate() {
            if let Some(name) = engine.translation.resolve(&atom.predicate) {
                found.push((name, Some(WrittenHead { statement, head }), None));
            }
        }
        for atom in body {
            if let Some(name) = engine.translation.resolve(&atom.predicate) {
                found.push((name, None, Some(statement)));
            }
        }
    }

    let mut result: HashMap<String, Neighborhood> = HashMap::new();
    for (name, below, above) in found {
        let entry = result.entry(name).or_default();
        if let Some(below) = below {
            entry.below.push(below);
        }
        if let Some(above) = above
            && entry.above.last() != Some(&above)
        {
            entry.above.push(above);
        }
    }

    result
}

impl QueryTree {
    /// Returns the tree of a request's root, without children.
    ///
    /// Fails for a predicate that the written program does not have,
    /// and for a selection that does not fit the predicate.
    pub(super) fn root(
        engine: &mut Engine,
        predicate: String,
        entries: Option<&EntriesQuery>,
    ) -> Result<Self, Diagnostic> {
        let Some(arity) = engine.arity_of(&predicate) else {
            return Err(EngineError::UnknownPredicate { predicate }.diagnostic());
        };

        let mut tree = QueryTree::default();
        tree.add(engine, Vec::new(), predicate, arity, entries, false)?;
        Ok(tree)
    }

    /// Adds a node with the selection and slice of `entries`, and returns its index.
    fn add(
        &mut self,
        engine: &mut Engine,
        address: Vec<usize>,
        predicate: String,
        arity: usize,
        entries: Option<&EntriesQuery>,
        listing: bool,
    ) -> Result<usize, Diagnostic> {
        let selection = select(engine, &predicate, arity, entries)?;
        self.nodes.push(TreeNode {
            address,
            predicate,
            arity,
            selection,
            page: entries.and_then(|entries| entries.pagination),
            expanded: None,
            children: Vec::new(),
            listing,
        });
        Ok(self.nodes.len() - 1)
    }

    /// Expands a node by the expansion that a request names, and its children by theirs.
    pub(super) fn shape(
        &mut self,
        engine: &mut Engine,
        node: usize,
        expansion: &QueryChildren,
    ) -> Result<(), Diagnostic> {
        let (statement, rule) = named_rule(engine, expansion.rule)?;
        check_head(engine, &self.nodes[node].predicate, &rule, expansion)?;
        check_kind(&rule)?;
        let positives = positive_literals(&rule).len();
        let atoms = positives + negated_literals(&rule).len();
        if expansion.children.len() > atoms {
            return Err(TraceError::BodyCount {
                rule: expansion.rule,
                atoms: atoms.into(),
                constrained: expansion.children.len().into(),
            }
            .diagnostic());
        }
        if expansion
            .children
            .iter()
            .skip(positives)
            .any(|child| child.child_information.is_some())
        {
            return Err(TraceError::NegatedExpansion.diagnostic());
        }

        let head = WrittenHead {
            statement,
            head: expansion.head_index,
        };
        let children = self.expand(engine, node, head, &rule, &expansion.children)?;
        for (child, request) in children.into_iter().zip(&expansion.children) {
            if let Some(expansion) = &request.child_information {
                self.shape(engine, child, expansion)?;
            }
        }

        Ok(())
    }

    /// Expands a node by a written rule and one of its heads, and returns its children:
    /// one per positive literal, then one listing per negated literal.
    ///
    /// Each child gets the selection and slice of the request's node at its position,
    /// and is unconstrained if `requested` has no node there.
    pub(super) fn expand(
        &mut self,
        engine: &mut Engine,
        node: usize,
        head: WrittenHead,
        rule: &Rule,
        requested: &[QueryNode],
    ) -> Result<Vec<usize>, Diagnostic> {
        let literals: Vec<(&Atom, bool)> = positive_literals(rule)
            .into_iter()
            .map(|position| {
                let Literal::Positive(atom) = &rule.body[position] else {
                    unreachable!("the position is a positive literal")
                };
                (atom, false)
            })
            .chain(negated_literals(rule).into_iter().map(|atom| (atom, true)))
            .collect();

        let mut children = Vec::with_capacity(literals.len());
        for (ordinal, (atom, listing)) in literals.into_iter().enumerate() {
            let predicate = engine
                .translation
                .resolve(&atom.predicate)
                .unwrap_or_else(|| atom.predicate.to_string());
            let arity = engine.translation.positional(atom).len();
            let entries = requested
                .get(ordinal)
                .and_then(|request| request.table_entries.as_ref());
            let mut address = self.nodes[node].address.clone();
            address.push(ordinal);
            children.push(self.add(engine, address, predicate, arity, entries, listing)?);
        }

        self.nodes[node].expanded = Some(head);
        self.nodes[node].children = children.clone();
        Ok(children)
    }
}

/// Returns the written rule that an expansion names by its statement id.
///
/// Fails for an id that names no rule, and for the fetch rule of a bound import.
pub(super) fn named_rule(engine: &Engine, id: usize) -> Result<(StatementId, Rule), Diagnostic> {
    let unknown = || TraceError::UnknownRule { rule: id }.diagnostic();
    let written = &engine
        .loaded
        .as_ref()
        .expect("a query checked for a program")
        .written;
    let statement = written.statement(id).ok_or_else(unknown)?;
    match engine.pipeline.statement(statement) {
        Statement::Rule(rule) => Ok((statement, rule.clone())),
        Statement::Directive(Directive::Import(import)) if import.is_bound() => {
            Err(TraceError::QueryFetchRule.diagnostic())
        }
        _ => Err(unknown()),
    }
}

/// Checks that an expansion's head exists and writes the node's predicate.
fn check_head(
    engine: &Engine,
    predicate: &str,
    rule: &Rule,
    expansion: &QueryChildren,
) -> Result<(), Diagnostic> {
    let Some(head) = rule.head.get(expansion.head_index) else {
        return Err(TraceError::UnknownHead {
            rule: expansion.rule,
            head: expansion.head_index,
        }
        .diagnostic());
    };
    if engine.translation.resolve(&head.predicate).as_deref() != Some(predicate) {
        return Err(TraceError::HeadPredicateMismatch {
            rule: expansion.rule,
            head: expansion.head_index,
        }
        .diagnostic());
    }

    Ok(())
}

/// Checks that the query protocol can describe a rule,
/// which fails for a rule with an aggregate or an existential variable in a head.
pub(super) fn check_kind(rule: &Rule) -> Result<(), Diagnostic> {
    let mut described = true;
    for atom in &rule.head {
        for term in &atom.terms {
            term.walk(&mut |term: &Term| match &term.kind {
                TermKind::Aggregate(_) => described = false,
                TermKind::Variable(variable) if variable.kind == VariableKind::Existential => {
                    described = false;
                }
                _ => {}
            });
        }
    }

    if described {
        Ok(())
    } else {
        Err(TraceError::QueryHeadKind.diagnostic())
    }
}

/// Returns the positions of a rule's positive literals.
pub(super) fn positive_literals(rule: &Rule) -> Vec<usize> {
    rule.body
        .iter()
        .enumerate()
        .filter(|(_, literal)| matches!(literal, Literal::Positive(_)))
        .map(|(position, _)| position)
        .collect()
}

/// Returns the atoms of a rule's negated literals, in body order.
pub(super) fn negated_literals(rule: &Rule) -> Vec<&Atom> {
    rule.body
        .iter()
        .filter_map(|literal| match literal {
            Literal::Negative(atom) => Some(atom),
            _ => None,
        })
        .collect()
}

/// Returns the rows that a node's request selects, encoded by the engine's dictionary,
/// or `None` if it selects none.
///
/// A selection by terms gets the checks that a fact of the program gets.
/// A selection by entry id picks the fact at that position of the predicate's stored order,
/// which needs the predicate to be stored whole.
fn select(
    engine: &mut Engine,
    predicate: &str,
    arity: usize,
    entries: Option<&EntriesQuery>,
) -> Result<Option<Vec<Vec<StorageValue>>>, Diagnostic> {
    let queries = entries.map_or(&[][..], |entries| entries.queries.as_slice());
    if queries.is_empty() {
        return Ok(None);
    }

    let mut rows = Vec::with_capacity(queries.len());
    for query in queries {
        match query {
            EntryQuery::Terms(text) => {
                let terms = selection_terms(text)?;
                if terms.len() != arity {
                    return Err(TraceError::SelectorArity {
                        predicate: predicate.to_owned(),
                        terms: terms.len().into(),
                        arity: arity.into(),
                    }
                    .diagnostic());
                }

                let values = engine.ground_selection(predicate, terms)?;
                let row: Option<Vec<StorageValue>> = values
                    .iter()
                    .map(|value| engine.stores.dictionary.encode(value.as_ref()))
                    .collect();
                rows.extend(row);
            }
            EntryQuery::Entry(id) => {
                let Some(registered) = engine.entry_id_table(predicate) else {
                    return Err(TraceError::UnstoredEntries {
                        predicate: predicate.to_owned(),
                    }
                    .diagnostic());
                };
                let row = row_at(engine, registered.table, *id).ok_or_else(|| {
                    TraceError::UnknownEntry {
                        predicate: predicate.to_owned(),
                        id: *id,
                    }
                    .diagnostic()
                })?;
                rows.push(row);
            }
        }
    }

    Ok(Some(rows))
}

/// Returns the stored row at position `id` of a table's rows in their own column order,
/// which is the order that entry ids count in.
fn row_at(engine: &mut Engine, table: TableId, id: usize) -> Option<Vec<StorageValue>> {
    let manager = &mut engine.stores.manager;
    let identity = ColumnOrder::identity(manager.arity(table));
    let range = Revision(0)..Revision(engine.run.step.max(1));
    manager.ensure_order(table, range.clone(), &identity);
    let mut found = None;
    manager.for_each_row_from(table, range, &identity, id, |row| {
        found = Some(row.to_vec());
        ControlFlow::Break(())
    });
    found
}

/// Parses the terms of a selection, which are written as the terms of an atom,
/// such as `a, "b", 3`.
///
/// Fails for text that does not parse, and for named terms.
fn selection_terms(text: &str) -> Result<Vec<Term>, Diagnostic> {
    let refusal = |reason: String| {
        TraceError::NotTerms {
            text: text.to_owned(),
            reason,
        }
        .diagnostic()
    };
    let atom = Atom::parse(&format!("p({text})"))
        .map_err(|problem| refusal(problem.message().to_owned()))?;
    if atom.labels.is_some() {
        return Err(refusal(String::from("a selection cannot name columns")));
    }

    Ok(atom.terms)
}
