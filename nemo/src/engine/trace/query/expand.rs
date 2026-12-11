//! Server-side expansion of a `treeForTable` request.
//!
//! The tree grows level by level from the root.
//! A node is expanded by the first written rule that derives all of its facts,
//! the rule's premises become its children,
//! and a child's facts are those that take part in deriving the node's facts.
//! Each level is one query program.
//! It gets the facts of the level's nodes as input, each tagged with its node,
//! and computes, for each rule that writes the predicate of some of these nodes,
//! which of each node's facts the rule derives, and from which premises.
//! The growth stops at a node without facts, at a node that no rule covers,
//! and at the bounds on depth and size.
//!
//! Since a node's rule derives all of its facts, the facts that the growth finds for the
//! nodes are those that the grown tree, answered as a shaped request, gives them.

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, storage::StorageValue, value::DataValue};

use crate::{
    engine::{
        Engine,
        staging::{QueryProgram, ReadRequest, Reading},
        trace::query::{
            MAX_DEPTH, MAX_NODES,
            program::{Constraint, ProgramWriter, tree_program},
            request::{Neighborhood, QueryTree, WrittenHead, check_kind, positive_literals},
        },
    },
    model::{Identifier, Rule, Statement},
};

/// The rows of a set of facts, in the order of their encoded values.
pub(super) type Rows = Vec<Vec<StorageValue>>;

/// A rule that may expand the nodes of a level over one predicate,
/// and where the level's readings have what the rule derives.
struct Candidate {
    /// The level's nodes over the predicate.
    nodes: Vec<usize>,
    /// The rule's head that writes the predicate.
    head: WrittenHead,
    /// The rule.
    rule: Rule,
    /// The position among the readings of the tagged facts of the nodes that the rule derives,
    /// followed by the tagged facts of each premise.
    readings: usize,
}

/// Grows a tree that has its root only, as far as rules cover its nodes,
/// and returns the facts that the growth found for each node,
/// or `None` for a listing, whose facts it does not compute.
///
/// `neighborhoods` gives the rules that write each predicate.
pub(super) fn grow(
    engine: &mut Engine,
    tree: &mut QueryTree,
    neighborhoods: &HashMap<String, Neighborhood>,
) -> Result<Vec<Option<Rows>>, Diagnostic> {
    let written = tree_program(engine, tree);
    let root_read = ReadRequest {
        predicate: name(&written.facts[0]),
        reading: Reading::All,
    };
    let mut root = engine.run_query_program(written.program, &[root_read])?;
    let mut found: Vec<Option<Rows>> = vec![Some(std::mem::take(&mut root[0].rows))];
    let mut level: Vec<usize> = vec![0];

    for _ in 0..MAX_DEPTH {
        level.retain(|&node| found[node].as_ref().is_some_and(|rows| !rows.is_empty()));
        if level.is_empty() || tree.nodes.len() >= MAX_NODES {
            break;
        }

        let tags: Vec<StorageValue> = level.iter().map(|&node| tag(engine, node)).collect();
        let LevelProgram {
            program,
            reads,
            candidates,
        } = level_program(engine, tree, &level, &tags, &found, neighborhoods);
        if candidates.is_empty() {
            break;
        }
        let readings = engine.run_query_program(program, &reads)?;
        let by_tag: HashMap<StorageValue, usize> =
            tags.iter().copied().zip(level.iter().copied()).collect();
        let split = |rows: &Rows| -> HashMap<usize, Rows> {
            let mut split: HashMap<usize, Rows> = HashMap::new();
            for row in rows {
                let node = by_tag[&row[0]];
                split.entry(node).or_default().push(row[1..].to_vec());
            }
            split
        };

        let mut next = Vec::new();
        for &node in &level {
            if tree.nodes.len() >= MAX_NODES {
                break;
            }
            let total = found[node].as_ref().map_or(0, Vec::len);
            let chosen = candidates.iter().find(|candidate| {
                candidate.nodes.contains(&node)
                    && split(&readings[candidate.readings].rows)
                        .get(&node)
                        .map_or(0, Vec::len)
                        == total
            });
            let Some(candidate) = chosen else {
                continue;
            };

            let children = tree.expand(engine, node, candidate.head, &candidate.rule, &[])?;
            found.resize(tree.nodes.len(), None);
            let premises = children
                .into_iter()
                .filter(|&child| !tree.nodes[child].listing)
                .enumerate();
            for (premise, child) in premises {
                let rows = split(&readings[candidate.readings + 1 + premise].rows)
                    .remove(&node)
                    .unwrap_or_default();
                found[child] = Some(rows);
                next.push(child);
            }
        }

        level = next;
    }

    found.resize(tree.nodes.len(), None);
    Ok(found)
}

/// Returns the value that tags the facts of a node in a level's program.
fn tag(engine: &mut Engine, node: usize) -> StorageValue {
    let value = DataValue::integer(i64::try_from(node).expect("node counts stay below i64"));
    engine
        .stores
        .dictionary
        .encode(value.as_ref())
        .expect("an integer is encoded")
}

/// The program of one level of growth, what to read of it,
/// and the candidate rules in the order in which they are tried.
struct LevelProgram {
    /// The program.
    program: QueryProgram,
    /// What to read of the program: for each candidate, the tagged facts of the nodes that it
    /// derives, followed by the tagged facts of each of its premises.
    reads: Vec<ReadRequest>,
    /// The candidate rules.
    candidates: Vec<Candidate>,
}

/// Returns the program of one level of growth, what to read of it,
/// and the candidate rules in the order in which they are tried.
///
/// `tags` holds the tag of each of the level's nodes, `found` the nodes' facts,
/// and `neighborhoods` the rules that write each predicate.
fn level_program(
    engine: &Engine,
    tree: &QueryTree,
    level: &[usize],
    tags: &[StorageValue],
    found: &[Option<Rows>],
    neighborhoods: &HashMap<String, Neighborhood>,
) -> LevelProgram {
    // The level's nodes, by predicate, in the order of their first node.
    let mut predicates: Vec<(&str, Vec<usize>)> = Vec::new();
    for &node in level {
        let predicate = tree.nodes[node].predicate.as_str();
        match predicates.iter_mut().find(|(name, _)| *name == predicate) {
            Some((_, nodes)) => nodes.push(node),
            None => predicates.push((predicate, vec![node])),
        }
    }

    let mut writer = ProgramWriter::new(engine);
    let mut reads = Vec::new();
    let mut candidates = Vec::new();
    for (predicate, nodes) in predicates {
        let mut rows = Vec::new();
        for &node in &nodes {
            let position = level
                .iter()
                .position(|&other| other == node)
                .expect("the node is of the level");
            for row in found[node].iter().flatten() {
                let mut tagged = vec![tags[position]];
                tagged.extend(row.iter().copied());
                rows.push(tagged);
            }
        }
        let arity = tree.nodes[nodes[0]].arity;
        let facts = writer.input("level", arity + 1, rows);

        let writers = neighborhoods
            .get(predicate)
            .map_or(&[][..], |neighborhood| neighborhood.below.as_slice());
        for &head in writers {
            let Statement::Rule(rule) = engine.pipeline().statement(head.statement) else {
                continue;
            };
            if check_kind(rule).is_err() {
                continue;
            }

            let sources: Vec<Identifier> = positive_literals(rule)
                .into_iter()
                .map(|atom| writer.source(&engine.translation.resolved_name(&atom.predicate)))
                .collect();
            let instances = writer.instances(
                rule,
                head.head,
                &sources,
                Some(Constraint::Tagged(facts.clone())),
            );
            let covered = writer.heads(&instances, "covered");
            writer.output(&covered);
            candidates.push(Candidate {
                nodes: nodes.clone(),
                head,
                rule: rule.clone(),
                readings: reads.len(),
            });
            reads.push(ReadRequest {
                predicate: name(&covered),
                reading: Reading::All,
            });
            for premise in 0..sources.len() {
                let facts = writer.premises(&instances, premise, None, "premise");
                writer.output(&facts);
                reads.push(ReadRequest {
                    predicate: name(&facts),
                    reading: Reading::All,
                });
            }
        }
    }

    LevelProgram {
        program: writer.finish(),
        reads,
        candidates,
    }
}

/// Returns the name of a predicate of a query program.
pub(super) fn name(predicate: &Identifier) -> String {
    match predicate {
        Identifier::Iri(name) => name.clone(),
        other => other.to_string(),
    }
}
