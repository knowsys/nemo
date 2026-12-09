//! Stratification: grouping rules into strata, so that every predicate that a stratum negates
//! or aggregates over is complete before the stratum is evaluated.
//!
//! The dependency graph has one node per rule,
//! and an edge from each rule that derives a predicate to each rule whose body reads it.
//! An edge is *negative* if the reading rule negates the predicate or has an aggregate head.
//! The strongly connected components of the graph are the strata.
//! A negative edge inside a component means that a predicate is negated or aggregated within
//! its own recursion, and the program is not stratified.

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, management::TableId};

use crate::{
    diagnostics::TranslationError,
    engine::compile::compiled::{CompiledRule, RuleSource},
};

/// Returns the strata of the compiled rules, as lists of rule indices in dependency order.
///
/// Strata that do not depend on each other are ordered by their smallest rule index.
/// Fails for a program that is not stratified, with one problem for each recursion that a
/// rule negates or aggregates over, in the order of the first such rule of each.
/// The problem has a label on every such rule of the recursion,
/// at the rule's position in `sources`, which has one entry per rule.
pub(crate) fn stratify(
    rules: &[CompiledRule],
    sources: &[RuleSource],
) -> Result<Vec<Vec<usize>>, Vec<Diagnostic>> {
    let count = rules.len();
    if count == 0 {
        return Ok(Vec::new());
    }

    let derived_by = derived_by(rules);
    let edges = edges(rules, &derived_by);
    let components = condense(&edges);

    // A negative edge within one component negates or aggregates through recursion.
    let mut component_of = vec![0usize; count];
    for (index, component) in components.iter().enumerate() {
        for &rule in component {
            component_of[rule] = index;
        }
    }

    // What each rule that reads its own component through a negative edge does there.
    let mut reads_own_recursion: Vec<Option<&str>> = vec![None; count];
    for (producer, targets) in edges.iter().enumerate() {
        for &(consumer, negative) in targets {
            if !negative
                || component_of[producer] != component_of[consumer]
                || reads_own_recursion[consumer].is_some()
            {
                continue;
            }

            let negates = rules[consumer].negated.iter().any(|atom| {
                derived_by
                    .get(&atom.table)
                    .is_some_and(|producers| producers.contains(&producer))
            });
            reads_own_recursion[consumer] = Some(if negates {
                "this rule negates a predicate that depends on what the rule derives"
            } else {
                "this rule aggregates facts that depend on what the rule derives"
            });
        }
    }

    // One problem per component, which the rules reach in rule order.
    let mut problems: Vec<Option<Diagnostic>> = vec![None; components.len()];
    let mut reported = Vec::new();
    for (rule, label) in reads_own_recursion.into_iter().enumerate() {
        let Some(label) = label else {
            continue;
        };

        let component = component_of[rule];
        let problem = problems[component].take().unwrap_or_else(|| {
            reported.push(component);
            TranslationError::Unstratified.diagnostic()
        });
        problems[component] = Some(match sources[rule].span {
            Some(span) => problem.with_label(span, label),
            None => problem.with_note(label.replacen("this rule", "a rule", 1)),
        });
    }
    if reported.is_empty() {
        return Ok(components);
    }

    Err(reported
        .into_iter()
        .filter_map(|component| problems[component].take())
        .collect())
}

/// Returns the rules that derive each predicate,
/// through ordinary heads, aggregate heads or existential insert atoms.
fn derived_by(rules: &[CompiledRule]) -> HashMap<TableId, Vec<usize>> {
    let mut derived_by: HashMap<TableId, Vec<usize>> = HashMap::new();
    for (index, rule) in rules.iter().enumerate() {
        for head in &rule.heads {
            derived_by.entry(head.table).or_default().push(index);
        }

        if let Some(aggregate) = &rule.aggregate {
            derived_by.entry(aggregate.table).or_default().push(index);
        }
        if let Some(existential) = &rule.existential {
            for insert in &existential.inserts {
                derived_by.entry(insert.table).or_default().push(index);
            }
        }
    }

    derived_by
}

/// Returns the edges from each deriving rule to the reading rules,
/// with whether they are negative.
///
/// The predicates that an aggregate rule reads must be complete, like negated ones,
/// so its positive dependencies count as negative.
fn edges(
    rules: &[CompiledRule],
    derived_by: &HashMap<TableId, Vec<usize>>,
) -> Vec<Vec<(usize, bool)>> {
    let mut edges: Vec<Vec<(usize, bool)>> = vec![Vec::new(); rules.len()];
    for (consumer, rule) in rules.iter().enumerate() {
        let aggregating = rule.aggregate.is_some();
        for atom in &rule.body {
            for &producer in derived_by.get(&atom.table).into_iter().flatten() {
                edges[producer].push((consumer, aggregating));
            }
        }

        for atom in &rule.negated {
            for &producer in derived_by.get(&atom.table).into_iter().flatten() {
                edges[producer].push((consumer, true));
            }
        }
    }

    edges
}

/// Which predicates each rule reads within its own recursion.
#[derive(Debug)]
pub(crate) struct Recursion {
    /// The rules that derive each predicate.
    derived_by: HashMap<TableId, Vec<usize>>,
    /// The strongly connected component of each rule in the dependency graph.
    component_of: Vec<usize>,
}

impl Recursion {
    /// Finds the recursions of the compiled rules.
    pub(crate) fn of(rules: &[CompiledRule]) -> Self {
        let derived_by = derived_by(rules);
        let mut component_of = vec![0usize; rules.len()];
        for (index, component) in tarjan(&edges(rules, &derived_by)).iter().enumerate() {
            for &rule in component {
                component_of[rule] = index;
            }
        }

        Self {
            derived_by,
            component_of,
        }
    }

    /// Returns whether what the rule derives can reach the predicate again:
    /// whether a rule that derives the predicate depends on the rule at index `rule`.
    pub(crate) fn reads_own(&self, rule: usize, predicate: TableId) -> bool {
        self.derived_by
            .get(&predicate)
            .into_iter()
            .flatten()
            .any(|&producer| self.component_of[producer] == self.component_of[rule])
    }
}

/// Returns the strongly connected components of the rule graph in dependency order,
/// so that each component comes after the components that derive what it reads.
///
/// `edges` lists, per rule, the rules that read what it derives,
/// each with whether the edge is negative.
/// Components that do not depend on each other are ordered by their smallest rule index,
/// and the rules within each component are sorted.
fn condense(edges: &[Vec<(usize, bool)>]) -> Vec<Vec<usize>> {
    let components = tarjan(edges);

    // Kahn's algorithm over the graph of components,
    // which picks the ready component with the smallest rule first.
    let count = components.len();
    let mut component_of = vec![0usize; edges.len()];
    for (index, component) in components.iter().enumerate() {
        for &rule in component {
            component_of[rule] = index;
        }
    }

    let mut incoming = vec![0usize; count];
    let mut outgoing: Vec<Vec<usize>> = vec![Vec::new(); count];
    for (producer, targets) in edges.iter().enumerate() {
        for &(consumer, _) in targets {
            let (from, to) = (component_of[producer], component_of[consumer]);
            if from != to && !outgoing[from].contains(&to) {
                outgoing[from].push(to);
                incoming[to] += 1;
            }
        }
    }

    let mut ready: Vec<usize> = (0..count).filter(|&index| incoming[index] == 0).collect();
    let mut ordered = Vec::with_capacity(count);
    while !ready.is_empty() {
        let position = ready
            .iter()
            .enumerate()
            .min_by_key(|&(_, &component)| components[component][0])
            .map(|(position, _)| position)
            .expect("the ready set is not empty");
        let component = ready.swap_remove(position);
        for &next in &outgoing[component] {
            incoming[next] -= 1;
            if incoming[next] == 0 {
                ready.push(next);
            }
        }

        ordered.push(components[component].clone());
    }

    ordered
}

/// Returns the strongly connected components, with the rules sorted within each component.
///
/// It runs Tarjan's algorithm without recursion.
fn tarjan(edges: &[Vec<(usize, bool)>]) -> Vec<Vec<usize>> {
    let count = edges.len();
    let mut index = vec![usize::MAX; count];
    let mut low = vec![0usize; count];
    let mut on_stack = vec![false; count];
    let mut stack = Vec::new();
    let mut next_index = 0usize;
    let mut components = Vec::new();

    for root in 0..count {
        if index[root] != usize::MAX {
            continue;
        }

        // The frames of the depth-first search, each a node and the position of its next edge.
        let mut frames: Vec<(usize, usize)> = vec![(root, 0)];
        while let Some(&mut (node, ref mut position)) = frames.last_mut() {
            if *position == 0 {
                index[node] = next_index;
                low[node] = next_index;
                next_index += 1;
                stack.push(node);
                on_stack[node] = true;
            }
            if let Some(&(target, _)) = edges[node].get(*position) {
                *position += 1;
                if index[target] == usize::MAX {
                    frames.push((target, 0));
                } else if on_stack[target] {
                    low[node] = low[node].min(index[target]);
                }

                continue;
            }

            // The node is finished. If it is the root of a component, the component is
            // complete.
            if low[node] == index[node] {
                let mut component = Vec::new();
                loop {
                    let member = stack.pop().expect("the component is on the stack");
                    on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }

                component.sort_unstable();
                components.push(component);
            }

            frames.pop();
            if let Some(&(parent, _)) = frames.last() {
                low[parent] = low[parent].min(low[node]);
            }
        }
    }

    components
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns the components of a graph given by its edge list alone.
    fn components(count: usize, edge_list: &[(usize, usize)]) -> Vec<Vec<usize>> {
        let mut edges: Vec<Vec<(usize, bool)>> = vec![Vec::new(); count];
        for &(from, to) in edge_list {
            edges[from].push((to, false));
        }

        condense(&edges)
    }

    /// Components come in dependency order, and a cycle is one component.
    #[test]
    fn components_come_in_dependency_order() {
        // 2 → 0 → 1 with a cycle 0 ↔ 3.
        let strata = components(4, &[(2, 0), (0, 1), (0, 3), (3, 0)]);
        assert_eq!(strata, vec![vec![2], vec![0, 3], vec![1]]);
    }

    /// Components that do not depend on each other are ordered by their smallest rule.
    #[test]
    fn independent_components_order_by_smallest_rule() {
        let strata = components(4, &[(3, 1)]);
        assert_eq!(strata, vec![vec![0], vec![2], vec![3], vec![1]]);
    }
}
