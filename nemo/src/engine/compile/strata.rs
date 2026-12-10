//! Stratification: grouping rules into strata, so that every predicate that a stratum negates
//! or aggregates over is complete before the stratum is evaluated.
//!
//! The dependency graph has one node per rule,
//! and an edge from each rule that derives a predicate to each rule whose body reads it.
//! An edge is *negative* if the reading rule negates the predicate or has an aggregate head.
//! A negative edge inside a strongly connected component means that a predicate is negated
//! or aggregated within its own recursion, and the program is not stratified.
//!
//! A rule is taken to *restrain* an *existential rule*, a rule with an existential head,
//! if it derives a predicate that the existential rule has in a head atom with an
//! existential variable.
//! Its facts may then be among those that satisfy the existential head for a match,
//! and a match whose existential head is satisfied creates no nulls.
//! A *restrain edge* goes from a rule to a rule that it restrains.
//! It is left out if it would close a cycle through a negative edge,
//! so that it never makes a program unstratified.
//! The strata are the strongly connected components of the dependency graph with the
//! restrain edges that are not left out.
//! So a rule is evaluated before a rule that it restrains, or in one stratum with it,
//! unless their restrain edge is left out.

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, management::TableId};

use crate::{
    diagnostics::TranslationError,
    engine::compile::compiled::{CompiledRule, RuleSource},
};

/// Returns the strata of the compiled rules, as lists of rule indices.
///
/// A stratum comes after every other stratum that has a rule with an edge to one of its
/// rules, in the dependency graph or by a restrain edge that is not left out.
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
    let mut edges = edges(rules, &derived_by);
    add_restrain_edges(&mut edges, &restrain_edges(rules, &derived_by));
    let components = condense(&edges);

    // A negative edge within one component negates or aggregates through recursion.
    let component_of = component_of(&components, count);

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

/// Returns, per rule, the existential rules that it restrains.
///
/// A rule is taken to restrain every other rule that has a predicate that it derives in a
/// head atom with an existential variable.
/// The terms of the atoms are not compared,
/// so a rule is listed with an existential rule even if none of its facts can satisfy that
/// rule's existential head.
fn restrain_edges(
    rules: &[CompiledRule],
    derived_by: &HashMap<TableId, Vec<usize>>,
) -> Vec<Vec<usize>> {
    let mut restrained: Vec<Vec<usize>> = vec![Vec::new(); rules.len()];
    for (existential, rule) in rules.iter().enumerate() {
        for atom in rule.existential.iter().flat_map(|head| &head.inserts) {
            for &restraining in derived_by.get(&atom.table).into_iter().flatten() {
                // The existential rules are visited in order,
                // so a list that has this rule has it last.
                if restraining != existential
                    && restrained[restraining].last() != Some(&existential)
                {
                    restrained[restraining].push(existential);
                }
            }
        }
    }

    restrained
}

/// Adds the restrain edges to the edges of the dependency graph, as edges that are not
/// negative, except those that would close a cycle through a negative edge.
///
/// `restrained` lists, per rule, the rules that it restrains.
/// The restrain edges are added in the order of the restraining rules,
/// and one is left out if it would close such a cycle with the dependency graph and the
/// restrain edges added before it.
/// Only an edge inside a strongly connected component with a negative edge can do so,
/// where the components are those of the dependency graph with every restrain edge,
/// so every other restrain edge is added without a search.
fn add_restrain_edges(edges: &mut [Vec<(usize, bool)>], restrained: &[Vec<usize>]) {
    let mut with_restrain_edges = edges.to_vec();
    for (restraining, restrained_rules) in restrained.iter().enumerate() {
        with_restrain_edges[restraining].extend(restrained_rules.iter().map(|&rule| (rule, false)));
    }

    let components = tarjan(&with_restrain_edges);
    let component_of = component_of(&components, edges.len());

    let mut negative_inside = vec![false; components.len()];
    for (producer, targets) in edges.iter().enumerate() {
        for &(consumer, negative) in targets {
            if negative && component_of[producer] == component_of[consumer] {
                negative_inside[component_of[producer]] = true;
            }
        }
    }

    for (restraining, restrained_rules) in restrained.iter().enumerate() {
        for &rule in restrained_rules {
            let component = component_of[restraining];
            let needs_search = component == component_of[rule] && negative_inside[component];
            if !needs_search || !reaches_through_negative(edges, rule, restraining) {
                edges[restraining].push((rule, false));
            }
        }
    }
}

/// Returns whether a path with a negative edge leads from the rule `from` to the rule `to`.
fn reaches_through_negative(edges: &[Vec<(usize, bool)>], from: usize, to: usize) -> bool {
    // Whether each rule is reached by a path without a negative edge, and by a path with one.
    let mut reached = vec![[false; 2]; edges.len()];
    reached[from][0] = true;
    let mut pending = vec![(from, false)];
    while let Some((rule, through_negative)) = pending.pop() {
        for &(next, negative) in &edges[rule] {
            let through_negative = through_negative || negative;
            let reached = &mut reached[next][usize::from(through_negative)];
            if !*reached {
                *reached = true;
                pending.push((next, through_negative));
            }
        }
    }

    reached[to][1]
}

/// Returns the index of the component of each of the `count` rules.
fn component_of(components: &[Vec<usize>], count: usize) -> Vec<usize> {
    let mut component_of = vec![0usize; count];
    for (index, component) in components.iter().enumerate() {
        for &rule in component {
            component_of[rule] = index;
        }
    }

    component_of
}

/// Which predicates each rule reads within its own recursion.
#[derive(Debug)]
pub(crate) struct Recursion {
    /// The rules that derive each predicate.
    derived_by: HashMap<TableId, Vec<usize>>,
    /// The strongly connected component of each rule in the dependency graph,
    /// without restrain edges.
    component_of: Vec<usize>,
}

impl Recursion {
    /// Finds the recursions of the compiled rules.
    ///
    /// They are those of the dependency graph without restrain edges,
    /// since a rule derives no fact from the facts of a rule that restrains it.
    pub(crate) fn of(rules: &[CompiledRule]) -> Self {
        let derived_by = derived_by(rules);
        let components = tarjan(&edges(rules, &derived_by));
        let component_of = component_of(&components, rules.len());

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

/// Returns the strongly connected components of the graph that `edges` gives over the rules,
/// in topological order, so that each component comes after the components with an edge to
/// it.
///
/// `edges` lists, per rule, the rules that its edges lead to,
/// each with whether the edge is negative.
/// Components that do not depend on each other are ordered by their smallest rule index,
/// and the rules within each component are sorted.
fn condense(edges: &[Vec<(usize, bool)>]) -> Vec<Vec<usize>> {
    let components = tarjan(edges);

    // Kahn's algorithm over the graph of components,
    // which picks the ready component with the smallest rule first.
    let count = components.len();
    let component_of = component_of(&components, edges.len());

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

    /// A restrain edge is left out if it closes a cycle through a negative edge,
    /// and only then.
    #[test]
    fn a_restrain_edge_is_left_out_if_it_closes_a_cycle_through_a_negative_edge() {
        // 0 → 1 is negative. The restrain edge 1 → 0 closes a cycle through it,
        // and the restrain edge 1 → 2 does not.
        let mut edges = vec![vec![(1, true)], Vec::new(), Vec::new()];
        add_restrain_edges(&mut edges, &[Vec::new(), vec![0, 2], Vec::new()]);
        assert_eq!(edges, vec![vec![(1, true)], vec![(2, false)], Vec::new()]);

        // 0 → 1 is negative again, beside 0 → 3, 2 → 1 and 3 → 1.
        // With the restrain edges 1 → 0 and 3 → 2, the four rules are one component.
        // Only 1 → 0 closes a cycle through the negative edge.
        let mut edges = vec![
            vec![(1, true), (3, false)],
            Vec::new(),
            vec![(1, false)],
            vec![(1, false)],
        ];
        add_restrain_edges(&mut edges, &[Vec::new(), vec![0], Vec::new(), vec![2]]);
        assert_eq!(edges[1], Vec::new());
        assert_eq!(edges[3], vec![(1, false), (2, false)]);
    }
}
