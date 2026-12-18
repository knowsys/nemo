//! The body plan: a rule's positive body as a join,
//! with the rule's bindings, computed columns and filters above it,
//! and its negated atoms subtracted.
//!
//! Wherever a body is evaluated, its plan is built here,
//! so that it is evaluated the same way everywhere.
//! Each evaluation chooses what every atom reads and the order in which the join binds the
//! variables.
//! This module builds the operators above the join and the subtraction of the negated atoms.

use std::ops::Range;

use nemo_physical::{
    function::StackProgram,
    management::{Revision, TableId},
    plan::{ComputedColumnSpec, FilterSpec, Marker, NodeId, OperationPlan},
    value::DataValue,
};

use crate::engine::compile::compiled::{
    BodyAtom, CompiledRule, FilterOrigin, NegatedAtom, NegatedColumn, RuleFilter, same_constant,
};

/// Returns the placeholder range of a load whose range is set before every execution of its
/// plan.
pub(super) fn unpatched() -> Range<Revision> {
    Revision(0)..Revision(0)
}

/// Returns a node filtered by each of the given filters in turn.
pub(crate) fn filtered(plan: &mut OperationPlan, node: NodeId, filters: Vec<FilterSpec>) -> NodeId {
    filters
        .into_iter()
        .fold(node, |node, filter| plan.filter(node, filter))
}

/// Returns the position of each of a rule's columns in a row of a body result.
///
/// The variables are at their positions in the rule's order,
/// and the computed columns come after them.
pub(crate) fn combined_positions(rule: &CompiledRule) -> Vec<usize> {
    let mut positions: Vec<usize> = (0..rule.variables + rule.computed.len()).collect();
    for (position, &variable) in rule.order.iter().enumerate() {
        positions[variable] = position;
    }

    positions
}

/// A load node of a plan, with the table that it reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TableLoad {
    /// The plan node.
    pub(crate) node: NodeId,
    /// The table that the node reads.
    pub(crate) table: TableId,
}

/// A rule's columns as plan markers.
///
/// The rule's columns are its variables, then its computed columns.
/// Besides one marker per column, it stores the join order (the variables' markers in the
/// rule's order) and the order of a body result (the join order, then the computed columns).
#[derive(Debug)]
pub(crate) struct BodySpace<'r> {
    /// The rule.
    rule: &'r CompiledRule,
    /// One marker per column of the rule.
    pub(crate) markers: Vec<Marker>,
    /// The join order: the variables' markers in the rule's order.
    pub(crate) order: Vec<Marker>,
    /// Whether [operators](Self::operators) leaves out the conditions over values that a
    /// nondeterministic function draws.
    without_drawn_conditions: bool,
}

impl<'r> BodySpace<'r> {
    /// Allocates the rule's markers in a plan.
    pub(crate) fn new(plan: &mut OperationPlan, rule: &'r CompiledRule) -> Self {
        let markers: Vec<Marker> = (0..rule.variables + rule.computed.len())
            .map(|_| plan.marker())
            .collect();
        let order: Vec<Marker> = rule.order.iter().map(|&id| markers[id]).collect();

        Self {
            rule,
            markers,
            order,
            without_drawn_conditions: false,
        }
    }

    /// Returns the space without the conditions over values that a nondeterministic function
    /// draws, such as `RAND()`.
    ///
    /// An evaluation that repeats an application of the rule draws other values,
    /// so with these conditions it would not find the rows that the application found.
    pub(crate) fn without_drawn_conditions(mut self) -> Self {
        self.without_drawn_conditions = true;
        self
    }

    /// Returns, per column of the rule, whether a nondeterministic function draws its value,
    /// directly or through the columns that it is computed from.
    fn drawn_columns(&self) -> Vec<bool> {
        let rule = self.rule;
        let mut drawn = vec![false; self.markers.len()];
        for (slot, entry) in rule.computed.iter().enumerate() {
            drawn[rule.variables + slot] =
                entry.program.is_nondeterministic() || entry.inputs.iter().any(|&id| drawn[id]);
        }

        drawn
    }

    /// Returns the markers of the given columns of the rule.
    pub(crate) fn columns(&self, columns: &[usize]) -> Vec<Marker> {
        columns.iter().map(|&column| self.markers[column]).collect()
    }

    /// Returns the markers of one body atom's columns.
    pub(crate) fn atom_markers(&self, atom: &BodyAtom) -> Vec<Marker> {
        self.columns(&atom.variables)
    }

    /// Returns one join of the body:
    /// the inputs joined in the given order, with the body's operators above it.
    ///
    /// `grounding` is as for [operators](Self::operators).
    pub(crate) fn join(
        &self,
        plan: &mut OperationPlan,
        inputs: Vec<NodeId>,
        order: Vec<Marker>,
        grounding: &[(usize, DataValue)],
    ) -> NodeId {
        let node = plan.join(inputs, order.clone());
        self.operators(plan, node, &order, grounding)
    }

    /// Returns the given node with the body's operators above it.
    ///
    /// `bound_markers` are the markers that the node binds.
    /// The operators are every binding, computed column and filter whose columns are bound,
    /// and one filter per entry of `grounding`, which keeps the rows whose column has that
    /// value.
    /// Above a whole body, these are all of the rule's operators,
    /// and above a single atom, the operators over that atom's columns.
    /// A binding is the condition that its column is the term that its expression computes.
    /// The plan can check it by a lookup instead of enumerating the column.
    /// Filters come after the computed columns they may read.
    /// [without_drawn_conditions](Self::without_drawn_conditions) leaves out the bindings and
    /// filters that call a nondeterministic function or read a column with a drawn value.
    pub(crate) fn operators(
        &self,
        plan: &mut OperationPlan,
        mut node: NodeId,
        bound_markers: &[Marker],
        grounding: &[(usize, DataValue)],
    ) -> NodeId {
        let rule = self.rule;
        let mut bound: Vec<bool> = self
            .markers
            .iter()
            .map(|marker| bound_markers.contains(marker))
            .collect();

        let drawn = self.drawn_columns();
        let left_out = |program: &StackProgram, columns: &[usize]| {
            self.without_drawn_conditions
                && (program.is_nondeterministic() || columns.iter().any(|&id| drawn[id]))
        };

        for binding in &rule.bindings {
            if left_out(&binding.program, &binding.inputs) {
                continue;
            }
            if bound[binding.target] && binding.inputs.iter().all(|&id| bound[id]) {
                let mut inputs = vec![self.markers[binding.target]];
                inputs.extend(self.columns(&binding.inputs));
                let program = binding.program.shifted_equality();
                node = plan.filter(node, FilterSpec::from_program(inputs, program));
            }
        }

        for (slot, entry) in rule.computed.iter().enumerate() {
            if entry.inputs.iter().all(|&id| bound[id]) {
                let spec = ComputedColumnSpec::from_program(
                    self.columns(&entry.inputs),
                    entry.program.clone(),
                    self.markers[rule.variables + slot],
                );
                node = plan.compute(node, spec);
                bound[rule.variables + slot] = true;
            }
        }

        let grounded: Vec<RuleFilter> = grounding
            .iter()
            .map(|(column, value)| RuleFilter {
                inputs: vec![*column],
                program: same_constant(value.clone()),
                origin: FilterOrigin::Constant(None),
            })
            .collect();
        for filter in rule.filters.iter().chain(&grounded) {
            if left_out(&filter.program, &filter.inputs) {
                continue;
            }
            if filter.inputs.iter().all(|&id| bound[id]) {
                let spec =
                    FilterSpec::from_program(self.columns(&filter.inputs), filter.program.clone());
                node = plan.filter(node, spec);
            }
        }

        node
    }

    /// Subtracts the rule's negated atoms from a body result,
    /// each matched on the columns it shares with the rule.
    ///
    /// A negated atom that shares no column with the rule drops every row if it matches a row
    /// of its table, and none otherwise.
    /// Without negated atoms, the result is the input node itself.
    /// The negated atoms read the given range,
    /// and their loads are returned with the node, so that their ranges can be set before
    /// each execution.
    pub(crate) fn subtract_negations(
        &self,
        plan: &mut OperationPlan,
        mut node: NodeId,
        range: Range<Revision>,
    ) -> (NodeId, Vec<TableLoad>) {
        let mut loads = Vec::new();
        for atom in &self.rule.negated {
            let relation = self.negated_node(plan, atom, range.clone(), &mut loads);
            node = plan.subtract(node, relation);
        }

        (node, loads)
    }

    /// Returns the plan node subtracted for a negated atom:
    /// its load, filtered by the atom's constants and repetitions.
    ///
    /// Columns the atom shares with no other literal stay existentially quantified inside the
    /// negation.
    /// The atom's load is added to `loads`.
    fn negated_node(
        &self,
        plan: &mut OperationPlan,
        negated: &NegatedAtom,
        range: Range<Revision>,
        loads: &mut Vec<TableLoad>,
    ) -> NodeId {
        // Per column: the shared marker, or a fresh private one.
        let column_markers: Vec<Marker> = negated
            .columns
            .iter()
            .map(|column| match column {
                NegatedColumn::Shared(id) => self.markers[*id],
                NegatedColumn::Private => plan.marker(),
            })
            .collect();
        let load = plan.load(negated.table, range, column_markers.clone());
        loads.push(TableLoad {
            node: load,
            table: negated.table,
        });
        filtered(plan, load, negated_filters(negated, &column_markers))
    }
}

/// Returns the filters for a negated atom's constants and repetitions, over its column markers.
fn negated_filters(negated: &NegatedAtom, column_markers: &[Marker]) -> Vec<FilterSpec> {
    negated
        .filters
        .iter()
        .map(|filter| {
            let inputs = filter
                .inputs
                .iter()
                .map(|&position| column_markers[position])
                .collect();
            FilterSpec::from_program(inputs, filter.program.clone())
        })
        .collect()
}
