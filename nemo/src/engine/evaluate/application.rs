//! Rule application: applying a rule once, semi-naively, through an operation plan.
//!
//! A rule's *delta window* is the range of revisions stored since its last application.
//! For each body atom, one semi-naive *variant* of the rule's join reads the delta window
//! of that atom, which is the variant's *delta atom*.
//! A rule's plan is built once, as a [PlanSkeleton],
//! and its loads are set to new revision ranges before each application.

use std::{cmp::Ordering, ops::Range};

use nemo_physical::{
    dictionary::Dictionary,
    function::OpCode,
    management::{Revision, TableId, TableManager},
    plan::{
        AggregateColumnSpec, AggregateFunction, ComputedColumnSpec, Expression, FilterSpec,
        JoinArena, Marker, NodeId, OperationPlan, PhaseTimings, PlanLayout, PlanResults,
        WorkCounts,
    },
    storage::StorageValue,
    trie::{RowBuffer, Trie},
    value::{ErrorCounts, ValueRef},
};

use crate::{
    engine::{
        compile::compiled::{
            AggregateColumn, CompiledAggregate, CompiledAggregateFunction, CompiledRule,
            ExistentialAtom, ExistentialHead, ExistentialTerm,
        },
        evaluate::{
            PlanEnvironment,
            body::{BodySpace, filtered, unpatched},
        },
    },
    model::AggregateKind,
};

/// One entry of the application log: a rule application that stored rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LoggedApplication {
    /// The rule's index in the compiled program.
    pub(crate) rule: u32,
    /// The step of the application, which is the revision it stored its rows at.
    pub(crate) step: u64,
}

/// The result of one rule application: the derived rows per head table and the execution's
/// statistics.
#[derive(Debug, Default)]
pub(crate) struct Applied {
    /// The new rows per head table, as tries.
    pub(crate) outputs: Vec<(TableId, Trie)>,
    /// The evaluation errors, counted per kind.
    pub(crate) errors: ErrorCounts,
    /// The time the execution spent in each phase.
    pub(crate) timings: PhaseTimings,
    /// The execution's work counters.
    pub(crate) counts: WorkCounts,
    /// One observation per semi-naive variant, if the application was asked to observe.
    pub(crate) observations: Vec<VariantObservation>,
}

/// The input sizes of one semi-naive variant relative to the rule's variable order,
/// reported as telemetry.
///
/// It records whether the delta atom binds the order's first variable,
/// and how many rows the delta atom reads compared with the fewest rows that an atom binding
/// that variable reads.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VariantObservation {
    /// The variant, given as the body position of its delta atom.
    pub variant: usize,
    /// The number of rows that the delta atom reads.
    pub delta_rows: u64,
    /// The fewest rows that one of the atoms binding the order's first variable reads.
    pub leading_rows: u64,
    /// Whether the delta atom binds the order's first variable.
    pub delta_leads: bool,
}

/// The loads of one semi-naive variant.
#[derive(Debug)]
struct VariantLoads {
    /// The variant's loads, as a range of indices into the skeleton's
    /// loads.
    loads: Range<usize>,
    /// The index of the delta atom's load among the skeleton's loads.
    delta: usize,
    /// The indices of the loads of the atoms that bind the order's first variable.
    leading: Vec<usize>,
}

/// How the revision range of a skeleton's load follows from the rule's delta window
/// at each application.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RangeRole {
    /// Everything before the rule's last application.
    Before,
    /// The revisions since the rule's last application.
    Delta,
    /// Everything up to the present.
    Full,
}

impl RangeRole {
    /// Returns the role of the body atom at `position` in the semi-naive variant whose delta
    /// atom is at `pivot`:
    /// the atoms before the pivot read what was there at the rule's last application,
    /// the pivot reads its delta, and the atoms after it read everything.
    pub(crate) fn in_variant(position: usize, pivot: usize) -> Self {
        match position.cmp(&pivot) {
            Ordering::Less => RangeRole::Before,
            Ordering::Equal => RangeRole::Delta,
            Ordering::Greater => RangeRole::Full,
        }
    }

    /// Returns the revisions that a load in this role reads,
    /// if the delta begins at `start` and the present is `now`.
    pub(crate) fn range(self, start: Revision, now: Revision) -> Range<Revision> {
        match self {
            RangeRole::Full => Revision(0)..now,
            RangeRole::Before => Revision(0)..start,
            RangeRole::Delta => start..now,
        }
    }
}

/// A load node of a skeleton, with its table and its range role.
#[derive(Debug, Clone, Copy)]
struct LoadNode {
    /// The plan node.
    node: NodeId,
    /// The table that the node reads.
    table: TableId,
    /// How the node's revision range follows from the rule's delta window.
    role: RangeRole,
}

/// Where the new rows of one head arrive: the head's table, and the plan output with the rows.
#[derive(Debug, Clone, Copy)]
struct HeadTarget {
    /// The head's table.
    table: TableId,
    /// The index of the plan output.
    output: usize,
}

/// The plan skeletons of a program's rules, by rule index,
/// each built on the rule's first application.
///
/// A program compiled anew starts without skeletons,
/// since its join orders are chosen for the whole program and may have changed.
#[derive(Debug, Default)]
pub(crate) struct PlanSkeletons(Vec<Option<PlanSkeleton>>);

impl PlanSkeletons {
    /// Forgets every skeleton, for a program compiled anew.
    pub(crate) fn clear(&mut self) {
        self.0.clear();
    }

    /// Returns the skeleton of the rule at an index, building it on first use.
    pub(crate) fn of(&mut self, position: usize, rule: &CompiledRule) -> &mut PlanSkeleton {
        if self.0.len() <= position {
            self.0.resize_with(position + 1, || None);
        }

        self.0[position].get_or_insert_with(|| PlanSkeletonBuilder::new(rule).build())
    }

    /// Returns the skeleton of the rule at an index, if it was built.
    #[cfg(test)]
    pub(crate) fn get(&self, position: usize) -> Option<&PlanSkeleton> {
        self.0.get(position)?.as_ref()
    }
}

/// A rule's reusable execution plan.
///
/// Its structure and layout are built once.
/// Only the loads' revision ranges change between applications.
#[derive(Debug)]
pub(crate) struct PlanSkeleton {
    /// The operation plan.
    plan: OperationPlan,
    /// Its cached layout.
    layout: PlanLayout,
    /// The load nodes whose ranges are set before each application,
    /// with their tables and range roles.
    loads: Vec<LoadNode>,
    /// Per semi-naive variant, the loads that an observation compares.
    variants: Vec<VariantLoads>,
    /// The scratch memory its joins build in, reused across applications.
    arena: JoinArena,
    /// The target of each head.
    targets: Vec<HeadTarget>,
    /// The plan output of the unsatisfied frontier tuples,
    /// if the rule has existential variables.
    probe: Option<usize>,
}

/// The delta window of one rule application:
/// the steps between which the tables of the rule's body gained the rows that are new to it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DeltaWindow {
    /// The step of the rule's last application, or 0 before the first.
    pub(crate) last: u64,
    /// The step of this application.
    pub(crate) now: u64,
}

/// Applies one rule over its delta window.
///
/// Returns the derived rows per head table, without the rows already stored,
/// and the evaluation-error counts.
/// The filters and computed columns are evaluated in the engine's context,
/// which `environment` has, and `observe` asks for one [VariantObservation] per variant,
/// unless the rule aggregates or has no variables.
///
/// Each application sets the loads' revision ranges for the rule's delta window
/// and executes the [skeleton](PlanSkeleton) again.
/// On the first application the delta window covers everything,
/// so every variant except the first reads an empty "before" range and does no work.
pub(crate) fn apply(
    rule: &CompiledRule,
    skeleton: &mut PlanSkeleton,
    window: DeltaWindow,
    environment: &mut PlanEnvironment<'_>,
    observe: bool,
) -> Applied {
    // An aggregate rule always reads everything, since its groups are computed whole.
    // The head deduplication drops what is already stored.
    let last = if rule.aggregate.is_some() {
        Revision(0)
    } else {
        Revision(window.last)
    };
    let now = Revision(window.now);

    // A delta window starts at the table's block boundary at or before
    // the rule's last application. The rows it reads again are derived again
    // and removed by the head deduplication, or found satisfied by the check
    // of an existential head, so consolidation need not
    // keep a block boundary at every rule's last application. A rule
    // that calls a nondeterministic function (such as `RAND()`) would
    // compute new values for the rows it reads again. So it reads exact
    // windows, and its last application stays a wall (a revision that
    // consolidation does not merge across).
    let snapping = !rule.exact_windows();
    let aggregating = rule.aggregate.is_some();

    // Clear the previous application's join scratch, keeping its memory.
    skeleton.arena.reset();
    let ranges = skeleton.retarget(last, now, snapping, aggregating, environment.manager);

    // The observation reads only the row counts of the ranges, before the execution.
    // An aggregate rule has a single variant, so there is nothing to compare,
    // and a rule without variables has no order to compare its variants with.
    let observations = if observe && !aggregating && !rule.order.is_empty() {
        skeleton.observe(&ranges, environment.manager)
    } else {
        Vec::new()
    };

    let results = skeleton.plan.execute_with_layout(
        &skeleton.layout,
        environment.manager,
        environment.dictionary,
        environment.context,
        &skeleton.arena,
    );

    Applied {
        observations,
        ..deliver(rule, skeleton, results, environment.dictionary)
    }
}

impl PlanSkeleton {
    /// Returns the plan's layout.
    #[cfg(test)]
    pub(crate) fn layout(&self) -> &PlanLayout {
        &self.layout
    }

    /// Sets every load's revision range for the rule's delta window `last..now`,
    /// and returns the ranges by load.
    ///
    /// With `snapping`, the window starts at each table's block boundary at or before `last`.
    /// For an aggregate rule (`aggregating`), no variant is emptied as described below.
    /// A variant with an empty input derives nothing.
    /// If any of its loads reads no rows in its range, every one of its loads reads an empty
    /// range, so the plan neither prepares the column orders its atoms would need nor runs its
    /// join.
    fn retarget(
        &mut self,
        last: Revision,
        now: Revision,
        snapping: bool,
        aggregating: bool,
        manager: &mut TableManager,
    ) -> Vec<Range<Revision>> {
        let mut ranges = Vec::with_capacity(self.loads.len());
        for &LoadNode { table, role, .. } in &self.loads {
            let start = if snapping {
                manager.aligned_floor(table, last)
            } else {
                last
            };
            ranges.push(role.range(start, now));
        }

        if !aggregating {
            for variant in &self.variants {
                let mut empty = false;
                for load in variant.loads.clone() {
                    let table = self.loads[load].table;
                    if manager.row_count(table, ranges[load].clone()) == 0 {
                        empty = true;
                        break;
                    }
                }

                if empty {
                    for load in variant.loads.clone() {
                        let start = ranges[load].start;
                        ranges[load] = start..start;
                    }
                }
            }
        }

        for (load, range) in self.loads.iter().zip(&ranges) {
            self.plan.set_load_range(load.node, range.clone());
        }

        ranges
    }

    /// Returns one observation per semi-naive variant,
    /// from the row counts of the ranges [retarget](Self::retarget) set.
    fn observe(
        &self,
        ranges: &[Range<Revision>],
        manager: &TableManager,
    ) -> Vec<VariantObservation> {
        let rows = |load: usize| {
            let table = self.loads[load].table;
            manager.row_count(table, ranges[load].clone()) as u64
        };
        let mut observations = Vec::with_capacity(self.variants.len());
        for (variant, loads) in self.variants.iter().enumerate() {
            let mut leading_rows = u64::MAX;
            for &load in &loads.leading {
                leading_rows = leading_rows.min(rows(load));
            }

            observations.push(VariantObservation {
                variant,
                delta_rows: rows(loads.delta),
                leading_rows,
                delta_leads: loads.leading.contains(&loads.delta),
            });
        }

        observations
    }
}

/// Returns the shortest prefix of the join order `order` that covers the markers in `read`,
/// if the first `groups` markers of `read` are the first markers of `order`.
///
/// Returns `None` if they are not, or if a marker in `read` is not in the order.
fn join_order_prefix(order: &[Marker], read: &[Marker], groups: usize) -> Option<Vec<Marker>> {
    if !order.starts_with(&read[..groups]) {
        return None;
    }

    let mut deepest = groups;
    for marker in read {
        deepest = deepest.max(order.iter().position(|candidate| candidate == marker)? + 1);
    }

    Some(order[..deepest].to_vec())
}

/// Returns the physical function of one aggregate, over the markers of the rule's columns.
fn aggregate_function(spec: &CompiledAggregateFunction, markers: &[Marker]) -> AggregateFunction {
    let value = spec.input.map(|column| markers[column]);
    let value = || value.expect("every aggregate but a count reads a value");
    match spec.kind {
        AggregateKind::Count => AggregateFunction::Count,
        AggregateKind::Sum => AggregateFunction::Sum(value()),
        AggregateKind::Min => AggregateFunction::Min(value()),
        AggregateKind::Max => AggregateFunction::Max(value()),
        AggregateKind::Average => AggregateFunction::Average(value()),
        AggregateKind::Tuple => AggregateFunction::Tuple(value()),
        AggregateKind::Map => AggregateFunction::Map {
            keys: value(),
            values: markers[spec.value.expect("a map aggregate reads its values")],
        },
    }
}

/// Returns the scope columns of one aggregate: its input column, a map aggregate's value column,
/// and its scope variables, or every body variable if it has no scope.
///
/// Each distinct row over these columns is one contribution to the aggregate.
pub(crate) fn scope_columns(rule: &CompiledRule, spec: &CompiledAggregateFunction) -> Vec<usize> {
    let mut columns: Vec<usize> = spec.input.into_iter().chain(spec.value).collect();
    match &spec.scope {
        Some(scope) => columns.extend(scope.iter().copied()),
        None => {
            for variable in 0..rule.variables {
                if !columns.contains(&variable) {
                    columns.push(variable);
                }
            }
        }
    }

    columns
}

/// The rows of an aggregate head in a plan, one for each group of matches.
pub(crate) struct AggregatedRows {
    /// The node of the rows.
    pub(crate) node: NodeId,
    /// The markers of the group columns, in the order of [CompiledAggregate::group].
    pub(crate) group: Vec<Marker>,
    /// The markers of the head atom's columns.
    pub(crate) head: Vec<Marker>,
}

/// Adds the aggregation of a rule's matches to a plan, as [CompiledAggregate] describes it,
/// with the [post programs](CompiledAggregate::post) computed above it.
///
/// `projected` is a node of the matches with at least the group columns and the
/// [scope columns](scope_columns) of every aggregate.
pub(crate) fn aggregated_rows(
    plan: &mut OperationPlan,
    space: &BodySpace<'_>,
    rule: &CompiledRule,
    aggregate: &CompiledAggregate,
    projected: NodeId,
) -> AggregatedRows {
    let results: Vec<Marker> = aggregate.functions.iter().map(|_| plan.marker()).collect();
    let columns = aggregate
        .functions
        .iter()
        .zip(&results)
        .map(|(spec, &result)| {
            let function = aggregate_function(spec, &space.markers);

            // The scope columns start with the function's own value columns,
            // which `per` leaves out. A count reads no value, so `per` keeps all
            // of its scope columns.
            let scope = scope_columns(rule, spec);
            let (value, pair) = (spec.input.is_some(), spec.value.is_some());
            let own = match function {
                AggregateFunction::Count => 0,
                _ => usize::from(value) + usize::from(pair),
            };
            AggregateColumnSpec::new(function, result).per(space.columns(&scope[own..]))
        })
        .collect();
    let group = space.columns(&aggregate.group);
    let mut node = plan.aggregate(projected, group.clone(), columns);

    // A post program reads the group columns followed by the results,
    // and its own result is computed as one more column.
    let mut read = group.clone();
    read.extend(&results);
    let mut computed = Vec::with_capacity(aggregate.post.len());
    for slot in &aggregate.post {
        let inputs = slot.inputs.iter().map(|&index| read[index]).collect();
        let result = plan.marker();
        let spec = ComputedColumnSpec::from_program(inputs, slot.program.clone(), result);
        computed.push(result);
        node = plan.compute(node, spec);
    }

    let head = aggregate
        .columns
        .iter()
        .map(|reference| match *reference {
            AggregateColumn::Group(index) => group[index],
            AggregateColumn::Result(index) => results[index],
            AggregateColumn::Post(index) => computed[index],
        })
        .collect();

    AggregatedRows { node, group, head }
}

/// A skeleton under construction (see [PlanSkeletonBuilder::build]).
struct PlanSkeletonBuilder<'r> {
    /// The rule.
    rule: &'r CompiledRule,
    /// The rule's columns in the plan.
    space: BodySpace<'r>,
    /// The plan under construction.
    plan: OperationPlan,
    /// The loads recorded so far.
    loads: Vec<LoadNode>,
    /// The head targets recorded so far.
    targets: Vec<HeadTarget>,
}

impl<'r> PlanSkeletonBuilder<'r> {
    /// Starts a plan with the rule's markers.
    fn new(rule: &'r CompiledRule) -> Self {
        let mut plan = OperationPlan::new();
        let space = BodySpace::new(&mut plan, rule);

        Self {
            rule,
            space,
            plan,
            loads: Vec::new(),
            targets: Vec::with_capacity(rule.heads.len() + 1),
        }
    }

    /// Builds the rule's plan skeleton (see [apply]).
    ///
    /// The evaluation is semi-naive.
    /// For each body position, one variant joins that atom's delta since the rule's last
    /// application with the atoms before it as of that application and the atoms after it as of
    /// now.
    /// Every variant is an ordinary join node,
    /// and the plan layer reads the tables' revision blocks itself.
    /// The body's operators apply once to the union of the variants,
    /// the negated atoms are subtracted from the result,
    /// and each head projects it to the head's columns and subtracts the stored rows.
    /// The plan layout runs these operators inside the variants' joins wherever it can,
    /// and has the joins emit only the columns the operators above them read.
    fn build(mut self) -> PlanSkeleton {
        let (united, variants) = self.variants();
        let order = self.space.order.clone();
        let body = self.space.operators(&mut self.plan, united, &order, &[]);
        let (derived, negated_loads) =
            self.space
                .subtract_negations(&mut self.plan, body, unpatched());
        self.loads
            .extend(negated_loads.into_iter().map(|load| LoadNode {
                node: load.node,
                table: load.table,
                role: RangeRole::Full,
            }));
        self.heads(derived);
        self.aggregate_head(derived);
        let probe = self.existential_probe(derived);

        let layout = self.plan.layout();

        PlanSkeleton {
            plan: self.plan,
            layout,
            loads: self.loads,
            variants,
            arena: JoinArena::new(),
            targets: self.targets,
            probe,
        }
    }

    /// Returns the union of the semi-naive variants, each a bare join in the rule's order,
    /// and the loads of each variant.
    ///
    /// An aggregate rule has a single variant, which reads everything,
    /// since [apply] sets its delta window to the full range.
    fn variants(&mut self) -> (NodeId, Vec<VariantLoads>) {
        let rule = self.rule;
        let first_variable = rule.order.first().copied();
        let mut variants: Vec<NodeId> = Vec::new();
        let mut variant_loads: Vec<VariantLoads> = Vec::new();
        for pivot in 0..rule.body.len() {
            if pivot > 0 && rule.aggregate.is_some() {
                break;
            }

            let mut inputs = Vec::with_capacity(rule.body.len());
            let mut leading = Vec::new();
            let mut delta = 0;
            let first_load = self.loads.len();
            for (position, atom) in rule.body.iter().enumerate() {
                let role = RangeRole::in_variant(position, pivot);
                let node = self
                    .plan
                    .load(atom.table, unpatched(), self.space.atom_markers(atom));
                if position == pivot {
                    delta = self.loads.len();
                }
                if first_variable.is_some_and(|id| atom.variables.contains(&id)) {
                    leading.push(self.loads.len());
                }

                self.loads.push(LoadNode {
                    node,
                    table: atom.table,
                    role,
                });
                inputs.push(node);
            }

            variant_loads.push(VariantLoads {
                loads: first_load..self.loads.len(),
                delta,
                leading,
            });
            variants.push(self.plan.join(inputs, self.space.order.clone()));
        }

        (self.plan.union(variants), variant_loads)
    }

    /// Adds one head target: the node projected to the head's columns, in
    /// the head's order, without the rows that the head table stores.
    fn target(&mut self, node: NodeId, table: TableId, head_markers: Vec<Marker>) {
        let existing = self.plan.load(table, unpatched(), head_markers.clone());
        self.loads.push(LoadNode {
            node: existing,
            table,
            role: RangeRole::Full,
        });
        let projected = self.plan.project(node, head_markers);
        let fresh = self.plan.subtract(projected, existing);
        self.targets.push(HeadTarget {
            table,
            output: self.plan.output(fresh),
        });
    }

    /// Adds the ordinary heads, one target each.
    fn heads(&mut self, derived: NodeId) {
        for head in &self.rule.heads {
            let head_markers = self.space.columns(&head.columns);
            self.target(derived, head.table, head_markers);
        }
    }

    /// Adds the aggregate head.
    ///
    /// The body result is aggregated per group (see [aggregated_rows]),
    /// and deduplicated against the stored head like any other head.
    fn aggregate_head(&mut self, derived: NodeId) {
        let rule = self.rule;
        let Some(aggregate) = &rule.aggregate else {
            return;
        };

        let projected = self.aggregate_scope(derived, aggregate);
        let AggregatedRows { node, head, .. } =
            aggregated_rows(&mut self.plan, &self.space, rule, aggregate, projected);
        self.target(node, aggregate.table, head);
    }

    /// Returns the projection an aggregation ranges over: the group columns,
    /// then every aggregate's scope columns.
    ///
    /// If the group columns lead the join order,
    /// the projection keeps the join order up to the deepest column read instead.
    /// Rows projected to a prefix of the join order stay sorted, so they need no new sort,
    /// and the aggregation's set deduplicates the contributions
    /// whose scope columns do not directly follow the group columns.
    ///
    /// A body of one atom without filters, bindings, computed columns or negations,
    /// whose projection is the atom itself, aggregates directly over the stored blocks.
    /// The stored rows are already the distinct projection,
    /// so a project node would only derive them again.
    fn aggregate_scope(&mut self, derived: NodeId, aggregate: &CompiledAggregate) -> NodeId {
        let rule = self.rule;
        let mut list = self.space.columns(&aggregate.group);
        for spec in &aggregate.functions {
            for column in scope_columns(rule, spec) {
                let marker = self.space.markers[column];
                if !list.contains(&marker) {
                    list.push(marker);
                }
            }
        }

        if let Some(prefix) = join_order_prefix(&self.space.order, &list, aggregate.group.len()) {
            list = prefix;
        }

        let direct = rule.body.len() == 1
            && rule.filters.is_empty()
            && rule.bindings.is_empty()
            && rule.computed.is_empty()
            && rule.negated.is_empty()
            && list == self.space.atom_markers(&rule.body[0]);
        if direct {
            let atom = &rule.body[0];
            let node = self.plan.load(atom.table, unpatched(), list);
            self.loads.push(LoadNode {
                node,
                table: atom.table,
                role: RangeRole::Full,
            });
            node
        } else {
            self.plan.project(derived, list)
        }
    }

    /// Returns the plan output of the unsatisfied frontier tuples,
    /// if the rule has an existential head.
    ///
    /// The body result is projected to the frontier,
    /// and one existence-only join checks against the stored rows
    /// whether the existential head is already satisfied for each frontier tuple.
    /// An empty frontier has the empty tuple if the body has a match.
    fn existential_probe(&mut self, derived: NodeId) -> Option<usize> {
        let head = self.rule.existential.as_ref()?;
        let existential_markers: Vec<Marker> =
            (0..head.existentials).map(|_| self.plan.marker()).collect();
        let frontier_markers = self.space.columns(&head.frontier);
        let delta = self.plan.project(derived, frontier_markers.clone());
        let blocked = self.satisfaction(delta, &frontier_markers, &existential_markers);
        let unsatisfied = self.plan.subtract(delta, blocked);
        Some(self.plan.output(unsatisfied))
    }

    /// Returns the frontier tuples of `delta` for which the existential head is satisfied.
    ///
    /// The atoms of the existential head are joined after `delta`,
    /// in the order of the frontier markers and then the existential markers,
    /// and the result is projected to the frontier markers.
    fn satisfaction(
        &mut self,
        delta: NodeId,
        frontier_markers: &[Marker],
        existential_markers: &[Marker],
    ) -> NodeId {
        let head = self
            .rule
            .existential
            .as_ref()
            .expect("satisfaction is planned for existential heads only");
        let mut inputs = vec![delta];
        let mut order: Vec<Marker> = frontier_markers.to_vec();
        order.extend(existential_markers.iter().copied());
        let mut filters = Vec::new();
        for atom in &head.inserts {
            inputs.push(self.check_load(
                atom,
                frontier_markers,
                existential_markers,
                &mut order,
                &mut filters,
            ));
        }

        let joined = self.plan.join(inputs, order);
        let checked = filtered(&mut self.plan, joined, filters);
        self.plan.project(checked, frontier_markers.to_vec())
    }

    /// Returns the load of one satisfaction-check atom.
    ///
    /// Frontier and existential columns bind their shared markers.
    /// Repetitions and constants get fresh markers, which are appended to `order`
    /// and constrained by filters added to `filters`.
    fn check_load(
        &mut self,
        atom: &ExistentialAtom,
        frontier_markers: &[Marker],
        existential_markers: &[Marker],
        order: &mut Vec<Marker>,
        filters: &mut Vec<FilterSpec>,
    ) -> NodeId {
        let mut column_markers: Vec<Marker> = Vec::with_capacity(atom.columns.len());
        for term in &atom.columns {
            let shared = match term {
                ExistentialTerm::Frontier(index) => Some(frontier_markers[*index]),
                ExistentialTerm::Existential(index) => Some(existential_markers[*index]),
                ExistentialTerm::Constant(_) => None,
            };
            let marker = match shared {
                Some(marker) if !column_markers.contains(&marker) => marker,
                binding => {
                    let fresh = self.plan.marker();
                    order.push(fresh);

                    // For a repeated variable, the fresh column must be the same term.
                    // For a constant, the fresh column must be that constant.
                    let other = match (binding, term) {
                        (Some(marker), _) => Expression::column(marker),
                        (None, ExistentialTerm::Constant(value)) => {
                            Expression::constant(value.clone())
                        }
                        _ => unreachable!("only constants have no shared marker"),
                    };
                    let same = Expression::apply(OpCode::Same, [Expression::column(fresh), other]);
                    filters.push(
                        FilterSpec::new(&same).expect("a comparison of two operands is small"),
                    );
                    fresh
                }
            };
            column_markers.push(marker);
        }

        let node = self.plan.load(atom.table, unpatched(), column_markers);
        self.loads.push(LoadNode {
            node,
            table: atom.table,
            role: RangeRole::Full,
        });
        node
    }
}

/// Collects an execution's outputs into rows per table,
/// and creates fresh nulls for the unsatisfied frontier tuples of the existential head.
fn deliver(
    rule: &CompiledRule,
    skeleton: &PlanSkeleton,
    results: PlanResults,
    dictionary: &mut Dictionary,
) -> Applied {
    let mut outputs = results.outputs;
    let mut delivered = Vec::with_capacity(skeleton.targets.len());
    for &HeadTarget { table, output } in &skeleton.targets {
        delivered.push((table, std::mem::take(&mut outputs[output])));
    }

    if let (Some(head), Some(output)) = (&rule.existential, skeleton.probe) {
        let mut unsatisfied: Vec<Vec<StorageValue>> =
            Vec::with_capacity(outputs[output].row_count());
        outputs[output].for_each_row(|row| unsatisfied.push(row.to_vec()));
        delivered.extend(mint(head, &unsatisfied, dictionary));
    }

    Applied {
        outputs: delivered,
        errors: results.errors,
        timings: results.timings,
        counts: results.counts,
        observations: Vec::new(),
    }
}

/// Creates one fresh null per existential variable per unsatisfied tuple,
/// and returns the rows of the atoms that the existential head inserts.
///
/// Fresh nulls cannot collide, so no deduplication is needed.
fn mint(
    head: &ExistentialHead,
    unsatisfied: &[Vec<StorageValue>],
    dictionary: &mut Dictionary,
) -> Vec<(TableId, Trie)> {
    let mut per_table: Vec<(TableId, RowBuffer)> = Vec::new();
    for row in unsatisfied {
        let nulls: Vec<_> = (0..head.existentials)
            .map(|_| {
                let id = dictionary.fresh_null();
                dictionary
                    .encode(ValueRef::Null(id))
                    .expect("a fresh null encodes")
            })
            .collect();
        for insert in &head.inserts {
            let mut out = Vec::with_capacity(insert.columns.len());
            for term in &insert.columns {
                out.push(match term {
                    ExistentialTerm::Frontier(index) => row[*index],
                    ExistentialTerm::Existential(index) => nulls[*index],
                    ExistentialTerm::Constant(value) => dictionary
                        .encode(value.as_ref())
                        .expect("head constants were encoded when the rule compiled"),
                });
            }

            match per_table
                .iter_mut()
                .find(|(table, _)| *table == insert.table)
            {
                Some((_, buffer)) => buffer.push_row(&out),
                None => {
                    let mut buffer = RowBuffer::new(insert.columns.len());
                    buffer.push_row(&out);
                    per_table.push((insert.table, buffer));
                }
            }
        }
    }

    per_table
        .into_iter()
        .map(|(table, buffer)| (table, Trie::from_buffer(buffer)))
        .collect()
}
