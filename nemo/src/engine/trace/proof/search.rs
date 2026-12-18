//! The proof search over the stored tables.

use std::{
    collections::{HashMap, HashSet},
    rc::Rc,
};

use nemo_physical::{
    diagnostics::Diagnostic,
    dictionary::Dictionary,
    function::EvaluationContext,
    management::{Revision, TableId, TableManager},
    plan::{FilterSpec, Marker, NodeId, OperationPlan, Verdict},
    storage::StorageValue,
    value::{DataValue, ValueRef},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::compiled::{
            AggregateColumn, BodyAtom, CompiledProgram, CompiledRule, ExistentialAtom,
            ExistentialHead, ExistentialTerm, HeadAtom, same_constant,
        },
        evaluate::{
            application::{AggregatedRows, LoggedApplication, aggregated_rows, scope_columns},
            body::{BodySpace, combined_positions},
            extensional::ExtensionalBlock,
        },
        stores::decode_stored,
        trace::proof::{Explanation, ProvenRow, targets},
    },
    model::AggregateKind,
};

/// One candidate application of a rule, to explain one fact.
#[derive(Debug, Clone, Copy)]
pub(super) struct CandidateApplication<'f> {
    /// The index of the rule in the compiled program.
    pub(super) rule: usize,
    /// The engine step of the application,
    /// or the revision at which the fact was added if the application log has no entry for it.
    pub(super) step: u64,
    /// The fact's table.
    pub(super) table: TableId,
    /// The fact's encoded row.
    pub(super) row: &'f [StorageValue],
}

impl CandidateApplication<'_> {
    /// Returns the proof node that derives the fact by this application.
    pub(super) fn derived(
        &self,
        witness: Vec<StorageValue>,
        premises: Vec<Rc<ProvenRow>>,
        matches: Option<usize>,
        nondeterministic: bool,
    ) -> Rc<ProvenRow> {
        Rc::new(ProvenRow {
            table: self.table,
            row: self.row.to_vec(),
            proof: Explanation::Derived {
                rule: self.rule,
                step: self.step,
                witness,
                premises,
                matches,
                nondeterministic,
            },
        })
    }
}

/// The outcome of every fact that a search met, by table and row,
/// which is the fact's proof, or `None` if it has none.
pub(super) type Outcomes = HashMap<(TableId, Vec<StorageValue>), Option<Rc<ProvenRow>>>;

/// The proof search over one engine's stores.
pub(super) struct ProofSearch<'a> {
    /// The table store.
    pub(super) manager: &'a mut TableManager,
    /// The dictionary.
    pub(super) dictionary: &'a mut Dictionary,
    /// The compiled program.
    pub(super) program: &'a CompiledProgram,
    /// The application log, ascending by step.
    applications: &'a [LoggedApplication],
    /// The engine's evaluation context, in which the runs applied the rules.
    pub(super) context: EvaluationContext,
    /// The extensional blocks of each table, which contain loaded data.
    extensional: &'a HashMap<TableId, Vec<ExtensionalBlock>>,
    /// The engine's current step.
    ///
    /// Every stored row's revision lies below it.
    pub(super) now: u64,
    /// The outcomes of the facts met so far, which outlive the search.
    outcomes: &'a mut Outcomes,
}

impl<'a> ProofSearch<'a> {
    /// Returns a search over the engine's stores,
    /// which adds its outcomes to `outcomes`, beside those of earlier searches.
    ///
    /// Fails if no program is loaded.
    pub(super) fn over(
        engine: &'a mut Engine,
        outcomes: &'a mut Outcomes,
    ) -> Result<Self, Diagnostic> {
        let loaded = engine.loaded.as_ref();
        let program = &*loaded
            .ok_or_else(|| EngineError::NoProgram.diagnostic())?
            .compiled;

        Ok(Self {
            manager: &mut engine.stores.manager,
            dictionary: &mut engine.stores.dictionary,
            program,
            applications: &engine.run.applications,
            context: engine.context,
            extensional: &engine.stores.extensional,
            now: engine.run.step.max(1),
            outcomes,
        })
    }

    /// Returns a proof of the fact given by its values,
    /// or `None` if it is not stored or no candidate application derives it.
    ///
    /// A fact with a value that the dictionary does not hold is not stored either,
    /// and the dictionary stays as it was.
    pub(super) fn prove(
        &mut self,
        table: TableId,
        values: &[DataValue],
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
        let row: Option<Vec<StorageValue>> = values
            .iter()
            .map(|value| self.dictionary.probe(value.as_ref()))
            .collect();
        let Some(row) = row else {
            return Ok(None);
        };

        self.search(table, &row)
    }

    /// Returns the row's values, decoded.
    pub(super) fn decode(&self, row: &[StorageValue]) -> Vec<DataValue> {
        row.iter()
            .map(|&value| decode_stored(self.dictionary, value).to_owned())
            .collect()
    }

    /// Returns the smallest revision at or above the given step that aligns with the table's
    /// block boundaries.
    ///
    /// Reads cover whole blocks, so a read of the data before the step ends there.
    pub(super) fn aligned_end(&self, table: TableId, step: u64) -> Revision {
        let at = Revision(step);
        for block in self.manager.blocks(table) {
            if block.start < at && at < block.end {
                return block.end;
            }
        }

        at
    }

    /// Returns whether a revision lies in one of the table's extensional blocks.
    fn is_extensional(&self, table: TableId, revision: Revision) -> bool {
        self.extensional
            .get(&table)
            .into_iter()
            .flatten()
            .any(|extensional| extensional.range.contains(&revision))
    }

    /// Returns the candidate applications for a fact of a table, added at a derived revision.
    ///
    /// The candidate is the logged application of that step, which wrote the fact.
    /// The log can lack that application after the engine recovers from a program update.
    /// Then every rule that writes the table and can fire is a candidate, at the revision.
    fn candidates<'f>(
        &self,
        table: TableId,
        row: &'f [StorageValue],
        revision: Revision,
    ) -> Vec<CandidateApplication<'f>> {
        let program = self.program;
        let candidate = |rule: usize, step: u64| CandidateApplication {
            rule,
            step,
            table,
            row,
        };

        let at = self
            .applications
            .partition_point(|logged| logged.step < revision.0);
        if let Some(logged) = self.applications.get(at)
            && logged.step == revision.0
            && program
                .rules
                .get(logged.rule as usize)
                .is_some_and(|rule| targets(rule, table))
        {
            return vec![candidate(logged.rule as usize, logged.step)];
        }

        (0..program.rules.len())
            .filter(|&rule| {
                !program.rules[rule].never_fires && targets(&program.rules[rule], table)
            })
            .map(|rule| candidate(rule, revision.0))
            .collect()
    }

    /// Returns a proof of the fact, remembered for later searches,
    /// or `None` if it is not stored or no candidate application derives it.
    pub(super) fn search(
        &mut self,
        table: TableId,
        row: &[StorageValue],
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
        let key = (table, row.to_vec());
        if let Some(known) = self.outcomes.get(&key) {
            return Ok(known.clone());
        }

        // The revision at which the fact was added decides the outcome.
        // Without one, the fact is not stored. An extensional revision makes the fact a leaf,
        // and a derived one names the application.
        let mut proven = None;
        if let Some(revision) = self.manager.revision_of(table, row) {
            if self.is_extensional(table, revision) {
                proven = Some(Rc::new(ProvenRow {
                    table,
                    row: row.to_vec(),
                    proof: Explanation::Loaded,
                }));
            } else {
                for candidate in self.candidates(table, row, revision) {
                    proven = self.attempt(&candidate)?;
                    if proven.is_some() {
                        break;
                    }
                }
            }
        }

        self.outcomes.insert(key, proven.clone());
        Ok(proven)
    }

    /// Attempts to explain the fact by one candidate application.
    ///
    /// Each head of the rule that writes the fact's table, an ordinary head or an existential
    /// insert, grounds the body by the fact's values.
    /// The first grounding whose first witness has only proven premises wins.
    fn attempt(
        &mut self,
        candidate: &CandidateApplication<'_>,
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
        let program = self.program;
        let rule = &program.rules[candidate.rule];
        let values = self.decode(candidate.row);

        // A fetched fact is proven by the binding rows its request was built from.
        if rule.fetches() {
            return self.attempt_fetch(candidate);
        }

        // A fact of an aggregate head is proven by its group.
        if let Some(aggregate) = &rule.aggregate
            && aggregate.table == candidate.table
        {
            return self.attempt_aggregate(candidate, &values);
        }

        // An ordinary head grounds the body through its columns.
        // An existential insert grounds it through its frontier columns,
        // and through those of the rule's other inserts that have the fact's nulls,
        // if the fact's nulls and constants match the insert.
        let mut groundings: Vec<BodyGrounding> = Vec::new();
        for head in rule
            .heads
            .iter()
            .filter(|head| head.table == candidate.table)
        {
            groundings.push(head_grounding(rule, head, &values));
        }

        if let Some(existential) = &rule.existential {
            for insert in existential
                .inserts
                .iter()
                .filter(|insert| insert.table == candidate.table)
            {
                let grounding = insert_grounding(existential, insert, &values, candidate.row);
                if let Some(mut grounding) = grounding {
                    self.ground_by_nulls(existential, &mut grounding, candidate.step);
                    groundings.push(BodyGrounding {
                        columns: grounding.columns,
                        nondeterministic: false,
                    });
                }
            }
        }

        let positions = combined_positions(rule);
        for grounding in groundings {
            let Some(witness) =
                self.first_witness(candidate.rule, &grounding.columns, candidate.step)
            else {
                continue;
            };

            // A premise without a proof rules out this grounding.
            if let Some(premises) = self.premises(rule, &positions, &witness)? {
                return Ok(Some(candidate.derived(
                    witness,
                    premises,
                    None,
                    grounding.nondeterministic,
                )));
            }
        }

        Ok(None)
    }

    /// Returns a proof of a fact of an aggregate head for each match of the fact's group,
    /// at most `limit` of them, each with the premises of its match.
    ///
    /// The group is that of the first candidate application whose rule has an aggregate head
    /// over the table and a match for the fact.
    /// A [search](Self::search) that explains the fact by an aggregate head explains it by the
    /// same rule.
    /// There is no proof for a fact that no aggregate head derived.
    pub(super) fn search_matches(
        &mut self,
        table: TableId,
        row: &[StorageValue],
        limit: usize,
    ) -> Result<GroupProofs, Diagnostic> {
        let Some(revision) = self.manager.revision_of(table, row) else {
            return Ok(GroupProofs::default());
        };
        if self.is_extensional(table, revision) {
            return Ok(GroupProofs::default());
        }

        let program = self.program;
        let values = self.decode(row);
        for candidate in self.candidates(table, row, revision) {
            let rule = &program.rules[candidate.rule];
            let aggregated = rule.aggregate.as_ref();
            if aggregated.is_none_or(|aggregate| aggregate.table != table) {
                continue;
            }
            let Some(group) = self.aggregate_group(&candidate, &values) else {
                continue;
            };

            let mut proofs = Vec::new();
            let mut cut = group.witnesses.len() > limit;
            for witness in group.witnesses.iter().take(limit) {
                match self.premises(rule, &group.positions, witness)? {
                    Some(premises) => {
                        let witness = witness[..rule.variables].to_vec();
                        let matches = Some(group.matches);
                        proofs.push(candidate.derived(witness, premises, matches, false));
                    }
                    None => cut = true,
                }
            }
            return Ok(GroupProofs { proofs, cut });
        }

        Ok(GroupProofs::default())
    }

    /// Returns the group of a fact of an aggregate head,
    /// or `None` if the rule has no match for it.
    ///
    /// The group columns ground the body, and the group's contributions are counted.
    fn aggregate_group(
        &mut self,
        candidate: &CandidateApplication<'_>,
        values: &[DataValue],
    ) -> Option<AggregateGroup> {
        let program = self.program;
        let rule = &program.rules[candidate.rule];
        let aggregate = rule
            .aggregate
            .as_ref()
            .expect("an aggregate candidate's rule carries its aggregate");

        let mut grounding: Vec<(usize, DataValue)> = Vec::new();
        let mut results: Vec<(usize, StorageValue)> = Vec::new();
        for ((reference, value), &encoded) in
            aggregate.columns.iter().zip(values).zip(candidate.row)
        {
            match *reference {
                AggregateColumn::Group(index) => {
                    grounding.push((aggregate.group[index], value.clone()))
                }
                AggregateColumn::Result(index) => results.push((index, encoded)),
                AggregateColumn::Post(_) => {}
            }
        }

        let mut witnesses = self.witnesses(candidate.rule, &grounding, candidate.step);
        let positions = combined_positions(rule);

        // A group column that only a computed head column reads is not grounded,
        // so the witnesses can be those of several groups.
        // They are narrowed to the groups whose aggregation gives the fact.
        // If no group gives it, as with a value that a nondeterministic function draws,
        // the witnesses of all these groups are kept.
        let groups = if grounding.len() < aggregate.group.len() {
            self.groups_of_fact(candidate, &grounding)
        } else {
            HashSet::new()
        };
        if !groups.is_empty() {
            witnesses.retain(|witness| {
                let group: Vec<StorageValue> = aggregate
                    .group
                    .iter()
                    .map(|&column| witness[positions[column]])
                    .collect();
                groups.contains(&group)
            });
        }
        if witnesses.is_empty() {
            return None;
        }

        // The summary of the group is the number of distinct contributions
        // that the first aggregate ranged over within it.
        let matches = match aggregate.functions.first() {
            Some(spec) => {
                let scope = scope_columns(rule, spec);
                let mut seen = HashSet::new();
                for witness in &witnesses {
                    let projected: Vec<StorageValue> = scope
                        .iter()
                        .map(|&column| witness[positions[column]])
                        .collect();
                    seen.insert(projected);
                }

                seen.len()
            }
            None => witnesses.len(),
        };

        // A min or max result names a witness row, the one that achieves it.
        let achieved = results.iter().find_map(|&(spec_index, value)| {
            let spec = &aggregate.functions[spec_index];
            matches!(spec.kind, AggregateKind::Min | AggregateKind::Max)
                .then_some(spec.input)
                .flatten()
                .map(|input| AchievedResult {
                    column: positions[input],
                    value,
                })
        });

        Some(AggregateGroup {
            witnesses,
            positions,
            matches,
            achieved,
        })
    }

    /// Attempts to explain a fact of an aggregate head by its [group](Self::aggregate_group).
    ///
    /// The proof has the number of the group's contributions,
    /// and the premises of the first witness whose premises are all proven.
    /// For a min or max result, this is a witness that achieves the result.
    /// Without such a witness, the proof has no premises.
    fn attempt_aggregate(
        &mut self,
        candidate: &CandidateApplication<'_>,
        values: &[DataValue],
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
        let program = self.program;
        let rule = &program.rules[candidate.rule];
        let Some(AggregateGroup {
            witnesses,
            positions,
            matches,
            achieved,
        }) = self.aggregate_group(candidate, values)
        else {
            return Ok(None);
        };

        // The first of these witnesses whose premises are all proven explains the fact.
        for witness in &witnesses {
            if let Some(AchievedResult { column, value }) = achieved
                && witness[column] != value
            {
                continue;
            }
            if let Some(premises) = self.premises(rule, &positions, witness)? {
                // The variables come first in a witness, and the node keeps their values.
                let witness = witness[..rule.variables].to_vec();
                return Ok(Some(candidate.derived(
                    witness,
                    premises,
                    Some(matches),
                    false,
                )));
            }
        }

        // The group exists even if no witness is fully proven, and the summary explains it.
        Ok(Some(candidate.derived(
            Vec::new(),
            Vec::new(),
            Some(matches),
            false,
        )))
    }

    /// Returns the groups that an aggregate rule aggregates to a fact,
    /// each by its values in the group columns.
    ///
    /// `columns` grounds the body, as far as the fact fixes the group columns.
    fn groups_of_fact(
        &mut self,
        candidate: &CandidateApplication<'_>,
        columns: &[(usize, DataValue)],
    ) -> HashSet<Vec<StorageValue>> {
        let program = self.program;
        let rule = &program.rules[candidate.rule];
        let aggregate = rule
            .aggregate
            .as_ref()
            .expect("an aggregate candidate's rule carries its aggregate");
        let BodyPlan {
            mut plan,
            space,
            result,
            context,
        } = self.body_plan(candidate.rule, columns, candidate.step);

        let mut read = space.columns(&aggregate.group);
        for spec in &aggregate.functions {
            for marker in space.columns(&scope_columns(rule, spec)) {
                if !read.contains(&marker) {
                    read.push(marker);
                }
            }
        }
        let projected = plan.project(result, read);
        let AggregatedRows { node, group, head } =
            aggregated_rows(&mut plan, &space, rule, aggregate, projected);

        // The rows have the group columns first, and the head's columns where they are not
        // group columns already.
        let width = group.len();
        let mut listed = group;
        let positions: Vec<usize> = head
            .iter()
            .map(|marker| {
                let known = listed.iter().position(|other| other == marker);
                known.unwrap_or_else(|| {
                    listed.push(*marker);
                    listed.len() - 1
                })
            })
            .collect();
        let rows = plan.project(node, listed);
        let output = plan.output(rows);
        let results = plan.execute(self.manager, self.dictionary, context);

        let mut groups = HashSet::new();
        results.outputs[output].for_each_row(|row| {
            let fact = positions.iter().map(|&position| &row[position]);
            if fact.eq(candidate.row) {
                groups.insert(row[..width].to_vec());
            }
        });
        groups
    }

    /// Extends the grounding of a body by a fact of an existential insert with the frontier
    /// columns that the fact's atom lacks.
    ///
    /// The application at `step` made each null for one frontier tuple,
    /// and gave it to every insert with its existential variable.
    /// So the row with a known null that the application added to the table of another insert
    /// has the values of that insert's frontier columns, and the nulls of its other
    /// existential variables.
    fn ground_by_nulls(
        &mut self,
        existential: &ExistentialHead,
        grounding: &mut InsertGrounding,
        step: u64,
    ) {
        let mut pending: Vec<&ExistentialAtom> = existential.inserts.iter().collect();
        while grounding.columns.len() < existential.frontier.len() {
            let known = pending.iter().position(|insert| {
                insert.columns.iter().any(|term| {
                    matches!(term, ExistentialTerm::Existential(slot)
                        if grounding.nulls.contains_key(slot))
                })
            });
            let Some(known) = known else {
                return;
            };
            let insert = pending.swap_remove(known);
            let Some(row) = self.row_with_nulls(insert, &grounding.nulls, step) else {
                continue;
            };

            for (term, &value) in insert.columns.iter().zip(&row) {
                match term {
                    ExistentialTerm::Frontier(slot) => {
                        let column = existential.frontier[*slot];
                        if grounding.columns.iter().all(|&(bound, _)| bound != column) {
                            let value = decode_stored(self.dictionary, value).to_owned();
                            grounding.columns.push((column, value));
                        }
                    }
                    ExistentialTerm::Existential(slot) => {
                        grounding.nulls.entry(*slot).or_insert(value);
                    }
                    ExistentialTerm::Constant(_) => {}
                }
            }
        }
    }

    /// Returns the row of an existential insert's table that the application at `step` added
    /// and that has the given nulls at the insert's existential columns, as far as they are
    /// known, or `None` if the table has no such row.
    fn row_with_nulls(
        &mut self,
        insert: &ExistentialAtom,
        nulls: &HashMap<usize, StorageValue>,
        step: u64,
    ) -> Option<Vec<StorageValue>> {
        let table = insert.table;
        let mut plan = OperationPlan::new();
        let markers: Vec<Marker> = insert.columns.iter().map(|_| plan.marker()).collect();
        let known_null = |term: &ExistentialTerm| match term {
            ExistentialTerm::Existential(slot) => nulls.get(slot).copied(),
            _ => None,
        };

        // The columns with a known null come first, so that the rows are found by them.
        let mut positions: Vec<usize> = (0..markers.len()).collect();
        positions.sort_by_key(|&column| known_null(&insert.columns[column]).is_none());
        let order: Vec<Marker> = positions.iter().map(|&column| markers[column]).collect();

        let end = self.aligned_end(table, step + 1);
        let loaded = plan.load(table, Revision(0)..end, markers.clone());
        let mut node = plan.join(vec![loaded], order.clone());
        for (term, &marker) in insert.columns.iter().zip(&markers) {
            if let Some(null) = known_null(term) {
                let null = decode_stored(self.dictionary, null).to_owned();
                node = plan.filter(
                    node,
                    FilterSpec::from_program(vec![marker], same_constant(null)),
                );
            }
        }
        let found = plan.project(node, order);
        plan.output(found);

        let in_table_order = |ordered: &[StorageValue]| {
            let mut row = ordered.to_vec();
            for (&column, &value) in positions.iter().zip(ordered) {
                row[column] = value;
            }

            row
        };
        let (manager, dictionary) = (&mut *self.manager, &mut *self.dictionary);
        let found = plan.find_row(manager, dictionary, self.context, |manager, ordered| {
            let row = in_table_order(ordered);
            let added = manager.revision_of(table, &row) == Some(Revision(step));
            Verdict::for_row(ordered, added)
        })?;

        Some(in_table_order(&found))
    }

    /// Returns the proofs of a witness's premises, one per body atom of the rule,
    /// or `None` if a premise has no proof.
    ///
    /// `positions` has the position in the witness of each of the rule's columns.
    fn premises(
        &mut self,
        rule: &CompiledRule,
        positions: &[usize],
        witness: &[StorageValue],
    ) -> Result<Option<Vec<Rc<ProvenRow>>>, Diagnostic> {
        let mut premises = Vec::with_capacity(rule.body.len());
        for atom in &rule.body {
            let premise: Vec<StorageValue> = atom
                .variables
                .iter()
                .map(|&variable| witness[positions[variable]])
                .collect();
            match self.search(atom.table, &premise)? {
                Some(node) => premises.push(node),
                None => return Ok(None),
            }
        }

        Ok(Some(premises))
    }

    /// Returns the first witness of a rule's body grounded by the head fact:
    /// the first row that the body has over the data before the application step.
    ///
    /// The witness has the value of each variable, in the rule's order.
    /// The body is evaluated only until it has such a row, however many rows it has.
    fn first_witness(
        &mut self,
        rule_index: usize,
        grounding: &[(usize, DataValue)],
        step: u64,
    ) -> Option<Vec<StorageValue>> {
        let BodyPlan {
            mut plan,
            space,
            result,
            context,
        } = self.body_plan(rule_index, grounding, step);
        let mut check = self.premise_check(rule_index, step);

        // Without the computed columns, the result has the rows of the body's join,
        // which the plan finds one at a time.
        let variables = plan.project(result, space.order);
        plan.output(variables);
        debug_assert!(
            plan.finds_rows_in_joins(),
            "the witnesses of a body are found one at a time"
        );

        plan.find_row(
            self.manager,
            self.dictionary,
            context,
            |manager, witness| check.judge(manager, witness),
        )
    }

    /// Runs the rule's body grounded by the head fact over the data before the application step,
    /// and returns every witness.
    ///
    /// A witness is a distinct combined row,
    /// with the variables in the rule's order and then the computed columns.
    fn witnesses(
        &mut self,
        rule_index: usize,
        grounding: &[(usize, DataValue)],
        step: u64,
    ) -> Vec<Vec<StorageValue>> {
        let BodyPlan {
            mut plan,
            result,
            context,
            ..
        } = self.body_plan(rule_index, grounding, step);
        let mut check = self.premise_check(rule_index, step);

        let output = plan.output(result);
        let results = plan.execute(self.manager, self.dictionary, context);

        let mut witnesses = Vec::new();
        results.outputs[output].for_each_row(|witness| {
            if check.judge(self.manager, witness) == Verdict::Accept {
                witnesses.push(witness.to_vec());
            }
        });
        witnesses
    }

    /// Plans the rule's body grounded by the head fact, as the application at the step
    /// evaluated it.
    ///
    /// Each body table is read up to the end of the block that contains the step.
    /// The conditions over values that a nondeterministic function draws are left out:
    /// they held for the values that the application drew.
    fn body_plan(
        &self,
        rule_index: usize,
        grounding: &[(usize, DataValue)],
        step: u64,
    ) -> BodyPlan<'a> {
        let program = self.program;
        let rule = &program.rules[rule_index];
        let mut plan = OperationPlan::new();
        let space = BodySpace::new(&mut plan, rule).without_drawn_conditions();

        // One join over all body atoms, each restricted to the data before the application,
        // rounded up to its table's blocks. The grounding contains the head fact's values.
        let mut inputs = Vec::with_capacity(rule.body.len());
        for atom in &rule.body {
            let end = self.aligned_end(atom.table, step);
            inputs.push(plan.load(atom.table, Revision(0)..end, space.atom_markers(atom)));
        }

        let node = space.join(&mut plan, inputs, space.order.clone(), grounding);

        // Negations hold against the saturated store, exactly as at application time.
        let (result, _) =
            space.subtract_negations(&mut plan, node, Revision(0)..Revision(self.now));

        BodyPlan {
            plan,
            space,
            result,
            context: self.context,
        }
    }

    /// Returns the check that the premises of a witness of the rule were added before the step.
    ///
    /// A body table is read up to the end of the block that contains the step.
    /// If the block ends after the step, the read also returns rows added from the step on,
    /// so the premises from such a read are checked.
    /// A body table read up to exactly the step returns no such rows.
    fn premise_check(&self, rule_index: usize, step: u64) -> PremiseCheck<'a> {
        let program = self.program;
        let rule = &program.rules[rule_index];
        let positions = combined_positions(rule);

        let mut premises: Vec<CheckedPremise<'a>> = rule
            .body
            .iter()
            .filter(|atom| self.aligned_end(atom.table, step) > Revision(step))
            .map(|atom| {
                let columns = atom.variables.iter().map(|&id| positions[id] + 1);
                CheckedPremise {
                    atom,
                    prefix: columns.max().unwrap_or(0),
                }
            })
            .collect();
        premises.sort_by_key(|premise| premise.prefix);

        PremiseCheck {
            premises,
            positions,
            step,
            premise: Vec::new(),
        }
    }
}

/// The proofs of one fact of an aggregate head, one for each match of its group.
#[derive(Debug, Default)]
pub(super) struct GroupProofs {
    /// The proofs.
    pub(super) proofs: Vec<Rc<ProvenRow>>,
    /// Whether the group has matches that `proofs` leaves out:
    /// more than were asked for, or one with a premise that has no proof.
    pub(super) cut: bool,
}

/// The matches that a fact of an aggregate head summarizes.
struct AggregateGroup {
    /// The witness of each match.
    witnesses: Vec<Vec<StorageValue>>,
    /// The position in a witness of each of the rule's columns.
    positions: Vec<usize>,
    /// The number of distinct contributions that the first aggregate ranged over.
    matches: usize,
    /// For a min or max result, the result and where a witness has it.
    achieved: Option<AchievedResult>,
}

/// The result of a min or max aggregate, and the column of a witness that it was taken from.
#[derive(Debug, Clone, Copy)]
struct AchievedResult {
    /// The position of the column in a witness.
    column: usize,
    /// The result.
    value: StorageValue,
}

/// The plan of a rule's body grounded by a head fact.
struct BodyPlan<'r> {
    /// The plan, without an output.
    plan: OperationPlan,
    /// The rule's columns in the plan.
    space: BodySpace<'r>,
    /// The node of the body's result, with the variables in the rule's order
    /// and then the computed columns.
    result: NodeId,
    /// The engine's evaluation context, in which the plan is executed.
    context: EvaluationContext,
}

/// The check that the premises of a witness were added before an application step,
/// so that every premise is older than the fact it supports.
struct PremiseCheck<'r> {
    /// The premises that are checked, in ascending order of their prefixes.
    premises: Vec<CheckedPremise<'r>>,
    /// The position in a witness of each of the rule's columns.
    positions: Vec<usize>,
    /// The application step.
    step: u64,
    /// The buffer that each premise is assembled in.
    premise: Vec<StorageValue>,
}

/// A premise that a [PremiseCheck] checks, given by its body atom.
struct CheckedPremise<'r> {
    /// The body atom.
    atom: &'r BodyAtom,
    /// The number of leading columns of a witness that contain every variable of the atom.
    ///
    /// The witnesses that agree on these columns have the same premise.
    prefix: usize,
}

impl PremiseCheck<'_> {
    /// Returns the verdict on a witness, which is accepted if each checked premise was added
    /// before the step.
    ///
    /// A premise added later rejects every witness that has it.
    /// Of several such premises, the one with the shortest prefix decides,
    /// since it rejects the most witnesses.
    fn judge(&mut self, manager: &TableManager, witness: &[StorageValue]) -> Verdict {
        for checked in &self.premises {
            let atom = checked.atom;
            self.premise.clear();
            self.premise.extend(
                atom.variables
                    .iter()
                    .map(|&variable| witness[self.positions[variable]]),
            );
            if !added_before(manager, atom.table, &self.premise, self.step) {
                return Verdict::Reject {
                    prefix: checked.prefix,
                };
            }
        }

        Verdict::Accept
    }
}

/// Returns whether the table's row was added before the step.
pub(super) fn added_before(
    manager: &TableManager,
    table: TableId,
    row: &[StorageValue],
    step: u64,
) -> bool {
    manager
        .revision_of(table, row)
        .is_some_and(|added| added.0 < step)
}

/// The values that a head which writes a fact fixes for the rule's columns,
/// with which the rule's body is grounded.
struct BodyGrounding {
    /// The value of each rule column that the head fixes, by column.
    columns: Vec<(usize, DataValue)>,
    /// Whether a head column was left out since it calls a nondeterministic function,
    /// such as `RAND()`.
    ///
    /// Such a value cannot be reproduced,
    /// so the premises explain the fact except for that column.
    nondeterministic: bool,
}

/// Returns the grounding of a rule's body by one ordinary head that writes the fact.
fn head_grounding(rule: &CompiledRule, head: &HeadAtom, values: &[DataValue]) -> BodyGrounding {
    let mut columns: Vec<(usize, DataValue)> = Vec::new();
    let mut nondeterministic = false;
    for (&column, value) in head.columns.iter().zip(values) {
        if column >= rule.variables
            && rule.computed[column - rule.variables]
                .program
                .is_nondeterministic()
        {
            nondeterministic = true;
            continue;
        }

        columns.push((column, value.clone()));
    }

    BodyGrounding {
        columns,
        nondeterministic,
    }
}

/// The grounding of a rule's body by a fact of one existential insert.
struct InsertGrounding {
    /// The value of each frontier column that is known, by rule column.
    columns: Vec<(usize, DataValue)>,
    /// The null of each existential variable that is known, by the variable's number.
    nulls: HashMap<usize, StorageValue>,
}

/// Returns the grounding of a rule's body by one existential insert that writes the fact.
///
/// Frontier columns ground the body, existential columns must contain consistent nulls,
/// and constants must match.
/// Returns `None` if the insert cannot have written the fact.
fn insert_grounding(
    existential: &ExistentialHead,
    insert: &ExistentialAtom,
    values: &[DataValue],
    row: &[StorageValue],
) -> Option<InsertGrounding> {
    let mut grounding: Vec<(usize, DataValue)> = Vec::new();
    let mut nulls: HashMap<usize, StorageValue> = HashMap::new();
    for ((term, value), &encoded) in insert.columns.iter().zip(values).zip(row) {
        match term {
            ExistentialTerm::Frontier(slot) => {
                let column = existential.frontier[*slot];
                match grounding.iter().find(|&&(bound, _)| bound == column) {
                    Some((_, bound)) if bound != value => return None,
                    Some(_) => {}
                    None => grounding.push((column, value.clone())),
                }
            }
            ExistentialTerm::Existential(slot) => {
                if !matches!(value.as_ref(), ValueRef::Null(_)) {
                    return None;
                }

                match nulls.get(slot) {
                    Some(&seen) if seen != encoded => return None,
                    _ => {
                        nulls.insert(*slot, encoded);
                    }
                }
            }
            ExistentialTerm::Constant(constant) => {
                if constant != value {
                    return None;
                }
            }
        }
    }

    Some(InsertGrounding {
        columns: grounding,
        nulls,
    })
}
