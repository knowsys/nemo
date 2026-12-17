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
    plan::{NodeId, OperationPlan, Verdict},
    storage::StorageValue,
    value::{DataValue, ValueRef},
};

use crate::{
    diagnostics::EngineError,
    engine::{
        Engine,
        compile::compiled::{
            AggregateColumn, BodyAtom, CompiledProgram, CompiledRule, ExistentialAtom,
            ExistentialHead, ExistentialTerm, HeadAtom,
        },
        evaluate::{
            application::{LoggedApplication, scope_columns},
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

/// The outcome of one fact that a search met.
#[derive(Debug)]
pub(super) struct Outcome {
    /// The fact's proof, or `None` if it has none.
    proven: Option<Rc<ProvenRow>>,
    /// The number of levels of derivations that the search followed, counted from the fact,
    /// or `None` for all of them.
    levels: Option<usize>,
}

impl Outcome {
    /// Returns whether the outcome is that of a search which followed `levels` levels,
    /// counted from the fact, or more.
    fn follows(&self, levels: Option<usize>) -> bool {
        match (self.levels, levels) {
            (None, _) => true,
            (Some(followed), Some(levels)) => followed >= levels,
            (Some(_), None) => false,
        }
    }
}

/// The outcome of every fact that a search met, by table and row.
pub(super) type Outcomes = HashMap<(TableId, Vec<StorageValue>), Outcome>;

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
    /// The number of levels of derivations that the search follows, counted from the fact that
    /// it is at, or `None` for all of them.
    levels: Option<usize>,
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
            levels: None,
            outcomes,
        })
    }

    /// Bounds the search to the derivations of `levels` levels, counted from each fact that it
    /// is asked for.
    ///
    /// A derived fact below these levels is proven without its derivation.
    pub(super) fn within(mut self, levels: usize) -> Self {
        self.levels = Some(levels);
        self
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
        if let Some(known) = self.outcomes.get(&key)
            && known.follows(self.levels)
        {
            return Ok(known.proven.clone());
        }

        // The revision at which the fact was added decides the outcome.
        // Without one, the fact is not stored. An extensional revision makes the fact a leaf,
        // and a derived one names the application, which is followed if a level is left.
        let leaf = |proof: Explanation| {
            Some(Rc::new(ProvenRow {
                table,
                row: row.to_vec(),
                proof,
            }))
        };
        let mut proven = None;
        if let Some(revision) = self.manager.revision_of(table, row) {
            if self.is_extensional(table, revision) {
                proven = leaf(Explanation::Loaded);
            } else if self.levels == Some(0) {
                proven = leaf(Explanation::LeftOut);
            } else {
                for candidate in self.candidates(table, row, revision) {
                    proven = self.attempt(&candidate)?;
                    if proven.is_some() {
                        break;
                    }
                }
            }
        }

        let outcome = Outcome {
            proven: proven.clone(),
            levels: self.levels,
        };
        self.outcomes.insert(key, outcome);
        Ok(proven)
    }

    /// Returns a proof of a premise of the fact that the search is at, as [search](Self::search)
    /// does, one level below that fact.
    ///
    /// The search follows the fact's derivation, so it has a level left.
    pub(super) fn search_premise(
        &mut self,
        table: TableId,
        row: &[StorageValue],
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
        let levels = self.levels;
        self.levels = levels.map(|levels| levels - 1);
        let proven = self.search(table, row);
        self.levels = levels;

        proven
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

        // An ordinary head grounds the body through its columns. An
        // existential insert grounds it through its frontier columns,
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
                if let Some(columns) = insert_grounding(existential, insert, &values, candidate.row)
                {
                    groundings.push(BodyGrounding {
                        columns,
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

            // The premises were added before the fact, so each of them has a proof,
            // unless the application that derived it cannot be evaluated again,
            // as with a condition that calls a nondeterministic function.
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

    /// Attempts to explain a fact of an aggregate head.
    ///
    /// The group columns ground the body, and the group's contributions are counted.
    /// A min or max result also has the premises of the witness row that achieves it,
    /// if they are all proven.
    fn attempt_aggregate(
        &mut self,
        candidate: &CandidateApplication<'_>,
        values: &[DataValue],
    ) -> Result<Option<Rc<ProvenRow>>, Diagnostic> {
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

        let witnesses = self.witnesses(candidate.rule, &grounding, candidate.step);
        if witnesses.is_empty() {
            return Ok(None);
        }

        let positions = combined_positions(rule);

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
        let keep = results.iter().find_map(|&(spec_index, target)| {
            let spec = &aggregate.functions[spec_index];
            matches!(spec.kind, AggregateKind::Min | AggregateKind::Max)
                .then_some(spec.input)
                .flatten()
                .map(|input| (positions[input], target))
        });

        // The first of these witnesses whose premises are all proven explains the fact.
        for witness in &witnesses {
            if let Some((column, value)) = keep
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
            match self.search_premise(atom.table, &premise)? {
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
    fn body_plan(
        &self,
        rule_index: usize,
        grounding: &[(usize, DataValue)],
        step: u64,
    ) -> BodyPlan<'a> {
        let program = self.program;
        let rule = &program.rules[rule_index];
        let mut plan = OperationPlan::new();
        let space = BodySpace::new(&mut plan, rule);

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
) -> Option<Vec<(usize, DataValue)>> {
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

    Some(grounding)
}
