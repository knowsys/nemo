//! Semi-naive evaluation to the fixpoint.
//!
//! A run first [reads](super::read) the imports that no run has read yet.
//! Each stratum is then evaluated in iterations over its *active* rules,
//! which are the rules that can fire in the stratum.
//! An iteration applies each active rule without an existential head once,
//! and then, if these derived nothing, each active rule with an existential head once.
//! So the rules with an existential head are applied only when the other rules derive
//! nothing more from the rows stored before the iteration.
//! The stratum is done after an iteration that derives nothing.
//! Between iterations, the tables' revision blocks are consolidated.
//!
//! The rule of a bound SPARQL import is a *fetch rule*:
//! its application queries the endpoint instead of joining.
//! A run is suspended if a fetch rule needs data from the network,
//! and continues at the rule application where it was suspended.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use nemo_physical::{
    diagnostics::Diagnostic,
    management::{ColumnOrder, MergePolicy, Revision, TableId},
    stopwatch::Stopwatch,
    trie::Trie,
    value::ReferencedTypes,
};

use crate::{
    diagnostics::{AboutPredicate, AboutResource, EngineError, TranslationError},
    engine::{
        Engine,
        compile::compiled::{CompiledFetch, CompiledProgram, CompiledRule},
        evaluate::{
            PlanEnvironment,
            application::{self, Applied, DeltaWindow},
            fetch::{self, FetchOutcome, Fetched, PendingFetch},
            read::SuspendedRead,
        },
        loaded::LoadedProgram,
        remote::{PendingRequest, Progress, Response, Suspension},
        stores::predicate_of,
    },
    model::Span,
    telemetry::EngineEvent,
};

/// A run suspended until the requests of a fetch have responses:
/// the suspended fetch, and the position from which the run continues.
#[derive(Debug)]
pub(in crate::engine) struct SuspendedReasoning {
    /// The stratum the run was in.
    stratum: usize,
    /// The stratum's active rules.
    active: Vec<usize>,
    /// The position of the suspended application among the active rules.
    next: usize,
    /// The step at which the iteration began.
    iteration_start: u64,
    /// The number of rows that the iteration stored before the run was suspended.
    derived: usize,
    /// The suspended fetch.
    fetch: Box<PendingFetch>,
}

impl SuspendedReasoning {
    /// Returns the requests without a response yet.
    pub(in crate::engine) fn pending(&self) -> Vec<PendingRequest> {
        self.fetch.slots.pending().collect()
    }

    /// Returns whether some request has no response yet.
    pub(in crate::engine) fn has_pending(&self) -> bool {
        self.fetch.slots.has_pending()
    }

    /// Records the response to the request with the given id, if such a request is pending.
    pub(in crate::engine) fn respond(&mut self, id: u64, response: Response) {
        self.fetch.slots.respond(id, response);
    }
}

/// The tally of one fetch rule's requests during a run.
///
/// It counts the requests, those that failed and were skipped under `on_error: warn`,
/// and the rows of the responses that were not valid solutions.
/// They are reported when the run ends, with one warning of each kind per import.
#[derive(Debug)]
pub(in crate::engine) struct FetchTally {
    /// The endpoint queried.
    endpoint: String,
    /// The import's predicate.
    predicate: String,
    /// The table that the fetches give rows, whose derived rows the warnings about them go
    /// with.
    table: TableId,
    /// The directive's source position.
    span: Option<Span>,
    /// The number of requests sent.
    sent: u64,
    /// The number of requests that failed.
    failed: u64,
    /// The number of binding combinations that the failed requests carried.
    unasked: u64,
    /// Why the first failed request failed.
    first: Option<String>,
    /// The number of rows in the responses that were not valid solutions.
    malformed: u64,
    /// The number of binding rows left out because they contain a blank node that an endpoint
    /// returned.
    blank_bindings: u64,
}

/// How a rule application ended.
// The outcome is returned once per application, unboxed,
// since boxing it would allocate for every application.
#[allow(clippy::large_enum_variant)]
enum ApplicationOutcome {
    /// The rule was applied, with this result.
    Applied(Applied),
    /// The application is suspended until the requests of this fetch have responses.
    Suspended(Box<PendingFetch>),
}

/// How an application, and the storing of its rows, ended within an iteration.
enum StoreOutcome {
    /// It stored this many rows.
    Stored(usize),
    /// It is suspended until its requests have responses.
    Suspended(Box<PendingFetch>),
}

/// How an iteration over a stratum's active rules ended.
enum IterationOutcome {
    /// The iteration ended, after its last rule or before its rules with an existential head.
    Completed,
    /// The run was cancelled before the iteration's last rule.
    Cancelled,
    /// The application at this position among the active rules is suspended.
    Suspended {
        /// The position of the suspended application among the active rules.
        next: usize,
        /// The suspended fetch.
        fetch: Box<PendingFetch>,
    },
}

/// How the iterations of a run ended.
enum RunOutcome {
    /// The run reached the fixpoint.
    Fixpoint,
    /// The run was cancelled before the fixpoint.
    Cancelled,
    /// The run is suspended until the requests of a fetch have responses.
    Suspended(SuspendedReasoning),
}

/// Returns an application's nonempty outputs grouped by table.
///
/// The outputs of the heads that derive into one table are merged before they are stored,
/// since a table accepts one batch per revision.
fn group_per_table(outputs: Vec<(TableId, Trie)>) -> HashMap<TableId, Vec<Trie>> {
    let mut per_table: HashMap<TableId, Vec<Trie>> = HashMap::new();
    for (table, trie) in outputs {
        if !trie.is_empty() {
            per_table.entry(table).or_default().push(trie);
        }
    }

    per_table
}

impl Engine {
    /// Applies one rule at a step:
    /// a join for an ordinary rule, and a fetch from the endpoint for a fetch rule.
    ///
    /// A fetch is suspended until its requests have responses.
    /// `suspended` is the suspended fetch to continue, if any.
    /// `observe` asks for observations of the semi-naive variants, for telemetry.
    fn apply_rule(
        &mut self,
        rule: &CompiledRule,
        index: usize,
        step: u64,
        observe: bool,
        suspended: Option<Box<PendingFetch>>,
    ) -> Result<ApplicationOutcome, Diagnostic> {
        let window = DeltaWindow {
            last: self.run.last_applied[index],
            now: step,
        };

        let mut environment = PlanEnvironment {
            manager: &mut self.stores.manager,
            dictionary: &mut self.stores.dictionary,
            context: self.context,
        };
        if let Some(fetch) = &rule.fetch {
            let outcome = fetch::apply(
                rule,
                index,
                window,
                &mut environment,
                suspended.map(|suspended| *suspended),
                &mut self.request_ids,
            )?;
            let (applied, fetched) = match outcome {
                FetchOutcome::Suspended(pending) => {
                    return Ok(ApplicationOutcome::Suspended(Box::new(pending)));
                }
                FetchOutcome::Applied(applied, fetched) => (*applied, fetched),
            };
            if fetched.requests > 0 || fetched.malformed > 0 || fetched.blank_bindings > 0 {
                self.tally_fetch(rule, index, fetch, &fetched);
            }
            if fetched.requests > 0 {
                self.settings.telemetry.record(&EngineEvent::Fetched {
                    rule: index,
                    endpoint: fetch.endpoint.clone(),
                    requests: fetched.requests,
                    rows: fetched.rows,
                });
            }

            return Ok(ApplicationOutcome::Applied(applied));
        }

        debug_assert!(suspended.is_none(), "only a fetch is suspended");
        let skeleton = self.run.skeletons.of(index, rule);

        Ok(ApplicationOutcome::Applied(application::apply(
            rule,
            skeleton,
            window,
            &mut environment,
            observe,
        )))
    }

    /// Adds a fetch application's requests, failures, and malformed rows to its rule's
    /// tally for the run.
    fn tally_fetch(
        &mut self,
        rule: &CompiledRule,
        index: usize,
        fetch: &CompiledFetch,
        fetched: &Fetched,
    ) {
        let table = rule.heads.first().expect("a fetch rule has its head").table;
        let tally = self
            .run
            .fetch_tallies
            .entry(index)
            .or_insert_with(|| FetchTally {
                endpoint: fetch.endpoint.clone(),
                predicate: fetch.predicate.clone(),
                table,
                span: fetch.span,
                sent: 0,
                failed: 0,
                unasked: 0,
                first: None,
                malformed: 0,
                blank_bindings: 0,
            });
        tally.sent += fetched.requests;
        tally.malformed += fetched.malformed;
        tally.blank_bindings += fetched.blank_bindings;
        tally.failed += fetched.failed;
        tally.unasked = tally.unasked.saturating_add(fetched.unasked);
        if tally.first.is_none() {
            tally.first.clone_from(&fetched.first_failure);
        }
    }

    /// Reports the malformed rows, the blank-node bindings and the failed requests that
    /// fetches skipped during the run, one warning of each kind per import,
    /// and resets the tallies.
    fn report_fetch_tallies(&mut self) {
        let mut tallies: Vec<(usize, FetchTally)> = std::mem::take(&mut self.run.fetch_tallies)
            .into_iter()
            .collect();
        tallies.sort_unstable_by_key(|(rule, _)| *rule);
        for (_, tally) in tallies {
            if tally.malformed > 0 {
                self.reports.add_run_report(
                    TranslationError::MalformedRows {
                        count: tally.malformed.into(),
                        resource: tally.endpoint.clone(),
                    }
                    .at(tally.span)
                    .with_resource(tally.endpoint.clone())
                    .with_predicate(tally.predicate.clone()),
                    tally.table,
                    &self.sources,
                );
            }
            if tally.blank_bindings > 0 {
                self.reports.add_run_report(
                    TranslationError::BlankNodeBindings {
                        count: tally.blank_bindings.into(),
                        resource: tally.endpoint.clone(),
                    }
                    .at(tally.span)
                    .with_resource(tally.endpoint.clone())
                    .with_predicate(tally.predicate.clone()),
                    tally.table,
                    &self.sources,
                );
            }
            if tally.failed == 0 {
                continue;
            }

            let mut warning = TranslationError::RequestsFailed {
                failed: tally.failed.into(),
                sent: tally.sent.into(),
                resource: tally.endpoint.clone(),
                unasked: tally.unasked.into(),
            }
            .at(tally.span)
            .with_resource(tally.endpoint)
            .with_predicate(tally.predicate);
            if let Some(first) = tally.first {
                warning = warning.with_note(format!("the first failure was: {first}"));
            }

            self.reports
                .add_run_report(warning, tally.table, &self.sources);
        }
    }

    /// Reports the derivations that evaluation errors dropped during the run,
    /// one warning per predicate and kind of error.
    ///
    /// A warning belongs to the table of the first head of the rules that it is about.
    fn report_dropped_derivations(&mut self) {
        let mut dropped: Vec<_> = std::mem::take(&mut self.run.dropped).into_iter().collect();
        dropped.sort_unstable_by_key(|(table, _)| *table);
        for (table, errors) in dropped {
            let Some(predicate) = predicate_of(&self.stores.predicates, table) else {
                continue;
            };

            for (kind, count) in errors.iter() {
                let warning = EngineError::DroppedDerivations {
                    count: count.into(),
                    predicate: predicate.to_owned(),
                    kind: kind.to_string(),
                }
                .diagnostic();
                self.reports.add_run_report(warning, table, &self.sources);
            }
        }
    }

    /// Ends a run that was discarded while it was suspended, as a cancellation ends one.
    ///
    /// It reports what the run's fetches skipped, naming written predicates only,
    /// and the derivations that the run dropped.
    pub(in crate::engine) fn end_discarded_run(&mut self) {
        let mark = self.reports.mark();
        self.report_fetch_tallies();
        self.report_dropped_derivations();
        if let Some(LoadedProgram { written, .. }) = &self.loaded {
            self.reports
                .map_since(mark, |report| written.present(report));
        }
    }

    /// Starts or continues a run, until the fixpoint, a cancellation or a suspension
    /// (see [reason](Self::reason)).
    pub(in crate::engine) fn reason_to_fixpoint(&mut self) -> Result<Progress, Diagnostic> {
        if self.loaded.is_none() {
            return Err(EngineError::NoProgram.diagnostic());
        }

        // A suspended run continues where it was suspended.
        let (reading, resumed) = match self.suspension.take() {
            Some(Suspension::Reason(suspended)) => (None, Some(suspended)),
            Some(Suspension::Read(reading)) => (Some(reading), None),
            None => (Some(SuspendedRead::default()), None),
        };
        self.run.fixpoint = false;

        if let Some(reading) = reading
            && let Some(suspended) = self.read_unread_imports(reading)?
        {
            return Ok(self.suspend(Suspension::Read(suspended)));
        }

        // The run reads the program while it changes the rest of the engine.
        let program = Arc::clone(
            &self
                .loaded
                .as_ref()
                .expect("the engine has a program")
                .compiled,
        );

        // New input facts first invalidate the derived facts that depend on them through
        // negation, aggregation or the test of an existential head (see `drop_invalidated`).
        if resumed.is_none() {
            self.drop_invalidated(&program);
        }

        let outcome = self.iterate_strata(&program, resumed);
        let ended = match outcome {
            Ok(RunOutcome::Suspended(suspended)) => {
                return Ok(self.suspend(Suspension::Reason(suspended)));
            }
            Ok(ended) => ended,
            Err(problem) => {
                self.report_fetch_tallies();
                self.report_dropped_derivations();
                return Err(problem);
            }
        };
        self.report_fetch_tallies();
        self.report_dropped_derivations();
        let cancelled = matches!(ended, RunOutcome::Cancelled);
        if self.settings.telemetry.enabled() {
            self.settings.telemetry.record(&EngineEvent::Finished {
                fixpoint: !cancelled,
                derived: self.derived_fact_count() as u64,
                memory: self.memory_bytes() as u64,
            });
        }

        tracing::info!(
            derived = self.derived_fact_count(),
            steps = self.run.step,
            fixpoint = !cancelled,
            "reasoning finished"
        );
        if cancelled {
            return Err(EngineError::Cancelled.diagnostic());
        }

        self.run.fixpoint = true;
        Ok(Progress::Done)
    }

    /// Evaluates the strata in order, each to its fixpoint.
    ///
    /// A stratum is evaluated in iterations over its active rules until one derives nothing,
    /// and the tables of its rules are consolidated before its first iteration and between
    /// iterations.
    /// A continued run begins at the application where it was suspended.
    /// Returns how the run ended.
    fn iterate_strata(
        &mut self,
        program: &CompiledProgram,
        resumed: Option<SuspendedReasoning>,
    ) -> Result<RunOutcome, Diagnostic> {
        let strata = &program.strata;

        // The token is cleared where a public method starts or continues a run, not here.
        // One `reason()` continues its run after every fetch, and a cancellation that arrives
        // in between must stop it.
        tracing::info!(strata = strata.len(), step = self.run.step, "reasoning");
        let finished = Self::finished_tables(program, strata);
        let exact_rules = Self::exact_window_rules(program);
        let first = resumed.as_ref().map_or(0, |suspended| suspended.stratum);
        let mut resumed = resumed;
        for (stratum_index, stratum) in strata.iter().enumerate().skip(first) {
            // A continued stratum keeps its active rules, and continues its
            // iteration at the suspended application.
            let (active, mut entry) = match resumed.take() {
                Some(suspended) => {
                    let entry = (
                        suspended.next,
                        suspended.iteration_start,
                        suspended.derived,
                        suspended.fetch,
                    );
                    (suspended.active, Some(entry))
                }
                None => {
                    let active = Self::activate(program, stratum);

                    // The stratum's tables may hold blocks that earlier strata left apart,
                    // which the walls of its first iteration let merge before it reads them.
                    self.consolidate(program, &exact_rules, &active, self.run.step);
                    self.settings
                        .telemetry
                        .record(&EngineEvent::StratumStarted {
                            stratum: stratum_index,
                            rules: active.len(),
                        });
                    tracing::debug!(
                        stratum = stratum_index,
                        rules = active.len(),
                        "stratum started"
                    );
                    (active, None)
                }
            };

            // Iterate until an iteration stores no new rows.
            loop {
                let (next, iteration_start, before, suspended) = match entry.take() {
                    Some((next, iteration_start, before, fetch)) => {
                        (next, iteration_start, before, Some(fetch))
                    }
                    None => (0, self.run.step, 0, None),
                };
                let (derived, outcome) =
                    self.run_iteration(program, &active, next, before, suspended)?;
                match outcome {
                    IterationOutcome::Completed => {}
                    IterationOutcome::Cancelled => return Ok(RunOutcome::Cancelled),
                    IterationOutcome::Suspended { next, fetch } => {
                        return Ok(RunOutcome::Suspended(SuspendedReasoning {
                            stratum: stratum_index,
                            active,
                            next,
                            iteration_start,
                            derived,
                            fetch,
                        }));
                    }
                }

                tracing::debug!(stratum = stratum_index, derived, "iteration finished");
                self.report_iteration(stratum_index, derived);
                if derived == 0 {
                    break;
                }

                self.consolidate(program, &exact_rules, &active, iteration_start);
            }

            self.consolidate_finished(&exact_rules, &finished[stratum_index]);
        }

        Ok(RunOutcome::Fixpoint)
    }

    /// Returns, per stratum, the tables that it leaves final for the later strata:
    /// the tables that it writes and a later stratum reads, but no later stratum writes.
    fn finished_tables(program: &CompiledProgram, strata: &[Vec<usize>]) -> Vec<Vec<TableId>> {
        let mut last_writer: HashMap<TableId, usize> = HashMap::new();
        let mut last_reader: HashMap<TableId, usize> = HashMap::new();
        for (stratum, rules) in strata.iter().enumerate() {
            for &index in rules {
                let rule = &program.rules[index];
                for table in Self::head_tables(rule) {
                    last_writer.insert(table, stratum);
                }

                for table in Self::read_tables(rule) {
                    last_reader.insert(table, stratum);
                }
            }
        }

        let mut finished = vec![Vec::new(); strata.len()];
        for (table, stratum) in last_writer {
            if last_reader
                .get(&table)
                .is_some_and(|&reader| reader > stratum)
            {
                finished[stratum].push(table);
            }
        }

        finished
    }

    /// Returns the indices of the rules that must read
    /// [exact windows](CompiledRule::exact_windows), in rule order.
    fn exact_window_rules(program: &CompiledProgram) -> Vec<usize> {
        program
            .rules
            .iter()
            .enumerate()
            .filter(|(_, rule)| rule.exact_windows())
            .map(|(index, _)| index)
            .collect()
    }

    /// Returns the active rules of a stratum, which are the rules that can fire in it,
    /// with the rules that have an existential head last.
    fn activate(program: &CompiledProgram, stratum: &[usize]) -> Vec<usize> {
        let mut active: Vec<usize> = stratum
            .iter()
            .copied()
            .filter(|&index| !program.rules[index].never_fires)
            .collect();
        active.sort_by_key(|&index| program.rules[index].existential.is_some());

        active
    }

    /// Runs one iteration over a stratum's active rules from the given position on.
    ///
    /// The rules with an existential head are the last of `active`.
    /// The iteration ends before them if it has stored rows,
    /// so that they are applied only when the other rules derive nothing more from the rows
    /// stored before the iteration.
    /// The first application continues the suspended fetch in `suspended`, if given,
    /// and `before` is the number of rows that the iteration stored before it was suspended.
    /// Returns the number of rows that the iteration has stored, and how it ended.
    fn run_iteration(
        &mut self,
        program: &CompiledProgram,
        active: &[usize],
        from: usize,
        before: usize,
        mut suspended: Option<Box<PendingFetch>>,
    ) -> Result<(usize, IterationOutcome), Diagnostic> {
        let CompiledProgram { rules, types, .. } = program;
        let first_existential = active
            .iter()
            .position(|&index| rules[index].existential.is_some());

        let mut stored = before;
        for (position, &index) in active.iter().enumerate().skip(from) {
            if self.settings.cancel.is_cancelled() {
                return Ok((stored, IterationOutcome::Cancelled));
            }

            if Some(position) == first_existential && stored > 0 {
                break;
            }

            let rule = &rules[index];
            match self.apply_and_store(rule, index, types, suspended.take())? {
                StoreOutcome::Stored(rows) => stored += rows,
                StoreOutcome::Suspended(fetch) => {
                    let outcome = IterationOutcome::Suspended {
                        next: position,
                        fetch,
                    };
                    return Ok((stored, outcome));
                }
            }
        }

        Ok((stored, IterationOutcome::Completed))
    }

    /// Returns whether a rule's body has new rows since its last application.
    ///
    /// The tables' last nonempty revisions give the exact answer,
    /// however their blocks have merged.
    fn has_fresh_input(&self, rule: &CompiledRule, index: usize) -> bool {
        let last = Revision(self.run.last_applied[index]);

        rule.body.iter().any(|atom| {
            self.stores
                .manager
                .last_added(atom.table)
                .is_some_and(|added| added >= last)
        })
    }

    /// Applies one rule at the current step and stores what it derived.
    ///
    /// Returns the number of rows stored,
    /// or the suspended fetch whose requests need responses.
    /// A suspended application does not advance the step.
    /// A body without new rows since the rule's last application derives nothing,
    /// so the rule's delta window advances without building a plan.
    /// `types` contains the program's inferred column types.
    fn apply_and_store(
        &mut self,
        rule: &CompiledRule,
        index: usize,
        types: &ReferencedTypes,
        suspended: Option<Box<PendingFetch>>,
    ) -> Result<StoreOutcome, Diagnostic> {
        if suspended.is_none() && !self.has_fresh_input(rule, index) {
            self.run.last_applied[index] = self.run.step;
            return Ok(StoreOutcome::Stored(0));
        }

        let step = self.run.step;
        let begun = Stopwatch::start();
        let observe = self.settings.telemetry.enabled();
        let Applied {
            outputs,
            errors,
            timings,
            counts,
            observations,
        } = match self.apply_rule(rule, index, step, observe, suspended)? {
            ApplicationOutcome::Applied(applied) => applied,
            ApplicationOutcome::Suspended(fetch) => return Ok(StoreOutcome::Suspended(fetch)),
        };
        self.run.step += 1;
        self.run.applied += 1;
        for observation in observations {
            self.settings
                .telemetry
                .record(&EngineEvent::VariantObserved {
                    rule: index,
                    variant: observation.variant,
                    delta_rows: observation.delta_rows,
                    leading_rows: observation.leading_rows,
                    delta_leads: observation.delta_leads,
                });
        }

        let applied = begun.nanos();
        self.run.timings.apply += applied;
        self.run.timings.execution.absorb(&timings);
        self.run.timings.counts.absorb(&counts);
        self.run.last_applied[index] = step;
        let dropped = errors.total();
        self.run.errors.absorb(&errors);
        if dropped > 0
            && let Some(head) = rule.heads.first()
        {
            self.run
                .dropped
                .entry(head.table)
                .or_default()
                .absorb(&errors);
        }

        let per_table = group_per_table(outputs);
        let begun = Stopwatch::start();
        let stored = self.store_grouped(step, per_table, applied, types);
        let storing = begun.nanos();
        self.run.timings.store += storing;
        if stored > 0 {
            // Log which rule wrote this revision, for tracing.
            self.run.applications.push(application::LoggedApplication {
                rule: u32::try_from(index).unwrap_or(u32::MAX),
                step,
            });
        }

        self.settings.telemetry.record(&EngineEvent::RuleApplied {
            rule: index,
            step,
            duration: applied + storing,
            derived: stored as u64,
            dropped,
            execution: timings,
            counts,
        });
        tracing::trace!(
            rule = index,
            step,
            derived = stored,
            dropped,
            nanoseconds = applied + storing,
            "rule applied"
        );

        Ok(StoreOutcome::Stored(stored))
    }

    /// Stores an application's outputs at its step, one batch per table,
    /// and returns the number of rows stored.
    ///
    /// `applied` is the time the application took, in nanoseconds.
    /// A table that gains rows is charged this time, plus the time spent storing into it.
    /// A debug build checks the rows against the inferred column types in `types`.
    fn store_grouped(
        &mut self,
        step: u64,
        per_table: HashMap<TableId, Vec<Trie>>,
        applied: u64,
        types: &ReferencedTypes,
    ) -> usize {
        let mut stored = 0;
        for (table, mut tries) in per_table {
            let begun = Stopwatch::start();
            let trie = match tries.len() {
                1 => tries.pop().expect("one trie"),
                _ => Trie::merge(&tries.iter().collect::<Vec<_>>()),
            };
            self.assert_stored_trie(types, table, &trie);

            let arity = trie.arity();
            let added = self.stores.manager.add_trie(
                table,
                Revision(step),
                ColumnOrder::identity(arity),
                trie,
            );
            if added > 0 {
                *self.run.derivation_time.entry(table).or_default() += applied + begun.nanos();
            }

            stored += added;
        }

        stored
    }

    /// Reports a finished iteration to telemetry.
    ///
    /// Does nothing unless telemetry is enabled, since counting the stored rows reads every table.
    fn report_iteration(&mut self, stratum: usize, derived: usize) {
        if !self.settings.telemetry.enabled() {
            return;
        }

        let counts = self.fact_counts();
        let total = (counts.input + counts.derived) as u64;
        self.settings
            .telemetry
            .record(&EngineEvent::IterationFinished {
                stratum,
                derived: derived as u64,
                total,
                memory: self.memory_bytes() as u64,
            });
    }

    /// Consolidates the tables that the `active` rules of a stratum write or read,
    /// merging the revision blocks that the two-level policy proposes,
    /// after an iteration that starts at `iteration_start`,
    /// or before the stratum's first iteration, which starts there.
    ///
    /// The tables that the rules write gain blocks in each iteration.
    /// The blocks that earlier strata left in the tables that the rules read may merge further
    /// under the walls of this stratum, so that its iterations read fewer blocks.
    /// Any other table stays as it is until a stratum reads or writes it.
    ///
    /// A [wall](nemo_physical::management::MergePolicy) is a revision that no merge crosses.
    /// Delta windows start at block boundaries,
    /// so besides the [walls](Self::exact_walls) of `exact_rules`,
    /// two revisions must stay walls: the start of the iteration that just ran,
    /// and the earliest last application of the active rules with an existential head,
    /// which are not applied in an iteration in which the other rules derive rows.
    /// The next delta of a rule without an existential head begins at or after the first,
    /// and that of a rule with one at or after the second,
    /// so at most the rows of one iteration are derived again,
    /// and the blocks that the iteration added may merge freely.
    ///
    /// The [two-level policy](nemo_physical::management::MergePolicy::TwoLevel) is chosen
    /// since it keeps few blocks between walls,
    /// and a join reads every block of its inputs, each through a cursor of its own.
    /// The price is merges that rewrite more rows than doubling merges do.
    fn consolidate(
        &mut self,
        program: &CompiledProgram,
        exact_rules: &[usize],
        active: &[usize],
        iteration_start: u64,
    ) {
        let begun = Stopwatch::start();
        let mut walls = self.exact_walls(exact_rules);
        walls.push(Revision(iteration_start));
        walls.extend(
            active
                .iter()
                .filter(|&&index| program.rules[index].existential.is_some())
                .map(|&index| Revision(self.run.last_applied[index]))
                .min(),
        );
        let tables: HashSet<TableId> = active
            .iter()
            .flat_map(|&index| {
                let rule = &program.rules[index];
                Self::head_tables(rule).chain(Self::read_tables(rule))
            })
            .filter(|table| !self.run.read_only.contains(table))
            .collect();
        for table in tables {
            self.consolidate_table(table, &walls, MergePolicy::TwoLevel);
        }

        self.run.timings.consolidate += begun.nanos();
    }

    /// Consolidates after a stratum:
    /// merges each of the `tables`, which the stratum leaves final, into one block between
    /// each pair of adjacent [walls](Self::exact_walls) of `exact_rules`.
    ///
    /// During the stratum, the two-level policy keeps a growing table several blocks wide,
    /// so that its merges stay cheap.
    /// A table that no later stratum writes is not merged again,
    /// and every later read of it pays for each of its blocks.
    fn consolidate_finished(&mut self, exact_rules: &[usize], tables: &[TableId]) {
        let begun = Stopwatch::start();
        let walls = self.exact_walls(exact_rules);
        for &table in tables {
            self.consolidate_table(table, &walls, MergePolicy::Whole);
        }

        self.run.timings.consolidate += begun.nanos();
    }

    /// Returns the steps of the last applications of `exact_rules`,
    /// the rules that read exact windows, which consolidation keeps as walls.
    ///
    /// Fetch rules, and rules that call a nondeterministic function (such as `RAND()`),
    /// must not read a row twice.
    /// So the block boundary at their last application must survive every merge in every
    /// stratum, since a later stratum's rule reads this stratum's tables from its own last
    /// application on.
    fn exact_walls(&self, exact_rules: &[usize]) -> Vec<Revision> {
        exact_rules
            .iter()
            .map(|&index| Revision(self.run.last_applied[index]))
            .collect()
    }

    /// Consolidates one table under a policy until the policy proposes no further merge,
    /// never merging across the given walls or the boundaries of the table's extensional blocks.
    ///
    /// The boundaries of extensional blocks are always walls,
    /// so that input facts never merge with derived rows,
    /// and the derived rows can be dropped alone.
    fn consolidate_table(&mut self, table: TableId, walls: &[Revision], policy: MergePolicy) {
        let mut walls = walls.to_vec();
        for block in self.stores.extensional.get(&table).into_iter().flatten() {
            walls.push(block.range.start);
            walls.push(block.range.end);
        }

        let rewritten = self.stores.manager.consolidate_with(table, &walls, policy);
        self.run.timings.consolidated_rows += rewritten as u64;
    }
}
