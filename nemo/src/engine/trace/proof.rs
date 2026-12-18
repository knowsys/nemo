//! Proof search: a grounded backward search for derivations over the stored tables.
//!
//! The search first asks the fact's table at which revision it added the fact.
//! If that revision belongs to loaded data, the fact is a leaf.
//! Otherwise, the application log names the rule application of that step, which wrote the
//! fact.
//! The rule's body is grounded by the fact's values and evaluated again,
//! as an ordinary operation plan over the data from before the application.
//! The evaluation ends with the first row that it finds, the *witness*,
//! which has a value for every variable of the rule,
//! and the premises of the witness are proven in turn.
//! The premises of a witness were all added before the fact,
//! so the search never meets a cycle, and it can remember every outcome.
//! Only a fact of an aggregate head needs every row of its group, to summarize the group.
//! A search for the matches of a group proves such a fact once for each match.
//!
//! The submodules:
//!
//! - [search] finds proofs over the compiled program.
//! - `fetch` proves the facts that a bound import fetched from an endpoint.
//! - [convert] states the proofs as one proof over the statements of the compiled program.
//! - [response] converts the proof to the types of [crate::trace].
//! - [parts] traces every row of some predicates, and hands the response out in parts.
//! - `validity` checks in debug builds that a proof is valid over the program it is over.
//!
//! Between the conversion and the response, each transformation that wrote statements of the
//! compiled program maps the proof back onto the program that it read,
//! from the last transformation to the first, which leaves a proof over the written program.

mod convert;
mod fetch;
mod parts;
mod response;
mod search;
#[cfg(debug_assertions)]
mod validity;

pub(crate) use response::{Responder, written_rule};

use std::{collections::HashMap, rc::Rc};

use nemo_physical::{
    diagnostics::Diagnostic, management::TableId, storage::StorageValue, value::DataValue,
};

use crate::{
    engine::{Engine, compile::compiled::CompiledRule},
    pipeline::{ProofDag, ProofNodeId},
    trace::{TraceResponse, VERSION},
};

use self::convert::Converter;

/// One proven fact, with how it holds.
#[derive(Debug)]
struct ProvenRow {
    /// The fact's table.
    table: TableId,
    /// The fact's encoded row.
    row: Vec<StorageValue>,
    /// The explanation.
    proof: Explanation,
}

/// How a fact holds.
#[derive(Debug)]
enum Explanation {
    /// The fact was loaded, not derived.
    Loaded,
    /// The fact follows from the premises by a rule instance.
    Derived {
        /// The index of the rule in the compiled program.
        rule: usize,
        /// The engine step of the application that derived the fact,
        /// or the revision at which the fact was added if the application log has no entry
        /// for it.
        step: u64,
        /// The witness, which has the value of each of the rule's variables, in the rule's order.
        ///
        /// It is empty for an aggregate node without a witness row.
        witness: Vec<StorageValue>,
        /// The positive premises.
        premises: Vec<Rc<ProvenRow>>,
        /// For an aggregate rule, the number of distinct contributions
        /// the group's first aggregate ranged over.
        matches: Option<usize>,
        /// Whether a head column calls a nondeterministic function, such as `RAND()`,
        /// whose value the search cannot reproduce.
        nondeterministic: bool,
    },
}

/// The proofs that the search found, in one or several searches.
///
/// Every outcome is kept, so that a fact which several searches meet is proven once.
#[derive(Debug, Default)]
pub(super) struct FoundProofs {
    /// The outcome of every fact that the search met.
    outcomes: search::Outcomes,
    /// The proofs that [written](Self::written) states as one proof,
    /// in the order in which they were requested:
    /// for each requested fact its proof, or `None` if it has none,
    /// and for a requested group one proof for each of its matches.
    requested: Vec<Option<Rc<ProvenRow>>>,
}

/// A proof over the written program, for the facts of one trace.
pub(super) struct WrittenProof {
    /// The proof.
    pub(super) proof: ProofDag,
    /// The node of each requested fact, in the order of the requests,
    /// or `None` for a fact that has no proof.
    pub(super) requested: Vec<Option<ProofNodeId>>,
}

/// One proof over the written program with a root for each match of a fact's group.
pub(super) struct WrittenGroupProof {
    /// The proof, whose roots derive the same fact, each from another match.
    pub(super) proof: ProofDag,
    /// Whether the group has matches that the proof leaves out.
    pub(super) cut: bool,
}

impl FoundProofs {
    /// Returns a proof over the written program for rows of a table, as a trace finds it.
    ///
    /// A row that the table does not store has no proof.
    pub(super) fn proof_of_rows(
        &mut self,
        engine: &mut Engine,
        table: TableId,
        rows: &[Vec<StorageValue>],
    ) -> Result<WrittenProof, Diagnostic> {
        self.requested.clear();
        let mut search = search::ProofSearch::over(engine, &mut self.outcomes)?;
        for row in rows {
            self.requested.push(search.search(table, row)?);
        }

        Ok(self.written(engine))
    }

    /// Returns one proof over the written program with a root for each match of the group of a
    /// fact of an aggregate head, for at most `limit` matches.
    ///
    /// The proof has no root for a fact that no aggregate head derived.
    pub(super) fn proof_of_matches(
        &mut self,
        engine: &mut Engine,
        table: TableId,
        row: &[StorageValue],
        limit: usize,
    ) -> Result<WrittenGroupProof, Diagnostic> {
        let mut search = search::ProofSearch::over(engine, &mut self.outcomes)?;
        let search::GroupProofs { proofs, cut } = search.search_matches(table, row, limit)?;
        self.requested = proofs.into_iter().map(Some).collect();
        let WrittenProof { proof, .. } = self.written(engine);

        Ok(WrittenGroupProof { proof, cut })
    }

    /// Searches the proofs of more requested facts, given by table and decoded values.
    fn search(
        &mut self,
        engine: &mut Engine,
        facts: &[(TableId, Vec<DataValue>)],
    ) -> Result<(), Diagnostic> {
        let mut search = search::ProofSearch::over(engine, &mut self.outcomes)?;
        for (table, values) in facts {
            self.requested.push(search.prove(*table, values)?);
        }

        Ok(())
    }

    /// Returns the proofs found as one proof over the written program.
    ///
    /// # Panics
    ///
    /// Panics in a debug build if the proof is not valid, which is a bug of the engine or of a
    /// transformation.
    fn written(&self, engine: &Engine) -> WrittenProof {
        let mut converter = Converter::new(engine);
        for row in self.requested.iter().flatten() {
            converter.convert(row);
        }

        let loaded = engine.loaded.as_ref().expect("a proof needs a program");
        let applications = loaded.pipeline.applications();
        let mut proof = converter.finish();
        #[cfg(debug_assertions)]
        if !applications.is_empty() {
            assert_valid(engine, &proof, ProofProgram::Compiled);
        }
        for application in applications {
            proof = application.recover_proof(&proof, &loaded.pipeline, &engine.translation);
        }
        #[cfg(debug_assertions)]
        assert_valid(engine, &proof, ProofProgram::Written);
        let mut roots = proof.roots().iter().copied();
        let requested = self
            .requested
            .iter()
            .map(|row| row.as_ref().and_then(|_| roots.next()))
            .collect();

        WrittenProof { proof, requested }
    }
}

/// The program that a proof is over.
#[cfg(debug_assertions)]
#[derive(Debug, Clone, Copy)]
enum ProofProgram {
    /// The program that the transformations made, which is compiled.
    Compiled,
    /// The written program.
    Written,
}

/// Panics if a proof is not valid over the program that it is over.
#[cfg(debug_assertions)]
fn assert_valid(engine: &Engine, proof: &ProofDag, program: ProofProgram) {
    let loaded = engine.loaded.as_ref().expect("a proof needs a program");
    let revision = match program {
        ProofProgram::Compiled => loaded.pipeline.latest(),
        ProofProgram::Written => loaded.pipeline.written(),
    };
    if let Some(defect) = validity::defect(engine, proof, revision) {
        panic!("the proof over the {program:?} program is not valid: {defect}");
    }
}

/// Traces the resolved facts against the engine's stores, and returns the response.
pub(crate) fn run(
    engine: &mut Engine,
    facts: Vec<(TableId, Vec<DataValue>)>,
) -> Result<TraceResponse, Diagnostic> {
    let mut found = FoundProofs::default();
    found.search(engine, &facts)?;
    let written = found.written(engine);
    let canonical_constants = engine.render_constants(response::constants(&written.proof));

    let responder = Responder::new(engine, canonical_constants);
    let part = responder.trace_part(written.proof.nodes(), &mut HashMap::new());

    Ok(TraceResponse {
        version: VERSION,
        facts: responder.traced(&facts, &written.requested),
        nodes: part.nodes,
        rules: part.rules,
    })
}

/// Returns whether a rule writes into the table,
/// through an ordinary head, its aggregate head, or an existential insert.
pub(super) fn targets(rule: &CompiledRule, table: TableId) -> bool {
    rule.heads.iter().any(|head| head.table == table)
        || rule
            .aggregate
            .as_ref()
            .is_some_and(|aggregate| aggregate.table == table)
        || rule.existential.as_ref().is_some_and(|existential| {
            existential
                .inserts
                .iter()
                .any(|insert| insert.table == table)
        })
}
