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
//!
//! A search can be bounded to the derivations of a number of levels,
//! counted from the facts that it is asked for.
//! A derived fact below these levels is then proven without its derivation.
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
    /// The fact was derived, below the levels that a bounded search follows.
    LeftOut,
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

/// The proofs that the search found for the facts of one trace.
///
/// The facts may be searched in several calls, and every proof is kept,
/// so that a fact which several of them use is proven once.
#[derive(Debug, Default)]
struct FoundProofs {
    /// The outcome of every fact that the search met.
    outcomes: search::Outcomes,
    /// The proof of each requested fact, in the order of the requests,
    /// or `None` for a fact that has none.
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

/// Returns a proof over the written program for rows of a table, as a trace finds it,
/// with the derivations of `levels` levels, counted from each row.
///
/// A row that the table does not store has no proof.
pub(super) fn proof_of_rows(
    engine: &mut Engine,
    table: TableId,
    rows: &[Vec<StorageValue>],
    levels: usize,
) -> Result<WrittenProof, Diagnostic> {
    let mut found = FoundProofs::default();
    let mut search = search::ProofSearch::over(engine, &mut found.outcomes)?.within(levels);
    for row in rows {
        found.requested.push(search.search(table, row)?);
    }

    Ok(found.written(engine))
}

impl FoundProofs {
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

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{model::Fact, pipeline::Justification, testing::run};

    /// A proof over a number of levels has the derivations of these levels,
    /// and leaves out how the derived facts below them hold.
    #[test]
    fn a_bounded_proof_leaves_out_the_derivations_below_its_levels() {
        let mut engine = run("
            next(0, 1) . next(1, 2) . next(2, 3) . next(3, 4) .
            conn(0) . conn(?y) :- conn(?x), next(?x, ?y) .
        ");
        let fact = Fact::parse("conn(4) .").expect("the fact parses");
        let facts = engine
            .ground_facts(&[fact])
            .expect("the fact is of the program");
        let (table, values) = &facts[0];
        let row: Vec<StorageValue> = values
            .iter()
            .map(|value| engine.stores.dictionary.probe(value.as_ref()))
            .collect::<Option<_>>()
            .expect("the values are stored");

        // `conn(4)` and `conn(3)` are within two levels, and `conn(2)` is below them.
        let WrittenProof { proof, .. } =
            proof_of_rows(&mut engine, *table, &[row], 2).expect("the search runs");
        let nodes: Vec<(&str, &str)> = proof
            .nodes()
            .iter()
            .map(|node| {
                let holds = match node.justification {
                    Justification::Input => "input",
                    Justification::Derived(_) => "derived",
                    Justification::LeftOut => "left out",
                };
                (node.predicate.as_str(), holds)
            })
            .collect();
        assert_eq!(
            nodes,
            [
                ("conn", "left out"),
                ("next", "input"),
                ("conn", "derived"),
                ("next", "input"),
                ("conn", "derived"),
            ]
        );
    }
}
