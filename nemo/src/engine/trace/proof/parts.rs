//! Tracing every stored row of some predicates into one response, handed out in parts.

use std::collections::HashMap;

use nemo_physical::{diagnostics::Diagnostic, management::TableId, value::DataValue};

use crate::{
    engine::{
        Engine,
        trace::proof::{FoundProofs, Responder, response::constants},
    },
    model::Fact,
    trace::{TracePart, TracedFact},
};

/// The number of rows that are read and searched together, and of nodes in one part.
///
/// A part's nodes are converted to the response types together,
/// so the size of a part bounds the memory that the response uses,
/// apart from the proof, which is kept until the trace ends.
const BATCH: usize = 1 << 10;

impl Engine {
    /// Traces every stored row of the given predicates, and then the given facts,
    /// as [trace](Self::trace) does.
    ///
    /// Returns the traced facts, each with its node.
    /// Every row and fact is proven first, and the proofs form one proof,
    /// which is kept in memory until the trace ends.
    /// The response is then passed to `sink` in [parts](crate::trace::TracePart).
    /// Each fact is proven once and becomes one node,
    /// which is listed after the nodes of its premises.
    ///
    /// # Errors
    ///
    /// Returns what [trace](Self::trace) returns for the facts,
    /// what [cursor](Self::cursor) returns for a predicate,
    /// and the first error of `sink`, which ends the tracing.
    ///
    /// # Example
    ///
    /// ```
    /// use nemo::{engine::Engine, model::Program};
    ///
    /// let (program, _) = Program::parse("edge(1, 2) . reach(?x, ?y) :- edge(?x, ?y) .");
    /// let mut engine = Engine::new();
    /// engine.load(program)?;
    /// engine.reason()?;
    ///
    /// let mut parts = Vec::new();
    /// engine.trace_predicates(&["reach".to_owned()], &[], |part| {
    ///     parts.push(part);
    ///     Ok(())
    /// })?;
    ///
    /// // Node ids continue across the parts.
    /// let nodes: Vec<_> = parts.iter().flat_map(|part| &part.nodes).collect();
    /// let node = nodes
    ///     .iter()
    ///     .find(|node| node.fact == "reach(1, 2)")
    ///     .expect("the row is traced");
    /// let derivation = node.derivation.as_ref().expect("a rule derives the fact");
    /// let premises = derivation.premises.iter().map(|&premise| nodes[premise].fact.as_str());
    /// assert_eq!(node.inference(premises), "reach(1, 2) :- edge(1, 2) .");
    /// # Ok::<(), nemo::diagnostics::Diagnostic>(())
    /// ```
    pub fn trace_predicates(
        &mut self,
        predicates: &[String],
        facts: &[Fact],
        mut sink: impl FnMut(TracePart) -> Result<(), Diagnostic>,
    ) -> Result<Vec<TracedFact>, Diagnostic> {
        self.traceable()?;
        let named = self.ground_facts(facts)?;
        let mut found = FoundProofs::default();
        for predicate in predicates {
            let table = self.whole_predicate(predicate)?.table;
            let mut cursor = self.cursor(predicate)?;
            loop {
                let chunk = self.read_chunk(&mut cursor, BATCH)?;
                let rows: Vec<(TableId, Vec<DataValue>)> =
                    chunk.rows().map(|row| (table, row)).collect();
                if rows.is_empty() {
                    break;
                }

                found.search(self, &rows)?;
            }
        }

        let rows = found.requested.len();
        found.search(self, &named)?;
        let written = found.written(self);
        let canonical_constants = self.render_constants(constants(&written.proof));

        let responder = Responder::new(self, canonical_constants);
        let mut listed = HashMap::new();
        for nodes in written.proof.nodes().chunks(BATCH) {
            sink(responder.trace_part(nodes, &mut listed))?;
        }

        Ok(responder.traced(&named, &written.requested[rows..]))
    }
}
