//! Converting the proofs of the search into a proof over the statements of the compiled program.
//!
//! The search proves stored rows by the applications of compiled rules.
//! The conversion states each proven row as a fact, with its predicate and decoded values,
//! and each application as an instance of the statement that the rule was compiled from.

use std::collections::HashMap;

use nemo_physical::{
    dictionary::Dictionary,
    management::{TableId, TableManager},
    storage::StorageValue,
    value::DataValue,
};

use crate::{
    engine::{
        Engine,
        compile::{compiled::CompiledProgram, translation::TranslationState},
        evaluate::body::combined_positions,
        loaded::LoadedProgram,
        stores::decode_stored,
        trace::proof::{Explanation, ProvenRow},
    },
    model::{Atom, Literal, Variable},
    pipeline::{
        AbsentFact, Justification, Pipeline, ProofCell, ProofDag, ProofNode, ProofNodeId,
        RuleInstance, applied_rule, instantiate, ordered,
    },
};

/// The key of a converted row, by which each row is converted once.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ConvertedKey {
    /// The row's table.
    table: TableId,
    /// The row.
    row: Vec<StorageValue>,
}

/// The conversion of the search's proofs over one engine's program.
pub(super) struct Converter<'a> {
    /// The program pipeline.
    pipeline: &'a Pipeline,
    /// The compiled program.
    program: &'a CompiledProgram,
    /// The table store, for table names.
    manager: &'a TableManager,
    /// The dictionary, for decoding.
    dictionary: &'a Dictionary,
    /// The translation state, for names and declarations.
    state: &'a TranslationState,
    /// The node of each row converted so far.
    converted: HashMap<ConvertedKey, ProofNodeId>,
    /// The proof converted so far.
    proof: ProofDag,
}

impl<'a> Converter<'a> {
    /// Prepares the conversion over a loaded engine.
    pub(super) fn new(engine: &'a Engine) -> Self {
        let LoadedProgram {
            compiled: program, ..
        } = engine.loaded.as_ref().expect("a proof needs a program");

        Self {
            pipeline: engine.pipeline(),
            program,
            manager: &engine.stores.manager,
            dictionary: &engine.stores.dictionary,
            state: &engine.translation,
            converted: HashMap::new(),
            proof: ProofDag::new(),
        }
    }

    /// Converts the proof of a requested fact, and makes its node a root of the proof.
    pub(super) fn convert(&mut self, row: &ProvenRow) {
        let node = self.convert_row(row);
        self.proof.add_root(node);
    }

    /// Returns the converted proof.
    pub(super) fn finish(self) -> ProofDag {
        self.proof
    }

    /// Converts a proven row unless it is converted already, and returns its node's id.
    fn convert_row(&mut self, row: &ProvenRow) -> ProofNodeId {
        let key = ConvertedKey {
            table: row.table,
            row: row.row.clone(),
        };
        if let Some(&id) = self.converted.get(&key) {
            return id;
        }

        let predicate = self.manager.name(row.table).to_owned();
        let cells = self.cells(&row.row);
        let justification = match &row.proof {
            Explanation::Loaded => Justification::Input,
            Explanation::Derived { .. } => Justification::Derived(self.instance(row)),
        };
        let id = self.proof.push(ProofNode {
            predicate,
            cells,
            justification,
        });
        self.converted.insert(key, id);
        id
    }

    /// Returns the statement instance of a derived row, with its premises converted.
    fn instance(&mut self, row: &ProvenRow) -> RuleInstance {
        let Explanation::Derived {
            rule: index,
            step,
            witness,
            premises,
            matches,
            nondeterministic,
        } = &row.proof
        else {
            unreachable!("only a derived row has a statement instance")
        };

        let (program, state) = (self.program, self.state);
        let statement = program.sources[*index].statement;
        let rule = applied_rule(self.pipeline.statement(statement));
        let compiled = &program.rules[*index];
        let mut assignment = HashMap::new();
        if !witness.is_empty() {
            let positions = combined_positions(compiled);
            for (variable, name) in program.sources[*index]
                .names
                .iter()
                .enumerate()
                .take(compiled.variables)
            {
                if let Some(name) = name {
                    assignment.insert(
                        Variable::universal(name),
                        ProofCell::value(self.decode(witness[positions[variable]])),
                    );
                }
            }
        }

        // A summarized aggregate has no premises, and the search lists the others in the
        // order of the positive literals.
        let mut proven = premises.iter();
        let mut converted = Vec::new();
        let mut absences = Vec::new();
        for literal in &rule.body {
            match literal {
                Literal::Positive(_) => {
                    if let Some(premise) = proven.next() {
                        converted.push(self.convert_row(premise));
                    }
                }
                Literal::Negative(atom) => absences.push(AbsentFact {
                    predicate: self.name(atom),
                    cells: instantiate(&state.positional(atom), &assignment),
                }),
                Literal::Operation(_) => {}
            }
        }

        RuleInstance {
            statement,
            step: *step,
            assignment: ordered(&rule, &assignment),
            premises: converted,
            absences,
            matches: *matches,
            nondeterministic: *nondeterministic,
        }
    }

    /// Returns a stored row's values as cells.
    fn cells(&self, row: &[StorageValue]) -> Vec<ProofCell> {
        row.iter()
            .map(|&value| ProofCell::value(self.decode(value)))
            .collect()
    }

    /// Returns a stored value, decoded.
    fn decode(&self, value: StorageValue) -> DataValue {
        decode_stored(self.dictionary, value).to_owned()
    }

    /// Returns the resolved name of an atom's predicate.
    fn name(&self, atom: &Atom) -> String {
        self.state.resolved_name(&atom.predicate)
    }
}
