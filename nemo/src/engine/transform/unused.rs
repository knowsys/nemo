//! The transformation that removes the statements that no output needs.
//!
//! It removes the rules, facts and imports that no output
//! [needs](super::uses::ProgramUses::unneeded), and keeps every other directive.
//! A predicate is needed if it is [protected](Commit::is_protected),
//! or if a needed rule or a needed import reads it.
//! A rule is needed if it derives a needed predicate,
//! and every predicate of its head is then needed too.
//! This includes what the restricted chase reads:
//! before it instantiates a rule's head atoms with existential variables for a match,
//! it tests whether they already hold,
//! so what the rule derives depends on the facts of their predicates.
//! An import is needed if its predicate is needed,
//! and it reads the predicates of the binding atoms of its `where` clause.
//!
//! This transformation runs before the SPARQL rewrite, which then sees only what an output needs:
//! the SPARQL rewrite leaves alone an import that the `where` clause of another import reads,
//! so an import that no output needs could keep the rules over another one from asking its
//! endpoint, and that one would be fetched whole.
//! The engine also says of a predicate that this transformation left out that no output needs it,
//! rather than that its endpoint is asked for what the rules need.
//! The SPARQL rewrite itself removes the plain imports whose readers it made query the endpoint.
//!
//! The transformation removes statements and changes none,
//! so a proof over the program that it wrote is a proof over the program that it read.
//! It keeps no predicate whole whose statements it removed.

use std::collections::HashSet;

use crate::{
    engine::transform::uses::ProgramUses,
    pipeline::{Commit, ProofDag, RecoveryContext, Transformation},
};

/// The transformation that removes the statements that no output needs (see the module
/// documentation).
#[derive(Debug, Default)]
pub(crate) struct UnusedStatements;

impl UnusedStatements {
    /// The transformation's name.
    pub(crate) const NAME: &'static str = "unused";
}

/// What one application of the transformation notes: the predicates whose statements it removed.
#[derive(Debug, Default)]
pub(crate) struct LeftOut {
    /// The predicates, by resolved name.
    predicates: HashSet<String>,
}

impl Transformation for UnusedStatements {
    type TransformationRecord = LeftOut;

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn apply(&self, commit: &mut Commit<'_>) -> LeftOut {
        let uses = ProgramUses::of(commit);
        let mut left_out = LeftOut::default();
        for (id, gives) in uses.unneeded() {
            commit.remove(*id);
            left_out.predicates.extend(gives.iter().cloned());
        }

        left_out
    }

    /// The program that the transformation wrote has a subset of the statements of the one that it
    /// read, so a proof over it is a proof over that one.
    fn recover_proof(
        &self,
        _record: &LeftOut,
        proof: &ProofDag,
        _context: &RecoveryContext<'_>,
    ) -> ProofDag {
        proof.clone()
    }

    /// The transformation removes every statement that gives a predicate facts, or none,
    /// so it keeps whole every predicate but those whose statements it removed.
    fn keeps_whole(&self, record: &LeftOut, predicate: &str) -> bool {
        !record.predicates.contains(predicate)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        model::Program,
        pipeline::{Pipeline, Transformations},
    };

    /// Runs the transformation over a program whose predicates `kept` the engine is told to keep,
    /// and returns the statements that it removed, one per line, in program order.
    fn removed(source: &str, kept: &[&str]) -> String {
        let (program, problems) = Program::parse(source);
        assert!(problems.is_empty(), "{source}: {problems:?}");
        let mut pipeline = Pipeline::new(program.clone());
        let mut transformations = Transformations::new();
        transformations.push(UnusedStatements);
        pipeline.keep(kept.iter().map(|&name| name.to_owned()).collect());
        let revision = pipeline.apply(&transformations);

        let kept: HashSet<String> = pipeline
            .program(revision)
            .statements
            .iter()
            .map(ToString::to_string)
            .collect();
        program
            .statements
            .iter()
            .map(ToString::to_string)
            .filter(|statement| !kept.contains(statement))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The rules, facts and imports that no output reads, directly or through other rules,
    /// are removed, and the directives stay.
    /// A rule that reads what an output needs is removed too, if no output needs what it
    /// derives.
    #[test]
    fn what_no_output_reads_is_removed() {
        let removed = removed(
            "@import triple from sparql { endpoint: <https://example.org/sparql>, \
             query: \"SELECT ?s ?p ?o WHERE { ?s ?p ?o }\" } .\n\
             prize(a, p1) . prize(a, p2) . person(a) .\n\
             twoPrizes(?x) :- prize(?x, ?p), prize(?x, ?q), ?p != ?q .\n\
             named(?x, ?l) :- person(?x), triple(?x, name, ?l) .\n\
             winner(?x) :- prize(?x, ?p) .\n\
             @output twoPrizes .",
            &[],
        );
        assert_eq!(
            removed,
            "@import triple from sparql { endpoint: <https://example.org/sparql>, \
             query: \"SELECT ?s ?p ?o WHERE { ?s ?p ?o }\" } .\n\
             person(a) .\n\
             named(?x, ?l) :- person(?x), triple(?x, name, ?l) .\n\
             winner(?x) :- prize(?x, ?p) ."
        );
    }

    /// A needed rule makes every predicate of its head needed,
    /// so the rules that derive the other head predicates stay, as do the predicates that
    /// they read and negate.
    #[test]
    fn every_head_predicate_of_a_needed_rule_is_needed() {
        let removed = removed(
            "a(1) . b(1) . c(1) . d(1) .\n\
             p(?x, !y), q(!y) :- a(?x) .\n\
             q(?y) :- b(?y), ~c(?y) .\n\
             r(?y) :- d(?y) .\n\
             @output p .",
            &[],
        );
        assert_eq!(removed, "d(1) .\nr(?y) :- d(?y) .");
    }

    /// A needed import reads the predicates of its `where` clause.
    #[test]
    fn a_needed_import_reads_its_bindings() {
        let removed = removed(
            "seed(a) . other(b) .\n\
             @import t(?s) from sparql { endpoint: <https://example.org/sparql>, \
             query: \"SELECT ?s WHERE { ?s ?p ?o }\" } where seed(?s) .\n\
             @output t .",
            &[],
        );
        assert_eq!(removed, "other(b) .");
    }

    /// A predicate that the engine is told to keep is needed like a declared output,
    /// and a program that declares no outputs needs those that its rules and facts give
    /// facts, but not its imports.
    #[test]
    fn what_the_engine_is_told_to_keep_is_needed() {
        let import = "@import b from csv { resource: \"b.csv\" } .";
        let source = format!("{import}\na(1) .\nq(?x) :- a(?x) .\n");
        assert_eq!(removed(&source, &[]), import);
        assert_eq!(removed(&source, &["b"]), "");
    }
}
