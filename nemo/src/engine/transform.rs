//! The engine's own transformations, which a loaded program passes through before compilation.
//!
//! The parameter transformation (`parameters`) runs first, before the registered transformations,
//! and replaces the program's parameters by their values.
//! Constant folding (`fold`) follows it, also before the registered transformations.
//! The registered transformations are, by default, the removal of what no output needs (`unused`),
//! the SPARQL rewrite (`sparql_rewrite`), the filter pushdown (`filter_pushdown`),
//! and the projection pushdown (`projection_pushdown`), which leaves out the import columns
//! that nothing reads.

use crate::{analysis::PredicateArguments, model::Identifier, pipeline::Commit};

pub(super) mod filter_pushdown;
pub(super) mod fold;
pub(super) mod parameters;
pub(super) mod projection_pushdown;
pub(super) mod sparql_rewrite;
pub(super) mod unused;
pub(super) mod uses;

/// Returns the arguments of the predicates of a commit's program, as its statements fix them.
///
/// A transformation collects them from the program that it reads, before it changes anything.
fn arguments(commit: &Commit<'_>) -> PredicateArguments {
    PredicateArguments::of(
        commit.ids().into_iter().map(|id| commit.statement(id)),
        |name| commit.resolve(name).ok(),
    )
}

/// Returns the local part of a predicate name as the stem of a bare name.
///
/// Characters that a bare name cannot contain are dropped,
/// and a stem that would be empty or start with a digit gets the prefix `import`.
fn stem(predicate: &Identifier) -> String {
    let local = match predicate {
        Identifier::Bare(name)
        | Identifier::Prefixed { name, .. }
        | Identifier::Qualified { name, .. } => name.clone(),
        Identifier::Iri(iri) => iri.rsplit(['/', '#', ':']).next().unwrap_or(iri).to_owned(),
    };
    let stem: String = local
        .chars()
        .filter(|character| character.is_ascii_alphanumeric() || *character == '_')
        .collect();
    if stem.is_empty() || stem.starts_with(|character: char| character.is_ascii_digit()) {
        format!("import{stem}")
    } else {
        stem
    }
}
