//! The kinds of problems that tracing reports.

use nemo_physical::{diagnostic_kinds, diagnostics::Count};

diagnostic_kinds! {
    /// A problem that keeps the engine from tracing a fact or from serving a trace query.
    pub enum TraceError {
        PendingUpdates
            => PENDING_UPDATES = 7001, error,
               "facts or statements were added since reasoning last ran",
               explain "Facts or statements were added to the program since reasoning last \
                        ran. Traces describe the facts after reasoning.",
               hint "reason before tracing";
        Unfinished
            => UNFINISHED = 7002, error, "reasoning has not reached the fixpoint",
               explain "Reasoning has not run since the program was set, or its last run \
                        was cancelled, failed, or suspended before reaching the fixpoint. \
                        Traces describe the facts after reasoning has finished.",
               hint "reason before tracing";
        FactArity { predicate: String, arity: Count, fact: String, found: Count }
            => FACT_ARITY = 7003, error,
               "`{predicate}` has {arity} argument{arity:#}, but `{fact}` has {found}",
               explain "A traced fact has a different number of terms than its predicate \
                        has arguments.";
        UnknownBlankNode { label: String }
            => UNKNOWN_BLANK_NODE = 7004, error,
               "the program has no blank node `_:{label}`",
               explain "A traced fact contains a blank node, written `_:label`, which \
                        refers to a null by the number that the engine prints for it, or \
                        by the label of a blank node of the program. No null has that \
                        number or label.",
               hint "refer to a null by the label the engine prints for it";
        UnknownRule { rule: usize }
            => UNKNOWN_RULE = 7101, error, "statement {rule} is not a rule",
               explain "A query names a statement by its position in the program as written, \
                        counted from 0, and that statement is not a rule.";
        UnknownHead { rule: usize, head: usize }
            => UNKNOWN_HEAD = 7102, error, "rule {rule} has no head atom {head}",
               explain "A query names a head atom by its position in the rule's head, and the \
                        rule has no atom there.";
        HeadPredicateMismatch { rule: usize, head: usize }
            => HEAD_PREDICATE_MISMATCH = 7103, error,
               "head atom {head} of rule {rule} does not derive the predicate of this node",
               explain "A query expands a node through a head atom that derives a \
                        different predicate.";
        BodyCount { rule: usize, atoms: Count, constrained: Count }
            => BODY_COUNT = 7104, error,
               "rule {rule} has {atoms} body atom{atoms:#}, but the query gives \
                {constrained} child node{constrained:#}",
               explain "A query expands a node with more child nodes than the rule has \
                        body atoms.";
        QueryHeadKind
            => QUERY_HEAD_KIND = 7105, error,
               "cannot expand a rule with an aggregate or an existential variable in its head",
               explain "A query expands a rule whose head has an aggregate or an \
                        existential variable. The query protocol only describes rules \
                        without them.",
               hint "trace a fact that the rule derives to explain such a derivation";
        QueryFetchRule
            => QUERY_FETCH_RULE = 7106, error, "fetched facts cannot be expanded",
               explain "A query expands a node through an import with a `where` clause. \
                        The facts of such an import were returned by the endpoint, not \
                        derived by a rule.",
               hint "trace a fetched fact to see which values it was fetched for";
        NegatedExpansion
            => NEGATED_EXPANSION = 7107, error,
               "the node of a negated atom has no derivation to expand",
               explain "A query expands the node of a negated atom. Such a node lists \
                        the facts of the negated predicate, not premises of the \
                        derivation.";
        SelectorArity { predicate: String, terms: Count, arity: Count }
            => SELECTOR_ARITY = 7108, error,
               "selection has {terms} term{terms:#}, but `{predicate}` has {arity} \
                argument{arity:#}",
               explain "A query selects a fact by a different number of terms than the \
                        predicate has arguments.";
        NotTerms { text: String, reason: String }
            => NOT_TERMS = 7109, error, "cannot parse `{text}` as terms: {reason}",
               explain "A query selects a fact by terms that do not parse.";
        UnknownEntry { predicate: String, id: usize }
            => UNKNOWN_ENTRY = 7110, error, "`{predicate}` has no fact with entry id {id}",
               explain "A query refers to a fact by an entry id that the predicate does \
                        not have.";
        EntriesNotKept { predicate: String }
            => ENTRIES_NOT_KEPT = 7111, error,
               "cannot select facts of `{predicate}` by entry id, since the engine does not \
                keep all of them",
               explain "A query selects facts by entry id, which is a position among the \
                        kept facts of a predicate. The engine does not keep all facts of \
                        this predicate, such as those of an import that is queried at its \
                        endpoint, so its facts have no entry ids.",
               hint "select the facts by their terms";
    }
}
