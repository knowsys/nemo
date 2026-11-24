//! What can be known of a program from its statements alone,
//! without tables, a dictionary, or data.
//!
//! The functions here resolve the names of a program, place the named arguments of its atoms
//! at their declared columns, evaluate its ground terms, compile its expressions, check
//! values and constructions against its `@type` definitions, and normalize its rules.
//! What they need of the program beyond its statements, such as the values of its parameters,
//! comes through a [TermResolver].
//! The pipeline resolves names with them, and the translation uses them on the program that
//! the pipeline stages made.
//!
//! The submodules:
//!
//! - [scope]: the name scope that `@base` and `@prefix` declare.
//! - [declarations]: the declared columns of a predicate, and the placement of named arguments.
//! - [expressions]: the evaluation of ground terms and the compilation of expressions.
//! - [label_types]: the checks of values and constructions against the `@type` definitions.
//! - [normalize]: the normal form of rules, which the compilation reads.
//! - [terms]: helpers for terms: tests of their form, and the destructuring of patterns.
//! - [hidden]: the names of the predicates and variables that the engine adds to a program.

pub(crate) mod declarations;
pub(crate) mod expressions;
pub(crate) mod hidden;
pub(crate) mod label_types;
pub(crate) mod normalize;
pub(crate) mod scope;
pub(crate) mod terms;

pub(crate) use self::{
    declarations::{PredicateDeclaration, kept_source_columns, positional},
    expressions::{
        AGGREGATE_RESULT, StackProgramBuilder, TermResolver, VariableId, VariableScope,
        constant_value, evaluate, is_volatile, position_or_append,
    },
    label_types::{check_map_construction, check_tuple_construction, check_value_types},
    normalize::{
        Condition, FilterOrigin, NormalizationContext, NormalizedRule, normalize, normalize_body,
        place_fact_arguments, place_rule_arguments,
    },
    scope::NameScope,
};
