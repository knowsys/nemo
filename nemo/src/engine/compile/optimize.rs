//! The optimization pass of compilation, which reduces the work of evaluating a program
//! without changing what its rules derive.
//!
//! *Constant folding* ([fold_constants]) runs over the compiled rules after their join orders
//! are chosen and before stratification.
//! It evaluates the conditions without variables once, and marks a rule with a false or failing
//! one as never firing.
//! Since what the rules derive stays the same, tracing does not need to reverse it.
//! The passes that change what is stored, fetched or derived are transformations
//! (see [transform](crate::engine::transform)).

mod fold;

pub(crate) use self::fold::fold_constants;
