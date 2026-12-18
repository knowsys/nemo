//! The errors that building a plan can report.

use crate::diagnostic_kinds;

diagnostic_kinds! {
    /// An error from a limit of the plan's representation, which large input can reach.
    pub enum PlanError {
        ExpressionTooLarge {
            /// The largest number of distinct variables, and of constants, an expression can
            /// use.
            limit: usize,
        } => EXPRESSION_TOO_LARGE = 2, error,
               "expression uses more than {limit} variables or constants",
               explain "An expression uses more distinct variables, or more constants, than \
                        Nemo allows in one expression.";
    }
}
