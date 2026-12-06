//! The evaluation context in which the program methods and `add_rows` evaluate,
//! and which the next run shares with them.

use nemo_physical::{diagnostics::Diagnostic, function::EvaluationContext};

use crate::engine::Engine;

impl Engine {
    /// Returns the evaluation context in which a program method evaluates the `NOW()` of its
    /// facts and option values.
    ///
    /// If no call has chosen a context since the last run began,
    /// it chooses one at the current instant.
    /// The next run evaluates in the same context.
    pub(in crate::engine) fn loading_context(&mut self) -> EvaluationContext {
        *self
            .run
            .next_context
            .get_or_insert_with(EvaluationContext::now)
    }

    /// Runs a method that may choose the context, and undoes the choice if the method fails,
    /// so that the next call chooses again.
    pub(in crate::engine) fn choosing_context<T>(
        &mut self,
        call: impl FnOnce(&mut Self) -> Result<T, Diagnostic>,
    ) -> Result<T, Diagnostic> {
        let chose = self.run.next_context.is_none();
        let outcome = call(self);
        if chose && outcome.is_err() {
            self.run.next_context = None;
        }

        outcome
    }
}
