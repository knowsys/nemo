//! Cancellation of an engine's reasoning.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

/// A handle that stops an engine's reasoning from another thread.
///
/// [cancel_token](crate::engine::Engine::cancel_token) returns one, which can be cloned.
///
/// A cancelled [reason](crate::engine::Engine::reason) finishes the import or the rule
/// application that it is at, and returns [CANCELLED](crate::codes::CANCELLED).
/// The engine keeps the facts that it has, and the next `reason` continues from them.
/// If `reason` waits for the network, it stops waiting and returns
/// [WAIT_CANCELLED](crate::codes::WAIT_CANCELLED).
/// [start_reason](crate::engine::Engine::start_reason) and
/// [resume](crate::engine::Engine::resume) are cancelled in the same way.
/// A cancellation while the engine does not reason has no effect.
#[derive(Debug, Clone, Default)]
pub struct CancelToken(Arc<AtomicBool>);

impl CancelToken {
    /// Requests cancellation.
    ///
    /// It can be called from any thread.
    pub fn cancel(&self) {
        self.0.store(true, Ordering::Relaxed);
    }

    /// Returns whether cancellation has been requested.
    pub fn is_cancelled(&self) -> bool {
        self.0.load(Ordering::Relaxed)
    }

    /// Clears the request.
    ///
    /// Every method that checks the token calls this when it starts.
    pub(crate) fn clear(&self) {
        self.0.store(false, Ordering::Relaxed);
    }
}
