//! The diagnostic codes of the IO layer, and the registry of every code it reports.
//!
//! There is one constant per kind of IO error.
//! Their numbers are among those of imports and exports, from `N51` to `N55`.

use std::sync::LazyLock;

use nemo_physical::diagnostics::Registry;

use crate::error::IoError;

pub use crate::error::codes::*;

/// The registry of every code the IO layer reports,
/// including the codes of the physical layer.
pub static REGISTRY: LazyLock<Registry> = LazyLock::new(|| {
    Registry::new()
        .with_registry(&nemo_physical::diagnostics::REGISTRY)
        .with_kinds::<IoError>()
});
