//! Server-lifecycle metric **definitions**.
//!
//! The `server.phase` one-hot gauge family is resolved eagerly into the
//! [`crate::Metrics`] bundle at init; this module owns the phase label
//! vocabulary it is dispatched by.

use crate::metric_enum;

metric_enum! {
    /// Human-readable local server lifecycle phase labels for `server.phase`.
    pub enum ServerPhaseKind {
        Starting    => "starting",
        Serving     => "serving",
        Propagating => "propagating",
        Draining    => "draining",
        ForceClose  => "force_close",
        Done        => "done",
    }
}
