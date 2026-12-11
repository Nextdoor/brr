//! Local server lifecycle phases.
//!
//! This models the lifecycle of the current process, not the reachability of
//! peers in cluster topology.

use std::sync::atomic::{AtomicU8, Ordering};

use brr_metrics::ServerPhaseKind;
use tokio::sync::watch;

/// Lifecycle phase for the current server process.
///
/// The derived ordering is part of the lifecycle contract: phases advance
/// monotonically, and "at or beyond phase X" means every behavior associated
/// with phase X remains in force for later phases. Prefer the semantic helper
/// methods below over direct comparisons at call sites.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum ServerPhase {
    /// Process startup is still in progress.
    Starting = 0,
    /// The server is fully serving traffic.
    #[default]
    Serving = 1,
    /// Local shutdown has begun and withdrawal is propagating.
    Propagating = 2,
    /// The server is draining existing work.
    Draining = 3,
    /// The server is force-closing remaining work.
    ForceClose = 4,
    /// Shutdown is complete.
    Done = 5,
}

impl ServerPhase {
    /// Decode a phase stored in an atomic byte.
    pub fn from_u8(v: u8) -> Self {
        match v {
            0 => Self::Starting,
            1 => Self::Serving,
            2 => Self::Propagating,
            3 => Self::Draining,
            4 => Self::ForceClose,
            5 => Self::Done,
            _ => {
                if !cfg!(test) {
                    debug_assert!(false, "invalid server phase value: {v}");
                }
                tracing::error!(
                    raw_phase = v,
                    "invalid server phase value; defaulting to starting"
                );
                Self::Starting
            }
        }
    }

    /// Human-readable phase name for logs and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Serving => "serving",
            Self::Propagating => "propagating",
            Self::Draining => "draining",
            Self::ForceClose => "force_close",
            Self::Done => "done",
        }
    }

    /// Returns true when the local process should advertise normal service.
    pub fn is_serving(self) -> bool {
        self == Self::Serving
    }

    /// Returns true once the lifecycle has reached `target` or any later phase.
    #[inline]
    pub fn has_reached(self, target: Self) -> bool {
        self >= target
    }

    /// Returns true once new client connections should no longer be accepted.
    #[inline]
    pub fn stops_accepting_connections(self) -> bool {
        self.has_reached(Self::Draining)
    }

    #[inline]
    pub fn withdraws_local_advertisement(self) -> bool {
        self.has_reached(Self::Propagating)
    }

    /// Returns true once local routing metadata should withdraw this process.
    #[inline]
    pub fn withdraws_local_routing(self) -> bool {
        self.has_reached(Self::Draining)
    }

    /// Returns true once remaining client connections should be force-closed.
    #[inline]
    pub fn force_closes_connections(self) -> bool {
        self.has_reached(Self::ForceClose)
    }

    fn metric_kind(self) -> ServerPhaseKind {
        match self {
            Self::Starting => ServerPhaseKind::Starting,
            Self::Serving => ServerPhaseKind::Serving,
            Self::Propagating => ServerPhaseKind::Propagating,
            Self::Draining => ServerPhaseKind::Draining,
            Self::ForceClose => ServerPhaseKind::ForceClose,
            Self::Done => ServerPhaseKind::Done,
        }
    }
}

/// Shared lifecycle phase for the running server.
///
/// Reads go through an [`AtomicU8`] for the hot path. Writes also publish to a
/// [`tokio::sync::watch`] channel so general phase observers wake up on any
/// transition.
///
/// The phase is published from the control-plane thread, but the data plane
/// runs on separate thread-per-core compio runtimes. Rather than depend on a
/// cross-runtime task-waker hop to wake those runtimes — a delivery path we do
/// not want on the lifecycle-critical path under load — each data-plane thread
/// learns about transitions by polling
/// [`get`](Self::get) on its own cadence, and wakes its own connections
/// same-thread. Polling is the single, contention-proof path; see
/// `resp_protocol_server::net` for the accept-loop backstop and the per-thread
/// force-close signal.
pub struct PhaseCell {
    state: AtomicU8,
    notify: watch::Sender<ServerPhase>,
}

impl PhaseCell {
    /// Create a new cell holding `initial`. The metric is also published.
    pub fn new(initial: ServerPhase) -> Self {
        brr_metrics::get().set_server_phase(initial.metric_kind());
        let (notify, _) = watch::channel(initial);
        Self {
            state: AtomicU8::new(initial as u8),
            notify,
        }
    }

    /// Load the current phase. Cheap atomic read — safe to call on hot paths.
    #[inline]
    pub fn get(&self) -> ServerPhase {
        ServerPhase::from_u8(self.state.load(Ordering::SeqCst))
    }

    /// Transition to a new phase and publish the metric.
    ///
    /// Phase changes are expected to be monotonic forward; sending the same
    /// phase as the current state is a no-op for the watch channel but still
    /// re-publishes the metric (cheap and avoids divergence on restart).
    ///
    /// This only publishes state. Data-plane threads observe the transition by
    /// polling [`get`](Self::get); they are not woken across the runtime
    /// boundary here. See the module docs above for why.
    pub fn set(&self, phase: ServerPhase) {
        self.state.store(phase as u8, Ordering::SeqCst);
        brr_metrics::get().set_server_phase(phase.metric_kind());
        // `send` only fails when there are no receivers; subscribers may not
        // have registered yet when we transition through Starting → Serving,
        // and that's fine — the next subscriber will see the current value.
        let _ = self.notify.send(phase);
    }

    /// Subscribe to phase-change notifications.
    ///
    /// New receivers begin with the current phase as their last-seen value, so
    /// `changed().await` resolves only on subsequent transitions.
    pub fn subscribe(&self) -> watch::Receiver<ServerPhase> {
        self.notify.subscribe()
    }
}

/// Publish the current local server phase to metrics without mutating state.
///
/// Used during early startup before the [`PhaseCell`] exists.
pub fn record_server_phase(phase: ServerPhase) {
    brr_metrics::get().set_server_phase(phase.metric_kind());
}

/// Wait until `phase` reaches at least `target`, driven by `rx`.
///
/// Returns immediately if the phase is already at or beyond `target`. If the
/// underlying channel is closed (sender dropped), returns rather than blocking
/// forever — callers treat this as "shut down" and act accordingly.
pub async fn wait_until_phase(
    phase: &PhaseCell,
    rx: &mut watch::Receiver<ServerPhase>,
    target: ServerPhase,
) {
    loop {
        if phase.get().has_reached(target) {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

#[cfg(test)]
mod tests;
