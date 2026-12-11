//! The BRR metric catalog: every metric's name, labels, description, and
//! handles, organised by domain ([`command`], [`sstfile`], [`connection`],
//! [`server`], [`storage`], [`download`]). brr-metrics stays a dependency leaf:
//! a domain expresses its labels as something it owns (a label enum, or
//! `&str`/`u16`), never a type imported from an emitting crate.

// Domains reached by path (re-exported pub at the crate root).
pub mod download;
pub mod sstfile;
pub mod stall;
pub mod storage;
// Domain reached by path for its per-worker `record_*` entry point.
pub mod connection;
// Domains reached only through item re-exports (label enums, CmdTimer), so the
// modules themselves stay crate-internal.
pub(crate) mod command;
pub(crate) mod server;

// ============================================================================
// Public API: per-worker aggregator lifecycle
// ============================================================================

/// Drive the per-worker aggregation of the hottest data-plane metrics.
///
/// A data-plane worker calls [`install`](data_plane::install) once at startup,
/// then merges its thread-local accumulator into the shared mirror periodically
/// via [`drain_current_thread`](data_plane::drain_current_thread) (on its owning
/// thread). The flush task calls [`publish`](data_plane::publish) to emit the
/// shared totals through the `metrics` facade, as gauge/counter families —
/// latency quantiles export as plain gauges, never histograms.
pub mod data_plane {
    use std::time::Duration;

    use super::DataPlaneAggregator;
    use crate::recorder::aggregator::WorkerAggregator;

    /// How often a worker should drain its accumulator into the shared mirror.
    ///
    /// This is the data-plane aggregation's staleness budget: the drain is off
    /// the per-request path, so this only bounds how stale the published gauges
    /// can be between flush ticks — and, symmetrically, how long a newly
    /// registered keyspace's access counts are dropped before a worker's drain
    /// picks its slot up (see `super::command`). Owned here rather than by
    /// the caller because it is a property of the metric layer, not of
    /// whatever runtime drives it.
    pub const DRAIN_INTERVAL: Duration = Duration::from_secs(1);

    /// Mark the current thread a data-plane worker and prepare its accumulator.
    /// Call once per worker at startup, before recording.
    pub fn install() {
        crate::recorder::aggregator::install();
    }

    /// Merge this worker's accumulator into the shared mirror. Call periodically
    /// on each worker (e.g. once a second); runs on the owning thread.
    pub fn drain_current_thread() {
        DataPlaneAggregator::merge_current_thread();
    }

    /// Publish the shared mirror to the `metrics` facade. Call periodically
    /// from the metrics housekeeping task.
    pub fn publish() {
        DataPlaneAggregator::publish();
    }

    /// Register `# HELP` for every aggregated metric. Call once at startup.
    pub fn describe() {
        super::command::describe();
        super::sstfile::describe();
        super::connection::describe();
    }
}

// ============================================================================
// Internal: the composed per-worker aggregator
// ============================================================================

use std::cell::RefCell;
use std::sync::OnceLock;
use std::thread::LocalKey;

use crate::recorder::aggregator::WorkerAggregator;
use command::{CommandLocal, CommandShared};
use connection::{ConnectionLocal, ConnectionShared};
use sstfile::{BlockLocal, BlockShared};

/// The per-worker accumulator for all aggregated hot-path metrics, one plain
/// sub-struct per data-plane domain. Mutated only by its owning worker thread
/// and merged by that same thread (see the trait's safety contract).
pub(crate) struct DataPlaneAggregator {
    pub(crate) command: CommandLocal,
    pub(crate) sstfile: BlockLocal,
    pub(crate) connection: ConnectionLocal,
}

/// The process-global atomic mirror the workers merge into and the flush task
/// drains, one sub-struct per data-plane domain.
#[derive(Default)]
pub(crate) struct DataPlaneAggregatorShared {
    command: CommandShared,
    sstfile: BlockShared,
    connection: ConnectionShared,
}

impl WorkerAggregator for DataPlaneAggregator {
    type Shared = DataPlaneAggregatorShared;

    const EMPTY: Self = DataPlaneAggregator {
        command: CommandLocal::EMPTY,
        sstfile: BlockLocal::EMPTY,
        connection: ConnectionLocal::EMPTY,
    };

    fn local() -> &'static LocalKey<RefCell<Self>> {
        thread_local! {
            static L: RefCell<DataPlaneAggregator> =
                const { RefCell::new(DataPlaneAggregator::EMPTY) };
        }
        &L
    }

    fn shared() -> &'static Self::Shared {
        static S: OnceLock<DataPlaneAggregatorShared> = OnceLock::new();
        S.get_or_init(DataPlaneAggregatorShared::default)
    }

    fn merge_into(&mut self, shared: &Self::Shared) {
        self.command.merge_into(&shared.command);
        self.sstfile.merge_into(&shared.sstfile);
        self.connection.merge_into(&shared.connection);
    }

    fn emit(shared: &Self::Shared) {
        shared.command.emit();
        shared.sstfile.emit();
        shared.connection.emit();
    }
}

#[cfg(test)]
mod tests;
