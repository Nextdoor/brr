//! Connection-domain metric **definitions**.
//!
//! Most `connection.*` handles (active/accepted/rejected gauges and counters,
//! the per-kind error counters indexed by [`ConnectionErrorKind`], and the
//! `connection.flushes` / `connection.read_cycles` counters) are resolved
//! eagerly into the [`crate::Metrics`] bundle at init and incremented directly
//! through the facade; this module owns the label vocabulary they are
//! dispatched by.
//!
//! Two per-read-cycle histograms are the exception. They are recorded on the
//! hot path, so they ride the per-worker aggregator (see [`crate::data_plane`])
//! instead of the facade — otherwise every socket read would emit a statsd
//! sample:
//!
//! - `connection.commands_per_read` — the pipeline depth the server saw for
//!   one read cycle.
//! - `connection.pipeline_duration_seconds` — the elapsed wall clock of
//!   one read cycle: from the socket read that delivered the pipeline batch's
//!   first byte to the send completion that accepted its last reply byte into
//!   the kernel, before the final zero-copy buffer-release wait. It includes
//!   all command chunks, parsing, serialization, write back-pressure, and waits
//!   for fragmented input or earlier zero-copy buffer releases. Its samples
//!   cover batches; `command.duration_seconds` samples cover individual
//!   commands. Subtracting their averages or percentiles does not isolate
//!   overhead; that requires execution timing over the same batch.

use metrics::gauge;

use super::DataPlaneAggregator;
use crate::metric_enum;
use crate::recorder::aggregator::WorkerAggregator;
use crate::recorder::histogram::{describe_family, LocalHistogram, SharedHistogram};

metric_enum! {
    /// Connection error classification for pre-resolved counter dispatch
    /// (`connection.error{kind}`).
    pub enum ConnectionErrorKind {
        Timeout        => "timeout",
        BufferOverflow => "buffer_overflow",
        Io             => "io",
        Panic          => "panic",
    }
}

/// Record the number of RESP commands parsed in one socket read cycle — the
/// pipeline depth the server actually saw for that read. Recorded through the
/// per-worker aggregator; must run on a data-plane worker thread.
#[inline]
pub fn record_commands_per_read(commands: usize) {
    DataPlaneAggregator::with(|a| a.connection.record_commands_per_read(commands));
}

/// Record the elapsed wall clock of one read cycle (seconds): from the
/// socket read that delivered the pipeline batch's first byte to the
/// send completion that accepted its last reply byte into the kernel, before
/// the final zero-copy buffer-release wait. Recorded through the per-worker
/// aggregator; must run on a data-plane worker thread.
#[inline]
pub fn record_pipeline_duration(seconds: f64) {
    DataPlaneAggregator::with(|a| a.connection.record_pipeline_duration(seconds));
}

// ============================================================================
// Internal: per-worker local + shared mirror
// ============================================================================

/// One worker thread's connection-domain histograms: the per-read pipeline-depth
/// and pipeline-duration distributions. (The connection counters live on the
/// [`crate::Metrics`] facade bundle; only these histograms need per-worker
/// aggregation.)
pub(crate) struct ConnectionLocal {
    commands_per_read: LocalHistogram,
    pipeline_duration_seconds: LocalHistogram,
}

impl ConnectionLocal {
    pub(crate) const EMPTY: Self = Self {
        commands_per_read: LocalHistogram::EMPTY,
        pipeline_duration_seconds: LocalHistogram::EMPTY,
    };

    #[inline]
    fn record_commands_per_read(&mut self, commands: usize) {
        self.commands_per_read.record(commands as f64);
    }

    #[inline]
    fn record_pipeline_duration(&mut self, seconds: f64) {
        self.pipeline_duration_seconds.record(seconds);
    }

    pub(crate) fn merge_into(&mut self, shared: &ConnectionShared) {
        self.commands_per_read.merge_into(&shared.commands_per_read);
        self.pipeline_duration_seconds
            .merge_into(&shared.pipeline_duration_seconds);
    }
}

/// The shared atomic mirror for the connection-domain histograms.
pub(crate) struct ConnectionShared {
    // `pub(super)`: read by the catalog integration test; not crate-wide.
    pub(super) commands_per_read: SharedHistogram,
    pub(super) pipeline_duration_seconds: SharedHistogram,
}

impl Default for ConnectionShared {
    fn default() -> Self {
        Self {
            commands_per_read: SharedHistogram::new(|suffix| {
                gauge!(format!("connection.commands_per_read.{suffix}"))
            }),
            pipeline_duration_seconds: SharedHistogram::new(|suffix| {
                gauge!(format!("connection.pipeline_duration_seconds.{suffix}"))
            }),
        }
    }
}

impl ConnectionShared {
    pub(crate) fn emit(&self) {
        self.commands_per_read.publish();
        self.pipeline_duration_seconds.publish();
    }
}

/// Register `# HELP` for the aggregated connection metrics. Driven by
/// [`crate::data_plane::describe`]. (The facade counters/gauges are described in
/// [`crate::Metrics`]'s `describe_all`.)
pub(crate) fn describe() {
    describe_family(
        "connection.commands_per_read",
        "Distribution of RESP commands parsed per socket read — the client \
         pipeline depth the server sees per read cycle.",
    );
    describe_family(
        "connection.pipeline_duration_seconds",
        "Elapsed wall clock of one read cycle: from the socket read that \
         delivered the pipeline batch's first byte to the send completion \
         that accepted its last reply byte into the kernel, before the final \
         zero-copy buffer-release wait.",
    );
}

#[cfg(test)]
mod tests;
