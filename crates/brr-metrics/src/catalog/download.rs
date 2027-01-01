//! Download-pipeline metric **definitions** (`content_store.*`).
//!
//! Base names are bare dotted form: the `UnderscorePrefix("brr")` recorder layer
//! prepends `brr_` and converts dots to underscores, so they surface as
//! `brr_content_store_*`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use metrics::{counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use metrics::{Counter, Gauge, Histogram};

use crate::GaugeGuard;

/// Pre-resolved handles for the download pipeline.
///
/// The counter/histogram handles are public — callers bundle subsets of them
/// into domain structs and pass them by reference into the fetch/verify paths.
/// The in-flight pairs are private: their correctness depends on balanced
/// inc/dec across cancellation, so they are reachable only through
/// [`enter_fetch`](Self::enter_fetch) / [`enter_verify`](Self::enter_verify)
/// (RAII guards) and the read-only [`fetch_in_flight`](Self::fetch_in_flight) /
/// [`verify_in_flight`](Self::verify_in_flight) counts.
#[derive(Clone)]
pub struct DownloadMetrics {
    pub fetch_bytes: Counter,
    pub verify_bytes: Counter,
    pub fetch_retries_range: Counter,
    pub fetch_retries_file: Counter,
    pub verify_mismatch: Counter,
    fetch_in_flight: InFlight,
    verify_in_flight: InFlight,
    pub file_duration: Histogram,
}

impl DownloadMetrics {
    pub fn new() -> Self {
        Self {
            fetch_bytes: counter!("content_store.fetch_bytes_total"),
            verify_bytes: counter!("content_store.verify_bytes_total"),
            fetch_retries_range: counter!("content_store.fetch_retries_total", "kind" => "range"),
            fetch_retries_file: counter!("content_store.fetch_retries_total", "kind" => "file"),
            verify_mismatch: counter!("content_store.verify_mismatch_total"),
            fetch_in_flight: InFlight::new(gauge!("content_store.fetch_in_flight")),
            verify_in_flight: InFlight::new(gauge!("content_store.verify_in_flight")),
            file_duration: histogram!("content_store.file_duration_seconds"),
        }
    }

    /// Hold `content_store.fetch_in_flight` at +1 until the returned guard drops
    /// (balanced across cancellation/panic).
    pub fn enter_fetch(&self) -> InFlightGuard {
        self.fetch_in_flight.enter()
    }

    /// Hold `content_store.verify_in_flight` at +1 until the returned guard drops.
    pub fn enter_verify(&self) -> InFlightGuard {
        self.verify_in_flight.enter()
    }

    /// Current in-flight fetch count — the readable side of the
    /// `content_store.fetch_in_flight` gauge, for status logs.
    pub fn fetch_in_flight(&self) -> u64 {
        self.fetch_in_flight.current()
    }

    /// Current in-flight verify count — the readable side of the
    /// `content_store.verify_in_flight` gauge, for status logs.
    pub fn verify_in_flight(&self) -> u64 {
        self.verify_in_flight.current()
    }
}

impl Default for DownloadMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// An in-flight gauge with a readable count.
///
/// The facade [`Gauge`] is write-only, but the downloader's periodic
/// `reconcile.status` log needs to *read* the instantaneous in-flight counts it
/// exports. The gauge and a local atomic advance and retreat in lock-step
/// behind one RAII guard, so the log and the exporter can never disagree.
/// Clones share the count, like the facade handles they sit beside.
#[derive(Clone)]
struct InFlight {
    gauge: Gauge,
    count: Arc<AtomicU64>,
}

impl InFlight {
    fn new(gauge: Gauge) -> Self {
        Self {
            gauge,
            count: Arc::new(AtomicU64::new(0)),
        }
    }

    fn enter(&self) -> InFlightGuard {
        self.count.fetch_add(1, Ordering::Relaxed);
        InFlightGuard {
            _gauge: GaugeGuard::new(self.gauge.clone()),
            count: Arc::clone(&self.count),
        }
    }

    fn current(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// RAII guard from [`DownloadMetrics::enter_fetch`] /
/// [`enter_verify`](DownloadMetrics::enter_verify): holds the in-flight gauge
/// and its readable count at +1 until dropped, balancing every exit path —
/// including future cancellation, a sibling-action panic, or coordinator
/// shutdown, which would otherwise skip an explicit decrement.
pub struct InFlightGuard {
    _gauge: GaugeGuard,
    count: Arc<AtomicU64>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        // The gauge is decremented by `_gauge`'s own Drop.
        self.count.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Register `# HELP` text for the download metrics.
pub fn describe() {
    describe_counter!(
        "content_store.fetch_bytes_total",
        "Bytes fetched from object storage"
    );
    describe_counter!(
        "content_store.verify_bytes_total",
        "Bytes read back during verification"
    );
    describe_counter!(
        "content_store.fetch_retries_total",
        "Range/file fetch retries, labelled by kind (range|file)"
    );
    describe_counter!(
        "content_store.verify_mismatch_total",
        "Checksum mismatches detected during verification"
    );
    describe_gauge!(
        "content_store.fetch_in_flight",
        "In-flight fetch operations"
    );
    describe_gauge!(
        "content_store.verify_in_flight",
        "In-flight verify operations"
    );
    describe_histogram!(
        "content_store.file_duration_seconds",
        "Per-file download+verify wall-clock duration"
    );
}

#[cfg(test)]
mod tests;
