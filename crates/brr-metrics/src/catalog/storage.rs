//! Storage-crate metric **definitions** (names, labels, descriptions, handles).
//!
//! Handles resolve lazily in the `*::new(...)` constructors, not eagerly at
//! global init, so a scoped-recorder test (`metrics::with_local_recorder`)
//! still captures them. Label vocabularies are owned here — enums (e.g.
//! [`UpdateFailureReason`]) or `&str`/`u16` for dynamic labels like `keyspace`.

use metrics::{
    counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram, Counter,
    Gauge, Histogram,
};

use crate::metric_enum;

const RESULT: &str = "keyspace.update.result";
const PHASE_DURATION: &str = "keyspace.update.phase_duration_seconds";
const FILES_EXPECTED: &str = "keyspace.update.files_expected";
const FILES_DONE: &str = "keyspace.update.files_done";
const BYTES_EXPECTED: &str = "keyspace.update.bytes_expected";
const BYTES_DONE: &str = "keyspace.update.bytes_done";
const MEMORY_BYTES: &str = "keyspace.memory_bytes";
const WARM_ADVISED_BYTES: &str = "keyspace.warm.advised_bytes_total";
const WARM_BUDGET_BYTES: &str = "keyspace.warm.budget_bytes";
const WARM_DURATION: &str = "keyspace.warm.duration_seconds";
const WARM_SKIPPED: &str = "keyspace.warm.skipped_total";
const HELD_BACK_SECONDS: &str = "keyspace.held_back_seconds";
const MANIFEST_AGE_SECONDS: &str = "keyspace.manifest_age_seconds";
const MANIFEST_OVERDUE_SECONDS: &str = "keyspace.manifest_overdue_seconds";
const KEYSPACE_COUNT: &str = "keyspace.count";
const COORDINATOR_AGE: &str = "coordinator.up_to_date_age_seconds";
const COORDINATOR_PROGRESS_AGE: &str = "coordinator.progress_age_seconds";
const MANIFEST_FETCH_FAILURES: &str = "coordinator.manifest_fetch_failures_total";
const WORKER_REFRESH_FAILURES: &str = "coordinator.worker_refresh_failures_total";
const CLEANUP_RETRIES: &str = "keyspace.cleanup_retries_total";
const CACHE_CAPACITY: &str = "cache.capacity_bytes";

// ============================================================================
// keyspace.update.* — reconciliation result + per-phase wall time
// ============================================================================

metric_enum! {
    /// Failure classification for `keyspace.update.result{result=failure,reason=…}`.
    ///
    /// The label vocabulary lives here, with the metric. The storage crate maps
    /// its own `UpdateError` onto this enum, so brr-metrics never sees the
    /// error type.
    pub enum UpdateFailureReason {
        DownloadError    => "download_error",
        ChecksumMismatch => "checksum_mismatch",
        SstOpen          => "sst_open",
        SlotRouting      => "slot_routing",
        /// Reserved for a future manifest-level rejection; no live path yet.
        DiskSpace        => "disk_space",
    }
}

/// Pre-resolved handles for `keyspace.update.*`, one bundle per keyspace.
///
/// Resolved once at keyspace-store construction so recording on the update path
/// is a single atomic op. Phase histograms are exposed via accessors (not public
/// fields) for the storage-side scoped `PhaseTimer`.
#[derive(Clone)]
pub struct KeyspaceUpdateMetrics {
    result_success: Counter,
    result_failure: [Counter; UpdateFailureReason::COUNT],
    phase_downloading: Histogram,
    phase_ingesting: Histogram,
    phase_activating: Histogram,
    phase_cleanup: Histogram,
    fetch_progress: KeyspaceFetchProgress,
    memory_usage: KeyspaceMemoryUsage,
}

impl KeyspaceUpdateMetrics {
    pub fn new(keyspace: &str) -> Self {
        let ks = keyspace.to_string();
        let result = |result: &'static str, reason: &'static str| counter!(RESULT, "keyspace" => ks.clone(), "result" => result, "reason" => reason);
        let phase = |phase: &'static str| histogram!(PHASE_DURATION, "keyspace" => ks.clone(), "phase" => phase);
        Self {
            result_success: result("success", ""),
            result_failure: std::array::from_fn(|i| {
                result("failure", UpdateFailureReason::LABELS[i])
            }),
            phase_downloading: phase("downloading"),
            phase_ingesting: phase("ingesting"),
            phase_activating: phase("activating"),
            phase_cleanup: phase("cleanup"),
            fetch_progress: KeyspaceFetchProgress::new(keyspace),
            memory_usage: KeyspaceMemoryUsage::new(keyspace),
        }
    }

    /// Count one successful keyspace update.
    pub fn record_success(&self) {
        self.result_success.increment(1);
    }

    /// Count one failed keyspace update, classified by [`UpdateFailureReason`].
    pub fn record_failure(&self, reason: UpdateFailureReason) {
        self.result_failure[reason as usize].increment(1);
    }

    pub fn phase_downloading(&self) -> &Histogram {
        &self.phase_downloading
    }
    pub fn phase_ingesting(&self) -> &Histogram {
        &self.phase_ingesting
    }
    pub fn phase_activating(&self) -> &Histogram {
        &self.phase_activating
    }
    pub fn phase_cleanup(&self) -> &Histogram {
        &self.phase_cleanup
    }
    pub fn fetch_progress(&self) -> &KeyspaceFetchProgress {
        &self.fetch_progress
    }
    pub fn memory_usage(&self) -> &KeyspaceMemoryUsage {
        &self.memory_usage
    }
}

/// Per-keyspace download-cycle progress gauges (`keyspace.update.files_*` /
/// `keyspace.update.bytes_*`), one bundle per keyspace.
///
/// The `*_expected` gauges are the size of the current fetch cycle (only files
/// missing from the content store — not the full snapshot), stamped at cycle
/// start; the `*_done` gauges climb as files land. `done == expected` means the
/// cycle completed; `done < expected` holding flat is a stalled or failed
/// fetch. A cycle with nothing to fetch stamps `0 / 0`.
#[derive(Clone)]
pub struct KeyspaceFetchProgress {
    files_expected: Gauge,
    files_done: Gauge,
    bytes_expected: Gauge,
    bytes_done: Gauge,
}

impl KeyspaceFetchProgress {
    pub fn new(keyspace: &str) -> Self {
        let ks = keyspace.to_string();
        Self {
            files_expected: gauge!(FILES_EXPECTED, "keyspace" => ks.clone()),
            files_done: gauge!(FILES_DONE, "keyspace" => ks.clone()),
            bytes_expected: gauge!(BYTES_EXPECTED, "keyspace" => ks.clone()),
            bytes_done: gauge!(BYTES_DONE, "keyspace" => ks),
        }
    }

    /// Stamp the size of a new fetch cycle and zero the done gauges. Call once
    /// at cycle start, before any file completes — including for an empty
    /// cycle, so leftovers from a previous cycle never linger.
    ///
    /// The done gauges are zeroed before the expected gauges are stamped so a
    /// concurrent scrape can never observe the previous cycle's `done` against
    /// the new cycle's (possibly smaller) `expected` — `done <= expected`
    /// holds at every instant.
    pub fn begin_cycle(&self, files: usize, bytes: u64) {
        self.files_done.set(0.0);
        self.bytes_done.set(0.0);
        self.files_expected.set(files as f64);
        self.bytes_expected.set(bytes as f64);
    }

    /// Count one file fetched, verified, and inserted this cycle.
    pub fn record_file_done(&self, bytes: u64) {
        self.files_done.increment(1.0);
        self.bytes_done.increment(bytes as f64);
    }
}

/// Per-keyspace pinned-memory gauges (`keyspace.memory_bytes`), one gauge per
/// SST-overhead component, all `{keyspace}`-labeled.
///
/// One `keyspace.memory_bytes{component}` series each for the flat index, the
/// bloom filters, and the compression dictionaries pinned by the keyspace's
/// currently published snapshot (summed across its slot groups). Stamped at
/// load time on every successful ingest, so a version swap overwrites the
/// gauges with the new snapshot's footprint. The `bloom` series is 0 when the
/// keyspace opened with `use_bloom_filters = false` — filter blocks are never
/// loaded, so their overhead is genuinely zero.
#[derive(Clone)]
pub struct KeyspaceMemoryUsage {
    index: Gauge,
    bloom: Gauge,
    dict: Gauge,
}

impl KeyspaceMemoryUsage {
    pub fn new(keyspace: &str) -> Self {
        let ks = keyspace.to_string();
        Self {
            index: gauge!(MEMORY_BYTES, "keyspace" => ks.clone(), "component" => "index"),
            bloom: gauge!(MEMORY_BYTES, "keyspace" => ks.clone(), "component" => "bloom"),
            dict: gauge!(MEMORY_BYTES, "keyspace" => ks, "component" => "dict"),
        }
    }

    /// Stamp the memory pinned by the just-published snapshot. Call once per
    /// successful ingest, after the snapshot is published.
    pub fn set(&self, index_bytes: u64, bloom_bytes: u64, dict_bytes: u64) {
        self.index.set(index_bytes as f64);
        self.bloom.set(bloom_bytes as f64);
        self.dict.set(dict_bytes as f64);
    }
}

// ============================================================================
// keyspace.warm.* — post-GC page-cache warm pass
// ============================================================================

metric_enum! {
    /// Why a post-GC warm pass did not run, for
    /// `keyspace.warm.skipped_total{reason=…}`.
    ///
    /// Every skip is counted so "warming never happens" is diagnosable from
    /// metrics alone rather than requiring debug logs.
    pub enum WarmSkipReason {
        /// Operator turned the feature off (`warm_after_gc = false`).
        Disabled             => "disabled",
        /// The keyspace serves with `O_DIRECT`, bypassing the page cache
        /// entirely, so there is nothing to warm.
        DirectIo             => "direct_io",
        /// Not queried within the query-activity window — not worth warming.
        NotQueried           => "not_queried",
        /// GC released no measurable page-cache residency, so there is no hole
        /// to refill and warming would only add pressure.
        NoBudget             => "no_budget",
        /// `cachestat(2)` is unavailable (kernel < 6.5, or denied), so the hole
        /// cannot be measured and a budget cannot be trusted.
        CachestatUnavailable => "cachestat_unavailable",
        /// A newer update for the same keyspace replaced this warm pass before
        /// or during its run.
        Superseded           => "superseded",
        /// The coordinator began shutting down.
        Shutdown             => "shutdown",
    }
}

/// Pre-resolved handles for `keyspace.warm.*`, one bundle per keyspace.
///
/// The warm pass refills the page-cache hole that garbage collection just
/// opened, so its budget is measured, not configured — hence `budget_bytes` is a
/// gauge of what the last pass was allowed to warm rather than a static setting.
///
/// `advised_bytes` counts bytes we asked the kernel to populate, which is
/// deliberately not the same as bytes that became resident:
/// `posix_fadvise(WILLNEED)` is advisory and asynchronous, and the kernel may
/// drop the request under memory pressure. That self-throttling is the point, so
/// the metric name says "advised".
#[derive(Clone)]
pub struct KeyspaceWarmMetrics {
    advised_bytes: Counter,
    budget_bytes: Gauge,
    duration: Histogram,
    skipped: [Counter; WarmSkipReason::COUNT],
}

impl KeyspaceWarmMetrics {
    pub fn new(keyspace: &str) -> Self {
        let ks = keyspace.to_string();
        Self {
            advised_bytes: counter!(WARM_ADVISED_BYTES, "keyspace" => ks.clone()),
            budget_bytes: gauge!(WARM_BUDGET_BYTES, "keyspace" => ks.clone()),
            duration: histogram!(WARM_DURATION, "keyspace" => ks.clone()),
            skipped: std::array::from_fn(
                |i| counter!(WARM_SKIPPED, "keyspace" => ks.clone(), "reason" => WarmSkipReason::LABELS[i]),
            ),
        }
    }

    /// Stamp the budget a warm pass is starting with — the residency GC just
    /// released.
    pub fn set_budget(&self, bytes: u64) {
        self.budget_bytes.set(bytes as f64);
    }

    /// Count bytes handed to `posix_fadvise(WILLNEED)`.
    pub fn record_advised(&self, bytes: u64) {
        self.advised_bytes.increment(bytes);
    }

    /// Record a completed pass's wall-clock duration.
    pub fn record_duration(&self, seconds: f64) {
        self.duration.record(seconds);
    }

    /// Count one skipped warm pass, classified by [`WarmSkipReason`].
    pub fn record_skip(&self, reason: WarmSkipReason) {
        self.skipped[reason as usize].increment(1);
    }
}

// ============================================================================
// Coordinator failure counters
// ============================================================================

metric_enum! {
    /// Why a manifest fetch failed, for
    /// `coordinator.manifest_fetch_failures_total{reason=…}`.
    pub enum ManifestFetchFailureReason {
        /// The object store refused the credentials' permissions.
        AccessDenied           => "access_denied",
        /// No object-store credentials could be obtained.
        CredentialsUnavailable => "credentials_unavailable",
        ExpiredToken           => "expired_token",
        /// Any other object-store error.
        ObjectStore            => "object_store",
        /// A local manifest directory or file could not be read.
        Filesystem             => "filesystem",
        /// The configured manifest path is not a usable location.
        InvalidLocation        => "invalid_location",
        Other                  => "other",
    }
}

metric_enum! {
    /// Why the data-plane workers could not all be refreshed, for
    /// `coordinator.worker_refresh_failures_total{reason=…}`.
    pub enum WorkerRefreshFailureReason {
        /// The worker was gone before the refresh was sent.
        ChannelClosed => "channel_closed",
        /// The worker had not taken the previous refresh.
        ChannelFull   => "channel_full",
        /// The worker reported an error, such as a file it could not open.
        Failed        => "failed",
        /// The worker went away during the refresh.
        Died          => "died",
        TimedOut      => "timed_out",
    }
}

/// Pre-resolved handles for the coordinator's failure counters, so that every
/// series is exported as 0 before its first failure.
#[derive(Clone)]
pub struct CoordinatorMetrics {
    manifest_fetch_failures: [Counter; ManifestFetchFailureReason::COUNT],
    worker_refresh_failures: [Counter; WorkerRefreshFailureReason::COUNT],
}

impl CoordinatorMetrics {
    pub fn new() -> Self {
        Self {
            manifest_fetch_failures: std::array::from_fn(
                |i| counter!(MANIFEST_FETCH_FAILURES, "reason" => ManifestFetchFailureReason::LABELS[i]),
            ),
            worker_refresh_failures: std::array::from_fn(
                |i| counter!(WORKER_REFRESH_FAILURES, "reason" => WorkerRefreshFailureReason::LABELS[i]),
            ),
        }
    }

    /// Count one failed manifest fetch.
    pub fn record_manifest_fetch_failure(&self, reason: ManifestFetchFailureReason) {
        self.manifest_fetch_failures[reason as usize].increment(1);
    }

    /// Count one failed refresh, by the first worker failure it met.
    pub fn record_worker_refresh_failure(&self, reason: WorkerRefreshFailureReason) {
        self.worker_refresh_failures[reason as usize].increment(1);
    }
}

impl Default for CoordinatorMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// `keyspace.cleanup_retries_total` handle. Cold path: resolved per retry,
/// because a removed keyspace has no store left to hold it.
pub fn keyspace_cleanup_retries(keyspace: &str) -> Counter {
    counter!(CLEANUP_RETRIES, "keyspace" => keyspace.to_string())
}

// ============================================================================
// Coordinator snapshot gauges (cold path — resolved per sample)
// ============================================================================

metric_enum! {
    pub enum HeldBackReason {
        PendingRemoval     => "pending_removal",
        PendingBulkRemoval => "pending_bulk_removal",
        Invalid            => "invalid",
        OverBudget         => "over_budget",
        FailedToLoad       => "failed_to_load",
    }
}

pub fn keyspace_held_back_seconds(keyspace: &str, reason: HeldBackReason) -> Gauge {
    gauge!(HELD_BACK_SECONDS, "keyspace" => keyspace.to_string(), "reason" => reason.as_str())
}

pub fn keyspace_manifest_age_seconds(keyspace: &str) -> Gauge {
    gauge!(MANIFEST_AGE_SECONDS, "keyspace" => keyspace.to_string())
}

pub fn keyspace_manifest_overdue_seconds(keyspace: &str) -> Gauge {
    gauge!(MANIFEST_OVERDUE_SECONDS, "keyspace" => keyspace.to_string())
}

/// `keyspace.count` gauge handle. Cold path (coordinator sampling cadence), so
/// resolving per call is fine; the name lives here.
pub fn coordinator_keyspace_count() -> Gauge {
    gauge!(KEYSPACE_COUNT)
}

/// `coordinator.up_to_date_age_seconds` gauge handle.
pub fn coordinator_up_to_date_age_seconds() -> Gauge {
    gauge!(COORDINATOR_AGE)
}

/// `coordinator.progress_age_seconds` gauge handle.
pub fn coordinator_progress_age_seconds() -> Gauge {
    gauge!(COORDINATOR_PROGRESS_AGE)
}

// ============================================================================
// Descriptions
// ============================================================================

/// Register `# HELP` for every storage metric. Called by [`crate::init`].
pub fn describe() {
    describe_counter!(
        RESULT,
        "Outcome of every attempted keyspace update — labelled by keyspace, \
         result (success|failure), and (on failure) reason \
         (download_error|checksum_mismatch|sst_open|slot_routing|disk_space)."
    );
    describe_histogram!(
        PHASE_DURATION,
        "Wall-clock time spent in each phase of a keyspace update, labelled by \
         keyspace and phase (downloading|ingesting|activating|cleanup)."
    );
    describe_gauge!(
        FILES_EXPECTED,
        "Files the current fetch cycle must download for this keyspace (only \
         files missing from the content store), stamped at cycle start."
    );
    describe_gauge!(
        FILES_DONE,
        "Files fetched, verified, and inserted so far in the current fetch \
         cycle for this keyspace. done == expected means the cycle completed; \
         done < expected holding flat means the fetch is stalled or failed."
    );
    describe_gauge!(
        BYTES_EXPECTED,
        "Bytes the current fetch cycle must download for this keyspace, \
         stamped at cycle start."
    );
    describe_gauge!(
        BYTES_DONE,
        "Bytes fetched, verified, and inserted so far in the current fetch \
         cycle for this keyspace."
    );
    describe_gauge!(
        MEMORY_BYTES,
        "Memory pinned at open by a keyspace's currently published snapshot, \
         labelled by keyspace and component (index|bloom|dict): the flat index, \
         bloom filters, and compression dictionaries, summed across the \
         keyspace's slot groups. Re-stamped on every successful update; the \
         bloom series is 0 when use_bloom_filters is disabled."
    );
    describe_counter!(
        WARM_ADVISED_BYTES,
        "Bytes of a newly-activated keyspace version handed to \
         posix_fadvise(WILLNEED) by the post-GC page-cache warm pass. The hint \
         is advisory and asynchronous, so this counts bytes requested, not bytes \
         that became resident."
    );
    describe_gauge!(
        WARM_BUDGET_BYTES,
        "Page-cache bytes the last warm pass for this keyspace was allowed to \
         warm — the residency garbage collection released when it deleted the \
         previous version. 0 means no pass ran."
    );
    describe_histogram!(
        WARM_DURATION,
        "Wall-clock duration of a completed post-GC warm pass, per keyspace. \
         Paced to a configured byte rate, so this scales with budget."
    );
    describe_counter!(
        WARM_SKIPPED,
        "Warm passes not run, labelled by keyspace and reason \
         (disabled|direct_io|not_queried|no_budget|cachestat_unavailable|\
         superseded|shutdown)."
    );
    describe_counter!(
        MANIFEST_FETCH_FAILURES,
        "Manifest fetches that failed, labelled by reason \
         (access_denied|credentials_unavailable|expired_token|object_store|\
         filesystem|invalid_location|other)."
    );
    describe_counter!(
        WORKER_REFRESH_FAILURES,
        "Refreshes of the data-plane workers that failed, including the steps of a \
         progressive activation, labelled by the reason of the first worker \
         failure (channel_closed|channel_full|failed|died|timed_out). One \
         failure halts reconciliation until a restart."
    );
    describe_counter!(
        CLEANUP_RETRIES,
        "Failed attempts to delete a keyspace's unused files after an update or \
         removal, labelled by keyspace. Each is retried after 50 ms, and \
         reconciliation waits until one succeeds."
    );
    // NOTE: described for parity; currently has no emitter (reserved).
    describe_gauge!(
        CACHE_CAPACITY,
        "SST cache capacity in bytes (configured at startup)"
    );
    describe_gauge!(
        HELD_BACK_SECONDS,
        "Seconds a keyspace's manifest change has been held back while the rest \
         of the manifest set applied, labelled by keyspace and reason \
         (pending_removal|pending_bulk_removal|invalid|over_budget|failed_to_load). Drops \
         to 0 when the hold clears."
    );
    describe_gauge!(
        MANIFEST_AGE_SECONDS,
        "Seconds since the keyspace's manifest object was last written, as the \
         manifest listing reports it. Drops to 0 when the manifest is no longer \
         listed."
    );
    describe_gauge!(
        MANIFEST_OVERDUE_SECONDS,
        "Seconds the keyspace's manifest is past the stale_after_secs it declares. \
         0 while it is not, when it declares none, and once it is no longer listed."
    );
    describe_gauge!(KEYSPACE_COUNT, "Number of active keyspaces");
    describe_gauge!(
        COORDINATOR_AGE,
        "Seconds since the shard was last observed up to date with its declared \
         manifests. Sawtooths in steady state; grows without bound while \
         reconciliation is stalled."
    );
    describe_gauge!(
        COORDINATOR_PROGRESS_AGE,
        "Seconds since the shard last applied everything in its declared \
         manifests that it could, not counting held-back keyspaces. Sawtooths in \
         steady state; grows without bound while updates stop landing."
    );
}

#[cfg(test)]
mod tests;
