//! Single keyspace storage abstraction.
//!
//! The `KeyspaceStore` owns the storage and update state machine for a single
//! keyspace.
//!
//! # Architecture
//!
//! ```text
//! Coordinator (manages multiple keyspaces)
//!     └── KeyspaceStore (per-keyspace, owns state machine)
//!             ├── KeyspaceEngineSnapshot (published engine snapshot)
//!             ├── UpdateState (lifecycle + phase tracking)
//!             └── QueryTracking (last query timestamp)
//! ```
//!
//! # Query Tracking
//!
//! Each store tracks when it was last queried. The hot path sets an `AtomicBool`
//! flag; the reconciler flushes this into a `MonotonicRefSecs` each poll
//! cycle. This keeps the clock read off the per-command critical path.
//!
//! # Update State Machine
//!
//! The store owns its update state machine with phases:
//! `Idle → Downloading → Verifying → Ingesting → Cleanup → Idle`
//!
//! This provides observability into update progress via metrics and the INFO command.

mod progressive;
pub(crate) use progressive::PreparedActivation;

use super::content_store::ContentStore;
use super::downloader::Downloader;
use super::state::{KeyspaceLifecycleState, KeyspaceUpdateState, UpdatePhase};
use brr_metrics::storage::KeyspaceUpdateMetrics;

use super::update::{UpdateError, DEFAULT_DEGRADED_THRESHOLD};
use crate::engine::SlotGroupPaths;
use crate::manifest::keyspace::slot_to_group;
use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet};

use super::content_store::GcOutcome;
use crate::access::QueryActivityTracker;
use object_store::ObjectStore;
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::engine::{KeyspaceIdentifier, PublishedKeyspaceEngineSnapshot, SnapshotIdentifier};

/// Process-local monotonic reference for [`MonotonicRefSecs`].
///
/// Wall-clock (`SystemTime`) timestamps can jump under NTP correction or
/// VM-host clock changes, which would either expire protection prematurely
/// or extend it indefinitely. Using a monotonic `Instant` reference makes
/// the `was_queried_within` decision robust to those jumps.
///
/// The reference is shifted an hour into the past at init so that
/// `MonotonicRefSecs::now()` is always ≥ ~3600 from the start.
/// Production behavior is unchanged (only deltas matter); the headroom
/// lets tests construct "queried N seconds ago" timestamps without
/// underflowing when the test binary is younger than N.
static MONOTONIC_REFERENCE: LazyLock<Instant> = LazyLock::new(|| {
    let now = Instant::now();
    now.checked_sub(Duration::from_secs(3600)).unwrap_or(now)
});

/// Window within which a keyspace counts as "actively queried".
///
/// The post-GC page-cache warm pass uses it to skip keyspaces nobody reads, and
/// the reconciler uses it to log an error when it removes a keyspace that is
/// still being read.
///
/// Note [`KeyspaceStore::was_queried_within`] compares at second granularity, so
/// sub-second windows truncate to zero and never match.
pub(crate) const DEFAULT_QUERY_ACTIVITY_WINDOW: Duration = Duration::from_secs(5 * 60);

/// Seconds since [`MONOTONIC_REFERENCE`], wrapped in a newtype so it
/// cannot be confused with wall-clock (Unix-epoch) seconds at compile
/// time. The inner `u64` is meaningful only as a delta against another
/// `MonotonicRefSecs` from the same process.
///
/// `Self::NEVER` (= 0) is the sentinel for "no observation recorded";
/// `Self::now()` clamps to ≥ 1 so a real observation never collides
/// with the sentinel.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct MonotonicRefSecs(u64);

impl MonotonicRefSecs {
    /// Sentinel value meaning "never observed". Stored as `0` in atomics.
    pub const NEVER: Self = Self(0);

    /// Current monotonic time as seconds since [`MONOTONIC_REFERENCE`],
    /// clamped to ≥ 1 so it never collides with [`Self::NEVER`].
    pub fn now() -> Self {
        Self(MONOTONIC_REFERENCE.elapsed().as_secs().max(1))
    }

    /// Reconstruct from the raw `u64` previously written via [`Self::raw`]
    /// (e.g. when reloading from an `AtomicU64`).
    pub fn from_raw(secs: u64) -> Self {
        Self(secs)
    }

    /// Raw seconds value, suitable for storing in an `AtomicU64`. Do not
    /// interpret as a wall-clock timestamp.
    pub fn raw(self) -> u64 {
        self.0
    }

    /// Returns `true` if this is the [`Self::NEVER`] sentinel.
    pub fn is_never(self) -> bool {
        self == Self::NEVER
    }

    /// Saturating elapsed duration since `earlier`. Returns
    /// `Duration::ZERO` if `earlier` is in the future relative to `self`
    /// (e.g. corrupt restored state) so the caller errs toward protection.
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        Duration::from_secs(self.0.saturating_sub(earlier.0))
    }
}

/// Checksum → slot-group index for a single version.
type SlotGroupLayout = HashMap<Sha256Digest, u32>;

/// Slot-group layouts for the published version and the one it replaced.
///
/// Only the outgoing layout is load-bearing: garbage collection reports the
/// page-cache residency it released per *deleted file*, and those files belong
/// to the outgoing version, so mapping that residency onto slot groups needs the
/// layout as it was before the swap. The current layout is kept solely so it can
/// become the outgoing one on the next update.
#[derive(Default)]
struct VersionLayouts {
    current: SlotGroupLayout,
    outgoing: SlotGroupLayout,
}

/// Build a checksum → slot-group index map for a version.
fn checksum_to_slot_group(files: &VersionedFileSet) -> SlotGroupLayout {
    let mut layout = SlotGroupLayout::new();
    for slot_group in &files.slot_groups {
        let group_idx =
            slot_to_group(u32::from(slot_group.start_slot), files.num_slot_groups) as u32;
        for file in &slot_group.base {
            layout.insert(file.checksum.clone(), group_idx);
        }
    }
    layout
}

/// Records `start.elapsed()` to a `Histogram` on drop. Used to ensure
/// `keyspace.update.phase_duration_seconds` is updated on every exit
/// path of a phase — including early `?` returns — without sprinkling
/// `record` calls before each error branch.
struct PhaseTimer {
    histogram: metrics::Histogram,
    start: std::time::Instant,
}

impl PhaseTimer {
    fn new(histogram: &metrics::Histogram) -> Self {
        Self {
            histogram: histogram.clone(),
            start: std::time::Instant::now(),
        }
    }
}

impl Drop for PhaseTimer {
    fn drop(&mut self) {
        self.histogram.record(self.start.elapsed().as_secs_f64());
    }
}

/// A single keyspace's storage with integrated state machine and query tracking.
///
/// `KeyspaceStore` is the owner of a keyspace's lifecycle:
/// - Holds the current published engine snapshot
/// - Tracks update state (Downloading, Verifying, Ingesting, etc.)
/// - Records query activity via an `AtomicBool` flag (the reconciler flushes
///   this into a timestamp periodically)
///
/// Thread-safe: published engine snapshots can be swapped atomically while other
/// threads read.
///
/// # Initialization
///
/// A store starts in Initializing state without storage. Storage is set when
/// `update()` completes successfully and an engine snapshot is published.
pub struct KeyspaceStore {
    /// Keyspace identifier
    keyspace: String,

    /// Stable coordinator-assigned identifier for this keyspace.
    keyspace_identifier: KeyspaceIdentifier,

    /// Content-addressable store holding this keyspace's SST files on disk.
    content_store: ContentStore,

    /// Fills `content_store` from manifest sources (fetch + verify + insert).
    downloader: Downloader,

    /// Update state machine (lifecycle state + phase)
    state: RwLock<KeyspaceUpdateState>,

    /// Set to `true` by the hot path when a query touches this keyspace.
    /// The reconciler reads and clears this flag periodically, updating
    /// `last_query_secs` when it was set. This moves the clock read
    /// off the per-command path.
    queried_since_last_check: Arc<AtomicBool>,

    /// One query flag per data-plane worker.
    ///
    /// Each data-plane worker writes only its own shard; the coordinator's
    /// background loop periodically pulls and clears all shards before
    /// reconciliation checks.
    query_shards: RwLock<Vec<Arc<AtomicBool>>>,

    /// Last query time as a [`MonotonicRefSecs`], stored as its raw
    /// `u64` representation so we can use `AtomicU64`. Updated by the
    /// reconciler (not the hot path) when it observes
    /// `queried_since_last_check == true`. The raw value is meaningful
    /// only when round-tripped through `MonotonicRefSecs::from_raw`;
    /// `MonotonicRefSecs::NEVER` (= 0) means never queried.
    last_query_secs: AtomicU64,

    /// Current published version.
    /// Used for reconciliation (to determine if updates are needed) and
    /// for cleanup of old version directories.
    current_version: RwLock<Option<String>>,

    /// Checksums and sizes of files in the currently-loaded version.
    /// Used by the reconciler for dedup-aware storage capacity checking.
    current_files: RwLock<Vec<(Sha256Digest, u64)>>,
    active_fileset: RwLock<Option<VersionedFileSet>>,
    progressive_activation: bool,

    /// Published engine snapshot for the current version.
    ///
    /// The engine snapshot and its published snapshot identifier move together
    /// so readers never have to reconstruct access identity from separate
    /// fields.
    published_snapshot: RwLock<Option<PublishedKeyspaceEngineSnapshot>>,

    /// Enable mmap page-cache fast path (set by coordinator).
    enable_mmap: bool,

    /// Open SST files with `O_DIRECT`, bypassing the page cache (set by coordinator).
    direct_io: bool,

    /// Verify per-block SST checksums while opening engine snapshots (set by coordinator).
    verify_checksums: bool,

    /// Load and probe SST bloom filters (set by coordinator). When false,
    /// engine snapshots open without filter blocks and lookups never consult
    /// a bloom.
    use_bloom_filters: bool,

    /// Probe the bloom filter before the in-memory block sources instead of
    /// only before the disk read (set by coordinator).
    bloom_filters_first: bool,

    /// Shared block cache (set by coordinator when experimental_block_cache is enabled).
    sst_cache: Option<brr_sstdb::SstCache>,

    /// Per-entry key/value size caps enforced while reading SST data blocks
    /// (set by coordinator from `StorageConfig`).
    size_limits: brr_sstdb::EntrySizeLimits,

    /// Pre-resolved metric handles for high-level reconciliation signals
    /// (`keyspace.update.result` and `keyspace.update.phase_duration_seconds`).
    update_metrics: KeyspaceUpdateMetrics,

    /// Slot-group layouts for the current and outgoing versions, used to aim
    /// the post-GC warm pass at the ranges that were actually being served.
    version_layouts: RwLock<VersionLayouts>,

    /// Pre-resolved metric handles for the post-GC page-cache warm pass
    /// (`keyspace.warm.*`). Owned here rather than by the coordinator so the
    /// handles resolve once per keyspace, like every other per-keyspace bundle.
    warm_metrics: brr_metrics::storage::KeyspaceWarmMetrics,
}

impl KeyspaceStore {
    /// Sanitize a version string to prevent path traversal attacks.
    ///
    /// Only allows alphanumeric characters, hyphens, underscores, and periods.
    /// Invalid characters are replaced with underscores to ensure filesystem safety.
    ///
    /// # Examples
    ///
    /// ```
    /// # use brr_storage::keyspace_store::KeyspaceStore;
    /// # let sanitized = KeyspaceStore::sanitize_version("v1.0.0");
    /// assert_eq!(KeyspaceStore::sanitize_version("v1.0.0"), "v1.0.0");
    /// assert_eq!(KeyspaceStore::sanitize_version("../etc/passwd"), ".._etc_passwd");
    /// ```
    pub fn sanitize_version(version: &str) -> String {
        version
            .chars()
            .map(|c| {
                if c.is_alphanumeric() || c == '-' || c == '_' || c == '.' {
                    c
                } else {
                    '_'
                }
            })
            .collect()
    }

    /// Create a new keyspace store in Initializing state without storage.
    ///
    /// Use this when creating a new keyspace that will be populated via `update()`.
    /// The store is visible for status polling but cannot serve queries until
    /// the first successful update completes.
    ///
    /// `data_dir` is the top-level data directory. Files are stored at
    /// `data_dir/store/<keyspace>/` and staging at `data_dir/<keyspace>/staging/`.
    pub fn new(keyspace: String, data_dir: &Path) -> Self {
        Self::new_with_identifier(KeyspaceIdentifier::UNASSIGNED, keyspace, data_dir)
    }

    pub(crate) fn new_with_identifier(
        keyspace_identifier: KeyspaceIdentifier,
        keyspace: String,
        data_dir: &Path,
    ) -> Self {
        let store_dir = data_dir.join("store").join(&keyspace);
        let staging_dir = data_dir.join(&keyspace).join("staging");
        let update_metrics = KeyspaceUpdateMetrics::new(&keyspace);
        let warm_metrics = brr_metrics::storage::KeyspaceWarmMetrics::new(&keyspace);
        Self {
            keyspace,
            keyspace_identifier,
            content_store: ContentStore::new(store_dir, staging_dir),
            downloader: Downloader::new(),
            state: RwLock::new(KeyspaceUpdateState::new_initializing()),
            queried_since_last_check: Arc::new(AtomicBool::new(false)),
            query_shards: RwLock::new(Vec::new()),
            last_query_secs: AtomicU64::new(0),
            current_version: RwLock::new(None),
            current_files: RwLock::new(Vec::new()),
            active_fileset: RwLock::new(None),
            progressive_activation: false,
            published_snapshot: RwLock::new(None),
            enable_mmap: false,
            direct_io: false,
            verify_checksums: true,
            use_bloom_filters: true,
            bloom_filters_first: false,
            sst_cache: None,
            size_limits: brr_sstdb::EntrySizeLimits::default(),
            update_metrics,
            warm_metrics,
            version_layouts: RwLock::new(VersionLayouts::default()),
        }
    }

    /// Enable the mmap page-cache fast path for buffered reads.
    pub(crate) fn set_enable_mmap(&mut self, enable: bool) {
        self.enable_mmap = enable;
    }

    /// Open SST files with `O_DIRECT`, bypassing the page cache.
    pub(crate) fn set_direct_io(&mut self, enable: bool) {
        self.direct_io = enable;
    }

    /// Override the download pipeline knobs (range size, fanout, file concurrency).
    pub(crate) fn set_download_options(&mut self, options: super::downloader::DownloadOptions) {
        self.downloader.set_options(options);
    }

    /// Install the range budget shared across all keyspaces' downloaders
    /// (forwarded to the downloader).
    pub(crate) fn set_download_range_budget(&mut self, budget: Arc<tokio::sync::Semaphore>) {
        self.downloader.set_range_budget(budget);
    }

    /// Install the verify budget shared across all keyspaces' downloaders
    /// (forwarded to the downloader).
    pub(crate) fn set_download_verify_budget(&mut self, budget: Arc<tokio::sync::Semaphore>) {
        self.downloader.set_verify_budget(budget);
    }

    /// Verify per-block SST checksums while opening engine snapshots.
    pub(crate) fn set_verify_checksums(&mut self, verify: bool) {
        self.verify_checksums = verify;
    }

    /// Load and probe SST bloom filters in engine snapshots.
    pub(crate) fn set_use_bloom_filters(&mut self, use_blooms: bool) {
        self.use_bloom_filters = use_blooms;
    }

    /// Probe bloom filters before the in-memory block sources instead of only
    /// before the disk read.
    pub(crate) fn set_bloom_filters_first(&mut self, bloom_first: bool) {
        self.bloom_filters_first = bloom_first;
    }

    /// Set the shared block cache for this keyspace.
    pub(crate) fn set_sst_cache(&mut self, cache: brr_sstdb::SstCache) {
        self.sst_cache = Some(cache);
    }

    /// Set the per-entry size caps enforced while reading SST data blocks.
    pub(crate) fn set_size_limits(&mut self, limits: brr_sstdb::EntrySizeLimits) {
        self.size_limits = limits;
    }

    /// Set the object store for S3 downloads (forwarded to the downloader).
    pub(crate) fn set_object_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.downloader.set_object_store(store);
    }

    /// Get the keyspace identifier.
    pub fn keyspace(&self) -> &str {
        &self.keyspace
    }

    /// Get the stable coordinator-assigned identifier for this keyspace.
    pub fn keyspace_identifier(&self) -> KeyspaceIdentifier {
        self.keyspace_identifier
    }

    /// Get the current published engine snapshot for this keyspace.
    pub fn published_snapshot(&self) -> Option<PublishedKeyspaceEngineSnapshot> {
        self.published_snapshot.read().unwrap().clone()
    }

    /// Get the current engine snapshot for this keyspace.
    ///
    /// Returns `None` if no version has been loaded yet.
    pub fn engine_snapshot(&self) -> Option<crate::KeyspaceEngineSnapshot> {
        self.published_snapshot()
            .map(|snapshot| snapshot.engine_snapshot)
    }

    fn publish_engine_snapshot(&self, snapshot: crate::KeyspaceEngineSnapshot) {
        let mut published_snapshot = self.published_snapshot.write().unwrap();
        let snapshot_identifier = published_snapshot
            .as_ref()
            .map_or_else(SnapshotIdentifier::initial, |current| {
                current.snapshot_identifier.next()
            });
        *published_snapshot = Some(PublishedKeyspaceEngineSnapshot {
            keyspace_identifier: self.keyspace_identifier,
            snapshot_identifier,
            engine_snapshot: snapshot,
        });
    }

    // ========================================================================
    // Storage Access
    // ========================================================================

    /// Check if the store has storage (i.e., has an active published snapshot).
    pub fn has_storage(&self) -> bool {
        self.published_snapshot.read().unwrap().is_some()
    }

    // ========================================================================
    // Query Tracking
    // ========================================================================

    /// Mark this keyspace as recently queried.
    ///
    /// This is a lifecycle signal only. Command counters are recorded by the
    /// storage-owned access facade.
    pub fn mark_queried(&self) {
        self.queried_since_last_check.store(true, Ordering::Relaxed);
    }

    /// Get the query-activity marker shard for a specific data-plane worker.
    pub fn query_activity_tracker(&self, worker_slot: usize) -> QueryActivityTracker {
        QueryActivityTracker::new(self.query_activity_flag(worker_slot))
    }

    fn query_activity_flag(&self, worker_slot: usize) -> Arc<AtomicBool> {
        let mut shards = self.query_shards.write().unwrap();
        while shards.len() <= worker_slot {
            shards.push(Arc::new(AtomicBool::new(false)));
        }
        Arc::clone(&shards[worker_slot])
    }

    /// Flush the query flag: if set, update `last_query_secs` to now and
    /// clear the flag. Called by the reconciler/poller, not the hot path.
    ///
    /// Returns `true` if the flag was set (i.e. the keyspace was queried
    /// since the last flush).
    pub fn flush_query_flag(&self) -> bool {
        let mut queried = self.queried_since_last_check.swap(false, Ordering::Relaxed);
        {
            let shards = self.query_shards.read().unwrap();
            for shard in shards.iter() {
                queried |= shard.swap(false, Ordering::Relaxed);
            }
        }

        if queried {
            self.last_query_secs
                .store(MonotonicRefSecs::now().raw(), Ordering::Relaxed);
            true
        } else {
            false
        }
    }

    /// Get the last query time as a [`MonotonicRefSecs`].
    ///
    /// Returns `None` if never queried.
    pub fn last_query_time(&self) -> Option<MonotonicRefSecs> {
        let ts = MonotonicRefSecs::from_raw(self.last_query_secs.load(Ordering::Relaxed));
        (!ts.is_never()).then_some(ts)
    }

    /// Check if this keyspace was queried within the given duration.
    ///
    /// Note: comparison is at second granularity (sub-second components of
    /// `window` are truncated). See the
    /// `test_sub_second_protection_window_truncates_to_zero` reconciler
    /// test for the pinned-down boundary behavior.
    pub fn was_queried_within(&self, window: Duration) -> bool {
        let last = MonotonicRefSecs::from_raw(self.last_query_secs.load(Ordering::Relaxed));
        if last.is_never() {
            return false;
        }
        let elapsed = MonotonicRefSecs::now().saturating_duration_since(last);
        elapsed.as_secs() < window.as_secs()
    }

    /// Clear the query time (reset to [`MonotonicRefSecs::NEVER`]).
    ///
    /// Used in tests.
    pub fn clear_query_time(&self) {
        self.last_query_secs
            .store(MonotonicRefSecs::NEVER.raw(), Ordering::Relaxed);
    }

    // ========================================================================
    // Page-cache warming support
    // ========================================================================

    /// Pre-resolved `keyspace.warm.*` handles for this keyspace.
    pub(crate) fn warm_metrics(&self) -> &brr_metrics::storage::KeyspaceWarmMetrics {
        &self.warm_metrics
    }

    /// Whether this keyspace opens its SSTs with `O_DIRECT`.
    ///
    /// Exposed so the coordinator can skip the post-GC warm pass: with
    /// `O_DIRECT` the serving path bypasses the page cache entirely, so warming
    /// it would be pure waste.
    pub(crate) fn direct_io(&self) -> bool {
        self.direct_io
    }

    /// Total on-disk size of `files`, deduplicated by store path.
    ///
    /// `all_files()` flat-maps slot groups without deduplicating, so a file
    /// referenced by more than one group would otherwise be counted twice.
    pub(crate) fn version_size_bytes(&self, files: &VersionedFileSet) -> u64 {
        let mut seen = std::collections::HashSet::new();
        files
            .all_files()
            .into_iter()
            .filter(|file| seen.insert(self.content_store.file_path(file)))
            .map(|file| file.size_bytes)
            .sum()
    }

    /// Test-only: set `last_query_secs` to a [`MonotonicRefSecs`]
    /// offset from `now()` by `offset_secs` (negative = in the past,
    /// positive = in the future). Clamps to ≥ 1 so the `NEVER`
    /// sentinel is preserved.
    #[cfg(test)]
    pub(crate) fn set_last_queried_offset(&self, offset_secs: i64) {
        let now = MonotonicRefSecs::now().raw() as i64;
        let secs = (now + offset_secs).max(1) as u64;
        self.last_query_secs.store(secs, Ordering::Relaxed);
    }

    // ========================================================================
    // Update State Machine
    // ========================================================================

    /// Get the current lifecycle state.
    pub fn lifecycle_state(&self) -> KeyspaceLifecycleState {
        self.state.read().unwrap().state
    }

    /// Get the current update phase.
    pub fn update_phase(&self) -> UpdatePhase {
        self.state.read().unwrap().phase
    }

    /// Get a snapshot of the full update state.
    pub fn update_state(&self) -> KeyspaceUpdateState {
        let mut state = self.state.read().unwrap().clone();
        if let Some(progress) = &mut state.activation {
            progress.elapsed_seconds = progress.started.elapsed().as_secs_f64();
        }
        state
    }

    /// Get the consecutive failure count.
    pub fn consecutive_failures(&self) -> u32 {
        self.state.read().unwrap().consecutive_failures
    }

    /// Get the last successful update timestamp.
    pub fn last_update_success(&self) -> Option<u64> {
        self.state.read().unwrap().last_update_success
    }

    /// Calculate update lag in seconds (None if never updated).
    pub fn update_lag_seconds(&self) -> Option<u64> {
        self.state.read().unwrap().update_lag_seconds()
    }

    /// Mark the keyspace as ready (after initial load).
    pub fn mark_ready(&self) {
        let mut state = self.state.write().unwrap();
        state.state = KeyspaceLifecycleState::Ready;
        state.last_update_success = Some(current_timestamp());
    }

    /// Begin an update (transition to Updating state, Downloading phase).
    pub fn begin_update(&self) {
        self.state.write().unwrap().begin_update();
    }

    /// Advance to the next phase in the update workflow.
    pub fn advance_phase(&self, phase: UpdatePhase) {
        self.state.write().unwrap().advance_phase(phase);
    }

    /// Complete update successfully (transition to Ready state).
    pub fn complete_update(&self) {
        self.state.write().unwrap().complete_update();
    }

    /// Fail update (increment failure counter, transition to Degraded after threshold).
    pub fn fail_update(&self, degraded_threshold: u32, reason: &str, target_version: Option<&str>) {
        self.state
            .write()
            .unwrap()
            .fail_update(degraded_threshold, reason, target_version);
    }

    /// Mark as fatal error (transition to Error state).
    ///
    /// Reserved for future use — no production code path currently calls this.
    /// Retained as a defensive mechanism for potential infrastructure-level checks.
    pub fn set_error(&self, reason: Option<&str>) {
        self.state.write().unwrap().set_error(reason);
    }

    /// Recover from Degraded state (called after successful update).
    pub fn recover(&self) {
        self.state.write().unwrap().recover();
    }

    /// Check if the keyspace is ready to serve requests.
    pub fn is_ready(&self) -> bool {
        matches!(
            self.lifecycle_state(),
            KeyspaceLifecycleState::Ready | KeyspaceLifecycleState::Updating
        )
    }

    /// Check if the keyspace is in a degraded or error state.
    pub fn is_unhealthy(&self) -> bool {
        matches!(
            self.lifecycle_state(),
            KeyspaceLifecycleState::Degraded | KeyspaceLifecycleState::Error
        )
    }

    // ========================================================================
    // Version Tracking
    // ========================================================================

    /// Get the current published version.
    ///
    /// Returns None if the store has never been successfully updated.
    /// This is used by the reconciler to determine if an update is needed.
    pub fn current_version(&self) -> Option<String> {
        self.current_version.read().unwrap().clone()
    }

    /// Set the current version after a successful update.
    pub(crate) fn set_current_version(&self, version: String) {
        *self.current_version.write().unwrap() = Some(version);
    }

    /// Get the checksums and sizes of files in the current version.
    ///
    /// Returns an empty vec if the store has never been successfully updated.
    /// Used by the reconciler for dedup-aware storage capacity checking.
    pub fn current_files(&self) -> Vec<(Sha256Digest, u64)> {
        self.current_files.read().unwrap().clone()
    }

    /// Get file count and total size without cloning the file list.
    ///
    /// Returns `(file_count, total_size_bytes)`. More efficient than
    /// `current_files()` when only summary statistics are needed.
    pub fn current_files_summary(&self) -> (usize, u64) {
        let files = self.current_files.read().unwrap();
        let count = files.len();
        let total_bytes = files.iter().map(|(_, size)| *size).sum();
        (count, total_bytes)
    }

    /// Record the file checksums and sizes after a successful update.
    pub(crate) fn set_current_files(&self, files: &[&FileInfo]) {
        *self.current_files.write().unwrap() = files
            .iter()
            .map(|f| (f.checksum.clone(), f.size_bytes))
            .collect();
    }

    /// Rotate the slot-group layouts, making `files` current and the previous
    /// current layout the outgoing one.
    ///
    /// Called once per successful update, alongside `set_current_files`. The
    /// outgoing layout is what lets the post-GC warm pass map the residency GC
    /// released — which it reports per deleted file — back onto slot groups, and
    /// so onto the key ranges that were actually being served warm.
    fn rotate_version_layouts(&self, files: &VersionedFileSet) {
        let next = checksum_to_slot_group(files);
        let mut layouts = self.version_layouts.write().unwrap();
        layouts.outgoing = std::mem::replace(&mut layouts.current, next);
    }

    /// Residency released by `gc`, attributed to the slot groups of the version
    /// that was just replaced.
    ///
    /// Slot groups absent from the map released nothing: either their files were
    /// carried over (so they are still warm and were never collected) or they
    /// were not cache-resident to begin with.
    fn released_residency_by_slot_group(&self, gc: &GcOutcome) -> HashMap<u32, u64> {
        let layouts = self.version_layouts.read().unwrap();
        let mut by_group: HashMap<u32, u64> = HashMap::new();
        for (checksum, resident) in &gc.resident_by_checksum {
            if let Some(group) = layouts.outgoing.get(checksum) {
                *by_group.entry(*group).or_default() += resident;
            }
        }
        by_group
    }

    /// Files of `files` in the order a warm pass should visit them: slot groups
    /// whose predecessors were most cache-resident first.
    ///
    /// Ordering matters whenever the budget is smaller than the incoming version,
    /// which is the normal case — a hot set is usually a strict subset of the
    /// data. Visiting in manifest order would then warm a systematically chosen
    /// prefix of the slot space and leave the rest stone cold, regardless of
    /// which ranges traffic actually touches. Ordering by the outgoing version's
    /// measured residency spends a partial budget on the ranges that were hot.
    ///
    /// Ties (including the all-zero case, where nothing can be attributed) keep
    /// manifest order, so the result is deterministic. Deduplicated by path: a
    /// file referenced by several slot groups is warmed once, under the
    /// highest-priority group that references it.
    pub(crate) fn warm_plan(
        &self,
        files: &VersionedFileSet,
        gc: &GcOutcome,
    ) -> Vec<(std::path::PathBuf, u64)> {
        let by_group = self.released_residency_by_slot_group(gc);

        let mut entries: Vec<(u64, usize, std::path::PathBuf, u64)> = Vec::new();
        for (position, slot_group) in files.slot_groups.iter().enumerate() {
            let group_idx =
                slot_to_group(u32::from(slot_group.start_slot), files.num_slot_groups) as u32;
            let priority = by_group.get(&group_idx).copied().unwrap_or(0);
            for file in &slot_group.base {
                entries.push((
                    priority,
                    position,
                    self.content_store.file_path(file),
                    file.size_bytes,
                ));
            }
        }

        // Descending residency, manifest order within a tie.
        entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));

        let mut seen = std::collections::HashSet::new();
        entries
            .into_iter()
            .filter(|(_, _, path, _)| seen.insert(path.clone()))
            .map(|(_, _, path, size)| (path, size))
            .collect()
    }

    // ========================================================================
    // Test Helpers
    // ========================================================================

    #[cfg(test)]
    pub(crate) fn test_staging_dir(&self) -> &std::path::Path {
        self.content_store.staging_dir()
    }

    // ========================================================================
    // Update Orchestration
    // ========================================================================

    /// Perform a complete update (download, verify, open SST pool).
    ///
    /// This method internalizes the entire update workflow:
    /// 1. Begins update (transitions to Updating state)
    /// 2. Downloads files with phase tracking
    /// 3. Verifies checksums
    /// 4. Opens the published engine snapshot
    /// 5. Completes update (transitions to Ready state)
    ///
    /// On failure, calls `fail_update()` which may transition to Degraded state
    /// after reaching the configured threshold.
    ///
    /// Staging directory cleanup is self-contained - happens on both success and failure.
    pub async fn update(
        &self,
        files: &VersionedFileSet,
        mode: super::downloader::DownloadMode,
    ) -> std::result::Result<(), UpdateError> {
        self.begin_update();

        let inner = self.update_inner(files, mode).await;

        // Cleanup is timed independently — disk teardown runs on both
        // success and failure, so the `cleanup` phase histogram should
        // record either way. The matching `advance_phase(Cleanup)` for
        // the success path lives inside `update_inner`; on failure no
        // `Cleanup` phase transition is recorded, but the wall time of
        // the cleanup work is still useful to surface.
        let cleanup_start = std::time::Instant::now();
        self.content_store.clear_staging();
        self.update_metrics
            .phase_cleanup()
            .record(cleanup_start.elapsed().as_secs_f64());

        match inner {
            Ok(()) => {
                self.update_metrics.record_success();
                Ok(())
            }
            Err(e) => {
                self.update_metrics.record_failure(e.failure_reason());
                self.fail_update(
                    DEFAULT_DEGRADED_THRESHOLD,
                    &e.to_string(),
                    Some(&files.version),
                );
                Err(e)
            }
        }
    }

    /// Download, verify, and validate a complete target without publishing it.
    async fn prepare_snapshot(
        &self,
        files: &VersionedFileSet,
        mode: super::downloader::DownloadMode,
    ) -> std::result::Result<crate::KeyspaceEngineSnapshot, UpdateError> {
        tracing::debug!(
            keyspace = %self.keyspace,
            version = %files.version,
            mode = ?mode,
            "Starting keyspace update"
        );

        let all_files = files.all_files();

        // Phase 1: Ensure all files in store (download + verify + insert).
        // Wrap the download work in a `PhaseTimer` so the histogram
        // records the elapsed wall time on every exit path, including
        // early returns from `?` propagation.
        self.advance_phase(UpdatePhase::Downloading);
        let downloaded = {
            let _t = PhaseTimer::new(self.update_metrics.phase_downloading());
            self.downloader
                .ensure_files(
                    &self.content_store,
                    &all_files,
                    mode,
                    self.update_metrics.fetch_progress(),
                )
                .await?
        };
        tracing::debug!(
            keyspace = %self.keyspace,
            version = %files.version,
            downloaded,
            total = files.file_count(),
            "Files ready in store"
        );

        // Phase 2: Open the published engine snapshot from store paths.
        self.advance_phase(UpdatePhase::Ingesting);
        let _ingest_timer = PhaseTimer::new(self.update_metrics.phase_ingesting());
        let mut grouped_paths: Vec<Option<SlotGroupPaths>> =
            (0..files.num_slot_groups).map(|_| None).collect();
        for slot_group in &files.slot_groups {
            let group_idx = slot_to_group(u32::from(slot_group.start_slot), files.num_slot_groups);
            let group = grouped_paths[group_idx].get_or_insert_with(|| SlotGroupPaths {
                base_paths: Vec::new(),
            });
            group.base_paths.extend(
                slot_group
                    .base
                    .iter()
                    .map(|file| self.content_store.file_path(file)),
            );
        }

        let direct_io = self.direct_io;
        let verify_checksums = self.verify_checksums;
        let enable_mmap = self.enable_mmap && !direct_io;
        let use_bloom_filters = self.use_bloom_filters;
        let bloom_filters_first = self.bloom_filters_first;

        tracing::debug!(
            keyspace = %self.keyspace,
            version = %files.version,
            files = files.file_count(),
            num_slot_groups = files.num_slot_groups,
            direct_io,
            verify_checksums,
            enable_mmap,
            use_bloom_filters,
            bloom_filters_first,
            "Opening published engine snapshot"
        );
        let options = crate::SnapshotOpenOptions {
            direct_io,
            verify_checksums,
            enable_mmap,
            use_bloom_filters,
            bloom_filters_first,
            sst_cache: self.sst_cache.clone(),
            size_limits: self.size_limits,
        };
        let mut engine_snapshot = crate::KeyspaceEngineSnapshot::open_sstdb_grouped(
            self.keyspace.clone(),
            files.num_slot_groups,
            grouped_paths,
            &options,
        )
        .await
        .map_err(|e| match e {
            crate::EngineError::Io(io) => UpdateError::Io(io),
            crate::EngineError::Engine(msg) => {
                UpdateError::Storage(crate::error::Error::Storage(msg))
            }
        })?;

        super::slot_validation::validate_slot_routing(&self.keyspace, files, &engine_snapshot)
            .map_err(|report| {
                tracing::error!(
                    keyspace = %self.keyspace,
                    version = %files.version,
                    mismatches = report.mismatches().len(),
                    "rejecting update: slot-routing validation failed",
                );
                UpdateError::SlotRouting(report)
            })?;

        if self.progressive_activation {
            engine_snapshot
                .enable_progressive_scan(files)
                .map_err(|e| UpdateError::Storage(crate::error::Error::Storage(e.to_string())))?;
        }
        Ok(engine_snapshot)
    }

    /// Existing atomic publication path for startup, initial loads, and default mode.
    async fn update_inner(
        &self,
        files: &VersionedFileSet,
        mode: super::downloader::DownloadMode,
    ) -> std::result::Result<(), UpdateError> {
        let engine_snapshot = self.prepare_snapshot(files, mode).await?;
        // Stamp per-keyspace pinned-memory gauges from the snapshot's fixed
        // overhead before it is moved into the published slot. Re-stamped on
        // every successful ingest, so this always reflects the live snapshot.
        let memory = engine_snapshot.memory_usage();
        self.publish_engine_snapshot(engine_snapshot);
        self.update_metrics.memory_usage().set(
            memory.index_bytes,
            memory.bloom_filter_bytes,
            memory.compression_dict_bytes,
        );

        // Phase 3: Cleanup
        self.advance_phase(UpdatePhase::Cleanup);

        // Update version and file tracking
        self.set_current_version(files.version.clone());
        self.set_current_files(&files.all_files());
        *self.active_fileset.write().unwrap() = Some(files.clone());
        self.rotate_version_layouts(files);
        self.complete_update();

        tracing::info!(
            keyspace = %self.keyspace,
            version = %files.version,
            total = files.file_count(),
            "Keyspace update complete"
        );
        Ok(())
    }

    /// Garbage-collect store files no longer referenced by the current version.
    ///
    /// Uses `current_files` as the authoritative live set. Files not in this
    /// set are deleted from the store directory. Returns a
    /// [`GcOutcome`](super::content_store::GcOutcome) on success — including the
    /// page-cache bytes released, which sizes the post-GC warm pass — or an
    /// `io::Error` if the scan or any deletion failed; the coordinator retries
    /// on error.
    pub(crate) fn gc_store(&self) -> std::io::Result<super::content_store::GcOutcome> {
        let files = self.current_files.read().unwrap().clone();
        let live: std::collections::HashSet<Sha256Digest> =
            files.into_iter().map(|(checksum, _)| checksum).collect();
        self.content_store.gc_orphaned_files(&live)
    }
}

fn current_timestamp() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

#[cfg(test)]
mod tests;
