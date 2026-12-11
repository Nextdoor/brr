//! Coordinator for managing multiple keyspace stores.
//!
//! The `Coordinator` manages a collection of `KeyspaceStore` instances,
//! one per keyspace. It owns the full storage lifecycle: initialization, reconciliation,
//! and background polling.
//!
//! # Usage
//!
//! ```ignore
//! use brr_storage::{Coordinator, StorageConfig};
//! use std::sync::Arc;
//!
//! let coordinator = Arc::new(Coordinator::new(config));
//! coordinator.start().await?;  // Creates directories, fetches manifests, begins polling
//! ```
//!
//! # Architecture
//!
//! ```text
//! Coordinator (owns lifecycle)
//!     ├── StorageConfig
//!     ├── KeyspaceStore("ns1")
//!     ├── KeyspaceStore("ns2")
//!     ├── Background polling task
//!     └── Per-worker SPSC channels for access refresh
//! ```
//!
//! # Reconciliation cutover
//!
//! After each successful reconciliation action (add, update, or remove), the
//! coordinator fans out a `Refresh` command to every active data-plane worker
//! through per-worker SPSC channels. Each command carries the current
//! [`KeyspaceAccessUpdate`](crate::access::KeyspaceAccessUpdate) and an
//! acknowledgement sender for the worker to report completion.
//!
//! On each notification the worker:
//!
//! 1. Receives the update and acknowledgement sender from its SPSC channel.
//! 2. Compares per-keyspace snapshot identifiers to identify which keyspaces
//!    actually changed.
//! 3. Opens new runtime-local engine handles only for changed keyspaces;
//!    unchanged keyspaces reuse their existing handles.
//! 4. Swaps the new `KeyspaceAccess` value into the worker. Connection tasks
//!    see the new access facade on their next batch cycle.
//! 5. Sends `Ok(())` or `Err(e)` on the acknowledgement sender.
//!
//! The coordinator joins all acknowledgement receivers concurrently. Any failure —
//! a handle-open error, a dead or unresponsive worker, or a 120 s timeout —
//! halts the reconciliation loop. The process stays up so operators can
//! diagnose via metrics and health endpoints; recovery is a process restart.
//!
//! The fan-out is issued from [`Coordinator::execute_single_action`],
//! which is the single entry point for all action execution. The background
//! reconciliation loop delegates here for each action.

mod progressive;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::RwLock;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;

use object_store::ObjectStore;
use serde::Serialize;
use tokio::sync::{watch, Notify};
use tracing::{debug, error, info, warn};

use super::access_channel::{
    ack_channel, spsc_channel, AckReceiver, AckSender, KeyspaceAccessCommand, SpscSender,
    SpscTrySendError,
};
use super::error::CoordinatorError;
use super::error::ManifestRejection;
use super::manifest_source::{InvalidManifest, ManifestSet, ManifestSource};
use super::reconciler::{DeferredLoad, Reconciler, ReconcilerConfig};
use super::types::{
    ActionResult, HeldKeyspace, HoldReason, KeyspaceAction, ReconciliationPlan,
    ReconciliationResult,
};
use super::warm;
use crate::config::StorageConfig;
use crate::engine::{EngineError, KeyspaceEngineSnapshot, KeyspaceIdentifier};
use crate::keyspace_store::{
    GcOutcome, KeyspaceLifecycleState, KeyspaceStore, KeyspaceUpdateState, UpdatePhase,
};
use crate::manifest::{KeyspaceManifest, VersionedFileSet};
use crate::util::{build_shared_s3_client, S3ClientOptions};
use brr_metrics::storage::{HeldBackReason, WarmSkipReason};

/// Manifest set published by the manifest poller, tagged with the
/// generation of the fetch attempt that produced it.
///
/// The execution loop uses `fetch_generation` to gate
/// [`Coordinator::mark_up_to_date_if_fetch_consistent`]: a zero-action
/// plan derived from this snapshot only stamps the up-to-date gauge if
/// no later fetch has begun. Generation `0` is the sentinel for the
/// initial-failure seed (no successful fetch yet); valid generations
/// start at `1`.
#[derive(Clone, Default)]
struct ManifestSnapshot {
    manifests: Vec<KeyspaceManifest>,
    invalid: Vec<InvalidManifest>,
    fetch_generation: FetchGeneration,
    /// When the fetch that produced this listing started. Removal grace is
    /// measured against it, so re-planning on an old snapshot (while later
    /// fetches fail) cannot run out a keyspace's grace without a fresh listing.
    listed_at: Option<std::time::Instant>,
    /// When each keyspace was last present in a listing, carried from one
    /// snapshot to the next by the poller. The execution loop may skip
    /// listings (the channel keeps only the latest), so this is how it learns
    /// that a missing manifest came back in between and its grace restarts.
    last_listed: Arc<HashMap<String, std::time::Instant>>,
}

/// A manifest that failed to parse still counts as listed: its keyspace is held
/// back as `invalid`, not treated as deleted. Names unlisted for longer than
/// `keep` are dropped unless `has_store` says the keyspace is still stored
/// locally: a removal blocked behind slow work may still need the record of a
/// return. The history stays bounded by recent and still-stored keyspaces
/// rather than every name a pod has ever listed.
fn with_listed(
    previous: &HashMap<String, std::time::Instant>,
    set: &ManifestSet,
    listed_at: std::time::Instant,
    keep: Duration,
    has_store: impl Fn(&str) -> bool,
) -> Arc<HashMap<String, std::time::Instant>> {
    let mut last_listed: HashMap<String, std::time::Instant> = previous
        .iter()
        .filter(|(keyspace, seen)| {
            listed_at.saturating_duration_since(**seen) <= keep || has_store(keyspace)
        })
        .map(|(keyspace, seen)| (keyspace.clone(), *seen))
        .collect();
    let names = set.manifests.iter().map(|m| &m.keyspace);
    for keyspace in names.chain(set.invalid.iter().map(|i| &i.keyspace)) {
        last_listed.insert(keyspace.clone(), listed_at);
    }
    Arc::new(last_listed)
}

/// Monotonic identifier for manifest fetch attempts.
///
/// `NONE` is reserved for the initial failed-fetch seed; every real fetch
/// attempt is allocated from the coordinator's atomic counter.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Ord, PartialOrd)]
struct FetchGeneration(u64);

impl FetchGeneration {
    const NONE: Self = Self(0);

    fn allocate(counter: &std::sync::atomic::AtomicU64) -> Self {
        // fetch_add returns the previous value; valid generations start at 1.
        let previous = counter.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(previous + 1)
    }

    fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    fn raw(self) -> u64 {
        self.0
    }

    fn is_none(self) -> bool {
        self == Self::NONE
    }
}

/// Registration returned to a data-plane worker.
///
/// Contains the SPSC receiver for commands from the coordinator, an ack
/// sender for reporting readiness after initial handle opening, and a stable
/// worker slot for query tracking.
pub struct KeyspaceAccessRegistration {
    /// Stable slot for this worker in per-keyspace query-tracking shards.
    pub worker_slot: usize,
    /// Initial storage-owned access update for this worker.
    pub initial_update: crate::access::KeyspaceAccessUpdate<KeyspaceEngineSnapshot>,
    /// Receiver for commands from the coordinator.
    pub cmd_rx: super::access_channel::SpscReceiver<KeyspaceAccessCommand>,
    /// Send `Ok(())` after all initial handles are opened successfully,
    /// or `Err(e)` if any handle fails. The coordinator awaits this before
    /// considering the worker ready.
    pub ready_tx: AckSender<Result<(), EngineError>>,
}

/// Timeout for awaiting data-plane worker acknowledgement responses. Opening file
/// descriptors should complete in milliseconds. Progressive refresh also waits
/// for replaced handles held by in-flight requests to retire, including response
/// writes. Keep server write_timeout_secs and client_stall_timeout_secs comfortably
/// below this deadline (defaults: 30s and 5s); allow room for reads and scheduling.
/// The server rejects either client timeout at or above this deadline when
/// progressive activation is enabled. Exceeding the deadline still halts
/// reconciliation, even for an otherwise live worker.
pub const ACCESS_REFRESH_TIMEOUT: Duration = Duration::from_secs(120);

/// How often [`run_stats_loop`] samples the coordinator's state into the
/// `keyspace.count` and `coordinator.up_to_date_age_seconds` gauges.
const STATS_SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

/// First post-failure pause, doubling per consecutive failed batch up to [`FAILURE_BACKOFF_MAX`].
const FAILURE_BACKOFF_BASE: Duration = Duration::from_millis(50);

/// Ceiling on the post-failure pause; also the worst-case delay before a fixed manifest is seen.
const FAILURE_BACKOFF_MAX: Duration = Duration::from_secs(300);

/// Pause before retrying a keyspace, exponential in its consecutive failed attempts.
fn failure_backoff(consecutive_failures: u32) -> Duration {
    let doublings = consecutive_failures.saturating_sub(1).min(31);
    FAILURE_BACKOFF_BASE
        .saturating_mul(2u32.saturating_pow(doublings))
        .min(FAILURE_BACKOFF_MAX)
}

fn startup_missing_allowance(config: &ReconcilerConfig, keyspaces: usize) -> usize {
    if config.startup_ignore_missing_limit {
        return keyspaces;
    }
    let by_percent = keyspaces.saturating_mul(config.startup_max_missing_percent as usize) / 100;
    config.startup_max_missing_keyspaces.min(by_percent)
}

/// Reconciliation lifecycle phase.
///
/// Startup runs until the pod becomes ready
/// (see `wait_for_initial_reconcile`); every later cycle is steady-state. The transition is a
/// one-way latch — once steady-state begins, every later plan executes under
/// the steady-state concurrency bound for the remainder of the process
/// lifetime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Initial reconciliation — no previous-version SST pool exists, so
    /// parallel index loads do not stack a 2× overlap per keyspace. Startup
    /// is dominated by S3 downloads (I/O bound), so run enough actions
    /// concurrently that the keyspaces in flight can spend the entire global
    /// download range budget (see [`Phase::action_concurrency`]). The
    /// download path streams directly to disk, so additional in-flight
    /// keyspaces add S3 connections and disk-write fanout but not buffered
    /// memory; the range budget, not memory or CPU, is the constraint we
    /// are trying to fill.
    Startup,
    /// Steady-state reconciliation — each update transiently holds both the
    /// old and new SST pools, so serialize action execution to bound the
    /// overlap to one keyspace's index footprint at a time.
    SteadyState,
}

impl Phase {
    /// Action concurrency bound for this phase.
    ///
    /// Startup derives its bound from the download configuration rather
    /// than core count: keyspace parallelism exists to keep the global
    /// range budget spendable, so it is sized as the number of keyspaces
    /// whose *minimum* stream contribution fills that budget. The floor per
    /// keyspace is `download_concurrency` streams — every keyspace ships
    /// one file per slot group (64 at the default layout), so even an
    /// all-small-file keyspace (each file a single range) keeps
    /// `min(download_concurrency, files)` streams in flight while it has
    /// files left. Large-file keyspaces contribute up to
    /// `download_concurrency × intra_file_fanout` and simply queue on the
    /// budget — overshoot is harmless because the budget, not this bound,
    /// caps aggregate streams; only undershoot (budget left unspent) costs
    /// time-to-ready.
    ///
    /// Assumes files-per-keyspace ≥ `download_concurrency` on this shard.
    /// Heavily-sharded clusters see `num_slot_groups / shard_count` files
    /// per keyspace and would ideally admit more keyspaces; the error is in
    /// the benign direction (budget briefly underspent near keyspace tails)
    /// and not worth crossing into `ReconcilerConfig` to correct.
    fn action_concurrency(self, config: &StorageConfig) -> usize {
        match self {
            Self::Startup => startup_action_concurrency(config, crate::cpu::effective_cpu_cores()),
            Self::SteadyState => 1,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Startup => "startup",
            Self::SteadyState => "steady-state",
        }
    }

    /// Map to the content-store fanout mode (see `content-store.md#modes`).
    fn content_store_mode(self) -> crate::keyspace_store::DownloadMode {
        match self {
            Self::Startup => crate::keyspace_store::DownloadMode::Startup,
            Self::SteadyState => crate::keyspace_store::DownloadMode::SteadyState,
        }
    }
}

/// Startup keyspace-action concurrency (see [`Phase::action_concurrency`]).
///
/// `budget / download_concurrency` admits enough keyspaces that their
/// minimum stream contribution spends the whole range budget. The
/// `cpu_cores` floor covers startups that are *not* download-bound — a warm
/// restart's per-action cost is engine-snapshot opens (index and bloom
/// reads), which scale with cores, not with the download budget; without
/// the floor a big-core node would run a 166-keyspace warm start at 8-way.
/// Downloads stay budget-capped either way. Pure in its inputs so the
/// derivation is testable without pinning the host's core count.
fn startup_action_concurrency(config: &StorageConfig, cpu_cores: usize) -> usize {
    let per_keyspace_floor = config.download_concurrency.clamp(1, 64);
    let budget_derived =
        (config.download_global_range_concurrency / per_keyspace_floor).clamp(2, 64);
    budget_derived.max(cpu_cores).min(64)
}

/// Idle → Starting → Running → Stopped
enum CoordinatorLifecycle {
    Idle,
    /// `start()` claimed but async work still in progress (lock released).
    Starting,
    Running {
        shutdown_tx: watch::Sender<bool>,
        tasks: Vec<BackgroundTask>,
    },
    Stopped,
}

struct BackgroundTask {
    handle: tokio::task::JoinHandle<()>,
    shutdown_aware: bool,
}

impl BackgroundTask {
    fn shutdown_aware(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle,
            shutdown_aware: true,
        }
    }

    fn abort_only(handle: tokio::task::JoinHandle<()>) -> Self {
        Self {
            handle,
            shutdown_aware: false,
        }
    }
}

/// Coordinator's handle to a single registered data-plane worker.
struct AccessWorkerHandle {
    /// SPSC sender for commands to this worker.
    cmd_tx: SpscSender<KeyspaceAccessCommand>,
    /// Worker ID for logging.
    worker_id: usize,
    /// Stable slot for per-keyspace query-activity shards.
    worker_slot: usize,
}

/// Outcome of executing a batch of reconciliation actions via
/// [`Coordinator::execute_plan`].
#[derive(Debug)]
pub(crate) struct PlanExecutionOutcome {
    /// Per-action result in plan order. Always `plan.actions.len()` long.
    pub results: Vec<ActionResult>,
    /// Whether the batch-level fan-out failed after actions drained. When
    /// true the coordinator is halted and per-action cleanup was skipped.
    pub fan_out_failed: bool,
    /// Whether at least one action in the batch failed.
    pub had_failed_action: bool,
}

struct HeldBack {
    reason: HeldBackReason,
    since: Instant,
}

/// A worker that has registered but not yet proven it can open handles.
/// Held in `pending_access_workers` until `await_access_workers_ready` promotes it.
struct PendingAccessWorker {
    cmd_tx: SpscSender<KeyspaceAccessCommand>,
    worker_id: usize,
    worker_slot: usize,
    ready_rx: AckReceiver<Result<(), EngineError>>,
}

/// Coordinator for managing multiple keyspace stores.
///
/// Owns the full storage lifecycle including initialization and background polling.
/// Use `Arc<Coordinator>` for shared access.
pub struct Coordinator {
    /// Storage configuration.
    config: StorageConfig,

    /// Reconciler configuration (safety settings).
    reconciler_config: ReconcilerConfig,

    /// Map of keyspace name to store. Lock-free reads via `ArcSwap`.
    stores: ArcSwap<HashMap<String, Arc<KeyspaceStore>>>,

    /// Pre-computed cross-keyspace summary (file/size totals and per-state
    /// keyspace counts), recomputed from `stores` on the metrics sampling
    /// cadence (see [`Self::record_stats`]) and published here. Lets the
    /// frequently-polled `INFO` command read the summary as a single O(1)
    /// load instead of iterating every keyspace. Lock-free reads via `ArcSwap`.
    summary: ArcSwap<CoordinatorSummary>,

    /// Single lock governing the start/stop state machine.
    lifecycle: std::sync::Mutex<CoordinatorLifecycle>,

    /// Notifies waiters when every discovered keyspace that can load has
    /// loaded.
    initial_reconcile_notify: Notify,

    /// Latched once every discovered keyspace that can load has loaded.
    /// This makes `wait_for_initial_reconcile` safe for
    /// late callers and for callers after an earlier waiter consumed the notify
    /// permit.
    initial_reconcile_complete: std::sync::atomic::AtomicBool,

    /// Optional pre-built ObjectStore for S3 access (injected for testing).
    object_store: Option<Arc<dyn ObjectStore>>,

    /// Global in-flight byte-range budget shared by every keyspace's
    /// downloader (see `StorageConfig::download_global_range_concurrency`).
    /// Cloned into each store at creation so concurrent reconciliations draw
    /// from one pool instead of multiplying per-keyspace ceilings.
    download_range_budget: Arc<tokio::sync::Semaphore>,

    /// Global verification-hash budget shared by every keyspace's downloader
    /// (see `StorageConfig::download_verify_concurrency`). CPU-derived by
    /// default and independent of the download budget: hashing is CPU-bound,
    /// so its ceiling is core count, not stream count.
    download_verify_budget: Arc<tokio::sync::Semaphore>,

    /// Per-worker SPSC command senders. Only contains workers that have
    /// proven readiness by completing `await_access_workers_ready`. Protected by a
    /// `RwLock` because promotion (write) is rare and fan-out (read) is on
    /// the reconciliation path.
    access_workers: RwLock<Vec<AccessWorkerHandle>>,

    /// Workers that have registered but not yet proven readiness.
    /// `register_access_worker` pushes here and notifies `pending_access_worker_notify`.
    /// `await_access_workers_ready` waits for exactly N entries to arrive.
    pending_access_workers: std::sync::Mutex<Vec<PendingAccessWorker>>,

    /// Wakes `await_access_workers_ready` each time a new worker registers.
    pending_access_worker_notify: Notify,

    /// Number of data-plane workers expected. Set by `set_expected_access_workers`
    /// before startup. `await_access_workers_ready` receives exactly this many
    /// registrations (blocking until they arrive).
    expected_access_workers: std::sync::atomic::AtomicUsize,

    /// Set to `true` when a non-retryable access worker failure occurs (dead worker,
    /// timeout, unresponsive channel). Once halted, the reconciliation
    /// loop must stop permanently — no further actions can safely complete.
    access_halted: std::sync::atomic::AtomicBool,

    /// In-flight post-GC page-cache warm passes, keyed by keyspace.
    ///
    /// Inserting aborts the handle it displaces, which is the whole
    /// cancellation story: a newer update for a keyspace necessarily reaches the
    /// same spawn point, so the previous pass — whose files GC may be about to
    /// delete — is cancelled for free. Also drained on shutdown and on keyspace
    /// removal.
    warm_tasks: std::sync::Mutex<HashMap<String, tokio::task::JoinHandle<warm::WarmSummary>>>,

    /// Global concurrency gate for warm passes, one permit.
    ///
    /// Sibling keyspaces' cleanups run concurrently, so without a shared gate N
    /// simultaneous updates would each pace themselves to the configured rate
    /// and collectively issue N times as much readahead — exactly the reclaim
    /// burst pacing exists to prevent. Serializing passes makes the configured
    /// rate a true global ceiling.
    warm_gate: Arc<tokio::sync::Semaphore>,

    /// Process-wide cooldown, retained across keyspaces and reconciliation batches.
    next_activation: std::sync::Mutex<Option<tokio::time::Instant>>,

    /// Shutdown signal handed to warm passes so they can stop between chunks
    /// instead of being aborted mid-syscall. Cloned from the lifecycle's
    /// `shutdown_tx` when the coordinator starts.
    warm_shutdown_rx: std::sync::Mutex<Option<watch::Receiver<bool>>>,

    /// Next query-activity worker slot to assign. Incremented on each registration.
    next_worker_slot: std::sync::atomic::AtomicUsize,

    /// Next stable keyspace identifier to assign.
    next_keyspace_identifier: std::sync::atomic::AtomicU32,

    /// Shared block cache, created when `experimental_block_cache` is enabled.
    sst_cache: Option<brr_sstdb::SstCache>,

    /// Reference instant captured at coordinator construction, used as the
    /// origin for `last_up_to_date_at_ns`. Monotonic; not affected by
    /// wall-clock adjustments.
    process_start: Instant,

    /// Nanoseconds elapsed (relative to `process_start`) at the last moment
    /// the shard was observed to be up to date with its declared manifests.
    /// `0` means the shard has never been up to date since process start.
    /// See `time_since_up_to_date`.
    last_up_to_date_at_ns: std::sync::atomic::AtomicU64,

    /// Like `last_up_to_date_at_ns`, but stamped whenever a pass against the
    /// latest successful fetch has nothing left to apply, even while some
    /// keyspaces are held back. See `time_since_progress`.
    last_progressed_at_ns: std::sync::atomic::AtomicU64,

    /// Generation of the most recent fetch attempt the poller has started.
    /// Bumped before the fetch begins, so that an in-flight execution loop
    /// holding a snapshot from an earlier generation can detect that its
    /// view is no longer authoritative. Pairs with
    /// `latest_successful_fetch_generation` to gate
    /// `mark_up_to_date_if_fetch_consistent`. Generation `0` is the
    /// "no attempt yet" sentinel; valid generations start at `1`.
    latest_fetch_generation: std::sync::atomic::AtomicU64,

    /// Generation of the most recent successful fetch — the snapshot the
    /// channel currently holds for that success. Lags
    /// `latest_fetch_generation` while a fetch is in flight or after a
    /// failed attempt; equal to it only when the most recent completed
    /// attempt succeeded and no new attempt has begun. `0` until the first
    /// successful fetch.
    latest_successful_fetch_generation: std::sync::atomic::AtomicU64,

    held_back: std::sync::Mutex<HashMap<String, HeldBack>>,

    /// Every manifest in the most recent successful listing, with what the
    /// manifest-age gauges need. Kept across failed listings, so the ages keep
    /// growing while the source is unreachable.
    listed_manifests: std::sync::Mutex<HashMap<String, ListedManifest>>,
}

/// What the manifest-age gauges need about one listed manifest.
#[derive(Debug, Clone, Copy, PartialEq)]
struct ListedManifest {
    /// `None` when the source could not tell when the object was written.
    modified: Option<chrono::DateTime<chrono::Utc>>,
    stale_after_secs: Option<u64>,
    /// Whether a stats sample has published this manifest's gauges, so only
    /// those are zeroed when it leaves the listing. Zeroing an unpublished one
    /// would create a series that exporters then keep sending.
    published: bool,
}

impl Coordinator {
    /// Create a new coordinator with the given configuration.
    ///
    /// This is a fast, synchronous operation that just sets up the structure.
    /// Call `start()` to initialize and begin background polling.
    pub fn new(config: StorageConfig) -> Self {
        Self::with_reconciler_config(config, ReconcilerConfig::default())
    }

    /// Create a new coordinator with explicit reconciler configuration.
    pub fn with_reconciler_config(
        config: StorageConfig,
        reconciler_config: ReconcilerConfig,
    ) -> Self {
        // Auto-create a shared S3 client when the manifest path is an S3 URL.
        // This avoids creating a new client (with fresh credential resolution
        // and connection pool) for every file download.
        let object_store = if config.manifest_path.starts_with("s3://") {
            let s3_opts = S3ClientOptions {
                max_retries: config.s3_max_retries,
                retry_timeout: Duration::from_secs(config.s3_retry_timeout_secs),
                pool_idle_timeout: Duration::from_secs(config.s3_pool_idle_timeout_secs),
                request_timeout: Duration::from_secs(config.s3_request_timeout_secs),
                virtual_hosted_style: config.s3_virtual_hosted_style,
            };
            match build_shared_s3_client(&config.manifest_path, &s3_opts) {
                Ok(store) => {
                    debug!("Created shared S3 client from manifest path");
                    Some(store)
                }
                Err(e) => {
                    warn!(
                        error = %e,
                        "Failed to create shared S3 client; \
                         falling back to per-download client creation"
                    );
                    None
                }
            }
        } else {
            None
        };

        // Clamp rather than reject: a zero-permit semaphore would deadlock
        // the first range fetch, so an operator-configured 0 downgrades to
        // fully-serial ranges instead of a hang.
        let config_range_budget_permits = config.download_global_range_concurrency.max(1);

        // 0 = auto: derive the verify ceiling from the pod's CPU budget.
        // Hashing is CPU-bound, so more concurrent hashes than cores only
        // adds scheduling thrash.
        let verify_budget_permits = match config.download_verify_concurrency {
            0 => crate::cpu::effective_cpu_cores().max(1),
            n => n,
        };

        let sst_cache = if config.experimental_block_cache {
            let budget = config.block_cache_size.unwrap_or_else(|| {
                resolve_default_cache_budget().unwrap_or(1_073_741_824) // 1 GiB fallback
            });
            info!(budget_bytes = budget, "Creating shared block cache");
            Some(brr_sstdb::SstCache::new(budget))
        } else {
            None
        };

        Self {
            config,
            reconciler_config,
            stores: ArcSwap::from_pointee(HashMap::new()),
            summary: ArcSwap::from_pointee(CoordinatorSummary::default()),
            lifecycle: std::sync::Mutex::new(CoordinatorLifecycle::Idle),
            initial_reconcile_notify: Notify::new(),
            initial_reconcile_complete: std::sync::atomic::AtomicBool::new(false),
            object_store,
            download_range_budget: Arc::new(tokio::sync::Semaphore::new(
                config_range_budget_permits,
            )),
            download_verify_budget: Arc::new(tokio::sync::Semaphore::new(verify_budget_permits)),
            access_workers: RwLock::new(Vec::new()),
            pending_access_workers: std::sync::Mutex::new(Vec::new()),
            pending_access_worker_notify: Notify::new(),
            warm_tasks: std::sync::Mutex::new(HashMap::new()),
            warm_gate: Arc::new(tokio::sync::Semaphore::new(1)),
            next_activation: std::sync::Mutex::new(None),
            warm_shutdown_rx: std::sync::Mutex::new(None),
            next_worker_slot: std::sync::atomic::AtomicUsize::new(0),
            next_keyspace_identifier: std::sync::atomic::AtomicU32::new(1),
            expected_access_workers: std::sync::atomic::AtomicUsize::new(0),
            access_halted: std::sync::atomic::AtomicBool::new(false),
            sst_cache,
            process_start: Instant::now(),
            last_up_to_date_at_ns: std::sync::atomic::AtomicU64::new(0),
            last_progressed_at_ns: std::sync::atomic::AtomicU64::new(0),
            latest_fetch_generation: std::sync::atomic::AtomicU64::new(0),
            latest_successful_fetch_generation: std::sync::atomic::AtomicU64::new(0),
            held_back: std::sync::Mutex::new(HashMap::new()),
            listed_manifests: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Spawn the block cache background core on the given runtime.
    ///
    /// Call this when using the in-place path (no `start()`) so that cache
    /// inserts are drained on a deprioritized runtime rather than competing
    /// with data-plane threads. No-op if the block cache is disabled.
    pub fn spawn_cache_background(
        &self,
        rt: &tokio::runtime::Handle,
    ) -> Option<tokio::task::JoinHandle<()>> {
        self.sst_cache
            .as_ref()
            .map(|cache| cache.spawn_background_core(rt))
    }

    /// Block cache handle, for tests and benchmarks that assert cache
    /// behavior (e.g. waiting until warm keys are served as cache hits).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn sst_cache(&self) -> Option<&brr_sstdb::SstCache> {
        self.sst_cache.as_ref()
    }

    /// Set the number of data-plane access workers expected to register.
    ///
    /// Call this before spawning workers. `await_access_workers_ready` will verify that
    /// exactly this many workers registered and were promoted. A mismatch
    /// (e.g. a worker that failed to bind its listener and exited before
    /// registering) causes a startup failure.
    pub fn set_expected_access_workers(&self, n: usize) {
        self.expected_access_workers
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }

    /// Returns `true` if access refresh has been halted by a non-retryable
    /// worker failure (dead worker, timeout, unresponsive channel).
    /// Once halted, no further reconciliation actions can complete.
    pub fn is_access_halted(&self) -> bool {
        self.access_halted
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Time since the shard was last observed to be up to date with its
    /// declared manifests, as defined in
    /// [`docs/specs/coordinator.md`](../../../docs/specs/coordinator.md)
    /// (Observability → Time since up to date).
    ///
    /// Resets near zero on each successful zero-action observation and
    /// grows until the next, sawtoothing in steady state and growing
    /// without bound while reconciliation is stalled. Before the first
    /// up-to-date moment (including during startup) the value reflects
    /// elapsed time since process start. The value is computed at
    /// observation time, so it continues to advance even after the
    /// reconciliation loop has exited.
    pub fn time_since_up_to_date(&self) -> Duration {
        self.time_since(&self.last_up_to_date_at_ns)
    }

    /// Time since the shard last applied everything it could from its
    /// declared manifests: like [`Self::time_since_up_to_date`], but a
    /// held-back keyspace does not hold it back, since each hold alerts on
    /// its own. It still grows while fetches fail, while an action is in
    /// flight (a download that hangs), and after the loop halts. See
    /// `docs/specs/coordinator.md` (Observability → Time since progress).
    pub fn time_since_progress(&self) -> Duration {
        self.time_since(&self.last_progressed_at_ns)
    }

    fn time_since(&self, stamp: &std::sync::atomic::AtomicU64) -> Duration {
        let last = stamp.load(std::sync::atomic::Ordering::Acquire);
        let now_ns = self.process_start.elapsed().as_nanos() as u64;
        let age_ns = if last == 0 {
            now_ns
        } else {
            now_ns.saturating_sub(last)
        };
        Duration::from_nanos(age_ns)
    }

    /// Stamp `last_up_to_date_at_ns` if the zero-action plan was derived
    /// from the manifest snapshot that is still the most recent completed
    /// fetch.
    ///
    /// `planned` is the `fetch_generation` of the snapshot the execution
    /// loop just reconciled against. Stamps only when:
    ///
    /// - `planned == latest_fetch_generation` — no later fetch has started,
    ///   so the in-flight result cannot invalidate this snapshot.
    /// - `planned == latest_successful_fetch_generation` — the snapshot
    ///   we reconciled against was itself a success (defends against the
    ///   gen-0 sentinel slipping through, and against any future path
    ///   that publishes failure markers to the channel).
    /// - `planned != 0` — the gen-0 sentinel from an initial-failure
    ///   channel seed must never stamp.
    ///
    /// A stale zero-action plan from before a failure (or before a newer
    /// successful fetch) sees `planned < latest_fetch_generation` and
    /// refuses to stamp. See `docs/specs/coordinator.md` (Observability →
    /// Time since up to date).
    /// Whether `planned` is the newest fetch and that fetch succeeded: no
    /// later fetch is in flight or has failed since.
    fn fetch_is_current(&self, planned: FetchGeneration) -> bool {
        use std::sync::atomic::Ordering;
        if planned.is_none() {
            return false;
        }
        let latest =
            FetchGeneration::from_raw(self.latest_fetch_generation.load(Ordering::Acquire));
        let latest_successful = FetchGeneration::from_raw(
            self.latest_successful_fetch_generation
                .load(Ordering::Acquire),
        );
        planned == latest && planned == latest_successful
    }

    fn mark_up_to_date_if_fetch_consistent(&self, planned: FetchGeneration) {
        self.stamp_if_fetch_consistent(planned, &self.last_up_to_date_at_ns);
    }

    /// Stamp `last_progressed_at_ns` under the same fetch-consistency rule
    /// as [`Self::mark_up_to_date_if_fetch_consistent`].
    fn mark_progressed_if_fetch_consistent(&self, planned: FetchGeneration) {
        self.stamp_if_fetch_consistent(planned, &self.last_progressed_at_ns);
    }

    fn stamp_if_fetch_consistent(
        &self,
        planned: FetchGeneration,
        stamp: &std::sync::atomic::AtomicU64,
    ) {
        use std::sync::atomic::Ordering;
        if self.fetch_is_current(planned) {
            let now_ns = self.process_start.elapsed().as_nanos() as u64;
            // process_start.elapsed() is monotonically > 0 by the time the
            // execution loop has run at least one reconciliation cycle, so
            // the sentinel value 0 ("never") is never written by accident.
            stamp.store(now_ns, Ordering::Release);
        }
    }

    /// Allocate a new fetch generation, bumping `latest_fetch_generation`.
    ///
    /// Called by the poller (and the initial fetch path) BEFORE the fetch
    /// begins, so an execution loop holding a snapshot from an earlier
    /// generation will see `planned < latest_fetch_generation` for the
    /// duration of the in-flight fetch and refuse to stamp.
    ///
    /// Returns the newly allocated generation; valid generations start at
    /// `1` (`0` is reserved as the "no successful fetch yet" sentinel).
    fn allocate_fetch_generation(&self) -> FetchGeneration {
        FetchGeneration::allocate(&self.latest_fetch_generation)
    }

    /// Record the outcome of the fetch attempt for `generation`.
    ///
    /// On success, promotes `latest_successful_fetch_generation` to
    /// `generation`; on failure, leaves it at the prior value (so a later
    /// zero-action plan against an older snapshot won't pass the
    /// `planned == latest_successful` check). Callers must perform this
    /// update BEFORE publishing the snapshot to the watch channel, so an
    /// execution loop reading the new snapshot also observes the matching
    /// `latest_successful_fetch_generation`.
    fn record_fetch_outcome(&self, generation: FetchGeneration, succeeded: bool) {
        if succeeded {
            self.latest_successful_fetch_generation
                .store(generation.raw(), std::sync::atomic::Ordering::Release);
        }
    }

    /// Inject a pre-built ObjectStore for S3 access.
    ///
    /// When set, the coordinator threads this store into ManifestSource and
    /// KeyspaceStore instances, bypassing `parse_s3_url()` (which reads
    /// credentials from env vars). Overrides the auto-created shared client.
    pub fn with_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        self.object_store = Some(store);
        self
    }

    /// Start the coordinator on the current Tokio runtime: create directories,
    /// fetch manifests, and begin background polling.
    ///
    /// Spawns two background tasks:
    /// 1. Manifest poller - fetches manifests on interval and sends via watch channel
    /// 2. Execution loop - waits for manifest changes and executes one action at a time
    ///
    /// Can only be called once. Subsequent calls return Ok without doing anything.
    ///
    /// # Errors
    ///
    /// Returns an error if the data directory cannot be created.
    pub async fn start(self: &Arc<Self>) -> Result<(), CoordinatorError> {
        let handle = tokio::runtime::Handle::current();
        self.start_on(&handle).await
    }

    /// Start the coordinator on an explicitly supplied Tokio runtime handle.
    ///
    /// Production passes the process-wide control-plane runtime handle. Tests
    /// and direct library callers can use [`start`](Self::start), which uses
    /// the current runtime.
    pub async fn start_on(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
    ) -> Result<(), CoordinatorError> {
        // Claim the right to start. The lock is held only long enough to
        // transition Idle → Starting; the async work below runs unlocked.
        {
            let mut state = self.lifecycle.lock().unwrap();
            match *state {
                CoordinatorLifecycle::Idle => *state = CoordinatorLifecycle::Starting,
                CoordinatorLifecycle::Stopped => {
                    return Err(CoordinatorError::Other(
                        "coordinator has been stopped and cannot be restarted".into(),
                    ));
                }
                _ => {
                    warn!("Already started, ignoring duplicate start() call");
                    return Ok(());
                }
            }
        }

        // If the fallible work below fails, reset to Idle so start() can be
        // retried instead of leaving the coordinator stuck in Starting.
        self.start_inner(rt).await.inspect_err(|_| {
            *self.lifecycle.lock().unwrap() = CoordinatorLifecycle::Idle;
        })
    }

    async fn start_inner(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
    ) -> Result<(), CoordinatorError> {
        self.config
            .validate_activation()
            .map_err(CoordinatorError::InvalidConfiguration)?;

        // Create data directory
        std::fs::create_dir_all(&self.config.data_dir).map_err(|e| {
            CoordinatorError::Other(format!("Failed to create data directory: {}", e))
        })?;

        // Fix cachestat(2) availability to the data directory's filesystem
        // before anything measures residency. Probing anywhere else gives the
        // wrong answer in a container: the rootfs is overlayfs, where the
        // syscall succeeds but reports zero cached pages, while the data
        // volume is a plain filesystem where it works — a mis-aimed probe
        // disables GC residency measurement and post-GC warming fleet-wide
        // (warm skips with reason=cachestat_unavailable).
        let cachestat_available = brr_sstfile::pagecache::probe_cachestat_in(&self.config.data_dir);
        info!(
            data_dir = %self.config.data_dir.display(),
            available = cachestat_available,
            "Probed cachestat(2) against the data directory"
        );

        // Fetch initial manifests. Allocate the generation BEFORE the fetch
        // so an in-flight execution loop reading an older snapshot cannot
        // mistakenly stamp the up-to-date gauge while the fetch is in
        // progress. On failure, seed the channel with the gen-0 sentinel
        // so the loop's empty-plan path short-circuits the stamp check.
        let mut source = ManifestSource::new(self.config.manifest_path.clone());
        if let Some(ref store) = self.object_store {
            source = source.with_object_store(store.clone());
        }
        let initial_generation = self.allocate_fetch_generation();
        let listed_at = std::time::Instant::now();
        let (initial_update, initial_fetch_failed) = match source.fetch_all().await {
            Ok(set) => {
                info!("Initial manifest fetch: {} manifests", set.manifests.len());
                // Record the success BEFORE seeding the channel so any
                // execution loop that reads the snapshot also observes the
                // matching `latest_successful_fetch_generation`.
                self.record_fetch_outcome(initial_generation, true);
                self.record_listing(&set);
                let last_listed = with_listed(
                    &HashMap::new(),
                    &set,
                    listed_at,
                    self.listing_history_window(),
                    |keyspace| self.contains_keyspace(keyspace),
                );
                (
                    ManifestSnapshot {
                        last_listed,
                        manifests: set.manifests,
                        invalid: set.invalid,
                        fetch_generation: initial_generation,
                        listed_at: Some(listed_at),
                    },
                    false,
                )
            }
            Err(e) => {
                // Log but don't fail - polling will retry
                error!(
                    manifest_path = %self.config.manifest_path,
                    "Initial manifest fetch failed: {e}",
                );
                if let Some(hint) = e.hint() {
                    error!("{hint}");
                }
                self.record_fetch_outcome(initial_generation, false);
                // Seed with the gen-0 sentinel so the execution loop cannot
                // stamp the up-to-date gauge from an empty failed-fetch
                // state. The next successful poll will publish a real
                // generation.
                (ManifestSnapshot::default(), true)
            }
        };

        // Setup channels
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (manifest_tx, manifest_rx) = watch::channel(initial_update);

        // Warm passes are spawned from `execute_plan`, which has no access to the
        // lifecycle's channels, so stash a receiver for them to select on. They
        // then stop between chunks on shutdown rather than being aborted
        // mid-syscall.
        *self.warm_shutdown_rx.lock().unwrap() = Some(shutdown_rx.clone());

        info!(
            "Starting background tasks (poll interval: {}s)",
            self.config.poll_interval_secs
        );

        let mut tasks = Vec::new();

        // Spawn the block cache background core on the control-plane runtime
        // so it never competes with data-plane threads.
        if let Some(ref cache) = self.sst_cache {
            tasks.push(BackgroundTask::abort_only(cache.spawn_background_core(rt)));
        }

        // Task 1: Manifest poller (on control-plane runtime)
        let manifest_path = self.config.manifest_path.clone();
        let poll_interval = self.config.poll_interval_secs;
        let poller_shutdown = shutdown_rx.clone();
        let poller_object_store = self.object_store.clone();
        let poller_coordinator = Arc::clone(self);
        tasks.push(BackgroundTask::shutdown_aware(rt.spawn(async move {
            run_manifest_poller(
                poller_coordinator,
                manifest_path,
                poll_interval,
                manifest_tx,
                poller_shutdown,
                poller_object_store,
            )
            .await;
        })));

        // Task 2: Execution loop (on control-plane runtime)
        let stats_shutdown = shutdown_rx.clone();
        let coordinator = Arc::clone(self);
        tasks.push(BackgroundTask::shutdown_aware(rt.spawn(async move {
            run_execution_loop(coordinator, manifest_rx, shutdown_rx, initial_fetch_failed).await;
        })));

        // Task 3: Metrics sampler (on control-plane runtime). The coordinator
        // owns the cadence for its own sampled gauges so no external caller has
        // to remember to poll `record_stats` to keep them fresh.
        let stats_coordinator = Arc::clone(self);
        tasks.push(BackgroundTask::shutdown_aware(rt.spawn(async move {
            run_stats_loop(stats_coordinator, stats_shutdown).await;
        })));

        // Transition Starting → Running, but only if stop() hasn't been called
        // while we were doing async work with the lock released. If stop() raced
        // us, honor it: tear down what we just built.
        {
            let mut state = self.lifecycle.lock().unwrap();
            match *state {
                CoordinatorLifecycle::Starting => {
                    *state = CoordinatorLifecycle::Running { shutdown_tx, tasks };
                }
                CoordinatorLifecycle::Stopped => {
                    warn!("stop() called during start(); stopping background tasks");
                    drop(state);
                    let _ = shutdown_tx.send(true);
                    for task in tasks {
                        task.handle.abort();
                    }
                    return Ok(());
                }
                _ => unreachable!("start_inner should only run from Starting or Stopped state"),
            }
        }

        Ok(())
    }

    /// Stop the background polling loop.
    ///
    /// No-ops if not running. This synchronous compatibility path aborts
    /// background tasks after signaling shutdown. Production shutdown should
    /// prefer [`stop_async`](Self::stop_async), which gives tasks a chance to
    /// observe the shutdown signal first.
    pub fn stop(&self) {
        let Some((shutdown_tx, tasks)) = self.take_running_tasks() else {
            return;
        };

        info!("Stopping background polling");
        let _ = shutdown_tx.send(true);

        // Abort warm passes only after the signal is visible, so a pass sitting
        // between chunks observes shutdown and records it rather than being
        // aborted blind. This synchronous path cannot await, so a pass mid-chunk
        // is still aborted; `stop_async` is the graceful one.
        self.cancel_all_warms();

        for task in tasks {
            task.handle.abort();
        }
    }

    /// Stop the background polling loop and wait briefly for tasks to exit.
    ///
    /// This is the production shutdown path. It preserves the old bounded
    /// teardown behavior without owning a separate Tokio runtime.
    pub async fn stop_async(&self) {
        let Some((shutdown_tx, tasks)) = self.take_running_tasks() else {
            return;
        };

        info!("Stopping background polling");
        let _ = shutdown_tx.send(true);

        // Give warm passes a bounded chance to notice the signal and stop
        // between chunks — they select on the same `shutdown_tx` — before
        // aborting whatever is left. Ordering matters: aborting first would make
        // the graceful path (and its `skipped_total{reason="shutdown"}` counter)
        // unreachable.
        self.await_warms_or_abort(Duration::from_secs(2)).await;

        for task in tasks {
            let mut handle = task.handle;
            if !task.shutdown_aware {
                handle.abort();
                let _ = handle.await;
                continue;
            }

            tokio::select! {
                result = &mut handle => {
                    if let Err(err) = result {
                        if !err.is_cancelled() {
                            warn!("background task failed during shutdown: {err}");
                        }
                    }
                }
                () = tokio::time::sleep(Duration::from_secs(5)) => {
                    warn!("background task did not stop within 5s; aborting");
                    handle.abort();
                    let _ = handle.await;
                }
            }
        }
    }

    fn take_running_tasks(&self) -> Option<(watch::Sender<bool>, Vec<BackgroundTask>)> {
        let prev = std::mem::replace(
            &mut *self.lifecycle.lock().unwrap(),
            CoordinatorLifecycle::Stopped,
        );

        match prev {
            CoordinatorLifecycle::Running { shutdown_tx, tasks } => Some((shutdown_tx, tasks)),
            _ => None,
        }
    }

    /// Get the storage configuration.
    pub fn config(&self) -> &StorageConfig {
        &self.config
    }

    // ========================================================================
    // Access Publication
    // ========================================================================

    /// Get a store by keyspace.
    ///
    /// Use this to access data operations (`get`, `multi_get`, `exists`) which
    /// record query time.
    ///
    /// Returns None if the keyspace doesn't exist.
    pub fn get_store(&self, keyspace: &str) -> Option<Arc<KeyspaceStore>> {
        self.stores.load().get(keyspace).cloned()
    }

    /// Check if a keyspace exists.
    pub fn contains_keyspace(&self, keyspace: &str) -> bool {
        self.stores.load().contains_key(keyspace)
    }

    /// Snapshot published engine states for all loaded keyspaces.
    ///
    /// Returns a map of keyspace name → published engine snapshot. Keyspaces
    /// that have not loaded a version yet are omitted.
    ///
    /// Test/benchmark helper for low-level code that deliberately bypasses
    /// `KeyspaceAccess`.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn published_engine_snapshots(
        &self,
    ) -> HashMap<String, crate::engine::PublishedKeyspaceEngineSnapshot> {
        self.stores
            .load()
            .iter()
            .filter_map(|(name, store)| {
                store
                    .published_snapshot()
                    .map(|published_snapshot| (name.clone(), published_snapshot))
            })
            .collect()
    }

    /// Build the storage-owned access update for one data-plane worker.
    ///
    /// Includes loaded and unloaded keyspaces. Loaded keyspaces carry their
    /// published engine snapshot; unloaded keyspaces carry only identity and a
    /// query-activity marker so SCAN cursor metadata stays consistent without
    /// the data-plane worker reaching back into the coordinator.
    pub fn access_update_for_worker(
        &self,
        worker_slot: usize,
    ) -> crate::access::KeyspaceAccessUpdate<KeyspaceEngineSnapshot> {
        let keyspaces = self
            .stores
            .load()
            .iter()
            .map(|(name, store)| {
                let published_snapshot = store.published_snapshot();
                let (snapshot_identifier, engine_snapshot) = match published_snapshot {
                    Some(snapshot) => (
                        Some(snapshot.snapshot_identifier),
                        Some(snapshot.engine_snapshot),
                    ),
                    None => (None, None),
                };
                (
                    name.clone(),
                    crate::access::KeyspaceAccessUpdateEntry {
                        keyspace_identifier: store.keyspace_identifier(),
                        snapshot_identifier,
                        engine_snapshot,
                        query_activity: store.query_activity_tracker(worker_slot),
                    },
                )
            })
            .collect();
        crate::access::KeyspaceAccessUpdate { keyspaces }
    }

    fn allocate_keyspace_identifier(&self) -> Result<KeyspaceIdentifier, CoordinatorError> {
        let raw = self
            .next_keyspace_identifier
            .fetch_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |current| {
                    if current > u16::MAX as u32 {
                        None
                    } else {
                        Some(current + 1)
                    }
                },
            )
            .map_err(|_| CoordinatorError::KeyspaceIdentifierExhausted {
                max_identifiers: u16::MAX,
            })?;
        Ok(KeyspaceIdentifier::new(raw as u16))
    }

    /// Register a data-plane worker (phase 1).
    ///
    /// Creates a dedicated SPSC channel and a registration ack channel. The SPSC
    /// sender is held in the pending area — **not** in `access_workers` — so the
    /// coordinator cannot send commands to this worker until it has proven
    /// readiness via [`await_access_workers_ready`].
    ///
    /// The worker must send `Ok(())` on `ready_tx` after materializing its
    /// initial access, or `Err(e)` if any handle fails.
    pub fn register_access_worker(&self, worker_id: usize) -> KeyspaceAccessRegistration {
        let (cmd_tx, cmd_rx) = spsc_channel(1);
        let (ready_tx, ready_rx) = ack_channel();
        let worker_slot = self
            .next_worker_slot
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let initial_update = self.access_update_for_worker(worker_slot);

        {
            let mut pending = self.pending_access_workers.lock().unwrap();
            pending.push(PendingAccessWorker {
                cmd_tx,
                worker_id,
                worker_slot,
                ready_rx,
            });
        }
        // Wake await_access_workers_ready so it can check the count.
        self.pending_access_worker_notify.notify_one();

        info!(
            worker_id,
            worker_slot, "data-plane worker registered (pending readiness)"
        );

        KeyspaceAccessRegistration {
            worker_slot,
            initial_update,
            cmd_rx,
            ready_tx,
        }
    }

    /// Wait for all data-plane access workers to register and prove readiness (phase 2).
    ///
    /// Waits until exactly `expected_access_workers` registrations arrive in
    /// `pending_access_workers`, then awaits each worker's readiness ack and
    /// promotes successful workers into `access_workers`.
    ///
    /// If a worker exits before calling `register_access_worker` (e.g. bind
    /// failure), the count never reaches N and this method times out.
    /// The timeout is generous (60 seconds) since it covers runtime
    /// creation, listener bind, and initial handle opening for all workers.
    pub async fn await_access_workers_ready(&self) -> Result<(), EngineError> {
        let expected = self
            .expected_access_workers
            .load(std::sync::atomic::Ordering::Relaxed);

        if expected == 0 {
            return Ok(());
        }

        // Wait until all N workers have registered or timeout.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let count = self.pending_access_workers.lock().unwrap().len();
            if count >= expected {
                break;
            }
            match tokio::time::timeout_at(deadline, self.pending_access_worker_notify.notified())
                .await
            {
                Ok(()) => continue, // Got a notification, check count again.
                Err(_) => {
                    let count = self.pending_access_workers.lock().unwrap().len();
                    error!(
                        expected,
                        registered = count,
                        "Timed out waiting for data-plane access workers to register"
                    );
                    return Err(EngineError::Engine(format!(
                        "expected {expected} data-plane access workers but only {count} registered \
                         within 60s (workers likely failed during runtime creation or listener bind)"
                    )));
                }
            }
        }

        // All N workers registered — drain and promote.
        let pending: Vec<_> = {
            let mut guard = self.pending_access_workers.lock().unwrap();
            std::mem::take(&mut *guard)
        };

        // Reuse the remaining time from the registration deadline for
        // handle opening. This bounds the total startup time.
        for (i, p) in pending.into_iter().enumerate() {
            match tokio::time::timeout_at(deadline, p.ready_rx).await {
                Ok(Ok(Ok(()))) => {
                    let mut workers = self.access_workers.write().unwrap();
                    workers.push(AccessWorkerHandle {
                        cmd_tx: p.cmd_tx,
                        worker_id: p.worker_id,
                        worker_slot: p.worker_slot,
                    });
                    info!(
                        worker_id = p.worker_id,
                        progress = i + 1,
                        expected,
                        "data-plane worker ready, promoted to active"
                    );
                }
                Ok(Ok(Err(e))) => {
                    error!(
                        worker_id = p.worker_id,
                        error = %e,
                        "data-plane worker failed to open initial handles"
                    );
                    return Err(e);
                }
                Ok(Err(_)) => {
                    error!(
                        worker_id = p.worker_id,
                        "data-plane worker died during registration (ack sender dropped)"
                    );
                    return Err(EngineError::Engine(format!(
                        "data-plane worker {} died during registration (ack sender dropped)",
                        p.worker_id
                    )));
                }
                Err(_) => {
                    error!(
                        worker_id = p.worker_id,
                        "data-plane worker timed out during initial handle opening"
                    );
                    return Err(EngineError::Engine(format!(
                        "data-plane worker {} timed out during initial handle opening",
                        p.worker_id
                    )));
                }
            }
        }

        Ok(())
    }

    /// Fan out a `Refresh` command to all registered data-plane workers and await
    /// completion.
    ///
    /// Sends an access update to each worker's SPSC channel with a fresh ack
    /// sender, then joins all ack receivers concurrently. Any failure — handle
    /// open error, channel closed/full, 120 s timeout, or dropped ack —
    /// is returned to the caller, which will halt the coordinator. None of
    /// these conditions benefit from in-loop retry: fd/filesystem errors do
    /// not self-heal in the seconds the loop could reasonably spin on, and
    /// the unreachable-worker cases are broken invariants that require
    /// operator intervention.
    async fn fan_out_refresh(&self) -> Result<(), EngineError> {
        self.fan_out_access(|handle, done| KeyspaceAccessCommand::Refresh {
            update: self.access_update_for_worker(handle.worker_slot),
            done,
        })
        .await
    }

    async fn fan_out_access(
        &self,
        command: impl Fn(&AccessWorkerHandle, AckSender<Result<(), EngineError>>) -> KeyspaceAccessCommand
            + Sync,
    ) -> Result<(), EngineError> {
        // Send to all workers under the read lock using try_send (non-blocking).
        // The channel capacity is 1 and we always drain before the next fan-out,
        // so try_send is guaranteed to succeed under normal operation. A Full or
        // Closed result means the worker is stuck or dead.
        let receivers = {
            let workers = self.access_workers.read().unwrap();
            if workers.is_empty() {
                return Ok(());
            }

            let mut receivers = Vec::with_capacity(workers.len());
            for handle in workers.iter() {
                let (done_tx, done_rx) = ack_channel();
                let cmd = command(handle, done_tx);
                match handle.cmd_tx.try_send(cmd) {
                    Ok(()) => {}
                    Err(SpscTrySendError::Disconnected(_)) => {
                        error!(
                            worker_id = handle.worker_id,
                            "data-plane worker SPSC channel closed (worker died)"
                        );
                        return Err(EngineError::Engine(format!(
                            "data-plane worker {} dead (SPSC channel closed)",
                            handle.worker_id
                        )));
                    }
                    Err(SpscTrySendError::Full(_)) => {
                        error!(
                            worker_id = handle.worker_id,
                            "data-plane worker SPSC channel full (worker unresponsive)"
                        );
                        return Err(EngineError::Engine(format!(
                            "data-plane worker {} unresponsive (SPSC channel full)",
                            handle.worker_id
                        )));
                    }
                }
                receivers.push((handle.worker_id, done_rx));
            }
            receivers
        }; // RwLockReadGuard dropped here

        // Await all responses concurrently with timeout. Any error — handle
        // open failure, dropped ack sender, or timeout — is fatal to the loop.
        let results =
            futures::future::join_all(receivers.into_iter().map(|(tid, rx)| async move {
                (tid, tokio::time::timeout(ACCESS_REFRESH_TIMEOUT, rx).await)
            }))
            .await;

        for (tid, result) in results {
            match result {
                Ok(Ok(Ok(()))) => {}
                Ok(Ok(Err(e))) => {
                    error!(
                        worker_id = tid,
                        error = %e,
                        "data-plane worker failed to refresh access — reconciliation halted"
                    );
                    return Err(EngineError::Engine(format!(
                        "data-plane worker {tid} failed to refresh access: {e}"
                    )));
                }
                Ok(Err(_)) => {
                    // Ack sender dropped — worker died during refresh.
                    error!(
                        worker_id = tid,
                        "data-plane worker died during refresh (ack sender dropped)"
                    );
                    return Err(EngineError::Engine(format!(
                        "data-plane worker {tid} died during refresh (ack sender dropped)"
                    )));
                }
                Err(_) => {
                    error!(
                        worker_id = tid,
                        timeout_secs = ACCESS_REFRESH_TIMEOUT.as_secs(),
                        "data-plane worker timed out during refresh — reconciliation halted"
                    );
                    return Err(EngineError::Engine(format!(
                        "data-plane worker {tid} timed out during refresh after {}s",
                        ACCESS_REFRESH_TIMEOUT.as_secs()
                    )));
                }
            }
        }

        Ok(())
    }

    /// List all keyspace names.
    pub fn list_keyspaces(&self) -> Vec<String> {
        self.stores.load().keys().cloned().collect()
    }

    /// Get the number of keyspaces.
    pub fn keyspace_count(&self) -> usize {
        self.stores.load().len()
    }

    /// Sample storage health into the metrics facade.
    ///
    /// Sets the `keyspace.count` and `coordinator.up_to_date_age_seconds`
    /// gauges from the coordinator's current state. Both are sampled gauges —
    /// the age is computed at observation time — so they must be refreshed on a
    /// timer rather than emitted on an event. The coordinator drives that timer
    /// itself via [`run_stats_loop`] (spawned in [`Coordinator::start`]), so no
    /// external caller has to poll this. Emission lives here, alongside the
    /// storage crate's other metric call sites, so `brr-metrics` stays a leaf
    /// facade that does not depend on storage.
    pub fn record_stats(&self) {
        // Refresh the cached INFO summary on the same sampling cadence that
        // owns the coordinator's gauges, keeping the recompute off the
        // request-serving path.
        self.refresh_summary();
        brr_metrics::storage::coordinator_keyspace_count().set(self.keyspace_count() as f64);
        brr_metrics::storage::coordinator_up_to_date_age_seconds()
            .set(self.time_since_up_to_date().as_secs_f64());
        brr_metrics::storage::coordinator_progress_age_seconds()
            .set(self.time_since_progress().as_secs_f64());
        publish_held_back(&self.held_back.lock().unwrap());
        publish_manifest_ages(
            &mut self.listed_manifests.lock().unwrap(),
            chrono::Utc::now(),
        );
    }

    /// Replace the manifests the manifest-age gauges report with those in a
    /// successful listing. A manifest that is no longer listed drops its
    /// gauges to 0: exporters keep sending a gauge's last value, so leaving
    /// them would keep a removed keyspace looking old.
    fn record_listing(&self, set: &ManifestSet) {
        let mut listed = self.listed_manifests.lock().unwrap();
        let stale_after: HashMap<&str, Option<u64>> = set
            .manifests
            .iter()
            .map(|m| (m.keyspace.as_str(), m.stale_after_secs))
            .collect();
        let next: HashMap<String, ListedManifest> = set
            .manifests
            .iter()
            .map(|m| m.keyspace.as_str())
            .chain(set.invalid.iter().map(|i| i.keyspace.as_str()))
            .map(|keyspace| {
                (
                    keyspace.to_string(),
                    ListedManifest {
                        modified: set.modified.get(keyspace).copied(),
                        stale_after_secs: stale_after.get(keyspace).copied().flatten(),
                        published: listed.get(keyspace).is_some_and(|m| m.published),
                    },
                )
            })
            .collect();
        for (keyspace, _) in listed
            .iter()
            .filter(|(keyspace, manifest)| manifest.published && !next.contains_key(*keyspace))
        {
            brr_metrics::storage::keyspace_manifest_age_seconds(keyspace).set(0.0);
            brr_metrics::storage::keyspace_manifest_overdue_seconds(keyspace).set(0.0);
        }
        *listed = next;
    }

    fn record_held_back(&self, held: &[HeldKeyspace]) {
        let mut tracked = self.held_back.lock().unwrap();
        let mut next = HashMap::with_capacity(held.len());
        for entry in held {
            let reason = entry.reason.metric_reason();
            let since = match tracked.remove(&entry.keyspace) {
                Some(previous) if previous.reason == reason => previous.since,
                previous => {
                    if let Some(previous) = previous {
                        brr_metrics::storage::keyspace_held_back_seconds(
                            &entry.keyspace,
                            previous.reason,
                        )
                        .set(0.0);
                    }
                    warn!(
                        keyspace = %entry.keyspace,
                        reason = reason.as_str(),
                        "Holding back keyspace while the rest of the manifest set applies: {}",
                        entry.reason
                    );
                    Instant::now()
                }
            };
            next.insert(entry.keyspace.clone(), HeldBack { reason, since });
        }
        for (keyspace, released) in tracked.drain() {
            brr_metrics::storage::keyspace_held_back_seconds(&keyspace, released.reason).set(0.0);
            info!(
                keyspace = %keyspace,
                reason = released.reason.as_str(),
                held_secs = released.since.elapsed().as_secs(),
                "Keyspace no longer held back"
            );
        }
        *tracked = next;
        publish_held_back(&tracked);
    }

    fn held_back_keyspaces(&self) -> Vec<String> {
        let mut held: Vec<String> = self.held_back.lock().unwrap().keys().cloned().collect();
        held.sort();
        held
    }

    /// Aggregate SST file count and on-disk size across all keyspaces.
    ///
    /// Used by the INFO command's `# Keyspace` summary. Reads only each store's
    /// current-files list — not its lifecycle/version state — and emits no
    /// per-keyspace detail, keeping the frequently-polled INFO path cheap.
    /// Per-keyspace status is available via `status()` (BRR STATUS / `/status`).
    pub fn keyspace_totals(&self) -> KeyspaceTotals {
        let stores = self.stores.load();
        let mut totals = KeyspaceTotals {
            keyspace_count: stores.len(),
            ..KeyspaceTotals::default()
        };
        for store in stores.values() {
            let (file_count, size_bytes) = store.current_files_summary();
            totals.total_files += file_count;
            totals.total_size_bytes += size_bytes;
        }
        totals
    }

    /// Read the most recently published cross-keyspace [`CoordinatorSummary`].
    ///
    /// O(1) and lock-free: returns the snapshot last computed by
    /// [`Self::refresh_summary`] on the metrics sampling cadence, so callers on
    /// the request-serving path (notably `INFO`) never iterate the store map.
    /// The value is at most one sampling interval stale — the same freshness
    /// guarantee as the coordinator's other sampled gauges — and is the
    /// zero-valued default until the first sample after startup.
    pub fn summary_snapshot(&self) -> CoordinatorSummary {
        **self.summary.load()
    }

    /// Recompute the cross-keyspace summary from the live store set and publish
    /// it for [`Self::summary_snapshot`]. Iterates every keyspace, so it runs
    /// off the request path on the metrics sampling cadence rather than per
    /// `INFO` call.
    fn refresh_summary(&self) {
        let summary = CoordinatorSummary {
            totals: self.keyspace_totals(),
            state_counts: self.state_counts(),
        };
        self.summary.store(Arc::new(summary));
    }

    // ========================================================================
    // Store Management (internal, used by polling/reconciliation)
    // ========================================================================

    /// Add a store for a keyspace.
    ///
    /// If a store already exists for this keyspace, it is replaced.
    pub(crate) fn add_store(&self, keyspace: String, store: Arc<KeyspaceStore>) {
        let mut map = (**self.stores.load()).clone();
        map.insert(keyspace, store);
        self.stores.store(Arc::new(map));
    }

    /// Create and add a new store in Initializing state (without storage).
    ///
    /// The store is visible for status polling but cannot serve queries until
    /// the first successful update completes.
    pub fn create_store(&self, keyspace: String) -> Result<Arc<KeyspaceStore>, CoordinatorError> {
        let mut ns_store = KeyspaceStore::new_with_identifier(
            self.allocate_keyspace_identifier()?,
            keyspace.clone(),
            &self.config.data_dir,
        );
        if let Some(ref obj_store) = self.object_store {
            ns_store.set_object_store(obj_store.clone());
        }
        ns_store.set_progressive_activation(self.config.progressive_activation_steady_state);
        ns_store.set_enable_mmap(self.config.enable_mmap);
        ns_store.set_direct_io(self.config.direct_io);
        ns_store.set_verify_checksums(self.config.verify_checksums);
        ns_store.set_use_bloom_filters(self.config.use_bloom_filters);
        ns_store.set_bloom_filters_first(self.config.bloom_filters_first);
        ns_store.set_download_options(crate::keyspace_store::DownloadOptions {
            startup_file_concurrency: self.config.download_concurrency,
            steady_state_file_concurrency: self.config.download_concurrency_steady_state,
            range_size_bytes: self.config.download_range_size_bytes,
            intra_file_fanout: self.config.download_intra_file_fanout,
            steady_state_intra_file_fanout: self.config.download_intra_file_fanout_steady_state,
        });
        ns_store.set_download_range_budget(self.download_range_budget.clone());
        ns_store.set_download_verify_budget(self.download_verify_budget.clone());
        ns_store.set_size_limits(brr_sstdb::EntrySizeLimits::new(
            self.config.max_user_key_size,
            self.config.max_value_size,
        ));
        if let Some(ref cache) = self.sst_cache {
            ns_store.set_sst_cache(cache.clone());
        }
        let store = Arc::new(ns_store);
        self.add_store(keyspace, store.clone());
        Ok(store)
    }

    /// Create and add a new store in Ready state (for testing).
    ///
    /// The store starts in Ready state without storage. This is a convenience
    /// method for tests in other crates that need a ready store.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn create_ready_store(&self, keyspace: String) -> Arc<KeyspaceStore> {
        let store = self
            .create_store(keyspace)
            .expect("keyspace identifier exhaustion in test helper");
        store.mark_ready();
        store
    }

    /// Remove a keyspace store.
    ///
    /// Returns the removed store if it existed.
    pub(crate) fn remove_store(&self, keyspace: &str) -> Option<Arc<KeyspaceStore>> {
        let mut map = (**self.stores.load()).clone();
        let removed = map.remove(keyspace);
        if removed.is_some() {
            self.stores.store(Arc::new(map));
        }
        removed
    }

    /// Remove a keyspace store. Test-only wrapper around the otherwise
    /// reconciliation-internal removal path so tests in other crates can
    /// simulate the post-remove coordinator state.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn remove_store_for_test(&self, keyspace: &str) -> Option<Arc<KeyspaceStore>> {
        self.remove_store(keyspace)
    }

    // ========================================================================
    // Store Map Access (for reconciliation)
    // ========================================================================

    /// Get a clone of the current stores map (for reconciliation).
    pub(crate) fn stores_snapshot(&self) -> HashMap<String, Arc<KeyspaceStore>> {
        (**self.stores.load()).clone()
    }

    // ========================================================================
    // Plan Execution
    // ========================================================================

    /// Execute an Add action.
    async fn execute_add(
        &self,
        keyspace: &str,
        files: &VersionedFileSet,
        mode: crate::keyspace_store::DownloadMode,
    ) -> ActionResult {
        // 1. Register store FIRST (Initializing state, no storage yet)
        let store = match self.create_store(keyspace.to_string()) {
            Ok(store) => store,
            Err(e) => return ActionResult::failure(keyspace.to_string(), e.to_string()),
        };

        // 2. Delegate to store.update() for download/verify/open SST pool
        match store.update(files, mode).await {
            Ok(()) => ActionResult::success(keyspace.to_string()),
            Err(e) => {
                // On failure, remove the partially-added store
                self.remove_store(keyspace);
                ActionResult::failure(keyspace.to_string(), e.to_string())
            }
        }
    }

    /// Execute an Update action.
    async fn execute_update(
        &self,
        keyspace: &str,
        files: &VersionedFileSet,
        mode: crate::keyspace_store::DownloadMode,
    ) -> ActionResult {
        // Get existing store
        let store = match self.get_store(keyspace) {
            Some(store) => store,
            None => {
                // If store doesn't exist, treat as Add
                return Box::pin(self.execute_add(keyspace, files, mode)).await;
            }
        };

        // Perform the update
        match store.update(files, mode).await {
            Ok(()) => ActionResult::success(keyspace.to_string()),
            Err(e) => ActionResult::failure(keyspace.to_string(), e.to_string()),
        }
    }

    /// Execute a Remove action.
    ///
    /// Removes the store from memory. The data directory is cleaned up later
    /// in `execute_plan` after data-plane workers have acknowledged the
    /// access refresh that removes the keyspace.
    /// How long the poller remembers a keyspace after its last listing.
    fn listing_history_window(&self) -> Duration {
        let config = &self.reconciler_config;
        config
            .removal_grace
            .max(config.removal_bulk_grace)
            .saturating_mul(2)
    }

    fn execute_remove(&self, keyspace: &str) -> ActionResult {
        info!(keyspace, "Removing keyspace");
        self.remove_store(keyspace);
        ActionResult::success(keyspace.to_string())
    }

    /// Run the post-fan-out cleanup for a successful action, retrying every
    /// 50 ms until it succeeds. Updates GC previous-version files; Removes
    /// delete the keyspace's store + staging directories. The loop is
    /// unbounded — the underlying condition (out-of-disk, permissions,
    /// hardware fault) is operator-resolvable, and a process restart
    /// re-derives the correct state from manifests.
    /// Returns the GC outcome for a successful `Update`, so the caller can size a
    /// post-GC page-cache warm pass from the residency this GC just released.
    /// `None` for `Add` and `Remove`, which free no previous version.
    async fn cleanup_after_action(&self, action: &KeyspaceAction) -> Option<GcOutcome> {
        let keyspace = action.keyspace();
        loop {
            let result: std::io::Result<Option<GcOutcome>> = match action {
                KeyspaceAction::Update { .. } => match self.get_store(keyspace) {
                    Some(store) => store.gc_store().map(|outcome| {
                        if !outcome.is_empty() {
                            info!(
                                keyspace,
                                removed_files = outcome.removed_files,
                                removed_bytes = outcome.removed_bytes,
                                removed_resident_bytes = outcome.removed_resident_bytes,
                                "Store garbage collection complete"
                            );
                        }
                        Some(outcome)
                    }),
                    None => Ok(None),
                },
                KeyspaceAction::Remove { .. } => {
                    self.cancel_warm(keyspace);
                    self.cleanup_keyspace_dir(keyspace).map(|()| None)
                }
                KeyspaceAction::Add { .. } => return None,
            };
            match result {
                Ok(outcome) => return outcome,
                Err(e) => {
                    warn!(
                        keyspace,
                        action = action.action_type(),
                        error = %e,
                        "Cleanup failed; retrying in 50 ms"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    }

    /// Decide whether a keyspace earns a post-GC warm pass, and build it.
    ///
    /// Returns `None` (recording why) when warming would be useless or unsafe:
    /// the feature is off, the keyspace serves with `O_DIRECT` so there is no page
    /// cache to warm, it has not been queried recently enough to be worth
    /// warming, or GC released no measurable residency — meaning either nothing
    /// was cached or `cachestat(2)` is unavailable, and in neither case is there a
    /// hole we can safely size a pass against.
    fn plan_warm(
        &self,
        keyspace: &str,
        files: &VersionedFileSet,
        gc: &GcOutcome,
    ) -> Option<warm::WarmRequest> {
        let store = self.get_store(keyspace)?;
        let metrics = store.warm_metrics().clone();

        if !self.config.warm_after_gc {
            metrics.record_skip(WarmSkipReason::Disabled);
            return None;
        }
        if store.direct_io() {
            metrics.record_skip(WarmSkipReason::DirectIo);
            return None;
        }
        if !store.was_queried_within(crate::keyspace_store::DEFAULT_QUERY_ACTIVITY_WINDOW) {
            metrics.record_skip(WarmSkipReason::NotQueried);
            return None;
        }
        if gc.removed_resident_bytes == 0 {
            // Distinguish "measurement impossible" from "nothing was cached" so
            // an operator can tell a too-old kernel or an unmeasurable data
            // filesystem from a genuinely cold keyspace without reading debug
            // logs. Availability reflects the startup probe against the data
            // directory itself, so it speaks for the filesystem GC actually
            // measured.
            let reason = if brr_sstfile::pagecache::cachestat_available() {
                WarmSkipReason::NoBudget
            } else {
                WarmSkipReason::CachestatUnavailable
            };
            metrics.record_skip(reason);
            return None;
        }

        let version_bytes = store.version_size_bytes(files);
        let budget_bytes = Self::warm_budget(gc.removed_resident_bytes, version_bytes);
        if budget_bytes == 0 {
            metrics.record_skip(WarmSkipReason::NoBudget);
            return None;
        }

        Some(warm::WarmRequest {
            keyspace: keyspace.to_string(),
            // Ordered by the outgoing version's measured residency, so a budget
            // smaller than the version is spent on the ranges that were hot.
            files: store.warm_plan(files, gc),
            budget_bytes,
            rate_bytes_per_sec: self.config.warm_rate_bytes_per_sec.get(),
            metrics,
        })
    }

    /// How many bytes a warm pass may advise.
    ///
    /// Two regimes, and the right answer differs between them:
    ///
    /// - **Tight.** At or near the memory limit, the safe budget is the hole GC
    ///   just opened. Refilling it keeps occupancy flat; exceeding it means
    ///   evicting something to make room, which is the reclaim churn this whole
    ///   design exists to avoid.
    /// - **Slack.** With free memory — a dataset comfortably smaller than the
    ///   limit — "refill the hole" is needlessly timid. Residency is only ever as
    ///   large as what traffic has touched, so on a box with room to spare it
    ///   under-warms and leaves the rest of the version cold for no reason.
    ///
    /// Taking the larger of the two covers both: the hole when there is no slack,
    /// the slack when there is. Only half the free space is offered, because
    /// filling it exactly would drive `memory.current` to the limit and trigger
    /// the very reclaim we are avoiding. Capped at the version's own size — there
    /// is nothing else to warm — and unchanged from the hole alone when the
    /// cgroup limit cannot be read (uncapped host, or cgroup files absent).
    fn warm_budget(released_resident_bytes: u64, version_bytes: u64) -> u64 {
        let from_headroom = crate::cgroup::memory_headroom_bytes().map_or(0, |free| free / 2);
        released_resident_bytes
            .max(from_headroom)
            .min(version_bytes)
    }

    /// Spawn a warm pass, cancelling any pass still running for this keyspace.
    ///
    /// Replacing the registry entry aborts the displaced handle, which is the
    /// cancellation mechanism: the older pass may be advising files this update
    /// just garbage-collected, so it must not outlive its version.
    fn spawn_warm(&self, request: warm::WarmRequest) {
        self.spawn_warm_until(request, None);
    }

    fn spawn_warm_until(&self, request: warm::WarmRequest, deadline: Option<tokio::time::Instant>) {
        let keyspace = request.keyspace.clone();
        let gate = Arc::clone(&self.warm_gate);
        let shutdown_rx = self.warm_shutdown_rx.lock().unwrap().clone();
        let superseded_metrics = request.metrics.clone();
        let handle = tokio::spawn(async move {
            let pass = warm::run(request, gate, shutdown_rx);
            match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, pass)
                    .await
                    .unwrap_or_default(),
                None => pass.await,
            }
        });

        let displaced = {
            let mut tasks = self.warm_tasks.lock().unwrap();
            tasks.insert(keyspace.clone(), handle)
        };
        if let Some(previous) = displaced {
            if !previous.is_finished() {
                debug!(
                    keyspace,
                    "Superseding an in-flight page-cache warm pass with a newer version's"
                );
                superseded_metrics.record_skip(WarmSkipReason::Superseded);
            }
            previous.abort();
        }
    }

    /// Abort and forget any warm pass for `keyspace`.
    ///
    /// Called when a keyspace is removed: its store directory is about to be
    /// deleted, so a pass still holding paths into it has nothing left to warm.
    fn cancel_warm(&self, keyspace: &str) {
        let handle = self.warm_tasks.lock().unwrap().remove(keyspace);
        if let Some(handle) = handle {
            handle.abort();
        }
    }

    /// Abort every in-flight warm pass. Called on the synchronous shutdown path.
    fn cancel_all_warms(&self) {
        let tasks: Vec<_> = self.warm_tasks.lock().unwrap().drain().collect();
        for (_, handle) in tasks {
            handle.abort();
        }
    }

    /// Wait up to `grace` for in-flight warm passes to observe the shutdown
    /// signal and finish, then abort any stragglers.
    ///
    /// Callers must send the shutdown signal *first*: a pass checks it between
    /// chunks, so given the signal it exits promptly and records why. Without
    /// this ordering the abort wins every race and the graceful path is dead
    /// code.
    async fn await_warms_or_abort(&self, grace: Duration) {
        let tasks: Vec<_> = self.warm_tasks.lock().unwrap().drain().collect();
        if tasks.is_empty() {
            return;
        }
        let handles: Vec<_> = tasks.into_iter().map(|(_, handle)| handle).collect();
        // Take abort handles up front: awaiting consumes the `JoinHandle`s, and
        // simply dropping the join future on timeout would *detach* the
        // stragglers rather than stop them.
        let aborts: Vec<_> = handles
            .iter()
            .map(tokio::task::JoinHandle::abort_handle)
            .collect();
        let joined = futures::future::join_all(handles);
        if tokio::time::timeout(grace, joined).await.is_err() {
            debug!("warm passes did not stop within the shutdown grace period; aborting");
            for abort in aborts {
                abort.abort();
            }
        }
    }

    /// Delete a keyspace's data directories (store + staging) from disk.
    ///
    /// Called after data-plane workers have acknowledged the removal refresh, so no
    /// worker will try to open new FDs to these paths. Returns the first
    /// filesystem error encountered so the caller can retry.
    fn cleanup_keyspace_dir(&self, keyspace: &str) -> std::io::Result<()> {
        let mut first_err: Option<std::io::Error> = None;

        // Clean up store directory: $data_dir/store/$keyspace/
        let store_dir = self.config.data_dir.join("store").join(keyspace);
        if store_dir.exists() {
            match std::fs::remove_dir_all(&store_dir) {
                Ok(()) => {
                    tracing::info!(
                        keyspace,
                        path = %store_dir.display(),
                        "Cleaned up keyspace store directory"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        keyspace,
                        path = %store_dir.display(),
                        error = %e,
                        "Failed to clean up keyspace store directory"
                    );
                    first_err.get_or_insert(e);
                }
            }
        }

        // Clean up staging directory: $data_dir/$keyspace/
        let keyspace_dir = self.config.data_dir.join(keyspace);
        if keyspace_dir.exists() {
            match std::fs::remove_dir_all(&keyspace_dir) {
                Ok(()) => {
                    tracing::info!(
                        keyspace,
                        path = %keyspace_dir.display(),
                        "Cleaned up keyspace staging directory"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        keyspace,
                        path = %keyspace_dir.display(),
                        error = %e,
                        "Failed to clean up keyspace staging directory"
                    );
                    first_err.get_or_insert(e);
                }
            }
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    /// Execute the per-keyspace work for a single action.
    ///
    /// Downloads files, swaps the keyspace version, or drops the store map
    /// entry. No fan-out to data-plane workers and no on-disk cleanup — those
    /// are the responsibility of [`Self::execute_plan`], which runs them
    /// once per batch after all concurrent action work drains.
    async fn execute_action_work(
        &self,
        action: &KeyspaceAction,
        mode: crate::keyspace_store::DownloadMode,
    ) -> ActionResult {
        match action {
            KeyspaceAction::Add { keyspace, files } => {
                self.execute_add(keyspace, files, mode).await
            }
            KeyspaceAction::Update {
                keyspace, files, ..
            } => self.execute_update(keyspace, files, mode).await,
            KeyspaceAction::Remove { keyspace } => self.execute_remove(keyspace),
        }
    }

    /// Execute a single reconciliation action and return the result.
    ///
    /// Convenience wrapper that runs a one-action plan through
    /// [`Self::execute_plan`]. Test-only — production code goes through
    /// `execute_plan` directly so the whole batch runs concurrently.
    #[cfg(test)]
    pub(crate) async fn execute_single_action(
        &self,
        action: &KeyspaceAction,
        _download_concurrency: usize,
    ) -> ActionResult {
        let mut plan = super::types::ReconciliationPlan::new();
        plan.push_action(action.clone());
        let outcome = self.execute_plan(&plan, Phase::Startup).await;
        outcome
            .results
            .into_iter()
            .next()
            .expect("plan with one action yields one result")
    }

    /// Execute every action in a plan, then fan out a single consolidated
    /// refresh to data-plane workers, then run cleanup for each successful
    /// action.
    ///
    /// Actions run concurrently up to the phase-specific bound (see
    /// [`Phase::action_concurrency`]). Because every action in a plan
    /// targets a distinct keyspace (the reconciler guarantees this —
    /// [`ReconciliationPlan::push_action`] debug-asserts it), concurrent
    /// execution is safe: actions only share the CAS and download layers,
    /// both of which already tolerate concurrency.
    ///
    /// Failure handling:
    /// - A failed action does not cancel its siblings. The batch-level
    ///   fan-out still publishes whatever succeeded.
    /// - A fan-out failure is fatal: the coordinator is halted and no
    ///   cleanup runs for any action in the batch.
    /// - If at least one action failed, the loop pauses 50 ms after the
    ///   batch to avoid spinning on synchronous failures (e.g. missing
    ///   `file://` paths).
    pub(crate) async fn execute_plan(
        &self,
        plan: &super::types::ReconciliationPlan,
        phase: Phase,
    ) -> PlanExecutionOutcome {
        if self.config.progressive_activation_steady_state && matches!(phase, Phase::SteadyState) {
            return self.execute_progressive_plan(plan).await;
        }
        self.execute_atomic_plan(plan, phase).await
    }

    async fn execute_atomic_plan(
        &self,
        plan: &super::types::ReconciliationPlan,
        phase: Phase,
    ) -> PlanExecutionOutcome {
        use futures::StreamExt;

        if plan.actions.is_empty() {
            return PlanExecutionOutcome {
                results: Vec::new(),
                fan_out_failed: false,
                had_failed_action: false,
            };
        }

        let concurrency = phase
            .action_concurrency(&self.config)
            .min(plan.action_count())
            .max(1);
        let mode = phase.content_store_mode();

        debug!(
            actions = plan.action_count(),
            concurrency,
            phase = phase.as_str(),
            "Executing reconciliation plan",
        );

        // Kick off per-action work concurrently. Actions target disjoint
        // keyspaces by construction, so concurrent execution is safe. The
        // stream yields (index, result) so we can reorder deterministically
        // after the batch drains.
        //
        // Start removes first, then download-bearing actions in random order
        // (see `plan_start_order`): mixing keyspace sizes spreads completions
        // across the whole hydration instead of clustering every large
        // keyspace in the first wave. The carried `idx` is the original plan
        // index, so result placement and post-batch cleanup stay aligned
        // with `plan.actions`.
        let mut results: Vec<Option<ActionResult>> =
            (0..plan.actions.len()).map(|_| None).collect();
        let mut futs = Vec::with_capacity(plan.actions.len());
        for idx in plan_start_order(&plan.actions, concurrency, plan_order_seed()) {
            let action = &plan.actions[idx];
            futs.push(async move { (idx, self.execute_action_work(action, mode).await) });
        }
        let mut stream = futures::stream::iter(futs).buffer_unordered(concurrency);
        while let Some((idx, result)) = stream.next().await {
            let target_version = match &plan.actions[idx] {
                KeyspaceAction::Add { files, .. } | KeyspaceAction::Update { files, .. } => {
                    Some(files.version.as_str())
                }
                KeyspaceAction::Remove { .. } => None,
            };

            if !result.success {
                error!(
                    keyspace = %result.keyspace,
                    target_version,
                    error = ?result.error,
                    "Action failed; sibling actions in the batch will still publish",
                );
            }
            results[idx] = Some(result);
        }
        drop(stream);
        let results: Vec<ActionResult> = results
            .into_iter()
            .map(|r| r.expect("all actions produced a result"))
            .collect();

        let had_failed_action = results.iter().any(|r| !r.success);

        // Fan out a single consolidated refresh for the whole batch. Workers
        // gate handle rotation on per-keyspace snapshot_identifier,
        // so one batched refresh and N per-action refreshes are equivalent
        // from the worker's perspective.
        if let Err(e) = self.fan_out_refresh().await {
            error!(
                error = %e,
                "Data-plane access refresh failed — halting coordinator, reconciliation halted permanently"
            );
            self.access_halted
                .store(true, std::sync::atomic::Ordering::Relaxed);
            // Skip per-action cleanup for the entire batch — published state
            // from successful actions stays live, but on-disk cleanup is
            // deferred to the next process start.
            return PlanExecutionOutcome {
                results,
                fan_out_failed: true,
                had_failed_action,
            };
        }

        // Fan-out succeeded — run cleanup for each successful action
        // concurrently. Each cleanup retries internally until it succeeds, so
        // a stuck cleanup on one keyspace does not block others. The plan
        // execution does not return until every cleanup completes; this
        // pauses reconciliation while disk state catches up to the model.
        let successful: Vec<&KeyspaceAction> = plan
            .actions
            .iter()
            .zip(results.iter())
            .filter(|(_, r)| r.success)
            .map(|(action, _)| action)
            .collect();
        let cleanups = successful
            .iter()
            .map(|action| self.cleanup_after_action(action));
        let gc_outcomes = futures::future::join_all(cleanups).await;

        // Warm the page cache for the versions just activated, sized by the
        // residency GC released above. Deliberately spawned rather than awaited:
        // a paced pass runs for minutes, and the invariant that reconciliation
        // does not advance past unfinished *disk* work must not become a stall on
        // advisory cache work. Passes are cancellable and best-effort.
        for (action, gc) in successful.iter().zip(gc_outcomes) {
            let (Some(gc), KeyspaceAction::Update { keyspace, files }) = (gc, action) else {
                continue;
            };
            if let Some(request) = self.plan_warm(keyspace, files, &gc) {
                self.spawn_warm(request);
            }
        }

        PlanExecutionOutcome {
            results,
            fan_out_failed: false,
            had_failed_action,
        }
    }

    // ========================================================================
    // Readiness
    // ========================================================================

    /// Block until the startup gate opens (see the coordinator spec, Startup Readiness).
    ///
    /// The completion state is latched, so callers may wait before, during, or
    /// after the reconciliation loop observes startup completion.
    pub async fn wait_for_initial_reconcile(&self) {
        loop {
            let notified = self.initial_reconcile_notify.notified();
            if self.initial_reconcile_complete() {
                break;
            }
            notified.await;
        }
        info!("Initial reconciliation complete for every keyspace that can load");
    }

    /// Returns whether the initial reconciliation startup gate has completed.
    pub fn initial_reconcile_complete(&self) -> bool {
        self.initial_reconcile_complete
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Mark the initial reconciliation startup gate as complete for a
    /// coordinator whose stores were loaded synchronously without the normal
    /// manifest polling and reconciliation loop.
    ///
    /// This is used by `serve-in-place`: once static SSTs have been opened and
    /// registered as ready stores, the normal BRR data-plane startup wait can
    /// use the same latched gate as production mode and return immediately.
    pub fn mark_initial_reconcile_complete_for_loaded_stores(&self) {
        self.mark_initial_reconcile_complete();
    }

    fn mark_initial_reconcile_complete(&self) {
        let was_complete = self
            .initial_reconcile_complete
            .swap(true, std::sync::atomic::Ordering::AcqRel);
        if !was_complete {
            self.initial_reconcile_notify.notify_waiters();
        }
    }

    // ========================================================================
    // Health Status
    // ========================================================================

    /// Get all keyspace states.
    pub fn list_keyspace_states(&self) -> Vec<(String, KeyspaceUpdateState)> {
        let stores = self.stores.load();
        stores
            .iter()
            .map(|(ns, store): (&String, &Arc<KeyspaceStore>)| (ns.clone(), store.update_state()))
            .collect()
    }

    /// Get the count of keyspaces in each lifecycle state.
    pub fn state_counts(&self) -> StateCountSummary {
        let stores = self.stores.load();
        let mut summary = StateCountSummary::default();

        for store in stores.values() {
            match store.lifecycle_state() {
                KeyspaceLifecycleState::Initializing => summary.initializing += 1,
                KeyspaceLifecycleState::Ready => summary.ready += 1,
                KeyspaceLifecycleState::Updating => summary.updating += 1,
                KeyspaceLifecycleState::Degraded => summary.degraded += 1,
                KeyspaceLifecycleState::Error => summary.error += 1,
            }
        }

        summary
    }

    /// Build a strongly-typed status snapshot of all keyspaces.
    ///
    /// Used by both the HTTP `/status` endpoint and the `BRR STATUS` command.
    pub fn status(&self) -> StatusResponse {
        let counts = self.state_counts();
        let overall_status = OverallStatus::from_counts(&counts);

        let keyspaces: Vec<KeyspaceStatusEntry> = self
            .list_keyspace_states()
            .into_iter()
            .map(|(name, state)| KeyspaceStatusEntry {
                activation: state.activation,
                name,
                status: state.state.to_string(),
                phase: if state.phase == UpdatePhase::Idle {
                    None
                } else {
                    Some(state.phase.to_string())
                },
                consecutive_failures: if state.consecutive_failures > 0 {
                    Some(state.consecutive_failures)
                } else {
                    None
                },
                last_update_success: state.last_update_success.map(format_timestamp),
                last_error: state.last_error,
                last_error_ts: state.last_error_ts.map(format_timestamp),
                last_error_version: state.last_error_version,
            })
            .collect();

        StatusResponse {
            status: overall_status.to_string(),
            keyspace_count: counts.total(),
            counts: StatusCounts {
                initializing: counts.initializing,
                ready: counts.ready,
                updating: counts.updating,
                degraded: counts.degraded,
                error: counts.error,
            },
            keyspaces,
        }
    }
}

/// Summary of keyspace state counts.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StateCountSummary {
    pub initializing: usize,
    pub ready: usize,
    pub updating: usize,
    pub degraded: usize,
    pub error: usize,
}

impl StateCountSummary {
    /// Total number of keyspaces.
    pub fn total(&self) -> usize {
        self.initializing + self.ready + self.updating + self.degraded + self.error
    }

    /// Number of healthy keyspaces (ready or updating).
    pub fn healthy(&self) -> usize {
        self.ready + self.updating
    }

    /// Number of unhealthy keyspaces (degraded or error).
    pub fn unhealthy(&self) -> usize {
        self.degraded + self.error
    }
}

/// Overall server status derived from keyspace state counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverallStatus {
    Empty,
    Initializing,
    Ready,
    Updating,
    Degraded,
    Error,
}

impl OverallStatus {
    /// Determine overall status from state counts.
    pub fn from_counts(counts: &StateCountSummary) -> Self {
        if counts.total() == 0 {
            Self::Empty
        } else if counts.error > 0 {
            Self::Error
        } else if counts.degraded > 0 {
            Self::Degraded
        } else if counts.initializing > 0 && counts.healthy() == 0 {
            Self::Initializing
        } else if counts.updating > 0 {
            Self::Updating
        } else {
            Self::Ready
        }
    }
}

impl std::fmt::Display for OverallStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "empty"),
            Self::Initializing => write!(f, "initializing"),
            Self::Ready => write!(f, "ready"),
            Self::Updating => write!(f, "updating"),
            Self::Degraded => write!(f, "degraded"),
            Self::Error => write!(f, "error"),
        }
    }
}

/// Strongly-typed status response for all keyspaces.
#[derive(Debug, Serialize)]
pub struct StatusResponse {
    pub status: String,
    pub keyspace_count: usize,
    pub counts: StatusCounts,
    pub keyspaces: Vec<KeyspaceStatusEntry>,
}

/// Keyspace counts by lifecycle state.
#[derive(Debug, Serialize)]
pub struct StatusCounts {
    pub initializing: usize,
    pub ready: usize,
    pub updating: usize,
    pub degraded: usize,
    pub error: usize,
}

/// Status information for a single keyspace.
#[derive(Debug, Serialize)]
pub struct KeyspaceStatusEntry {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub activation: Option<crate::keyspace_store::ActivationProgress>,
    pub name: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub consecutive_failures: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_update_success: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_ts: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_version: Option<String>,
}

/// Aggregate keyspace totals for the INFO `# Keyspace` summary.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct KeyspaceTotals {
    /// Number of keyspaces currently tracked.
    pub keyspace_count: usize,
    /// Total number of SST files across all keyspaces' current versions.
    pub total_files: usize,
    /// Total on-disk size in bytes across all keyspaces' current versions.
    pub total_size_bytes: u64,
}

/// Pre-computed cross-keyspace summary published by [`Coordinator::record_stats`]
/// and read by `INFO` via [`Coordinator::summary_snapshot`]. Holds everything
/// the `# Keyspace` and `# Reconciliation` sections need so the command never
/// iterates the store map.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CoordinatorSummary {
    /// File-count and on-disk-size totals across all keyspaces.
    pub totals: KeyspaceTotals,
    /// Count of keyspaces in each lifecycle state.
    pub state_counts: StateCountSummary,
}

fn publish_held_back(held: &HashMap<String, HeldBack>) {
    for (keyspace, entry) in held {
        brr_metrics::storage::keyspace_held_back_seconds(keyspace, entry.reason)
            .set(entry.since.elapsed().as_secs_f64());
    }
}

fn publish_manifest_ages(
    listed: &mut HashMap<String, ListedManifest>,
    now: chrono::DateTime<chrono::Utc>,
) {
    for (keyspace, manifest) in listed {
        manifest.published = true;
        // An unknown write time reports 0 for both gauges: skipping the
        // keyspace would leave exporters resending values from an earlier
        // listing.
        let age = manifest
            .modified
            .map_or(0.0, |modified| manifest_age_secs(modified, now));
        let overdue = manifest
            .stale_after_secs
            .map_or(0.0, |limit| (age - limit as f64).max(0.0));
        brr_metrics::storage::keyspace_manifest_age_seconds(keyspace).set(age);
        brr_metrics::storage::keyspace_manifest_overdue_seconds(keyspace).set(overdue);
    }
}

/// Seconds since `modified`. A clock behind the object store's reads as 0
/// rather than negative.
fn manifest_age_secs(
    modified: chrono::DateTime<chrono::Utc>,
    now: chrono::DateTime<chrono::Utc>,
) -> f64 {
    ((now - modified).num_milliseconds().max(0) as f64) / 1000.0
}

/// Format a Unix timestamp (seconds) as an RFC 3339 UTC string.
fn format_timestamp(ts: u64) -> String {
    chrono::DateTime::from_timestamp(ts as i64, 0)
        .unwrap_or_default()
        .format("%Y-%m-%dT%H:%M:%SZ")
        .to_string()
}

// ============================================================================
// Internal: Two-Task Architecture
// ============================================================================

/// Background task that polls for manifests and sends them via watch channel.
///
/// NOTE: Initial manifest fetch is done synchronously in `start()` before this task spawns.
/// This task only handles subsequent polling at the configured interval.
async fn run_manifest_poller(
    coordinator: Arc<Coordinator>,
    manifest_path: String,
    poll_interval_secs: u64,
    tx: watch::Sender<ManifestSnapshot>,
    mut shutdown_rx: watch::Receiver<bool>,
    object_store: Option<Arc<dyn ObjectStore>>,
) {
    let mut source = ManifestSource::new(manifest_path.clone());
    if let Some(store) = object_store {
        source = source.with_object_store(store);
    }
    let interval = Duration::from_secs(poll_interval_secs);

    debug!(
        "Manifest polling loop started, interval: {}s",
        interval.as_secs()
    );

    loop {
        // Wait for interval or shutdown
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Manifest poller received shutdown signal");
                    return;
                }
            }
        }

        // Check shutdown again before doing work
        if *shutdown_rx.borrow() {
            return;
        }

        // Allocate the generation BEFORE starting the fetch. While the
        // fetch is in flight, an execution loop holding a snapshot from
        // an earlier generation will see `planned < latest_fetch_generation`
        // and refuse to stamp the up-to-date gauge.
        let generation = coordinator.allocate_fetch_generation();
        let listed_at = std::time::Instant::now();
        debug!("Polling manifest from {}", manifest_path);
        match source.fetch_all().await {
            Ok(set) => {
                debug!("Fetched {} manifests", set.manifests.len());
                // Promote `latest_successful_fetch_generation` BEFORE
                // publishing, so an execution loop that reads the new
                // snapshot also observes the matching successful generation.
                coordinator.record_fetch_outcome(generation, true);
                coordinator.record_listing(&set);
                let last_listed = with_listed(
                    &tx.borrow().last_listed,
                    &set,
                    listed_at,
                    coordinator.listing_history_window(),
                    |keyspace| coordinator.contains_keyspace(keyspace),
                );
                let _ = tx.send(ManifestSnapshot {
                    manifests: set.manifests,
                    invalid: set.invalid,
                    fetch_generation: generation,
                    listed_at: Some(listed_at),
                    last_listed,
                });
            }
            Err(e) => {
                error!(
                    manifest_path = %manifest_path,
                    "Failed to fetch manifests: {e}",
                );
                if let Some(hint) = e.hint() {
                    error!("{hint}");
                }
                coordinator.record_fetch_outcome(generation, false);
            }
        }
    }
}

/// Periodically sample the coordinator's state into metric gauges.
///
/// Owns the cadence for `keyspace.count` and
/// `coordinator.up_to_date_age_seconds` (see [`Coordinator::record_stats`]):
/// both are sampled gauges, so they must be refreshed on a timer rather than
/// emitted on an event. Runs on the control-plane runtime until shutdown is
/// signaled, mirroring the manifest poller's select-on-shutdown loop.
async fn run_stats_loop(coordinator: Arc<Coordinator>, mut shutdown_rx: watch::Receiver<bool>) {
    debug!(
        "Metrics sampling loop started, interval: {}s",
        STATS_SAMPLE_INTERVAL.as_secs()
    );

    loop {
        tokio::select! {
            _ = tokio::time::sleep(STATS_SAMPLE_INTERVAL) => {}
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Metrics sampler received shutdown signal");
                    return;
                }
            }
        }

        if *shutdown_rx.borrow() {
            return;
        }

        coordinator.record_stats();
    }
}

/// Verify existing store files against the manifest before the first reconciliation.
///
/// Runs once at startup. For each keyspace in the manifest that has a store
/// directory on disk, verifies file integrity (size + SHA256). Removes orphans,
/// corrupt files, and staging leftovers. Store directories on disk that do not
/// appear in the manifest are deleted entirely.
///
/// Verification proceeds in two phases:
/// 1. **Scan** (fast, sequential): read directory entries, delete orphans, collect
///    files that need integrity checks.
/// 2. **Hash** (CPU-bound, concurrent): verify size + SHA256 of each file using
///    `spawn_blocking`. At startup all cores are idle (data-plane workers haven't
///    spawned yet), so the blocking pool grows to saturate available CPUs.
///
/// See docs/specs/keyspace-store-manager.md#startup-store-verification.
async fn verify_stores_on_startup(
    data_dir: &std::path::Path,
    manifests: &[KeyspaceManifest],
    local_shard_id: Option<u32>,
    shard_count: Option<usize>,
) -> Result<(), CoordinatorError> {
    use crate::keyspace_store::{scan_store_dir, verify_file_integrity, FileVerificationOutcome};

    let store_root = data_dir.join("store");

    // Build expected file sets per keyspace from manifests.
    let mut expected_per_keyspace: HashMap<String, HashMap<crate::manifest::Sha256Digest, u64>> =
        HashMap::new();
    for manifest in manifests {
        let files = compute_expected_files(manifest, local_shard_id, shard_count);
        expected_per_keyspace.insert(manifest.keyspace.clone(), files);
    }

    // Scan the store root for keyspace subdirectories. If the store root
    // doesn't exist, this is a fresh install — nothing to verify.
    let root_entries = match std::fs::read_dir(&store_root) {
        Ok(entries) => entries,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            info!("Store root does not exist, skipping startup verification");
            return Ok(());
        }
        Err(e) => {
            return Err(CoordinatorError::Other(format!(
                "Cannot read store directory {}: {}",
                store_root.display(),
                e
            )));
        }
    };

    // Delete store directories for keyspaces not in the manifest, then
    // collect the ones that need verification.
    let mut keyspace_dirs: Vec<(String, std::path::PathBuf)> = Vec::new();
    for entry in root_entries.filter_map(Result::ok) {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let name = match entry.file_name().into_string() {
            Ok(n) => n,
            Err(_) => continue,
        };

        if expected_per_keyspace.contains_key(&name) {
            keyspace_dirs.push((name, path));
        } else {
            // Orphan keyspace directory — leftover from a previous removal.
            info!(
                keyspace = %name,
                path = %path.display(),
                "Startup verification: removing store directory for keyspace not in manifest"
            );
            if let Err(e) = std::fs::remove_dir_all(&path) {
                warn!(
                    keyspace = %name,
                    error = %e,
                    "Failed to remove orphaned keyspace store directory"
                );
            }
            // Also remove the staging parent dir if it exists.
            let staging_parent = data_dir.join(&name);
            if staging_parent.exists() {
                let _ = std::fs::remove_dir_all(&staging_parent);
            }
        }
    }

    // Phase 1: Scan all keyspace store directories (fast, no hashing).
    // Orphans are removed immediately. Files in the expected set are collected
    // for integrity verification in phase 2.
    let mut all_files_to_verify = Vec::new();
    for (keyspace, store_dir) in &keyspace_dirs {
        let staging_dir = data_dir.join(keyspace).join("staging");
        let expected = expected_per_keyspace
            .get(keyspace)
            .cloned()
            .unwrap_or_default();

        info!(
            keyspace = %keyspace,
            expected_files = expected.len(),
            "Startup verification: scanning store directory"
        );

        match scan_store_dir(store_dir, &staging_dir, &expected) {
            Ok(scan) => {
                if scan.orphans_removed > 0 || scan.staging_cleaned {
                    info!(
                        keyspace = %keyspace,
                        orphans_removed = scan.orphans_removed,
                        orphan_bytes_removed = scan.orphan_bytes_removed,
                        staging_cleaned = scan.staging_cleaned,
                        "Startup verification: scan completed with removals"
                    );
                }
                all_files_to_verify.extend(scan.files_to_verify);
            }
            Err(e) => {
                return Err(CoordinatorError::Other(format!(
                    "Cannot read store directory for keyspace '{}': {}",
                    keyspace, e
                )));
            }
        }
    }

    // Phase 2: Verify file integrity concurrently using the blocking thread pool.
    // At startup all cores are idle (data-plane workers haven't spawned yet), so the
    // blocking pool grows to saturate available CPUs for SHA256 hashing.
    let file_count = all_files_to_verify.len();
    if file_count > 0 {
        info!(
            files = file_count,
            "Startup verification: verifying file integrity"
        );

        let mut join_set = tokio::task::JoinSet::new();
        for file in all_files_to_verify {
            join_set.spawn_blocking(move || verify_file_integrity(file));
        }

        let mut valid_count = 0usize;
        let mut corrupt_count = 0usize;
        let mut corrupt_bytes = 0u64;
        let mut removal_failed = false;
        while let Some(result) = join_set.join_next().await {
            match result {
                Ok(FileVerificationOutcome::Valid) => {
                    valid_count += 1;
                }
                Ok(FileVerificationOutcome::Corrupt { path, reason, size }) => {
                    error!(
                        path = %path.display(),
                        reason,
                        "Startup verification: removing corrupt file"
                    );
                    if let Err(e) = std::fs::remove_file(&path) {
                        error!(
                            path = %path.display(),
                            error = %e,
                            "Failed to remove corrupt file during startup verification"
                        );
                        removal_failed = true;
                    }
                    corrupt_count += 1;
                    corrupt_bytes += size;
                }
                Err(e) => {
                    error!("Startup verification: file verification task failed: {e}");
                }
            }
        }

        if removal_failed {
            return Err(CoordinatorError::Other(
                "Cannot remove corrupt store files — refusing to start with potentially bad data"
                    .to_string(),
            ));
        }

        if corrupt_count > 0 {
            info!(
                files_verified = file_count,
                files_valid = valid_count,
                corrupt_removed = corrupt_count,
                corrupt_bytes_removed = corrupt_bytes,
                "Startup verification: integrity check completed with removals"
            );
        } else {
            info!(
                files_verified = file_count,
                "Startup verification: all files valid"
            );
        }
    }

    // Clean up staging directories for keyspaces that have a manifest entry
    // but no store directory yet (staging leftover without a store).
    for keyspace in expected_per_keyspace.keys() {
        if keyspace_dirs.iter().any(|(k, _)| k == keyspace) {
            continue; // Already handled by scan_store_dir above.
        }
        let staging_dir = data_dir.join(keyspace).join("staging");
        if staging_dir.exists() {
            info!(
                keyspace = %keyspace,
                "Startup verification: cleaning up orphaned staging directory"
            );
            let _ = std::fs::remove_dir_all(&staging_dir);
        }
    }

    Ok(())
}

/// Build the expected file set (checksum → size) for a manifest, applying
/// owned slot-group filtering when `local_shard_id` is set.
fn compute_expected_files(
    manifest: &KeyspaceManifest,
    local_shard_id: Option<u32>,
    shard_count: Option<usize>,
) -> HashMap<crate::manifest::Sha256Digest, u64> {
    let slot_groups: Vec<&crate::manifest::SlotGroupSpec> =
        if let (Some(id), Some(shard_count)) = (local_shard_id, shard_count) {
            manifest.owned_slot_groups(id, shard_count)
        } else {
            manifest.slot_groups.iter().collect()
        };

    let mut files = HashMap::new();
    for slot_group in slot_groups {
        for file in &slot_group.base {
            files.insert(file.checksum.clone(), file.size_bytes);
        }
    }
    files
}

#[derive(Default)]
struct LoadFailures {
    failures: HashMap<String, LoadFailure>,
    startup_wait: Duration,
}

struct LoadFailure {
    version: String,
    attempts: u32,
    first_failed_at: tokio::time::Instant,
    last_failed_at: tokio::time::Instant,
    retry_at: tokio::time::Instant,
    error: String,
}

impl LoadFailures {
    fn new(startup_wait: Duration) -> Self {
        Self {
            failures: HashMap::new(),
            startup_wait,
        }
    }

    /// Failed loads still waiting out their backoff, for the reconciler to hold
    /// back before storage-budget admission so they reserve no budget.
    fn not_yet_due(&self, now: tokio::time::Instant) -> HashMap<String, DeferredLoad> {
        self.failures
            .iter()
            .filter(|(_, failure)| failure.retry_at > now)
            .map(|(keyspace, failure)| {
                (
                    keyspace.clone(),
                    DeferredLoad {
                        version: failure.version.clone(),
                        hold: failure.hold(),
                    },
                )
            })
            .collect()
    }

    /// Forget failures whose target no longer applies, and mark the due retries
    /// still in `plan` as held back while they run.
    ///
    /// A failure is kept while `targets` still names its version and the
    /// keyspace can still be retried: it is an action, waiting out its backoff
    /// (`failed_to_load`), or held by the storage budget, so a due retry the
    /// budget blocks keeps its history. Any other hold (an `invalid` manifest,
    /// say) means no retry can run, so the failure must not keep the startup
    /// wait open.
    fn defer(&mut self, plan: &mut ReconciliationPlan, targets: &HashMap<&str, &str>) {
        let retryable = plan.held.iter().filter(|held| {
            matches!(
                held.reason,
                HoldReason::FailedToLoad { .. } | HoldReason::OverBudget { .. }
            )
        });
        let outstanding: HashSet<&str> = plan
            .actions
            .iter()
            .map(KeyspaceAction::keyspace)
            .chain(retryable.map(|held| held.keyspace.as_str()))
            .collect();
        self.failures.retain(|keyspace, failure| {
            targets.get(keyspace.as_str()) == Some(&failure.version.as_str())
                && outstanding.contains(keyspace.as_str())
        });
        for action in &plan.actions {
            if let Some(failure) = self.failures.get(action.keyspace()) {
                plan.held.push(HeldKeyspace {
                    keyspace: action.keyspace().to_string(),
                    reason: failure.hold(),
                });
            }
        }
    }

    fn record(
        &mut self,
        actions: &[KeyspaceAction],
        outcome: &PlanExecutionOutcome,
        now: tokio::time::Instant,
    ) {
        if !outcome.had_failed_action {
            for action in actions {
                self.failures.remove(action.keyspace());
            }
            return;
        }
        let startup_wait = self.startup_wait;
        for (action, result) in actions.iter().zip(&outcome.results) {
            let keyspace = action.keyspace();
            let Some(version) = target_version(action).filter(|_| !result.success) else {
                self.failures.remove(keyspace);
                continue;
            };
            let failure = self
                .failures
                .entry(keyspace.to_string())
                .or_insert_with(|| LoadFailure {
                    version: version.to_string(),
                    attempts: 0,
                    first_failed_at: now,
                    last_failed_at: now,
                    retry_at: now,
                    error: String::new(),
                });
            if failure.version != version {
                failure.version = version.to_string();
                failure.attempts = 0;
                failure.first_failed_at = now;
            }
            failure.attempts += 1;
            failure.last_failed_at = now;
            let rest_of_wait = startup_wait.saturating_sub(now - failure.first_failed_at);
            let backoff = failure_backoff(failure.attempts);
            failure.retry_at = if rest_of_wait.is_zero() {
                now + backoff
            } else {
                now + backoff.min(rest_of_wait)
            };
            failure.error = result.error.clone().unwrap_or_default();
            let delay = failure.retry_at - now;
            if delay > FAILURE_BACKOFF_BASE {
                warn!(
                    keyspace,
                    attempts = failure.attempts,
                    backoff_secs = delay.as_secs_f64(),
                    "phase=reconcile.backoff delaying retry after failed action"
                );
            }
        }
    }

    /// The earliest retry still in the future. A retry already due but not run
    /// (held back by the storage budget) is left to the next manifest poll, so
    /// the loop does not spin on a past deadline.
    fn next_retry(&self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        self.failures
            .values()
            .map(|failure| failure.retry_at)
            .filter(|retry_at| *retry_at > now)
            .min()
    }

    fn waiting_on_failed_loads(&self) -> bool {
        self.failures
            .values()
            .any(|failure| failure.last_failed_at - failure.first_failed_at < self.startup_wait)
    }
}

impl LoadFailure {
    fn hold(&self) -> HoldReason {
        HoldReason::FailedToLoad {
            attempts: self.attempts,
            error: self.error.clone(),
        }
    }
}

fn target_version(action: &KeyspaceAction) -> Option<&str> {
    match action {
        KeyspaceAction::Add { files, .. } | KeyspaceAction::Update { files, .. } => {
            Some(files.version.as_str())
        }
        KeyspaceAction::Remove { .. } => None,
    }
}

/// Background task that executes actions one at a time, re-reconciling after each.
async fn run_execution_loop(
    coordinator: Arc<Coordinator>,
    mut manifest_rx: watch::Receiver<ManifestSnapshot>,
    mut shutdown_rx: watch::Receiver<bool>,
    initial_fetch_failed: bool,
) {
    let mut reconciler = Reconciler::with_config(coordinator.reconciler_config.clone());
    let mut load_failures =
        LoadFailures::new(coordinator.reconciler_config.startup_failed_load_wait);
    let mut initial_reconcile_complete = false;
    let mut reported_over_allowance = None;
    if coordinator.reconciler_config.startup_ignore_missing_limit {
        warn!(
            "startup_ignore_missing_limit is on: this pod becomes ready without every keyspace it cannot load, however many. Turn it off once they load."
        );
    }
    // Suppress the first empty-manifest WARN when the initial fetch already
    // logged an ERROR — avoids duplicating the same problem twice in <1s.
    let mut suppress_first_empty_warn = initial_fetch_failed;

    debug!("Execution loop started");

    // One-time startup verification against the first successful listing,
    // before anything reconciles from it: check existing store files, remove
    // orphans, corrupt files, and staging leftovers so reconciliation starts
    // from a known-good state. It waits for that listing rather than running
    // on the initial fetch only, so a failed initial fetch cannot skip it. See
    // docs/specs/keyspace-store-manager.md#startup-store-verification.
    let mut stores_verified = false;

    loop {
        // A non-retryable access worker failure (dead/stuck worker) permanently
        // halts the coordinator. No further reconciliation can complete
        // because we cannot safely refresh all workers. Exit the loop;
        // the process stays up so operators can diagnose via metrics and
        // health endpoints.
        if coordinator.is_access_halted() {
            error!("Access refresh halted — reconciliation loop exiting permanently");
            return;
        }

        // Flush query flags → timestamps before reconciliation checks
        // `was_queried_within`. This moves SystemTime::now() off the
        // per-command hot path into this periodic background loop.
        {
            let stores = coordinator.stores.load();
            for store in stores.values() {
                store.flush_query_flag();
            }
        }

        let mut startup_ready = false;
        let mut next_retry = None;

        // Process until caught up with current target
        // NOTE: We process FIRST, then wait for changes. This avoids a race condition
        // where manifests sent before we call changed() would be missed.
        loop {
            // Check shutdown between actions
            if *shutdown_rx.borrow() {
                info!("Execution loop exiting due to shutdown");
                return;
            }

            // Get latest manifests and stores. Capture the snapshot's
            // `fetch_generation` so a later zero-action plan can be tested
            // for staleness against the most recent fetch attempt.
            let snapshot = manifest_rx.borrow_and_update().clone();
            // A listing whose manifests all fail to parse is still a listing,
            // not a failed fetch: verify against it like any other, so no store
            // directory survives the restart unverified.
            let listed_any = !snapshot.manifests.is_empty() || !snapshot.invalid.is_empty();
            if !stores_verified && listed_any {
                if let Err(e) = verify_stores_on_startup(
                    &coordinator.config.data_dir,
                    &snapshot.manifests,
                    coordinator.reconciler_config.local_shard_id,
                    coordinator.reconciler_config.shard_count,
                )
                .await
                {
                    error!("Fatal: startup store verification failed: {e}");
                    // Cannot safely serve — exit the execution loop. Startup will
                    // remain blocked (initial_reconcile_notify is never fired).
                    return;
                }
                stores_verified = true;
            }
            let fetch_generation = snapshot.fetch_generation;
            let stores = coordinator.stores_snapshot();

            let storage_capacity = coordinator.config.storage_capacity;

            // One instant for both deferral and wake-up: a retry deferred as not
            // yet due must still be scheduled even if it comes due mid-pass.
            let planned_at = tokio::time::Instant::now();
            reconciler.defer_loads(load_failures.not_yet_due(planned_at));
            let listed_at = snapshot.listed_at.unwrap_or_else(std::time::Instant::now);
            reconciler.note_last_listed(Arc::clone(&snapshot.last_listed));
            let result = reconciler.reconcile_at(
                &snapshot.manifests,
                &snapshot.invalid,
                &stores,
                storage_capacity,
                listed_at,
            );

            let mut plan = match result {
                ReconciliationResult::Accepted(plan) => plan,
                ReconciliationResult::Rejected(rejection) => {
                    if matches!(rejection, ManifestRejection::EmptyManifest) {
                        if suppress_first_empty_warn {
                            // Already reported as an ERROR during initial fetch.
                            suppress_first_empty_warn = false;
                        } else if stores.is_empty() {
                            warn!(
                                manifest_path = %coordinator.config.manifest_path,
                                "No keyspace manifests found at the configured manifest path. \
                                 Initial reconciliation is still pending; startup remains blocked."
                            );
                        } else {
                            warn!(
                                manifest_path = %coordinator.config.manifest_path,
                                "No keyspace manifests found in latest poll; \
                                 keeping current data and waiting for the next poll."
                            );
                        }
                    } else {
                        warn!("Manifest rejected: {}", rejection);
                    }
                    if reconciler.should_alert() {
                        if matches!(rejection, ManifestRejection::EmptyManifest) {
                            error!(
                                manifest_path = %coordinator.config.manifest_path,
                                consecutive_rejections = reconciler.consecutive_rejections(),
                                "ALERT: No keyspace manifests found for {} consecutive polls. \
                                 Check that the manifest path is correct and that storage \
                                 credentials allow listing the path.",
                                reconciler.consecutive_rejections()
                            );
                        } else {
                            error!(
                                "ALERT: {} consecutive manifest rejections",
                                reconciler.consecutive_rejections()
                            );
                        }
                    }
                    break; // Wait for next manifest change
                }
            };

            let targets: HashMap<&str, &str> = snapshot
                .manifests
                .iter()
                .map(|m| (m.keyspace.as_str(), m.version.as_str()))
                .collect();
            load_failures.defer(&mut plan, &targets);
            coordinator.record_held_back(&plan.held);

            if !plan.has_actions() {
                next_retry = load_failures.next_retry(planned_at);
                if !initial_reconcile_complete {
                    let current: HashSet<&str> = snapshot
                        .manifests
                        .iter()
                        .map(|m| m.keyspace.as_str())
                        .chain(snapshot.invalid.iter().map(|i| i.keyspace.as_str()))
                        .collect();
                    let loaded = current
                        .iter()
                        .filter(|keyspace| stores.contains_key(**keyspace))
                        .count();
                    let missing = current.len() - loaded;
                    let allowed =
                        startup_missing_allowance(&coordinator.reconciler_config, current.len());
                    let waiting = load_failures.waiting_on_failed_loads();
                    // A retry can re-plan an old snapshot after a newer fetch
                    // failed; startup opens only on the latest successful one.
                    startup_ready = !waiting
                        && loaded > 0
                        && missing <= allowed
                        && coordinator.fetch_is_current(fetch_generation);
                    let over_allowance = (!waiting && missing > allowed).then_some(missing);
                    if over_allowance.is_some() && over_allowance != reported_over_allowance {
                        warn!(
                            missing,
                            allowed,
                            loaded,
                            "Startup blocked: more keyspaces cannot be served than a cold pod may start without"
                        );
                    }
                    reported_over_allowance = over_allowance;
                }
                coordinator.mark_progressed_if_fetch_consistent(fetch_generation);
                if plan.held.is_empty() {
                    // Reset the up-to-date gauge only if the snapshot we just
                    // reconciled against is still the most recent completed
                    // fetch. If a later fetch has begun (success or failure),
                    // the manifests we just reconciled against may be stale and
                    // the gauge must keep growing. See coordinator spec,
                    // Observability → Time since up to date.
                    coordinator.mark_up_to_date_if_fetch_consistent(fetch_generation);
                }
                debug!(
                    held = plan.held.len(),
                    "No actions to apply, waiting for manifest changes"
                );
                break; // Caught up - wait for next manifest change
            }

            let phase = if !initial_reconcile_complete {
                Phase::Startup
            } else {
                Phase::SteadyState
            };

            let outcome = coordinator.execute_plan(&plan, phase).await;

            // A failed fan-out halts the coordinator. Stop here: another pass
            // could find nothing left to do and open startup with workers
            // never told about the stores this plan installed.
            if outcome.fan_out_failed {
                error!("Access refresh halted — reconciliation loop exiting permanently");
                return;
            }
            load_failures.record(&plan.actions, &outcome, tokio::time::Instant::now());

            // Loop continues — will re-reconcile with updated stores. This
            // naturally handles new targets that appeared while we were
            // executing and surfaces any residual work from failed actions.
        }

        // Mark startup complete once the startup gate opens.
        if !initial_reconcile_complete && startup_ready {
            initial_reconcile_complete = true;
            let held = coordinator.held_back_keyspaces();
            if held.is_empty() {
                info!(
                    "Initial reconciliation successful for all discovered keyspaces, switching to steady-state download concurrency"
                );
            } else {
                warn!(
                    held = ?held,
                    "Initial reconciliation complete with held-back keyspaces, which keep retrying; switching to steady-state download concurrency"
                );
            }
            coordinator.mark_initial_reconcile_complete();
        }

        // Wait for new manifests, a due retry, or shutdown before processing again
        tokio::select! {
            result = manifest_rx.changed() => {
                if result.is_err() {
                    // Channel closed
                    info!("Manifest channel closed, execution loop exiting");
                    return;
                }
            }
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Execution loop received shutdown signal");
                    return;
                }
            }
            () = tokio::time::sleep_until(
                next_retry.unwrap_or_else(tokio::time::Instant::now),
            ), if next_retry.is_some() => {}
        }
    }
}

/// Order in which to start a plan's actions, as indices into `actions`.
///
/// Removes start first, at any concurrency. They carry no download and finish
/// at once, so they take a start slot only briefly; and starting them first
/// keeps the gap between planning a removal and cutting it over to almost
/// nothing, so it is decided on the listing it was planned from instead of
/// waiting behind downloads while newer listings arrive. When more than one
/// action runs concurrently, download-bearing actions (adds/updates) then
/// start in a seeded-random order.
///
/// Startup batches previously started largest-first (an LPT schedule).
/// Under the global range budget that clustering is a liability rather than
/// an optimization: the first wave is *all* large keyspaces competing for
/// the same budget, so nothing completes for a long stretch — no banked
/// progress across a mid-hydration restart, and completion-driven work
/// (engine opens, cleanup) bunches at the end. Shuffling mixes sizes, so
/// completions land steadily from early in hydration while total time stays
/// bandwidth-bound either way; and with the action bound admitting most of
/// a typical batch in the first wave, the odds of a large keyspace
/// stranded alone at the tail stay small.
///
/// With concurrency 1 the start order of downloads cannot affect makespan
/// (actions run one at a time), so their natural plan order is preserved.
///
/// Deterministic in `seed` so tests can pin an order; production passes
/// per-call entropy ([`plan_order_seed`]).
fn plan_start_order(actions: &[KeyspaceAction], concurrency: usize, seed: u64) -> Vec<usize> {
    let is_remove = |idx: &usize| matches!(actions[*idx], KeyspaceAction::Remove { .. });
    let (mut order, mut downloads): (Vec<usize>, Vec<usize>) =
        (0..actions.len()).partition(is_remove);
    if concurrency > 1 {
        // Fisher–Yates over the downloads, driven by splitmix64. The modulo
        // has negligible bias at plan sizes (hundreds of actions vs a 64-bit
        // draw) and keeps the shuffle dependency-free.
        let mut state = seed;
        for i in (1..downloads.len()).rev() {
            let j = (splitmix64(&mut state) % (i as u64 + 1)) as usize;
            downloads.swap(i, j);
        }
    }
    order.append(&mut downloads);
    order
}

/// Per-call entropy for [`plan_start_order`] — a random `u64` drawn from
/// the standard library's randomly-seeded hasher, avoiding a dedicated RNG
/// dependency for a scheduling shuffle.
fn plan_order_seed() -> u64 {
    use std::hash::{BuildHasher, RandomState};
    RandomState::new().hash_one(0u64)
}

/// splitmix64 step — small, seedable PRNG for the start-order shuffle.
fn splitmix64(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Auto-size the block cache budget from the cgroup memory limit (50%).
///
/// Returns `None` if no cgroup memory limit is detected.
fn resolve_default_cache_budget() -> Option<u64> {
    use crate::cgroup::read_cgroup_value;
    use std::path::Path;

    // Try cgroup v2 first, then v1.
    let limit: u64 = read_cgroup_value(Path::new("/sys/fs/cgroup/memory.max"))
        .or_else(|| read_cgroup_value(Path::new("/sys/fs/cgroup/memory/memory.limit_in_bytes")))?;

    // Ignore unreasonably large limits (indicates no real cap).
    if limit > 1 << 62 {
        return None;
    }

    Some(limit / 2)
}

#[cfg(test)]
mod tests;
