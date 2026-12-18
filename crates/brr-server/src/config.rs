//! Server configuration.
//!
//! All TOML parsing is consolidated here. Downstream crates (`brr-storage`,
//! `brr-metrics`) receive plain config structs with no serde dependency.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::num::{NonZeroU32, NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::topology::TopologyConfig;

/// Default number of slot groups used by runtime topology and manifests.
pub const DEFAULT_NUM_SLOT_GROUPS: u32 = 64;

const DEFAULT_DOWNLOAD_CONCURRENCY: usize = 32;
const DEFAULT_DOWNLOAD_CONCURRENCY_STEADY_STATE: usize = 4;
// 32 MiB ranges (up from 16) halve the GET count per file, cutting per-request
// overhead and the mid-stream resume retries that dominate fanout reloads.
const DEFAULT_DOWNLOAD_RANGE_SIZE_BYTES: u64 = 32 * 1024 * 1024;
// Fanout 16 (up from 8) parallelizes files up to ~512 MiB (16 × 32 MiB) so
// multi-hundred-MiB long-pole files stop serializing on a few connections.
const DEFAULT_DOWNLOAD_INTRA_FILE_FANOUT: usize = 16;
// Global ceiling on in-flight byte ranges across all keyspaces. Per-keyspace
// ceilings multiply by the number of concurrently-reconciling keyspaces, and
// past the point where per-stream throughput drops below
// range_size / s3_request_timeout every stream times out and refetches —
// saturating the NIC with bytes that get discarded. 256 ranges keep each
// stream at several MB/s on a 12.5 Gbps NIC while needing only ~72 MB/s
// aggregate to outrun the default 120s request timeout.
const DEFAULT_DOWNLOAD_GLOBAL_RANGE_CONCURRENCY: usize = 256;
// Ceiling on concurrent download verification hashes across all keyspaces.
// 0 = derive from the pod's effective CPU core count at startup. Hashing is
// CPU-bound, so the ceiling tracks cores rather than download tuning.
const DEFAULT_DOWNLOAD_VERIFY_CONCURRENCY: usize = 0;

// ============================================================================
// Public config types
// ============================================================================

/// Server configuration loaded from a TOML file.
///
/// Deserialization goes through the private [`ConfigToml`] proxy, which holds
/// serde-annotated TOML types. The `TryFrom<ConfigToml>` impl validates cross-section
/// constraints and converts `StorageToml` → `brr_storage::StorageConfig`;
/// everything else is already the right type.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "ConfigToml")]
pub struct Config {
    /// RESP protocol server configuration.
    pub server: ServerConfig,

    /// HTTP status server configuration.
    pub status: StatusConfig,

    /// Storage configuration (manifest, paths, cache).
    storage: brr_storage::StorageConfig,

    /// Reconciler safety settings.
    reconciler: brr_storage::ReconcilerConfig,

    /// Metrics configuration.
    pub metrics: MetricsConfig,

    /// Optional `[node]` overrides.
    pub node: NodeConfig,

    /// `[threading]` overrides for process-wide CPU layout.
    pub threading: ThreadingConfig,

    /// Shard ID for this server.
    ///
    /// Used to identify this server in the cluster. Reserved for future
    /// shard-aware routing.
    pub shard_id: u32,

    /// Slot range this server is responsible for: [start, end] inclusive.
    ///
    /// Reserved for future shard-aware routing.
    pub slot_range: Option<[u16; 2]>,

    /// Static topology configuration for multi-shard clusters.
    ///
    /// When absent, defaults to a single-shard topology using the server's
    /// bind address.
    pub topology: Option<TopologyConfig>,

    /// Effective runtime slot-group count after config loading.
    ///
    /// This is resolved exactly once while loading the TOML config so
    /// downstream code does not need to re-apply defaults.
    num_slot_groups: u32,
}

/// RESP protocol server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServerConfig {
    /// Bind address (e.g., "0.0.0.0:6379").
    #[serde(default = "default_server_bind")]
    pub bind: SocketAddr,

    /// Maximum number of concurrent client connections.
    ///
    /// Enforced in the accept loop via a [`tokio::sync::Semaphore`].
    /// New connections block until an existing one closes.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,

    /// Place each accepted connection on the least-loaded data-plane thread.
    ///
    /// Every uring thread owns a `SO_REUSEPORT` listener, so the kernel picks
    /// the accepting thread by hashing the connection 4-tuple and never
    /// rebalances afterwards; with long-lived clients the hash's ±8% per-thread
    /// noise is frozen in until they reconnect. When enabled (the default) the
    /// accepting thread hands a new connection to the thread with the fewest
    /// live connections, keeping per-thread counts within one of each other.
    /// Disable to fall back to kernel placement; `BRR_ACCEPT_BALANCING=0`
    /// overrides at startup.
    #[serde(default = "default_accept_balancing")]
    pub accept_balancing: bool,

    /// Yield to the executor between command chunks of a resident batch.
    ///
    /// By default a page-cache-resident pipeline batch executes every
    /// 16-command chunk without returning `Pending`, so the data-plane thread
    /// runs the whole batch before any other connection on that thread gets a
    /// turn. When enabled, the connection task yields to the executor once
    /// `chunk_yield_budget` commands have executed since it last suspended.
    /// A command or back-pressure flush that suspends resets the budget, and
    /// the final chunk flushes without an extra yield. Reply order is
    /// unchanged. Off by default; `BRR_CHUNK_YIELD=1`/`0` overrides at
    /// startup. See `docs/development/chunk-yield.md`.
    #[serde(default)]
    pub chunk_yield: bool,

    /// Commands executed since the task last suspended before it yields at
    /// the next chunk boundary. Only meaningful when `chunk_yield` is true.
    ///
    /// Yielding happens only between 16-command chunks, so a budget below 16
    /// still yields at most once per chunk. Defaults to 16 (one chunk).
    /// `BRR_CHUNK_YIELD_BUDGET` overrides at startup.
    #[serde(default = "default_chunk_yield_budget")]
    pub chunk_yield_budget: NonZeroUsize,

    /// compio executor event interval for the io_uring data-plane threads:
    /// the number of task polls per executor tick before the runtime services
    /// I/O completions.
    ///
    /// Unset (the default) keeps compio's default of 61. Smaller values return
    /// to the driver more often, which bounds how long a burst of ready tasks
    /// can starve I/O but raises `io_uring_enter` syscall overhead; values
    /// below 8 have measured as a regression at every load level. Applies on
    /// every io_uring setup-flag fallback path. `BRR_URING_EVENT_INTERVAL`
    /// overrides at startup.
    #[serde(default)]
    pub uring_event_interval: Option<NonZeroU32>,

    /// Delay between failing the readiness probe and stopping new accepts.
    ///
    /// On SIGTERM the server first transitions to `Propagating` so `/startup`
    /// returns 503 and Kubernetes removes the pod from Service endpoints. The
    /// data plane keeps accepting connections during this window so already
    /// in-flight TCP handshakes still succeed. Once the propagation delay
    /// elapses, the server transitions to `Draining` and stops accepting.
    /// Defaults to 5 s, matching typical kube-proxy reaction time.
    #[serde(default = "default_propagation_delay_secs")]
    pub propagation_delay_secs: u64,

    /// Maximum time to wait for existing connections after `Draining` begins.
    ///
    /// New client connections are refused once `Draining` begins, but existing
    /// connections remain usable until the client closes them or this budget
    /// expires. After the timeout, the server transitions to `ForceClose` and
    /// proceeds with shutdown. Should fit inside the Kubernetes
    /// `terminationGracePeriodSeconds` (default 30 s) with room for
    /// propagation, coordinator stop, and storage close.
    #[serde(default = "default_drain_timeout_secs")]
    pub drain_timeout_secs: u64,

    #[serde(default = "default_stall_watch_threshold_ms")]
    pub stall_watch_threshold_ms: u64,

    /// Per-connection safety limits.
    ///
    /// See the [module-level safety docs](crate::resp_protocol_server) for
    /// the threat model these limits defend against.
    #[serde(flatten, default)]
    pub connection_limits: ConnectionLimits,
}

/// Per-connection safety limits.
///
/// These limits protect against misbehaving or adversarial clients.
/// See [`crate::resp_protocol_server`] module docs for the full threat model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionLimits {
    /// Maximum time to wait for a write to complete (seconds).
    ///
    /// Defends against slow readers: if the client's TCP receive window stays
    /// full for longer than this, the connection is dropped.
    #[serde(default = "default_write_timeout_secs")]
    pub write_timeout_secs: u64,

    /// Maximum time to wait for a new command after the last successful read
    /// (seconds).
    ///
    /// Defends against idle / half-open connections that consume a task and
    /// socket without doing useful work. Set to 0 to disable (the default),
    /// matching Valkey/DragonflyDB behavior where long-lived idle connections
    /// from connection pools are expected.
    #[serde(default = "default_read_timeout_secs")]
    pub read_timeout_secs: u64,

    /// Maximum number of pipelined commands processed per write cycle.
    ///
    /// Limits how many commands are parsed and executed before checking the
    /// output buffer and potentially flushing to the client.  This bounds
    /// per-batch CPU and memory usage, and works together with
    /// `client_output_buffer_limit` to apply back-pressure to fast
    /// producers.
    #[serde(default = "default_max_pipeline_depth")]
    pub max_pipeline_depth: usize,

    /// Maximum size of the per-client response buffer in bytes before a
    /// flush is forced.
    ///
    /// When the serialized response data waiting to be written exceeds this
    /// limit, the server flushes it to the client (using
    /// `client_stall_timeout_secs`) before processing more commands.  This
    /// prevents unbounded memory growth when a client sends many commands
    /// but reads slowly.
    #[serde(default = "default_client_output_buffer_limit")]
    pub client_output_buffer_limit: usize,

    /// Timeout in seconds for flushing to a stalled client.
    ///
    /// When the output buffer hits `client_output_buffer_limit` and the
    /// server needs to flush before processing more commands, this shorter
    /// timeout is used instead of `write_timeout_secs`.  If the client
    /// hasn't drained enough of its TCP receive window within this period,
    /// the connection is dropped so the server can reclaim resources.
    #[serde(default = "default_client_stall_timeout_secs")]
    pub client_stall_timeout_secs: u64,

    /// TCP keepalive interval (seconds).
    ///
    /// Defends against dead peers: a remote host that crashes without closing
    /// the connection leaves a half-open socket. The OS sends probes at this
    /// interval and reaps the connection if the peer doesn't respond. Matches
    /// Valkey's default of 300 s.
    #[serde(default = "default_keepalive_secs")]
    pub keepalive_secs: u64,

    /// Maximum per-client read buffer size in bytes.
    ///
    /// If a client sends more data than this without completing a parseable
    /// RESP command (e.g., a giant partial bulk string), the connection is
    /// dropped. This prevents a single client from consuming unbounded memory.
    /// Well-behaved clients are unaffected because completed commands are
    /// drained from the buffer each iteration. Keep this above the 16 KiB
    /// socket read size, or a single full read of legitimate pipelined
    /// commands could trip it.
    #[serde(default = "default_max_read_buffer_size")]
    pub max_read_buffer_size: usize,

    /// Maximum concurrent block reads per uring thread.
    ///
    /// Bounds the total in-flight read buffer memory across all connections
    /// on a single thread: `permits × max_block_size` (e.g. 128 × 64 KiB =
    /// 8 MiB). The default is high enough that normal workloads should never
    /// hit it; it acts as a safety net against pathological bursts where many
    /// connections pipeline reads simultaneously.
    ///
    /// Also serves as a disk queue-depth knob — beyond ~128 concurrent reads
    /// on a single NVMe device, additional submissions just add queuing delay.
    #[serde(default = "default_max_concurrent_reads_per_thread")]
    pub max_concurrent_reads_per_thread: usize,

    /// Enable io_uring zero-copy send (`SEND_ZC`) for large response flushes.
    ///
    /// When enabled, response flushes at or above `zerocopy_flush_threshold`
    /// are sent directly from the response `Bytes` pages, skipping the copy
    /// into the kernel socket send buffer. The small-response hot path
    /// (GET/PING) always stays on an ordinary vectored write.
    ///
    /// Off by default. A zero-copy send must hold the pages until the kernel's
    /// buffer-release notification, which for TCP fires only once the peer
    /// has ACKed the data. The connection task awaits that release before it
    /// can read the next pipeline batch, so every zero-copy flush adds a
    /// network round trip of head-of-line blocking to that client. The saved
    /// copy does not pay for that on our payload sizes. Opt in per deployment
    /// when measurements show otherwise.
    #[serde(default = "default_zerocopy_enabled")]
    pub zerocopy_enabled: bool,

    /// Response size (bytes) at or above which a flush uses zero-copy send,
    /// when `zerocopy_enabled` is true.
    ///
    /// Zero-copy costs an extra buffer-release completion per send, so it only
    /// pays off above a size where the avoided copy dominates; below this an
    /// ordinary `writev` that copies a few hundred bytes is cheaper. Has no
    /// effect when `zerocopy_enabled` is false.
    #[serde(default = "default_zerocopy_flush_threshold")]
    pub zerocopy_flush_threshold: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: default_server_bind(),
            max_connections: default_max_connections(),
            accept_balancing: default_accept_balancing(),
            chunk_yield: false,
            chunk_yield_budget: default_chunk_yield_budget(),
            uring_event_interval: None,
            propagation_delay_secs: default_propagation_delay_secs(),
            drain_timeout_secs: default_drain_timeout_secs(),
            stall_watch_threshold_ms: default_stall_watch_threshold_ms(),
            connection_limits: ConnectionLimits::default(),
        }
    }
}

impl Default for ConnectionLimits {
    fn default() -> Self {
        Self {
            write_timeout_secs: default_write_timeout_secs(),
            read_timeout_secs: default_read_timeout_secs(),
            max_pipeline_depth: default_max_pipeline_depth(),
            client_output_buffer_limit: default_client_output_buffer_limit(),
            client_stall_timeout_secs: default_client_stall_timeout_secs(),
            keepalive_secs: default_keepalive_secs(),
            max_read_buffer_size: default_max_read_buffer_size(),
            max_concurrent_reads_per_thread: default_max_concurrent_reads_per_thread(),
            zerocopy_enabled: default_zerocopy_enabled(),
            zerocopy_flush_threshold: default_zerocopy_flush_threshold(),
        }
    }
}

/// Optional `[node]` overrides for self identity.
///
/// In production (Kubernetes), the pod name comes from the `BRR_POD_NAME`
/// downward API env var. This struct lets tests and non-K8s deployments
/// override that resolution with an explicit hostname.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NodeConfig {
    /// Explicit hostname override. When set, this wins over `BRR_POD_NAME`.
    #[serde(default)]
    pub hostname: Option<String>,

    /// Availability zone, set from the `TOPOLOGY_ZONE` env var at startup
    /// (see [`crate::startup`]). Env-only: not configurable via TOML.
    #[serde(skip)]
    pub availability_zone: Option<String>,
}

/// `[threading]` section: process-wide CPU layout knobs.
///
/// Resolved before the Tokio runtime is built, so changes here only take
/// effect on the next process start.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ThreadingConfig {
    /// Pin one data-plane thread per available CPU and reserve the last CPU
    /// for background / control-plane work. Equivalent to `BRR_PIN_CPUS=1`.
    ///
    /// Has no effect when `BRR_NUM_THREADS` is set, which always disables
    /// pinning.
    #[serde(default)]
    pub pin_cpus: bool,
}

/// HTTP status server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusConfig {
    /// Bind address (e.g., "0.0.0.0:8080").
    #[serde(default = "default_status_bind")]
    pub bind: SocketAddr,
}

impl Default for StatusConfig {
    fn default() -> Self {
        Self {
            bind: default_status_bind(),
        }
    }
}

// ============================================================================
// Metrics configuration (owned by brr-server, not brr-metrics)
// ============================================================================

/// Metrics configuration (deserialized from TOML `[metrics]` section).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricsConfig {
    /// Enable metrics collection and the `/metrics` HTTP endpoint.
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,

    /// Global tags applied to all metrics (e.g. `{ cluster = "shared-default" }`).
    #[serde(default)]
    pub global_tags: HashMap<String, String>,

    /// Prometheus exporter config. Enabled by default.
    #[serde(default)]
    pub prometheus: PrometheusConfig,

    /// DogStatsD exporter config. Disabled unless section is present.
    #[serde(default)]
    pub dogstatsd: Option<DogstatsdConfig>,

    /// Backward compat: silently ignore old `[metrics.exporter]` section.
    #[serde(default, skip_serializing)]
    #[allow(dead_code)]
    exporter: Option<serde::de::IgnoredAny>,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            global_tags: HashMap::new(),
            prometheus: PrometheusConfig::default(),
            dogstatsd: None,
            exporter: None,
        }
    }
}

/// Downward-API env var carrying the pod UID for DogStatsD origin detection.
pub const DD_ENTITY_ID_ENV: &str = "DD_ENTITY_ID";

impl MetricsConfig {
    /// Convert to the backend-agnostic init config for [`brr_metrics::init`].
    pub fn to_init(&self) -> brr_metrics::MetricsInit {
        let global_tags: Vec<(String, String)> = self
            .global_tags
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        let entity_id = std::env::var(DD_ENTITY_ID_ENV)
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());

        let dogstatsd = self.dogstatsd.as_ref().map(|d| brr_metrics::DogstatsdInit {
            address: d.address.clone(),
            prefix: d.prefix.clone(),
            entity_id,
        });

        brr_metrics::MetricsInit {
            prometheus: self.enabled && self.prometheus.enabled,
            dogstatsd: if self.enabled { dogstatsd } else { None },
            global_tags,
        }
    }
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_true() -> bool {
    true
}

/// Prometheus exporter configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrometheusConfig {
    /// Whether the Prometheus exporter is enabled. Defaults to `true`.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

fn default_dogstatsd_address() -> String {
    "127.0.0.1:8125".to_owned()
}

/// DogStatsD exporter configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DogstatsdConfig {
    /// UDP address of the Datadog agent. Defaults to `127.0.0.1:8125`.
    #[serde(default = "default_dogstatsd_address")]
    pub address: String,

    /// Optional metric name prefix (e.g. `"brr"`).
    #[serde(default)]
    pub prefix: Option<String>,
}

// ============================================================================
// TOML proxy types (private)
// ============================================================================

/// Serde proxy for the `[storage]` TOML section.
///
/// Owns serde defaults + annotations. Converted to the plain
/// `brr_storage::StorageConfig` via the `From` impl.
#[derive(Debug, Clone, Deserialize)]
struct StorageToml {
    manifest_path: String,

    #[serde(default = "default_data_dir")]
    data_dir: PathBuf,

    #[serde(default)]
    metadata_path: Option<PathBuf>,

    #[serde(default = "default_poll_interval")]
    poll_interval_secs: u64,

    #[serde(default)]
    progressive_activation_steady_state: bool,

    #[serde(default)]
    activation_interval_steady_state_ms: Option<u64>,

    #[serde(default = "default_download_concurrency")]
    download_concurrency: usize,

    #[serde(default = "default_download_concurrency_steady_state")]
    download_concurrency_steady_state: usize,

    #[serde(default = "default_download_range_size_bytes")]
    download_range_size_bytes: NonZeroU64,

    #[serde(default = "default_download_intra_file_fanout")]
    download_intra_file_fanout: usize,

    #[serde(default)]
    download_intra_file_fanout_steady_state: Option<usize>,

    #[serde(default = "default_download_global_range_concurrency")]
    download_global_range_concurrency: usize,

    #[serde(default = "default_download_verify_concurrency")]
    download_verify_concurrency: usize,

    #[serde(default = "default_s3_max_retries")]
    s3_max_retries: usize,

    #[serde(default = "default_s3_retry_timeout_secs")]
    s3_retry_timeout_secs: u64,

    #[serde(default = "default_s3_pool_idle_timeout_secs")]
    s3_pool_idle_timeout_secs: u64,

    #[serde(default = "default_s3_request_timeout_secs")]
    s3_request_timeout_secs: u64,

    #[serde(default = "default_s3_virtual_hosted_style")]
    s3_virtual_hosted_style: bool,

    /// Enable the mmap page-cache fast path for buffered reads.
    /// When true and `O_DIRECT` is not active, reads optimistically serve
    /// page-cache-resident blocks via mmap after checking residency. There
    /// is a known race between the residency check and the memcpy that
    /// makes it possible for a major page fault to temporarily stall the
    /// event loop on a disk read; monitor major page faults when enabled.
    /// Defaults to true.
    #[serde(default = "default_true")]
    enable_mmap: bool,

    /// Open SST files with `O_DIRECT` and bypass the page cache.
    /// When true, `enable_mmap` is silently ignored at open time
    /// because mmap requires buffered I/O.
    #[serde(default)]
    direct_io: bool,

    /// Warm the page cache for a newly-activated keyspace version after
    /// garbage collection deletes the previous one. Defaults to true.
    /// Bounded by the page-cache residency GC just released, so it refills
    /// the freed hole rather than growing occupancy, and skipped entirely
    /// for keyspaces that are not actively queried or that serve with
    /// `direct_io`.
    #[serde(default = "default_warm_after_gc")]
    warm_after_gc: bool,

    /// Global byte-rate ceiling for the post-GC warm pass. Accepted as a
    /// plain integer or a Kubernetes-style quantity string. Defaults to
    /// 200Mi. Pacing keeps page reclaim in the background instead of
    /// pushing allocating threads into direct reclaim.
    #[serde(
        default = "default_warm_rate_bytes_per_sec",
        deserialize_with = "deserialize_warm_rate_bytes_per_sec"
    )]
    warm_rate_bytes_per_sec: NonZeroU64,

    /// Verify per-block SST checksums on every read.
    /// Defaults to true. Computing checksums on each block contributes a
    /// significant fraction of CPU and can reduce throughput in CPU-bound
    /// scenarios by ~10%, but is the safest option. Set to false only in
    /// trusted benchmark setups that pre-stage their own data.
    #[serde(default = "default_verify_checksums")]
    verify_checksums: bool,

    /// Load SST bloom filters at open and probe them on point lookups.
    /// Defaults to true. When false, stores open without filter blocks
    /// (zero bloom memory overhead) and absent-key lookups pay a
    /// data-block read. Worth disabling only for workloads that query
    /// almost exclusively present keys.
    #[serde(default = "default_use_bloom_filters")]
    use_bloom_filters: bool,

    /// Probe the bloom filter before the in-memory block sources (block
    /// cache, resident mmap) instead of only before the disk read.
    /// Defaults to false (probe only guards the disk read). When true, a
    /// bloom negative skips the block-cache lookup and the residency-probe
    /// syscall entirely, at the cost of one probe on every lookup — a win
    /// for keyspaces where a meaningful share of lookups are for absent
    /// keys. No effect when `use_bloom_filters` is false.
    #[serde(default)]
    bloom_filters_first: bool,

    /// Storage budget for `data_dir`, accepted as a Kubernetes-style
    /// quantity string (e.g. `"100Gi"`, `"500M"`, `"1073741824"`). When
    /// set, any manifest whose peak on-disk footprint would exceed this
    /// budget is rejected.
    #[serde(default, deserialize_with = "deserialize_storage_capacity")]
    storage_capacity: Option<u64>,

    /// Maximum permitted user key size in bytes. Accepted as a plain
    /// integer or a Kubernetes-style quantity string (e.g. `"1Mi"`,
    /// `"8Ki"`). Enforced at read time on every SST data-block entry
    /// walked while serving a request; oversize entries fail the
    /// request with a corruption-class error. Defaults to 1 MiB.
    #[serde(
        default = "default_max_user_key_size",
        deserialize_with = "deserialize_max_user_key_size"
    )]
    max_user_key_size: usize,

    /// Maximum permitted value size in bytes. Accepted as a plain
    /// integer or a Kubernetes-style quantity string. Enforced at read
    /// time alongside `max_user_key_size`. Defaults to 1 MiB.
    #[serde(
        default = "default_max_value_size",
        deserialize_with = "deserialize_max_value_size"
    )]
    max_value_size: usize,
}

fn default_warm_after_gc() -> bool {
    true
}

fn default_warm_rate_bytes_per_sec() -> NonZeroU64 {
    NonZeroU64::new(200 * 1024 * 1024).expect("200 MiB is nonzero")
}

fn deserialize_warm_rate_bytes_per_sec<'de, D>(d: D) -> Result<NonZeroU64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let bytes = deserialize_byte_size(d, "warm_rate_bytes_per_sec")?;
    NonZeroU64::new(bytes as u64)
        .ok_or_else(|| D::Error::custom("warm_rate_bytes_per_sec must be greater than zero"))
}

fn default_max_user_key_size() -> usize {
    brr_storage::EntrySizeLimits::DEFAULT_USER_KEY_SIZE
}

fn default_max_value_size() -> usize {
    brr_storage::EntrySizeLimits::DEFAULT_VALUE_SIZE
}

fn deserialize_max_user_key_size<'de, D>(d: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_byte_size(d, "max_user_key_size")
}

fn deserialize_max_value_size<'de, D>(d: D) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    deserialize_byte_size(d, "max_value_size")
}

fn deserialize_byte_size<'de, D>(d: D, field: &'static str) -> Result<usize, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    #[derive(serde::Deserialize)]
    #[serde(untagged)]
    enum Repr {
        Int(u64),
        Str(String),
    }
    let bytes = match Repr::deserialize(d)? {
        Repr::Int(n) => n,
        Repr::Str(s) => parse_k8s_quantity(&s, field).map_err(D::Error::custom)?,
    };
    usize::try_from(bytes).map_err(|_| D::Error::custom(format!("{field} does not fit in usize")))
}

fn deserialize_storage_capacity<'de, D>(d: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::de::Error;
    let Some(raw): Option<String> = Option::deserialize(d)? else {
        return Ok(None);
    };
    let bytes = parse_k8s_quantity(&raw, "storage_capacity").map_err(D::Error::custom)?;
    Ok(Some(bytes))
}

/// Parse a Kubernetes resource-quantity string into bytes.
///
/// Accepts plain integers (`"1024"`), binary suffixes (`Ki`, `Mi`, `Gi`,
/// `Ti`, `Pi`, `Ei`), and decimal SI suffixes (`k`, `M`, `G`, `T`, `P`,
/// `E`). Fractional mantissas like `"1.5Gi"` are supported; exponent form
/// (`"5e9"`) and the sub-byte `"m"` milli suffix are rejected.
///
/// `field` is the TOML field name; it's included in every error message
/// so operators see the right key in the diagnostic when the same parser
/// is reused across fields.
fn parse_k8s_quantity(raw: &str, field: &str) -> Result<u64, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err(format!("{field} is empty"));
    }

    let (num_part, suffix) = match s.find(|c: char| c.is_ascii_alphabetic()) {
        Some(idx) => (&s[..idx], &s[idx..]),
        None => (s, ""),
    };

    let num: f64 = num_part
        .parse()
        .map_err(|_| format!("invalid {field} number: {raw:?}"))?;
    if !num.is_finite() || num < 0.0 {
        return Err(format!("{field} must be non-negative: {raw:?}"));
    }

    // Binary multipliers are written as exact powers of two: `powi`'s precision
    // is unspecified (Miri perturbs it), and a result one ulp low would truncate
    // "100Gi" to one byte short.
    let multiplier: f64 = match suffix {
        "" => 1.0,
        "Ki" => (1u64 << 10) as f64,
        "Mi" => (1u64 << 20) as f64,
        "Gi" => (1u64 << 30) as f64,
        "Ti" => (1u64 << 40) as f64,
        "Pi" => (1u64 << 50) as f64,
        "Ei" => (1u64 << 60) as f64,
        "k" | "K" => 1e3,
        "M" => 1e6,
        "G" => 1e9,
        "T" => 1e12,
        "P" => 1e15,
        "E" => 1e18,
        other => return Err(format!("unsupported {field} suffix: {other:?}")),
    };

    let bytes = num * multiplier;
    if bytes > u64::MAX as f64 {
        return Err(format!("{field} overflows u64: {raw:?}"));
    }
    Ok(bytes as u64)
}

fn deserialize_storage<'de, D: serde::Deserializer<'de>>(d: D) -> Result<StorageToml, D::Error> {
    let storage = StorageToml::deserialize(d)?;
    brr_storage::StorageConfig::from(storage.clone())
        .validate_activation()
        .map_err(serde::de::Error::custom)?;
    Ok(storage)
}

impl From<StorageToml> for brr_storage::StorageConfig {
    fn from(t: StorageToml) -> Self {
        Self {
            manifest_path: t.manifest_path,
            data_dir: t.data_dir,
            metadata_path: t.metadata_path,
            poll_interval_secs: t.poll_interval_secs,
            progressive_activation_steady_state: t.progressive_activation_steady_state,
            activation_interval_steady_state_ms: t.activation_interval_steady_state_ms,
            download_concurrency: t.download_concurrency,
            download_concurrency_steady_state: t.download_concurrency_steady_state,
            download_range_size_bytes: t.download_range_size_bytes,
            download_intra_file_fanout: t.download_intra_file_fanout,
            download_intra_file_fanout_steady_state: t.download_intra_file_fanout_steady_state,
            download_global_range_concurrency: t.download_global_range_concurrency,
            download_verify_concurrency: t.download_verify_concurrency,
            s3_max_retries: t.s3_max_retries,
            s3_retry_timeout_secs: t.s3_retry_timeout_secs,
            s3_pool_idle_timeout_secs: t.s3_pool_idle_timeout_secs,
            s3_request_timeout_secs: t.s3_request_timeout_secs,
            s3_virtual_hosted_style: t.s3_virtual_hosted_style,
            enable_mmap: t.enable_mmap,
            direct_io: t.direct_io,
            warm_after_gc: t.warm_after_gc,
            warm_rate_bytes_per_sec: t.warm_rate_bytes_per_sec,
            verify_checksums: t.verify_checksums,
            use_bloom_filters: t.use_bloom_filters,
            bloom_filters_first: t.bloom_filters_first,
            // Deliberately not exposed in the TOML config while experimental.
            // Enable via BRR_BLOCK_CACHE=1 env var (see startup.rs).
            experimental_block_cache: false,
            block_cache_size: None,
            storage_capacity: t.storage_capacity,
            max_user_key_size: t.max_user_key_size,
            max_value_size: t.max_value_size,
        }
    }
}

/// Serde proxy for the `[reconciler]` TOML section.
///
/// Controls reconciler safety settings. Converted to `ReconcilerConfig` via
/// the `From` impl.
#[derive(Debug, Clone, Default, Deserialize)]
struct ReconcilerToml {
    #[serde(default)]
    removal_grace_secs: Option<u64>,
    #[serde(default)]
    removal_bulk_max_keyspaces: Option<usize>,
    #[serde(default)]
    removal_bulk_max_percent: Option<u32>,
    #[serde(default)]
    removal_bulk_grace_secs: Option<u64>,
    #[serde(default)]
    startup_max_missing_keyspaces: Option<usize>,
    #[serde(default)]
    startup_max_missing_percent: Option<u32>,
    #[serde(default)]
    startup_failed_load_wait_secs: Option<u64>,
    #[serde(default)]
    startup_ignore_missing_limit: Option<bool>,
}

impl From<ReconcilerToml> for brr_storage::ReconcilerConfig {
    fn from(t: ReconcilerToml) -> Self {
        let mut config = Self::default();
        if let Some(secs) = t.removal_grace_secs {
            config.removal_grace = std::time::Duration::from_secs(secs);
        }
        if let Some(keyspaces) = t.removal_bulk_max_keyspaces {
            config.removal_bulk_max_keyspaces = keyspaces;
        }
        if let Some(percent) = t.removal_bulk_max_percent {
            config.removal_bulk_max_percent = percent;
        }
        if let Some(secs) = t.removal_bulk_grace_secs {
            config.removal_bulk_grace = std::time::Duration::from_secs(secs);
        }
        if let Some(keyspaces) = t.startup_max_missing_keyspaces {
            config.startup_max_missing_keyspaces = keyspaces;
        }
        if let Some(percent) = t.startup_max_missing_percent {
            config.startup_max_missing_percent = percent;
        }
        if let Some(secs) = t.startup_failed_load_wait_secs {
            config.startup_failed_load_wait = std::time::Duration::from_secs(secs);
        }
        if let Some(ignore) = t.startup_ignore_missing_limit {
            config.startup_ignore_missing_limit = ignore;
        }
        config
    }
}

/// Private serde deserialization target for the full config file.
#[derive(Debug, Clone, Deserialize)]
struct ConfigToml {
    #[serde(default, alias = "valkey", alias = "redis")]
    server: ServerConfig,

    #[serde(default)]
    status: StatusConfig,

    #[serde(deserialize_with = "deserialize_storage")]
    storage: StorageToml,

    #[serde(default)]
    reconciler: ReconcilerToml,

    #[serde(default)]
    metrics: MetricsConfig,

    #[serde(default)]
    node: NodeConfig,

    #[serde(default)]
    threading: ThreadingConfig,

    #[serde(default)]
    shard_id: u32,

    #[serde(default)]
    slot_range: Option<[u16; 2]>,

    #[serde(default)]
    topology: Option<TopologyConfig>,
}

impl TryFrom<ConfigToml> for Config {
    type Error = String;

    fn try_from(t: ConfigToml) -> Result<Self, Self::Error> {
        if t.storage.progressive_activation_steady_state {
            let deadline = brr_storage::coordinator::ACCESS_REFRESH_TIMEOUT.as_secs();
            let limits = &t.server.connection_limits;
            for (field, timeout) in [
                ("write_timeout_secs", limits.write_timeout_secs),
                (
                    "client_stall_timeout_secs",
                    limits.client_stall_timeout_secs,
                ),
            ] {
                if timeout >= deadline {
                    return Err(format!(
                        "server.{field} must be less than {deadline} seconds when storage.progressive_activation_steady_state is enabled"
                    ));
                }
            }
        }
        let num_slot_groups = t
            .topology
            .as_ref()
            .map_or(DEFAULT_NUM_SLOT_GROUPS, |topology| topology.num_slot_groups);
        Ok(Self {
            server: t.server,
            status: t.status,
            storage: t.storage.into(),
            reconciler: t.reconciler.into(),
            metrics: t.metrics,
            node: t.node,
            threading: t.threading,
            shard_id: t.shard_id,
            slot_range: t.slot_range,
            topology: t.topology,
            num_slot_groups,
        })
    }
}

// ============================================================================
// Config loading
// ============================================================================

impl Config {
    /// Create a config for in-place serving with minimal options.
    ///
    /// Uses production defaults for connection limits, timeouts, etc.
    /// Storage config is set up for in-place mode (no polling, no S3).
    pub fn for_in_place(bind: SocketAddr, data_dir: PathBuf) -> Self {
        Self {
            server: ServerConfig {
                bind,
                ..ServerConfig::default()
            },
            status: StatusConfig::default(),
            storage: brr_storage::StorageConfig::for_in_place(data_dir),
            reconciler: brr_storage::ReconcilerConfig::default(),
            metrics: MetricsConfig::default(),
            node: NodeConfig::default(),
            threading: ThreadingConfig::default(),
            shard_id: 0,
            slot_range: None,
            topology: None,
            num_slot_groups: DEFAULT_NUM_SLOT_GROUPS,
        }
    }

    /// Borrow the storage configuration.
    pub fn storage(&self) -> &brr_storage::StorageConfig {
        &self.storage
    }

    /// Mutably borrow the storage configuration.
    pub fn storage_mut(&mut self) -> &mut brr_storage::StorageConfig {
        &mut self.storage
    }

    /// Borrow the reconciler configuration.
    pub fn reconciler(&self) -> &brr_storage::ReconcilerConfig {
        &self.reconciler
    }

    /// Effective runtime slot-group count.
    pub fn num_slot_groups(&self) -> u32 {
        self.num_slot_groups
    }

    /// Load configuration from a TOML file.
    ///
    /// Environment variables in the TOML content are expanded before parsing,
    /// using `${VAR}` or `$VAR` syntax. This allows runtime injection of
    /// host-specific values (e.g. `${DD_AGENT_HOST}` for DogStatsD addresses)
    /// without init-container hacks.
    pub fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {:?}", path))?;

        let expanded = shellexpand::env(&content)
            .with_context(|| format!("Failed to expand env vars in config file: {:?}", path))?;

        let config: Config = toml::from_str(&expanded)
            .with_context(|| format!("Failed to parse config file: {:?}", path))?;

        Ok(config)
    }
}

// ============================================================================
// Default value functions
// ============================================================================

fn default_server_bind() -> SocketAddr {
    "0.0.0.0:6379".parse().unwrap()
}

fn default_status_bind() -> SocketAddr {
    "0.0.0.0:8080".parse().unwrap()
}

fn default_max_connections() -> usize {
    10000
}

fn default_accept_balancing() -> bool {
    true
}

fn default_stall_watch_threshold_ms() -> u64 {
    50
}

fn default_chunk_yield_budget() -> NonZeroUsize {
    NonZeroUsize::new(crate::resp_protocol_server::commands::MAX_CONCURRENT_OPS_PER_CONNECTION)
        .expect("chunk size is nonzero")
}

fn default_propagation_delay_secs() -> u64 {
    5
}

fn default_drain_timeout_secs() -> u64 {
    30
}

fn default_write_timeout_secs() -> u64 {
    30
}

fn default_read_timeout_secs() -> u64 {
    0
}

fn default_max_pipeline_depth() -> usize {
    64
}

fn default_client_output_buffer_limit() -> usize {
    128 * 1024 // 128 KiB
}

fn default_client_stall_timeout_secs() -> u64 {
    5
}

fn default_keepalive_secs() -> u64 {
    300
}

fn default_max_read_buffer_size() -> usize {
    65_536 // 64 KiB
}

fn default_max_concurrent_reads_per_thread() -> usize {
    128
}

fn default_zerocopy_enabled() -> bool {
    false
}

fn default_zerocopy_flush_threshold() -> usize {
    16 * 1024 // 16 KiB
}

fn default_data_dir() -> PathBuf {
    PathBuf::from("./data")
}

fn default_poll_interval() -> u64 {
    30
}

fn default_download_concurrency() -> usize {
    DEFAULT_DOWNLOAD_CONCURRENCY
}

fn default_download_concurrency_steady_state() -> usize {
    DEFAULT_DOWNLOAD_CONCURRENCY_STEADY_STATE
}

fn default_download_range_size_bytes() -> NonZeroU64 {
    NonZeroU64::new(DEFAULT_DOWNLOAD_RANGE_SIZE_BYTES).expect("default range size is nonzero")
}

fn default_download_intra_file_fanout() -> usize {
    DEFAULT_DOWNLOAD_INTRA_FILE_FANOUT
}

fn default_download_global_range_concurrency() -> usize {
    DEFAULT_DOWNLOAD_GLOBAL_RANGE_CONCURRENCY
}

fn default_download_verify_concurrency() -> usize {
    DEFAULT_DOWNLOAD_VERIFY_CONCURRENCY
}

fn default_s3_max_retries() -> usize {
    3
}

fn default_s3_retry_timeout_secs() -> u64 {
    180
}

fn default_s3_pool_idle_timeout_secs() -> u64 {
    10
}

fn default_s3_request_timeout_secs() -> u64 {
    // Scaled with the 32 MiB range size: one attempt must complete a larger
    // body before the hard timeout trips a (resume-prone) retry.
    120
}

fn default_s3_virtual_hosted_style() -> bool {
    true
}

fn default_verify_checksums() -> bool {
    true
}

fn default_use_bloom_filters() -> bool {
    true
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests;
