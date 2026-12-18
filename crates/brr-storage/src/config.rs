//! Storage configuration.
//!
//! This module contains the configuration for the storage layer,
//! including manifest discovery, data paths, and shard identity.

use std::num::NonZeroU64;
use std::path::PathBuf;

pub use brr_sstdb::EntrySizeLimits;

/// Configuration for the storage layer.
///
/// This includes all settings needed for:
/// - Manifest discovery and fetching
/// - Data storage paths
/// - Background polling interval
#[derive(Debug, Clone)]
pub struct StorageConfig {
    /// Path to the manifests directory (e.g., "s3://bucket/manifests/").
    pub manifest_path: String,

    /// Path to data directory.
    ///
    /// Each keyspace will have its own subdirectory under this path,
    /// The content-addressed store lives at `data_dir/store/<keyspace>/`
    /// and staging at `data_dir/<keyspace>/staging/`.
    pub data_dir: PathBuf,

    /// Path to metadata.json file (defaults to data_dir/metadata.json).
    pub metadata_path: Option<PathBuf>,

    /// Manifest poll interval in seconds.
    ///
    /// Controls how frequently brr polls for manifests. Decreasing this
    /// allows new manifests to be discovered more quickly at the cost of
    /// more S3 List commands.
    pub poll_interval_secs: u64,

    /// Opt in to paced, per-slot-group activation of steady-state updates.
    /// Startup and initial keyspace loads remain atomic.
    pub progressive_activation_steady_state: bool,

    /// Pause after each progressive activation, in milliseconds. Required and
    /// positive when enabled; ignored when progressive activation is disabled.
    pub activation_interval_steady_state_ms: Option<u64>,

    /// Maximum concurrent file fetches during startup reconciliation.
    ///
    /// Sized to fill the NIC across the file population. Downloads are async
    /// network I/O and do not consume CPU, so this can be set independently
    /// of core count.
    pub download_concurrency: usize,

    /// Maximum concurrent file fetches during steady-state reconciliation.
    ///
    /// Lower than startup so the data plane is not crowded out by background
    /// updates. The serving page cache and S3 connection pool are shared with
    /// query traffic.
    pub download_concurrency_steady_state: usize,

    /// Byte-range size for intra-file fanout, in bytes.
    ///
    /// Each file is split into ranges of this size, fetched concurrently
    /// up to the mode's intra-file fanout limit. Files smaller than this
    /// degenerate to a single GET. Larger ranges amortize
    /// per-request overhead; smaller ranges reduce the cost of a mid-transfer
    /// retry. Non-zero by type — a zero range size is a config error (it would
    /// divide-by-zero when computing the range count), rejected at parse.
    pub download_range_size_bytes: NonZeroU64,

    /// Maximum concurrent byte ranges per single file during startup, and
    /// during steady state when `download_intra_file_fanout_steady_state` is unset.
    ///
    /// Long-pole large files would otherwise serialize on per-connection
    /// bandwidth; with this bound they fan out across multiple S3 connections
    /// and write concurrently to disk.
    pub download_intra_file_fanout: usize,

    /// Override the maximum concurrent byte ranges per file during steady state.
    ///
    /// When unset, inherits `download_intra_file_fanout`. Values below one
    /// are clamped to one. The global range budget still applies.
    pub download_intra_file_fanout_steady_state: Option<usize>,

    /// Ceiling on concurrent byte-range fetches across **all** keyspaces.
    ///
    /// The ceiling is global rather than per-keyspace because reconciliation
    /// downloads several keyspaces concurrently; per-keyspace ceilings
    /// (`download_concurrency × download_intra_file_fanout`) would multiply
    /// by the keyspace count into an unbounded aggregate. Past a point that
    /// aggregate starves every stream below
    /// `download_range_size_bytes / s3_request_timeout_secs`, so ranges time
    /// out en masse, discard their partial bytes, and refetch — the NIC runs
    /// saturated while goodput collapses to near zero. Size this so each
    /// in-flight range keeps several MB/s on the node's NIC; values below 1
    /// are clamped to 1.
    pub download_global_range_concurrency: usize,

    /// Ceiling on concurrent download verification hashes across **all**
    /// keyspaces. `0` (the default) derives the ceiling from the effective
    /// CPU core count at startup.
    ///
    /// Verification is CPU-bound SHA-256, so the right ceiling is core
    /// count — independent of the download bounds, which are sized by the
    /// NIC and request timeout. Without a cap, verify dispatch is bounded
    /// only by the blocking pool (32 threads on a handful of cores),
    /// oversubscribing the CPU with hash threads and crowding the same pool
    /// the fetch path needs for staging writes and fsyncs. Global rather
    /// than per-keyspace for the same reason as
    /// `download_global_range_concurrency`.
    pub download_verify_concurrency: usize,

    /// Maximum number of retries for S3 HTTP requests.
    ///
    /// Applied to the shared S3 client's `RetryConfig`. Covers transient
    /// errors like throttling (HTTP 429/503) and connection resets. Kept
    /// low because `s3_request_timeout_secs` already bounds each attempt;
    /// a deeper retry budget mainly hides slow failure modes from
    /// observability without changing wall-clock outcomes.
    pub s3_max_retries: usize,

    /// Timeout in seconds for the S3 retry policy.
    ///
    /// The total wall-clock time allowed for retries of a single S3 request
    /// (including backoff delays). After this timeout, the request fails.
    pub s3_retry_timeout_secs: u64,

    /// HTTP connection idle-pool timeout in seconds.
    ///
    /// Must be shorter than S3's server-side keep-alive idle close (~20s).
    /// When longer, the pool hands out connections S3 has already torn
    /// down, which surfaces as "response body error" retries inside
    /// `object_store::client::get` and adds latency under fanout.
    pub s3_pool_idle_timeout_secs: u64,

    /// Per-request hard timeout for S3 HTTP requests, in seconds.
    ///
    /// Covers connect, headers, and full body completion for a single
    /// attempt. Without this, a stuck connection can occupy a download
    /// slot indefinitely; with it, failures surface fast and retry on a
    /// fresh connection.
    pub s3_request_timeout_secs: u64,

    /// Use virtual-hosted-style S3 addressing (bucket-as-subdomain).
    ///
    /// `object_store` 0.13 defaults to path-style for backwards
    /// compatibility; AWS has discouraged path-style since 2020. Setting
    /// this true routes requests to `<bucket>.s3.<region>.amazonaws.com`
    /// instead of the shared `s3.<region>.amazonaws.com` endpoint, which
    /// distributes fanout across more endpoint IPs.
    ///
    /// Automatically downgraded to `false` at client-build time when a
    /// custom endpoint is in use (`AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, or
    /// `AWS_ENDPOINT_URL_S3` set) because MinIO, LocalStack, and similar
    /// backends only serve path-style.
    pub s3_virtual_hosted_style: bool,

    /// Enable the mmap page-cache fast path for buffered reads.
    ///
    /// When true and `O_DIRECT` is not active, reads optimistically serve
    /// page-cache-resident blocks via mmap after checking residency, falling
    /// back to io_uring for cache misses. There is a known race between the
    /// residency check and the memcpy that makes it possible for a major page
    /// fault to temporarily stall the event loop on a disk read; monitor major
    /// page faults when enabled. Ignored when `O_DIRECT` is active.
    /// Defaults to true.
    pub enable_mmap: bool,

    /// Open SST files with `O_DIRECT` and bypass the page cache.
    ///
    /// When true, all SST reads issue io_uring submissions against
    /// `O_DIRECT` file descriptors using aligned buffers. Forces
    /// `enable_mmap` off at open time because mmap requires buffered I/O.
    pub direct_io: bool,

    /// Warm the page cache for a newly-activated keyspace version after garbage
    /// collection deletes the previous one.
    ///
    /// Steady-state downloads bypass the page cache with `O_DIRECT`, and the
    /// serving mmap and read descriptors disable readahead, so a freshly swapped
    /// version starts cold and only warms where traffic happens to land. This
    /// runs a paced `posix_fadvise(WILLNEED)` pass over the new files once GC has
    /// freed the old ones, bounded by the page-cache residency GC just released —
    /// so it refills the hole rather than growing total occupancy.
    ///
    /// Only runs for keyspaces queried recently enough to be worth warming, and
    /// never when `direct_io` is set (there is no page cache to warm). Requires
    /// `cachestat(2)` (Linux 6.5+) to measure the budget; without it the pass is
    /// skipped rather than run unbounded.
    pub warm_after_gc: bool,

    /// Byte rate ceiling for the post-GC warm pass, across all keyspaces.
    ///
    /// Warming is deliberately slow. Issuing readahead as fast as the device
    /// allows can outrun background reclaim and push the allocating thread into
    /// direct reclaim, which is what actually stalls; pacing keeps reclaim in the
    /// background. The ceiling is global rather than per-keyspace because sibling
    /// keyspaces' cleanups run concurrently and would otherwise multiply the
    /// intended rate.
    pub warm_rate_bytes_per_sec: NonZeroU64,

    /// Verify per-block SST checksums on every read.
    ///
    /// Computing checksums on each block at read time contributes a
    /// significant fraction of CPU and can reduce throughput in CPU-bound
    /// scenarios by ~10%, but is the safest option and generally performant
    /// enough to not be noticed. Off-path benchmarks that pre-stage trusted
    /// data can disable this to take the verification overhead out of the
    /// hot path.
    pub verify_checksums: bool,

    /// Load SST bloom filters at open and probe them on point lookups.
    ///
    /// Defaults to true. When false, stores open without loading any filter
    /// block — zero bloom memory overhead — and the read path never consults
    /// a bloom, so a cold absent key pays a data-block read. Worth disabling
    /// only for workloads that query almost exclusively present keys;
    /// absent-key-heavy workloads (e.g. `EXISTS` probing) should keep it on.
    pub use_bloom_filters: bool,

    /// Probe the bloom filter before the in-memory block sources (block
    /// cache, resident mmap) instead of only before the disk read.
    ///
    /// A bloom negative is definitive, so probing first lets absent-key
    /// lookups skip the block-cache lookup and the residency-probe syscall
    /// entirely (benchmarked warm absent-key GETs drop ~5-9x), at the cost
    /// of one probe (~14-17% on warm present-key GETs). Wins for keyspaces
    /// where a meaningful share of lookups are for absent keys (break-even
    /// near a 15-20% absent-key rate; see docs/specs/sstdb.md).
    /// Defaults to false (probe only before the disk read). No effect when
    /// `use_bloom_filters` is false.
    pub bloom_filters_first: bool,

    /// Enable the experimental userspace block cache.
    ///
    /// When true, a shared moka-backed compressed block cache is created.
    /// Cache hits avoid I/O, checksumming, and the residency-probe syscall.
    /// When disabled (default), the existing mmap residency-probe path is used
    /// unchanged.
    pub experimental_block_cache: bool,

    /// Override the block cache size. Defaults to 50% of the cgroup memory
    /// limit when `experimental_block_cache` is enabled and this is `None`.
    pub block_cache_size: Option<u64>,

    /// Storage budget for `data_dir` in bytes.
    ///
    /// When set, any manifest whose peak on-disk footprint would exceed
    /// this budget is rejected. Size this to match the backing volume's
    /// capacity — brr writes only the content-addressed store and staging
    /// to the data volume, with no logs or scratch space to reserve
    /// headroom for. Required when `data_dir` sits on a shared, ephemeral,
    /// or overcommitted volume where `statvfs` overstates what the node is
    /// actually allowed to use (for example a Kubernetes
    /// ephemeral-storage limit or a PVC claim shared with other data).
    /// When `None`, no capacity bound is enforced.
    pub storage_capacity: Option<u64>,

    /// Maximum permitted user key size in bytes.
    ///
    /// Enforced at read time on every data-block entry walked while
    /// serving a get or scan. An SST entry whose user key exceeds this
    /// cap fails the request with a corruption-class error rather than
    /// being silently returned. Defaults to 1 MiB to match the documented
    /// storage spec; lower values can be set to enforce keyspace-specific
    /// contracts.
    pub max_user_key_size: usize,

    /// Maximum permitted value size in bytes.
    ///
    /// Enforced at read time on every data-block entry walked. Values
    /// exceeding this cap fail the request with a corruption-class error.
    /// Defaults to 1 MiB.
    pub max_value_size: usize,
}

/// Production paths build a `StorageConfig` explicitly from TOML (see the
/// `From<StorageToml>` impl in `brr-server`), so `Default` exists only to
/// keep tests and other internal constructors from enumerating every field
/// every time one is added. `manifest_path` and `data_dir` are left empty —
/// any code path that polls or writes must override them.
impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            manifest_path: String::new(),
            data_dir: PathBuf::new(),
            metadata_path: None,
            poll_interval_secs: 30,
            progressive_activation_steady_state: false,
            activation_interval_steady_state_ms: None,
            download_concurrency: 32,
            download_concurrency_steady_state: 4,
            download_range_size_bytes: NonZeroU64::new(32 * 1024 * 1024)
                .expect("32 MiB is nonzero"),
            download_intra_file_fanout: 16,
            download_intra_file_fanout_steady_state: None,
            download_global_range_concurrency:
                crate::keyspace_store::DEFAULT_GLOBAL_RANGE_CONCURRENCY,
            // 0 = derive from effective CPU core count at startup.
            download_verify_concurrency: 0,
            s3_max_retries: 3,
            s3_retry_timeout_secs: 180,
            s3_pool_idle_timeout_secs: 10,
            s3_request_timeout_secs: 120,
            s3_virtual_hosted_style: true,
            enable_mmap: true,
            direct_io: false,
            warm_after_gc: true,
            warm_rate_bytes_per_sec: NonZeroU64::new(200 * 1024 * 1024)
                .expect("200 MiB is nonzero"),
            verify_checksums: true,
            use_bloom_filters: true,
            bloom_filters_first: false,
            experimental_block_cache: false,
            block_cache_size: None,
            storage_capacity: None,
            max_user_key_size: brr_sstdb::EntrySizeLimits::DEFAULT_USER_KEY_SIZE,
            max_value_size: brr_sstdb::EntrySizeLimits::DEFAULT_VALUE_SIZE,
        }
    }
}

impl StorageConfig {
    /// Create a storage config for in-place serving (no manifest polling, no S3).
    ///
    /// The `data_dir` is set to the given path (used for keyspace subdirectories).
    pub fn for_in_place(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            poll_interval_secs: 0,
            download_concurrency: 0,
            download_concurrency_steady_state: 0,
            s3_max_retries: 0,
            s3_retry_timeout_secs: 0,
            ..Self::default()
        }
    }

    /// Get the metadata path, defaulting to data_dir/metadata.json.
    pub fn metadata_path(&self) -> PathBuf {
        self.metadata_path
            .clone()
            .unwrap_or_else(|| self.data_dir.join("metadata.json"))
    }
}

#[cfg(test)]
mod tests;

impl StorageConfig {
    /// Validate the opt-in activation configuration, including programmatic users.
    pub fn validate_activation(&self) -> Result<(), String> {
        if self.progressive_activation_steady_state
            && self
                .activation_interval_steady_state_ms
                .is_none_or(|ms| ms == 0)
        {
            return Err("activation_interval_steady_state_ms must be present and greater than zero when progressive_activation_steady_state is true".into());
        }
        Ok(())
    }
}
