# Configuration

Brr is configured via a TOML file passed as a CLI argument.

## Example

```toml
shard_id = 0

[server]
bind = "0.0.0.0:6379"
max_connections = 10000

[status]
bind = "0.0.0.0:8080"

[storage]
manifest_path = "s3://bucket/manifests/"
data_dir = "/data/brr"
poll_interval_secs = 30

[metrics]
enabled = true
```

## Reference

### Top-level

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `shard_id` | u32 | 0 | This server's shard ID |
| `slot_range` | [u16, u16] | optional | Legacy accepted field; does not override routing or storage assignment. Configure `[topology]` instead |

### `[server]`

Use `[server]` for listener and connection settings. The legacy `[redis]` and
`[valkey]` sections remain accepted with the same defaults and validation.
Specify only one of these sections; using multiple names is an error.

Helm values use `config.server`. Legacy `config.redis` and `config.valkey`
values remain supported. When layered values contain multiple names, settings
are merged per key with `config.server` taking precedence over `config.valkey`,
then `config.redis`. The chart always emits `[server]`.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `bind` | string | `"0.0.0.0:6379"` | Listen address |
| `max_connections` | usize | 10000 | Maximum concurrent connections. Caps file descriptor usage and provides backpressure — once the limit is reached, new connections are rejected rather than exhausting OS FD limits or starving existing clients. Lower this if running many brr instances per host. |
| `write_timeout_secs` | u64 | 30 | Maximum seconds to wait for a response write to complete. Detects stalled clients (e.g., a consumer that stopped reading) so the server can reclaim the connection and its buffers. Increase if clients legitimately pause reads for long periods; decrease for tighter resource reclamation. |
| `client_stall_timeout_secs` | u64 | 5 | Timeout for a forced response flush when the output buffer limit is reached |
| `read_timeout_secs` | u64 | 0 (disabled) | Drop idle connections |
| `max_pipeline_depth` | usize | 64 | Max commands per pipeline batch |
| `client_output_buffer_limit` | usize | 131072 | Response buffer limit (bytes) |
| `max_read_buffer_size` | usize | 65536 | Read buffer limit (bytes) |
| `keepalive_secs` | u64 | 300 | TCP keepalive interval |
| `stall_watch_threshold_ms` | u64 | 50 | Report a data-plane stall when a network thread's executor runs a due timer this many milliseconds late. `0` turns the stall watch off. See [Troubleshooting](../operations/troubleshooting.md#data-plane-stalls). |

### `[status]`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `bind` | string | `"0.0.0.0:8080"` | HTTP status server listen address |

### `[storage]`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `manifest_path` | string | required | S3 or local manifest prefix. Discovery is non-recursive: only top-level `*.json` files directly under this path are loaded. |
| `data_dir` | string | required | Local directory for SST storage and staging |
| `poll_interval_secs` | u64 | 30 | Manifest poll interval. Decreasing this allows new manifests to be discovered more quickly at the cost of more S3 List commands. |
| `download_concurrency` | usize | 32 | Maximum concurrent file downloads per keyspace during startup. Values below 1 are clamped to 1. |
| `download_concurrency_steady_state` | usize | 4 | Maximum concurrent file downloads per keyspace after all discovered keyspaces finish initial reconciliation. Values below 1 are clamped to 1. Each file may fetch multiple byte ranges concurrently, subject to `download_global_range_concurrency`. Helm: `config.storage.downloadConcurrencySteadyState` (under `brr` in wrapper charts). |
| `download_intra_file_fanout` | usize | 16 | Maximum concurrent byte ranges per file during startup; also used during steady state when its override is omitted. Values below 1 are clamped to 1. |
| `progressive_activation_steady_state` | bool | `false` | Opt in to paced slot-group activation after all target files are downloaded and verified. Atomic activation remains the default; startup and initial loads remain atomic. Helm: `config.storage.progressiveActivationSteadyState`. |
| `activation_interval_steady_state_ms` | optional u64 | unset | Required and greater than zero when progressive activation is enabled; otherwise ignored. Minimum pause after reader retirement and GC before another group is activated, shared across keyspaces. Helm: `config.storage.activationIntervalSteadyStateMs`. |
| `download_intra_file_fanout_steady_state` | usize | inherits `download_intra_file_fanout` | Maximum concurrent byte ranges **per file** during steady state. Values below 1 are clamped to 1. With `download_concurrency_steady_state = 1` and this set to `4`, downloads fetch one file at a time with up to four ranges concurrently, subject to the global range cap. Helm: `config.storage.downloadIntraFileFanoutSteadyState` (under `brr` in wrapper charts). |
| `download_global_range_concurrency` | usize | 256 | Global ceiling on concurrent byte-range fetches across **all** keyspaces. Per-keyspace concurrency is `download_concurrency × download_intra_file_fanout`; when many keyspaces reconcile at once, that would multiply into enough streams to starve each one below the S3 request timeout. This bounds the aggregate. |
| `download_verify_concurrency` | usize | 0 (auto) | Global ceiling on concurrent download verification hashes across **all** keyspaces. Hashing is CPU-bound, so the ceiling tracks core count, not download tuning; `0` derives it from the pod's effective CPU core count at startup. |
| `enable_mmap` | bool | false | Optimistically serve page-cache-resident blocks via mmap after a `cachestat(2)` residence check (or `mincore(2)` on kernels older than 6.5). A known race between the check and the memcpy can cause a major page fault to temporarily stall the event loop on a disk read; monitor major page faults when enabled. Ignored when `direct_io` is active. |
| `direct_io` | bool | false | Open SST files with `O_DIRECT`, bypassing the page cache. All reads go through io_uring with aligned buffers. Forces `enable_mmap` off. |
| `verify_checksums` | bool | true | Verify per-block SST checksums on every read. Computing checksums contributes a significant fraction of CPU and can reduce throughput in CPU-bound scenarios by ~10%, but is the safest option and generally performant enough to not be noticed. |
| `use_bloom_filters` | bool | true | Load SST bloom filters at open and probe them on point lookups. When false, stores open without filter blocks (zero bloom memory overhead) and the read path never consults a bloom, so a cold absent key pays a data-block read. Worth disabling only for workloads that query almost exclusively present keys. |
| `bloom_filters_first` | bool | false | Probe the bloom filter before the in-memory block sources (block cache, resident mmap) instead of only before the disk read. A bloom negative then skips the block-cache lookup and the residency-probe syscall entirely: benchmarked warm absent-key GETs drop ~5–9x, while warm present-key GETs pay ~14–17% for the probe. A win for keyspaces where a meaningful share of lookups are for absent keys (break-even near a 15–20% absent-key rate). No effect when `use_bloom_filters` is false. |
| `max_user_key_size` | integer or quantity string | 1048576 | Maximum user key size in bytes (the SST internal key minus its 8-byte sequence/type trailer), enforced on entries walked during reads |
| `max_value_size` | integer or quantity string | 1048576 | Maximum stored value size in bytes, enforced during reads; align this with producer limits |
| `warm_after_gc` | bool | true | Enable best-effort, paced page-cache warming after update GC |
| `warm_rate_bytes_per_sec` | positive integer or quantity string | `"200Mi"` | Global byte-rate ceiling for post-GC warming |
| `storage_capacity` | string | unset | Storage budget for `data_dir`, as a Kubernetes-style quantity string (e.g. `"100Gi"`, `"2T"`). When set, changes are admitted in a fixed order (updates to served keyspaces, then new keyspaces, each by name) while the calculated peak fits; a change that does not fit is held back until space frees up, and the rest still apply. The peak is an estimate, not a disk quota. See [capacity accounting limits](https://github.com/Nextdoor/brr/blob/main/docs/specs/storage-capacity-check.md). |

The experimental block cache is configured only through `BRR_BLOCK_CACHE=1`
and optional `BRR_BLOCK_CACHE_SIZE` (integer bytes), not TOML. See the
[block-cache spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/block-cache.md).

When progressive activation is enabled, a change to slot-group count or local
assignment is rejected before publication. The keyspace keeps its old version
and becomes degraded after repeated attempts; it remains stuck until an operator
restarts the process or disables progressive activation and restarts. Startup
then loads the latest manifest atomically.

Progressive swaps wait for old readers, including response writes, before deleting
replaced files. Keep `server.write_timeout_secs` and `server.client_stall_timeout_secs`
comfortably below the 120-second worker acknowledgement deadline, allowing room
for reads and scheduling (defaults are 30 and 5 seconds). With progressive
activation enabled, configuration loading rejects either timeout at 120 seconds
or above. A worker that misses that deadline permanently halts reconciliation
until restart, preserves files,
and marks the affected keyspace degraded; long client timeouts can therefore
prevent future updates.

### `[reconciler]`

In the Helm chart, set these under `config.reconciler`, not in a `[reconciler]` table in `config.extraToml`: once any `config.reconciler` value is set, including the emergency override, the chart renders its own `[reconciler]` table and fails the render if `extraToml` has one too. Move such keys from `extraToml` to their `config.reconciler` names below.

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `removal_grace_secs` | u64 | 300 | How long a keyspace's manifest must stay missing before the keyspace is removed, whether or not it is still being read. Rides out a bad poll. `0` removes it on the first poll that finds the manifest missing. Helm: `config.reconciler.removalGraceSecs` (under `brr` in wrapper charts). |
| `removal_bulk_max_keyspaces` | usize | 3 | Most missing keyspaces removed on `removal_grace_secs`. When more are missing at once, every missing keyspace waits `removal_bulk_grace_secs` instead. Helm: `config.reconciler.removalBulkMaxKeyspaces`. |
| `removal_bulk_max_percent` | u32 | 5 | The same limit as a percentage of the keyspaces the pod serves, rounded down; the smaller of the two applies, so on a pod serving fewer than 20 keyspaces every removal waits the bulk grace by default. Helm: `config.reconciler.removalBulkMaxPercent`. |
| `removal_bulk_grace_secs` | u64 | 86400 | How long missing keyspaces wait when more are missing at once than the bulk limit. Leaves time to catch a mistake, such as a wrong manifest path, before every pod drops them. Helm: `config.reconciler.removalBulkGraceSecs`. |
| `startup_max_missing_keyspaces` | usize | 3 | Most keyspaces a cold pod may become ready without (failing to load or held back). More than this keeps the pod unready. Helm: `config.reconciler.startupMaxMissingKeyspaces`. |
| `startup_max_missing_percent` | u32 | 5 | Most keyspaces a cold pod may become ready without, as a percentage of the manifest set, rounded down. The smaller of this and `startup_max_missing_keyspaces` applies, so a set of fewer than 20 keyspaces must load completely by default. Helm: `config.reconciler.startupMaxMissingPercent`. |
| `startup_failed_load_wait_secs` | u64 | 120 | How long a keyspace must keep failing to load before a cold pod becomes ready without it. A last retry runs as the wait ends. Keep it well inside the Kubernetes startup probe budget. Helm: `config.reconciler.startupFailedLoadWaitSecs`. |
| `startup_ignore_missing_limit` | bool | false | Emergency override: a cold pod becomes ready without every keyspace it cannot load, however many, ignoring the two `startup_max_missing_*` limits. The failed-load wait still applies and at least one keyspace must load. Turn it off once the keyspaces load. Helm: `config.reconciler.startupIgnoreMissingLimit` (under `brr` in wrapper charts); changing it restarts no pods. |

### `[threading]`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `pin_cpus` | bool | false | Pin one data-plane thread per available CPU and reserve the last CPU for background / control-plane work. Equivalent to `BRR_PIN_CPUS=1`. Ignored when `BRR_NUM_THREADS` is set. |

### `[metrics]`

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `enabled` | bool | true | Enable Prometheus metrics |

### `[topology]`

Shared topology fields:

| Field | Type | Description |
|-------|------|-------------|
| `type` | string | Either `static` or `kubernetes` |
| `shard_count` | usize | Total shard count used to compute slot ownership |
| `num_slot_groups` | u32 | Defaults to 64; power of two in `1..=16384`, must match every manifest. Shard count must not exceed it, and each shard may own at most 128 groups |

Mode-specific fields live under `[topology.static]` or `[topology.kubernetes]`.
See [Deployment](../operations/deployment.md) for the full static and Kubernetes
configuration formats.
