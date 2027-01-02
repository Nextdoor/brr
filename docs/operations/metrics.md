# Metrics

Brr exports metrics for connection tracking, command latency, and per-keyspace command counting. Metrics are exposed via `GET /metrics` on the HTTP status server (Prometheus) and/or pushed via DogStatsD (Datadog).

Metric base names use dots to separate hierarchy levels and underscores within a level (e.g. `command.duration_seconds`). The Prometheus exporter converts dots to underscores and adds a `brr_` prefix (e.g. `brr_command_duration_seconds`). The DogStatsD exporter uses the dot-separated name with a `brr.` prefix (e.g. `brr.command.duration_seconds`).

## Connection Metrics

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_connection_active` | `brr.connection.active` | Gauge | `thread` | Currently active client connections on one network thread (`thread` is the reactor index of the thread running them). Sum over the label for the pod total. With `accept_balancing` on (the default) the per-thread spread is the residual left by concurrent accepts and disconnect drift; with it off it shows how evenly the `SO_REUSEPORT` hash dealt long-lived connections |
| `brr_connection_accepted` | `brr.connection.accepted` | Counter | — | Total connections accepted since startup |
| `brr_connection_rejected` | `brr.connection.rejected` | Counter | — | Connections rejected at the max-connections limit |
| `brr_connection_handoff` | `brr.connection.handoff` | Counter | — | Accepted connections handed to a less-loaded network thread by accept-time balancing; over `connection.accepted` it is the share of connections the reuseport hash placed on a thread that was not the least loaded |
| `brr_connection_flushes` | `brr.connection.flushes` | Counter | — | Total response flushes (both regular and zero-copy paths) |
| `brr_connection_read_cycles` | `brr.connection.read_cycles` | Counter | — | Socket read cycles carrying ≥1 command (one per client pipeline batch); `flushes` ÷ this = avg flushes per pipeline |
| `brr_connection_commands_per_read_{p50,p99,avg,max}` | `brr.connection.commands_per_read.{p50,p99,avg,max}` | Gauge family | — | Distribution of commands parsed per socket read (client pipeline depth seen by the server) |
| `brr_connection_pipeline_duration_seconds_{p50,p99,avg,max}` | `brr.connection.pipeline_duration_seconds.{p50,p99,avg,max}` | Gauge family | — | Elapsed wall clock per read cycle: first byte read from the socket → final send completion accepting the last reply byte into the kernel, before the final zero-copy buffer-release wait. Includes all command chunks and waits within the batch; see interpretation below |
| `brr_connection_zerocopy_flushes` | `brr.connection.zerocopy_flushes` | Counter | — | Flushes sent via io_uring `SEND_ZC` (the subset of `flushes` above the zero-copy threshold) |
| `brr_connection_zerocopy_flush_bytes` | `brr.connection.zerocopy_flush_bytes` | Counter | — | Bytes sent via `SEND_ZC`; ÷ `zerocopy_flushes` = avg zero-copy flush size |
| `brr_connection_error` | `brr.connection.error` | Counter | `kind` | Connection errors by classification |

`connection.pipeline_duration_seconds` measures a batch, while
`command.duration_seconds` measures individual commands. A batch can execute
multiple command chunks and wait for fragmented input, write back-pressure, or
earlier zero-copy buffer releases. Subtracting the metrics' averages or percentiles
does not isolate parse/serialize/flush overhead; that requires execution timing
over the same batch. The endpoint is kernel acceptance of the final reply byte;
peer receipt and TCP acknowledgement are not measured. Buffer release is still
awaited before the cycle is counted, so failed or timed-out flushes contribute no
sample.

### `connection.error` label values

| `kind` | Meaning |
|--------|---------|
| `timeout` | Write or read timeout expired |
| `buffer_overflow` | Client read buffer exceeded `max_read_buffer_size` |
| `io` | Other I/O errors (reset, broken pipe, etc.) |

## Data-Plane Stall Metrics

A network thread is stalled when its executor runs a due timer more than
`[server].stall_watch_threshold_ms` late (default 50 ms; see
[Troubleshooting](troubleshooting.md#data-plane-stalls) for the matching log line).

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_data_plane_stalls` | `brr.data_plane.stalls` | Counter | — | Every stall, counted by the stalled thread itself when it resumes |
| `brr_data_plane_stall_duration_seconds` | `brr.data_plane.stall_duration_seconds` ([suffixed](#dogstatsd)) | Histogram | — | How long each stall lasted |
| `brr_data_plane_classified_stalls` | `brr.data_plane.classified_stalls` | Counter | `cause` | Stalls the stall watch caught while they were open, by what the stalled thread did with the time: `cpu_wait` (runnable but not on a CPU — something else held its core), `running` (on a CPU — a long synchronous task, page faults, or memory reclaim in the thread), `blocked` (neither — asleep or waiting inside the kernel). Lower than `stalls` when the watch misses one: stalls just over the threshold are caught only some of the time, and a stall that also freezes the watch can be missed entirely |

## Command Metrics

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_command_duration_seconds_{p50,p90,p95,p99,p999,avg,max}` | `brr.command.duration_seconds.{p50,p90,p95,p99,p999,avg,max}` | Gauge | `cmd` | Command execution duration in seconds, summarised per flush interval (see below) |
| `brr_command_count` | `brr.command.count` | Counter | `cmd`, `keyspace` | Total commands executed (1 per command, not per key) |

### `command.duration_seconds` label values

| `cmd` | Commands |
|-------|----------|
| `get` | GET |
| `mget` | MGET |
| `exists` | EXISTS |
| `scan` | SCAN |
| `ping` | PING |
| `echo` | ECHO |
| `cluster` | CLUSTER SLOTS, CLUSTER SHARDS, CLUSTER NODES, CLUSTER INFO, CLUSTER KEYSLOT |
| `info` | INFO |
| `other` | READONLY, READWRITE, ASKING, COMMAND, COMMAND DOCS, BRR STATUS |

HELLO is answered inline before the command batch is assembled and is not timed
or counted under any `cmd` label; neither are commands that fail to parse.

Latency is summarised in-process from a per-thread fixed-bucket histogram
(~0.8% relative accuracy) and exported as a family of plain gauges — `…_p50`, `…_p90`, `…_p95`,
`…_p99`, `…_p999`, `…_avg` (interval mean), and `…_max` — rather than as a
Prometheus summary or a Datadog distribution. Each gauge reflects the most
recent flush interval (5 seconds); aggregate across time in your dashboard
(`max`/`avg` over the displayed window) as needed.

Because a computed quantile is not mergeable across series, per-`cmd` and
per-pod percentiles are accurate, but the true fleet-wide percentile cannot be
recovered — only bounded between the min and max of the per-pod values.
Aggregate the per-pod gauges with `max:` for a conservative upper bound (what
the dashboard does); `avg:` would understate the tail when a single pod is slow.
For command rate, use the `brr.command.count` counter (`.as_rate()` in
Datadog), not the duration gauges.

## Storage Metrics

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_command_count` | `brr.command.count` | Counter | `cmd`, `keyspace` | Total commands executed, by command type and keyspace |
| `brr_keyspace_key_read` | `brr.keyspace.key.read` | Counter | `keyspace`, `result` | Key lookups by outcome (`hit`/`miss`), one per key: a GET contributes one sample, an MGET or EXISTS one per key it carries |

The `keyspace` label is the keyspace prefix from the key (e.g. `users` for keys like `users:12345`). Each storage access increments `command.count` once per addressed known keyspace, regardless of the number of keys in that keyspace. A cross-keyspace command can therefore increment multiple series; `keyspace.key.read` counts the individual keys.

### `keyspace.key.read` label values

| `result` | Meaning |
|----------|---------|
| `hit` | The key was found (GET/MGET returned a value; EXISTS found it) |
| `miss` | The key was not found, including keys in a keyspace that is configured but whose data has not loaded (the client sees a null either way) |

Per-keyspace hit ratio is
`sum:brr.keyspace.key.read{result:hit} by {keyspace} / sum:brr.keyspace.key.read{*} by {keyspace}`.
Keys naming a keyspace this shard does not serve are **not** counted — keyspace
names there are arbitrary client data, and counting them would create unbounded
label cardinality — so this metric measures lookup outcomes within served
keyspaces, not routing mistakes. A failed per-keyspace access records no outcomes for that access. In a
cross-keyspace command, successful sibling accesses may already have recorded
outcomes even if another keyspace causes the command to fail.

## Cache & Storage Metrics

`keyspace_count` is sampled every 5 seconds. `keyspace_memory_bytes` is stamped
when a snapshot is published, including progressive group activation.

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_keyspace_count` | `brr.keyspace.count` | Gauge | — | Number of active keyspaces |
| `brr_keyspace_memory_bytes` | `brr.keyspace.memory_bytes` | Gauge | `keyspace`, `component` | Memory pinned at open by a keyspace's currently published snapshot, by component (see below). Summed across the keyspace's slot groups and re-stamped at ingest on every successful update, so it tracks the live snapshot |

The `keyspace.memory_bytes` gauge decomposes the fixed SST overhead brr pins in
memory for each keyspace (index entries, bloom filters, compression
dictionaries — see [Memory Management](memory.md)). Sum the components for a
keyspace's total pinned overhead, or stack them by `component` to see the
split.

### `keyspace.memory_bytes` label values

| `component` | Meaning |
|-------------|---------|
| `index` | Flat index (separator keys → block handles) across all the keyspace's SST files |
| `bloom` | Bloom filter blocks pinned at open. `0` when the keyspace opened with `use_bloom_filters = false` — filter blocks are never loaded |
| `dict` | Compression dictionaries pinned at open (one per file that carries one; `0` when none are present) |

## SST Block Read Metrics

The io_uring SST reader records one sample per block fetched from disk. These
track the mmap page-cache fast path (hit vs miss), how long each fetch takes,
and how large the fetched blocks are. They are emitted by the uring read path
only — reads served by other reader backends do not contribute.

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_sst_block_read` | `brr.sst.block.read` | Counter | `result` | Block fetches, one per read, by cache outcome (`hit`/`miss`). Counted on failed reads too, so the rate stays trustworthy |
| `brr_sst_block_fetch_seconds_{p50,p90,p95,p99,p999,avg,max}` | `brr.sst.block.fetch_seconds.{p50,p90,p95,p99,p999,avg,max}` | Gauge | `result` (always `miss`) | io_uring fetch time on a cache miss, summarised per flush interval. Hits are not timed (see below) |
| `brr_sst_block_size_bytes_{p50,p90,p95,p99,p999,avg,max}` | `brr.sst.block.size_bytes.{p50,p90,p95,p99,p999,avg,max}` | Gauge | — | Bytes fetched per block (fleet-wide; a per-worker breakdown is planned follow-up) |

### `result` label values

| `result` | Meaning |
|----------|---------|
| `hit` | Block pages were resident in the page cache and served straight from the mmap mapping (userspace copy, no blocking I/O) |
| `miss` | Pages were not resident, mmap was disabled, or the reader uses `O_DIRECT`, so the block was fetched via io_uring |

Only **misses** are timed into `fetch_seconds` (so its `result` is always `miss`):
a hit is a near-constant userspace memcpy, so timing every hit would add a clock
read to the hot path for a near-degenerate distribution. The hit/miss split and
hit ratio come from the `brr.sst.block.read` counter; `fetch_seconds` captures
the variable io_uring fetch latency that matters for the read pipeline.

A per-worker breakdown of `size_bytes` (and potentially the other block metrics)
is planned as follow-up — the block metrics are already accumulated per worker
(see the [metrics spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/metrics.md#per-worker-aggregation-data-plane)),
so per-worker series fall out of the recording path, which is cheaper than a
high-cardinality `worker` label. For now `size_bytes` is a single fleet-wide
distribution.

Block fetch latency and size are summarised into quantile-gauge families exactly
like command latency (fixed-bucket histogram, reset each 5-second flush), so the same
caveat applies: aggregate per-pod gauges with `max:` for a conservative upper
bound. The gauge families carry **no count**, so for read rate and cache hit
ratio use the `brr.sst.block.read` counter — e.g. hit ratio is
`sum:brr.sst.block.read{result:hit} / sum:brr.sst.block.read{*}` and read rate
is `sum:brr.sst.block.read{*} by {result}.as_rate()`.

## Reconciliation Metrics

The coordinator gauge is collected every 5 seconds by a background task; the
per-keyspace `keyspace.update.*` and `keyspace.warm.*` metrics are recorded
directly by the update pipeline and the warm pass as they run.

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_coordinator_up_to_date_age_seconds` | `brr.coordinator.up_to_date_age_seconds` | Gauge | — | Seconds since the shard was last observed up to date with its declared manifests |
| `brr_keyspace_held_back_seconds` | `brr.keyspace.held_back_seconds` | Gauge | `keyspace`, `reason` | Seconds the keyspace's manifest change has been held back while the rest of the set applied (`reason=pending_removal\|pending_bulk_removal\|invalid\|over_budget\|failed_to_load`). `0` once the hold clears |
| `brr_coordinator_progress_age_seconds` | `brr.coordinator.progress_age_seconds` | Gauge | — | Like `coordinator.up_to_date_age_seconds`, but held-back keyspaces do not stop it resetting: seconds since the shard last applied everything it could |
| `brr_keyspace_manifest_age_seconds` | `brr.keyspace.manifest_age_seconds` | Gauge | `keyspace` | Seconds since the keyspace's manifest object was last written, as the manifest listing reports it. `0` once it is no longer listed, or when the listing cannot tell when it was written |
| `brr_keyspace_manifest_overdue_seconds` | `brr.keyspace.manifest_overdue_seconds` | Gauge | `keyspace` | Seconds the manifest is past the `stale_after_secs` it declares. `0` while it is not, when it declares none, when the listing cannot tell when it was written, and once it is no longer listed |
| `brr_keyspace_update_result` | `brr.keyspace.update.result` | Counter | `keyspace`, `result`, `reason` | Outcome of every attempted keyspace update (`result=success\|failure`; on failure `reason=download_error\|checksum_mismatch\|sst_open\|slot_routing\|disk_space`) |
| `brr_keyspace_update_phase_duration_seconds` | `brr.keyspace.update.phase_duration_seconds` ([suffixed](#dogstatsd)) | Histogram | `keyspace`, `phase` | Wall-clock time per update phase (`phase=downloading\|ingesting\|activating\|cleanup`), recorded when the phase completes |
| `brr_keyspace_update_files_expected` | `brr.keyspace.update.files_expected` | Gauge | `keyspace` | Files the current fetch cycle must download (only files missing from the content store), stamped at cycle start |
| `brr_keyspace_update_files_done` | `brr.keyspace.update.files_done` | Gauge | `keyspace` | Files fetched, verified, and inserted so far in the current fetch cycle |
| `brr_keyspace_update_bytes_expected` | `brr.keyspace.update.bytes_expected` | Gauge | `keyspace` | Bytes the current fetch cycle must download, stamped at cycle start |
| `brr_keyspace_update_bytes_done` | `brr.keyspace.update.bytes_done` | Gauge | `keyspace` | Bytes fetched, verified, and inserted so far in the current fetch cycle |
| `brr_keyspace_warm_advised_bytes_total` | `brr.keyspace.warm.advised_bytes_total` | Counter | `keyspace` | Bytes of a newly-activated version handed to `posix_fadvise(WILLNEED)` by the post-GC page-cache warm pass. The hint is advisory, so this is bytes *requested*, not bytes that became resident |
| `brr_keyspace_warm_budget_bytes` | `brr.keyspace.warm.budget_bytes` | Gauge | `keyspace` | Budget stamped when the most recent warm pass starts advising (retained between passes): the larger of GC-released residency and half the available cgroup memory headroom, capped at the new version size |
| `brr_keyspace_warm_duration_seconds` | `brr.keyspace.warm.duration_seconds` ([suffixed](#dogstatsd)) | Histogram | `keyspace` | Wall-clock duration of a completed warm pass. Excludes time queued behind the global rate permit; a cancelled pass records nothing |
| `brr_keyspace_warm_skipped_total` | `brr.keyspace.warm.skipped_total` | Counter | `keyspace`, `reason` | Warm passes not run (`reason=disabled\|direct_io\|not_queried\|no_budget\|cachestat_unavailable\|superseded\|shutdown`) |
| `brr_keyspace_cleanup_retries_total` | `brr.keyspace.cleanup_retries_total` | Counter | `keyspace` | Failed attempts to delete a keyspace's unused files after an update or removal. Retried every 50 ms, and reconciliation waits until one succeeds, so a steady climb means a stuck shard: check the data volume's permissions and health. A keyspace's series first appears with its first failure, at 1, so `increase()` can miss a single failure |
| `brr_coordinator_manifest_fetch_failures_total` | `brr.coordinator.manifest_fetch_failures_total` | Counter | `reason` | Manifest fetches that failed (`reason=access_denied\|credentials_unavailable\|expired_token\|object_store\|filesystem\|invalid_location\|other`). A running shard keeps serving its current data and polls again; a starting shard does not serve until a fetch succeeds. `other` is a fallback that no current failure uses |
| `brr_coordinator_worker_refresh_failures_total` | `brr.coordinator.worker_refresh_failures_total` | Counter | `reason` | Refreshes of the data-plane workers that failed (`reason=channel_closed\|channel_full\|failed\|died\|timed_out`). One failure halts reconciliation until the pod restarts |

The four progress gauges expose snapshot-load progress per keyspace: dashboard
completion as `bytes_done / bytes_expected`, and alert on a stalled fetch as
`files_done < files_expected` with `bytes_done` flat over the evaluation
window. `expected` counts only what the cycle actually has to fetch, so an
incremental update shows a small denominator and an idle or fully-reconciled
keyspace shows `0 / 0` (empty cycles re-stamp the gauges to zero; a failed
cycle leaves the shortfall visible until the retry cycle re-stamps it). See
[content-store spec — Observability](https://github.com/Nextdoor/brr/blob/main/docs/specs/content-store.md#observability)
for the full contract.

The `keyspace.warm.*` family reports the post-GC page-cache warm pass, which
warms a newly-activated version using released residency and available cgroup
memory headroom. It is best-effort by design, so these are diagnostic rather than
alertable: a shard that never warms is correct, only colder. When a cache
hit-rate dip after a data-set update is the symptom, check
`keyspace.warm.skipped_total` by `reason` first. `not_queried` identifies idle
keyspaces; `no_budget` means no measured residency was released or the new
version is empty. `cachestat_unavailable` can mean an old kernel, a denied
syscall, or a data filesystem that failed the startup residency probe. Warming
requires nonzero released residency even when cgroup memory headroom is available. See
[coordinator spec — Post-GC Page Cache Warming](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md#post-gc-page-cache-warming)
for the full contract.

`coordinator.up_to_date_age_seconds` is the recommended single alarm for reconciliation health. The gauge resets near zero on each successful zero-action observation and grows until the next, so in steady state it sawtooths between roughly `0` and the manifest poll interval. While reconciliation is stalled — failing fetches, persistent action failures, a held-back keyspace, or a poisoned loop — the gauge grows without bound. The shard is up to date only when the most recent manifest fetch succeeded *and* the reconciler returned a plan with zero actions and nothing held back against that fetch's snapshot; either condition lapsing causes the gauge to grow. Before the first up-to-date moment (including during startup) the gauge reflects elapsed time since process start. The value is computed at observation time, so it keeps advancing even after the reconciliation loop has exited (e.g. on a poisoned-loop halt). See [coordinator spec — Time since up to date](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md#time-since-up-to-date) for the full contract.

`keyspace.held_back_seconds` names the keyspace behind a growing up-to-date age when one keyspace's problem is holding it back while the rest of the manifest set keeps applying. Alert on it per keyspace and reason, for example `max:brr.keyspace.held_back_seconds{*} by {kube_cluster_name,keyspace,reason} > 1800`. `pending_removal` means a keyspace's manifest is gone; it clears on its own when the removal grace period (default 5 minutes) removes it. `pending_bulk_removal` means more manifests went missing at once than the bulk-removal limit; those keyspaces keep serving for the bulk grace (default 1 day). Check for a wrong manifest path or a cleanup that deleted too much before it runs out. `invalid` and `over_budget` persist until the manifest is fixed or space frees up. `failed_to_load` means the keyspace's add or update keeps failing and is retrying with backoff; its clock runs from the first failure across every failed retry. A cold pod becomes ready without it once it has kept failing for 2 minutes, if the keyspaces the pod lacks fit the startup allowance. See [coordinator spec — Holding Back a Keyspace](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md#holding-back-a-keyspace).

`coordinator.progress_age_seconds` is the alarm for updates that stop landing on a shard without any single keyspace being to blame. It follows `coordinator.up_to_date_age_seconds` but resets while keyspaces are held back, so it does not re-alert on what `keyspace.held_back_seconds` already names. It still grows while manifest fetches fail, while an update never finishes (a download that hangs), and after the reconciliation loop halts. For example, `max:brr.coordinator.progress_age_seconds{*} by {kube_cluster_name,pod_name} > 7200`. See [coordinator spec — Time since progress](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md#time-since-progress).

`keyspace.manifest_age_seconds` and `keyspace.manifest_overdue_seconds` watch datasets that stop publishing, and the age warns before a bucket lifecycle rule that expires manifests by age deletes one. The write time comes from the object store; each pod subtracts it from its own wall clock, using its own latest successful listing. Pods can briefly disagree, after a manifest is rewritten or while one pod's listings fail, and by however far their clocks differ from the store's. Aggregate with `max:` by `keyspace`, which takes the oldest age any pod reports, and leave margin before a lifecycle cutoff. The overdue gauge is nonzero only for manifests that declare `stale_after_secs` (see the [producer manifest format](../integration/producer.md#manifest-fields)). See [coordinator spec — Manifest age](https://github.com/Nextdoor/brr/blob/main/docs/specs/coordinator.md#manifest-age).

## Lifecycle Metrics

| Prometheus | Datadog | Type | Labels | Description |
|-----------|---------|------|--------|-------------|
| `brr_server_phase` | `brr.server.phase` | Gauge | `phase` | Local server lifecycle phase as a one-hot gauge family (`phase=starting|serving|propagating|draining|force_close|done`) |

See [Metrics Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/metrics.md) for exporter behavior, availability semantics, and operator-facing tradeoffs.

## Configuration

### Basic

```toml
[metrics]
enabled = true  # default: true
```

When `enabled = false`, no recorder is installed, all metric handles are no-ops, and the `/metrics` endpoint returns 404.

### Global Tags

Tags applied to every metric emitted by all exporters. Use for cluster or environment identity:

```toml
[metrics.global_tags]
cluster = "shared-default"
env = "prod"
```

### Prometheus (default)

Prometheus is enabled by default. Metrics are served via `GET /metrics` on the HTTP status server.

```toml
[metrics.prometheus]
enabled = true  # default: true; set to false to disable
```

### DogStatsD

Push metrics to a local Datadog agent over UDP. Disabled by default — add the `[metrics.dogstatsd]` section to enable:

```toml
[metrics.dogstatsd]
address = "127.0.0.1:8125"   # default
prefix = "brr"                # optional metric name prefix
```

Data-plane latency histograms are exported as computed quantile/avg/max gauges
(see [Command Metrics](#command-metrics)), not as Datadog distributions. Use
`as_rate()` in Datadog for cumulative counters.

Four low-rate metrics are sent as DogStatsD histograms instead:
`brr.content_store.file_duration_seconds`,
`brr.keyspace.update.phase_duration_seconds`,
`brr.keyspace.warm.duration_seconds` and
`brr.data_plane.stall_duration_seconds`. The Datadog agent aggregates each into
suffixed series, by default `.avg`, `.max`, `.median`, `.95percentile` and
`.count`, so query those rather than the bare name. `.count` is stored as a
rate: use `as_count()` for the number of samples. Each percentile covers one
agent's samples for one flush interval, so they cannot be combined into a
fleet-wide one.

### Running Both Simultaneously

Both exporters can be active at the same time. Prometheus continues to serve `/metrics` for scraping while DogStatsD pushes to the Datadog agent:

```toml
[metrics]
enabled = true

[metrics.global_tags]
cluster = "shared-default"
env = "prod"

[metrics.prometheus]
# enabled by default

[metrics.dogstatsd]
address = "127.0.0.1:8125"
prefix = "brr"
```

When both are enabled, a fanout recorder dispatches every metric operation to both backends.
