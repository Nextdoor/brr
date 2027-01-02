# Metrics

Exports runtime metrics for scraping and optional push without changing the
server's serving behavior.

This spec covers **brr-metrics**, which has two layers split along its module
boundary: the **recording substrate** (per-worker aggregation and export —
generic, knows no specific metric) and the **metric catalog** (every
BRR metric's definition — name, labels, description, pre-resolved handles —
organised by domain: command, sstfile, connection, server, storage, download).
Components keep the *emission*: when to record and with what value. See
[Metric Catalog](#metric-catalog) for where each metric's behavior is
documented.

## Purpose

The metrics facade gives every component a cheap, backend-agnostic way to record
metrics and gives operators a single recorder/export path (Prometheus and/or
DogStatsD). Instrumentation must be cheap enough for production use and safe to
disable without changing how the shard serves traffic.

## Responsibilities

- Provide the shared recording facade that components record into, and the
  per-worker aggregation the hottest data-plane metrics ride instead
- Own every BRR metric's definition in the domain catalog and register all
  `# HELP` descriptions at init; components own only emission
- Stay a dependency leaf: label vocabularies are crate-owned enums (or plain
  `&str`/`u16`), never types imported from emitting crates, so every crate can
  depend on brr-metrics without cycles
- Install the recorder and expose Prometheus metrics on `/metrics` when enabled
- Optionally send the same metrics to DogStatsD
- Attach configured global tags to exported metrics

## Recording Paths

There are exactly two recording paths:

- **Control plane: straight through the facade.** Connection lifecycle,
  download, and keyspace-update metrics record directly against the
  downstream exporters — these paths run at per-connection / per-download /
  per-update rates, where a shared atomic per record is negligible. Both
  exporters aggregate client-side between their own flushes (the Prometheus
  recorder is an in-process registry scraped on demand; the DogStatsD
  exporter sums counters and buffers histogram values, shipping on its own
  interval), so no extra batching layer sits in between. The few control-plane
  histograms (`content_store.file_duration_seconds`,
  `keyspace.update.phase_duration_seconds`,
  `keyspace.warm.duration_seconds`,
  `data_plane.stall_duration_seconds`) reach the exporters natively: a
  rolling summary in Prometheus, the plain agent-aggregated histogram type in
  DogStatsD (not the premium distribution type).
- **Data plane: per-worker aggregation.** The hottest metrics never touch the
  facade per record — see the next section.

A metrics housekeeping task runs on a 5-second interval and:
1. Calls `data_plane::publish()`, emitting the per-worker aggregation's shared
   mirror through the facade.
2. Calls `PrometheusHandle::run_upkeep()` (when Prometheus is enabled) so the
   recorder drains its internal buffers promptly.

Exported metrics are therefore eventually consistent — they reflect the state
as of the most recent flush/publish, not real-time.

## Per-Worker Aggregation (Data Plane)

The hottest data-plane metrics — command duration, the SST block-read
counters/latencies, and the per-keyspace access counter
(`command.count{cmd, keyspace}`) — never touch the facade per record. The
record path performs no atomic operations: each worker accumulates into a
plain thread-local (`+=` into a struct field or histogram bucket), so a record
costs a few nanoseconds, generates no cross-core cache traffic, and stays
cheap enough to leave enabled at full production load. Atomics happen only at
the once-a-second drain.

Aggregated latencies accumulate into a fixed-layout bucket histogram: the bucket is
selected directly from the value's IEEE-754 exponent bits (a shift and a clamp
— no `ln`), the layout spans `[1 ns, 2^32]` with 64 sub-buckets per power of
two (~0.8% relative quantile error), and one layout serves both latencies
(seconds) and sizes (bytes). Memory is bounded by the fixed bucket count
(~4,000 buckets ≈ 32 KiB per histogram per worker) regardless of throughput.
On publish, the merged bucket counts are summarised into a downstream **gauge
family** — `<name>.p50`, `.p90`, `.p95`, `.p99`, `.p999`, `.avg` (the
bucket-weighted mean), and `.max` (the representative of the highest non-empty
bucket; `.avg` and `.max` carry the same ~0.8% bucket resolution as the
quantiles). The mirror resets on publish, so each gauge reflects the most
recent interval. No histogram or distribution is ever emitted for these
families.

The local accumulator is non-atomic, so it must only ever be touched by its
owning thread — both the hot-path writes and the periodic merge. This requires
a runtime with no task migration (compio's thread-per-core data plane, not
work-stealing Tokio).

Lifecycle, via `brr_metrics::data_plane`:

1. Each data-plane worker calls `install()` once at startup.
2. The worker drains its accumulator into a process-global atomic mirror on
   its **own thread** every `DRAIN_INTERVAL` (1 second). The interval is the
   aggregation's staleness budget and is owned by brr-metrics; the runtime
   loop that drives it lives with the worker.
3. The metrics housekeeping task calls `publish()` every 5 seconds, emitting
   the mirror through the facade — counter deltas through pre-resolved
   handles, latency quantiles as the gauge families described above.
4. When a worker stops serving (its accept loop exits), it performs one final
   drain on its own thread, so the tail recorded since the last tick survives
   shutdown.

### Keyspace-Tagged Counters

`keyspace` is a dynamic label — names are data, not a vocabulary — so the
per-keyspace counters (`command.count`, `keyspace.key.read`) cannot be
enum-indexed like the other aggregated
families. Instead, each distinct keyspace name is assigned a dense, stable
slot at first sighting by a process-global registry (capped at the full `u16`
range, 65,536; slots are never reclaimed), along with the resolved counter
handles the flush task publishes that slot's deltas through.

Each worker's local row vector grows to the registry's slot count at its
once-a-second drain, never on the hot path. Per-worker aggregation is the
**only** recording path: a record against a slot the worker hasn't picked up
yet is dropped, an accepted telemetry loss bounded by one `DRAIN_INTERVAL` per
worker per newly added keyspace. A keyspace that registers after the slot range is exhausted is
never counted (unreachable in practice — per-keyspace label cardinality breaks
the metrics backend long before 65k names).

## Tradeoffs and Constraints

- Instrumentation must stay lightweight on the hot path so metrics can remain
  enabled in production: the data-plane hot path records into the per-worker
  aggregator (a plain `+=`, no atomics, no cross-core contention); everything
  else is control-plane rate, where a facade record is negligible.
- When metrics are disabled, the server should continue working normally and
  the HTTP metrics endpoint should not expose stale data.
- Data-plane latency percentiles are computed in-process and exported as plain
  gauges, not as Datadog distributions or Prometheus summaries. This keeps
  per-pod and per-`cmd` quantiles correct and cheap, but a computed quantile is
  not mergeable: the true fleet-wide percentile cannot be recovered, only
  bounded — it lies between the min and max of the per-pod values. Dashboards
  aggregate the per-pod gauges with `max` for a conservative upper bound (never
  hiding a slow pod); `avg` would understate the tail. This is the deliberate
  trade-off for avoiding the distribution metric type. The control-plane
  histograms are exempt: at their rates the native exporter types are fine.
- Exported metrics are eventually consistent due to periodic flush — there is a
  brief delay between when a metric is recorded and when it appears in exports.
- Every metric definition (name, labels, `# HELP` text, handles) lives in
  brr-metrics' catalog and is registered once at `init`; emitting crates hold
  only handles and decide when to record. The catalog stays a dependency leaf
  by expressing labels as enums it owns, never as domain types.
- The per-worker aggregation path is only sound on runtimes without task
  migration; metrics recorded from Tokio (control plane) go straight through
  the facade to the exporters, never the per-worker aggregator.

## Export Behavior

Configuration:

```toml
[metrics]
enabled = true

[metrics.prometheus]
enabled = true

[metrics.dogstatsd]
address = "127.0.0.1:8125"
prefix = "brr"

[metrics.global_tags]
cluster = "shared-default"
env = "prod"
```

Behavior:
- If `[metrics].enabled = false`, no exporters are active
- If Prometheus is enabled, `/metrics` serves Prometheus text format
- If Prometheus is disabled, `/metrics` returns `404 Not Found`
- If DogStatsD is configured and metrics are enabled, metrics are also pushed to
  the configured agent over UDP
- Prometheus and DogStatsD may run at the same time
- Global tags apply to all enabled exporters

### DogStatsD Origin Detection

When DogStatsD is enabled and the `DD_ENTITY_ID` env var is set (typically via
the Kubernetes downward API mapping `metadata.uid`), the server appends a
`dd.internal.entity_id:<value>` tag to every DogStatsD packet. The Datadog
agent strips that tag on receipt and substitutes the corresponding pod
metadata (e.g. `pod_name`, `kube_stateful_set`, `kube_replica_set`), letting
metrics be attributed to the source pod over UDP. Without this tag the agent
falls back to the host-tag of the receiving DaemonSet, collapsing pods that
share a node into a single series.

This tag is DogStatsD-only; Prometheus output is unaffected. If
`DD_ENTITY_ID` is unset or whitespace-only, no tag is emitted and DogStatsD
behaves as before.

## Metric Catalog

Every metric's definition lives in brr-metrics' catalog, organised by domain;
the component that emits a metric documents its meaning and behavior with the
component's own spec. See:

- **Connection and command metrics** — [RespProtocolServer](./resp-protocol-server.md#metrics)
- **Per-keyspace command and query counters** — [KeyspaceStore](./keyspace-store.md#metrics)
- **Storage snapshot gauges** (keyspace count, reconciliation age, cache capacity) — [Coordinator](./coordinator.md#metrics)
- **Coordinator failure counters** — `coordinator.manifest_fetch_failures_total{reason}`,
  `coordinator.worker_refresh_failures_total{reason}` and
  `keyspace.cleanup_retries_total{keyspace}` — [Coordinator](./coordinator.md#metrics)
- **Post-GC page-cache warm metrics** — `keyspace.warm.advised_bytes_total`
  (counter), `keyspace.warm.budget_bytes` (gauge),
  `keyspace.warm.duration_seconds` (histogram), and
  `keyspace.warm.skipped_total{reason}` (counter), all labelled `keyspace` —
  [Coordinator](./coordinator.md#post-gc-page-cache-warming). Recorded by the
  warm pass as it runs, not sampled; `reason` is a crate-owned label vocabulary,
  so every skip is countable without reading logs
- **Lifecycle phase** (`server.phase`) — [ShardServer](./shard-server.md#metrics)
- **SST block-read metrics** (cache hit/miss, fetch latency, block size) — [Metrics Reference](../operations/metrics.md#sst-block-read-metrics)

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| Metrics are disabled | No exporters are active and `/metrics` returns 404 |
| Prometheus is enabled and DogStatsD is not configured | `/metrics` returns Prometheus text and no DogStatsD traffic is sent |
| DogStatsD is configured and Prometheus is disabled | Metrics are pushed to DogStatsD and `/metrics` returns 404 |
| Both Prometheus and DogStatsD are enabled | Both exporters receive the same metrics; data-plane latencies reach each exporter as a computed quantile/avg/max gauge family, control-plane histograms as the exporter's native type (Prometheus rolling summary, DogStatsD histogram — never a distribution) |
| A data-plane worker stops serving mid-interval | Its accept loop performs a final same-thread drain on exit, so metrics recorded since the last periodic drain are published by the next flush rather than lost |

## Related Documentation

- [Metrics Reference](../operations/metrics.md)
- [HttpStatusServer](./http-status-server.md)
- [RespProtocolServer](./resp-protocol-server.md)
- [KeyspaceStore](./keyspace-store.md)
- [Coordinator](./coordinator.md)
- [ShardServer](./shard-server.md)
