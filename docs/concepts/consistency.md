# Consistency Guarantees

Brr serves immutable snapshots and prioritizes read availability while updates
propagate. There is no cluster-wide activation barrier.

## Per-key Consistency

A successful lookup returns a complete value from one immutable slot-group
snapshot, or a miss. In-flight reads retain their previous view while workers
adopt a replacement; values are never assembled from different versions.

## Snapshot Visibility

By default, each worker adopts a complete new keyspace snapshot atomically.
Workers, replicas, shards, and different keyspaces can adopt updates at different
times, so separate requests may observe different versions.

With `[storage].progressive_activation_steady_state = true`, steady-state updates
replace one local slot group at a time. A keyspace can then contain both source
and target manifest versions until activation completes. Each group remains
internally coherent. Startup and initial keyspace loads still activate atomically.

## Multi-key Operations

MGET and multi-key EXISTS require every key to hash to the same slot, even on a
single-shard server. Within one keyspace those keys therefore use the same slot
group. A request spanning keyspaces through a shared hash tag can observe
independently updated versions of those keyspaces.

SCAN across multiple calls does not pin a snapshot and can repeat keys during
updates. See the [RESP spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/resp-protocol-server.md#scan) for cursor
restart behavior in atomic and progressive modes.

## Freshness and Failures

Manifest polling defaults to 30 seconds (`[storage].poll_interval_secs`). This is
a discovery cadence, not an upper bound on visibility: downloading, validation,
activation pacing, retries, and worker refresh add delay. A failed update can
leave old data serving indefinitely; a halted progressive rollout can retain a
mixed view until restart. There is no read-your-writes guarantee after publishing
a manifest.

Monitor [update metrics](../operations/metrics.md#reconciliation-metrics) and
`/status` to distinguish convergence from stale or partially activated data.
