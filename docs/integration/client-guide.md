# Client Guide

How to connect to brr from Valkey client libraries.

## Connection Patterns

Brr speaks the Valkey cluster protocol. Use any Valkey client library with cluster mode enabled. In Kubernetes, connect to the cluster entry-point service (`brr.<namespace>.svc`) — this routes to any pod and serves as the initial endpoint for topology discovery via `CLUSTER SLOTS`. See [Kubernetes Deployment](../getting-started/kubernetes.md) for service architecture details.

### Key Format

All keys must include a keyspace prefix:

```
keyspace:key
```

The keyspace determines which keyspace snapshot serves the key. The full key (including keyspace) determines the hash slot for shard routing.

### Cluster-Aware Clients

Use cluster-aware clients (e.g., `redis-py` with `RedisCluster`, `jedis` with `JedisCluster`) for multi-shard deployments. These clients:

1. Call `CLUSTER SLOTS` to discover shard topology
2. Route commands directly to the correct shard
3. Follow `MOVED` redirects automatically

### Single-Shard Clients

For single-shard deployments, a standard Valkey client works without cluster mode.

## Read-Only Semantics

Brr is read-only. Any write command (SET, DEL, LPUSH, etc.) returns an error:

```
-ERR unknown command 'SET'
```

Use GET, MGET, and EXISTS for lookups, and SCAN to enumerate local keys.
MGET and multi-key EXISTS require all keys to hash to the same slot; use a shared
hash tag or separate requests for unrelated keys. SCAN visits only the answering
node's local data, so scan one node per shard to cover a cluster.

## Compressed Values

Brr returns stored value bytes verbatim; it never transforms them. Keyspaces
produced with the producer's `compressValues` option store values larger than
90 bytes as standalone zstd frames (level 15) whenever that is smaller than the
raw value. Clients of such keyspaces must
check whether a returned value begins with the zstd frame magic `28 B5 2F FD`
and decompress it if so; values at or below 90 bytes, and larger values that
did not shrink, arrive raw.

## Pipelining

Brr supports Valkey pipelining for efficient batch operations. Internally, brr processes pipelined commands in batches of `max_pipeline_depth` (default: 64). When a client sends more than 64 commands in a single pipeline, brr processes the first 64, flushes responses, then processes the next batch. This is transparent to clients — all commands are executed and all responses are returned. The batching bounds internal memory usage and ensures responses flow back to the client incrementally rather than buffering unboundedly.

## Related

- [Valkey API](valkey-api.md) — Full command reference
- [Data Model](../concepts/data-model.md) — Key format and keyspace routing
- [Clustering](../concepts/clustering.md) — Multi-shard topology
