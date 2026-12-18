# Storage

## Storage format

Keys and values are stored in [RocksDB's Sorted String Table](https://github.com/facebook/rocksdb/wiki/A-Tutorial-of-RocksDB-SST-formats) (SST) file format — a block-based format that provides file-level indexing and bloom filters. With index and filter data pinned in memory, any point lookup resolves to at most a single disk block read. User keys and values are both opaque byte arrays capped at 1 MiB by default; both caps are configurable via `[storage].max_user_key_size` and `[storage].max_value_size`. Entries exceeding the caps surface a corruption-class read error rather than being silently returned, so producers writing larger entries must raise the caps on the serving side to match. brr does not interpret value contents — serialization format (protobuf, JSON, Avro, etc.) is the producer/consumer's choice.

## Read path

brr opens SST files with buffered I/O and serves block reads through Linux's `io_uring` interface. The kernel's page cache acts as the data cache: hot blocks are served from RAM via the page-cache-backed file descriptor; cold blocks page in from disk while the serving thread continues processing other requests.

Two settings change this path:

1. **`[storage].enable_mmap`** (default `true`) — Each SST file is also memory-mapped. Reads optimistically serve page-cache-resident blocks via mmap after checking residence with `cachestat(2)` (or `mincore(2)` on kernels older than 6.5), falling back to io_uring for cache misses. **Note the trade-off:** there is a known race between the residence check and the memcpy that follows it, so a major page fault can temporarily stall the event loop on a disk read. Monitor major page faults. Measured hot-block latency can drop to ~750ns (the residency probe still requires a syscall) at the cost of that worst-case stall. Set it to `false` to serve every read through io_uring.

2. **`[storage].direct_io = true`** (opt-in) — All SST reads issue io_uring submissions against `O_DIRECT` file descriptors using aligned buffers. Forces `enable_mmap` off because mmap requires buffered I/O. Useful for benchmarking cold-path performance.

Approximate latency profile:
- **Hot data** (in page cache, mmap fast path): ~750ns via mmap + cachestat/mincore + memcpy
- **Hot data** (in page cache, `enable_mmap = false`, buffered + io_uring): ~10μs — io_uring batch reaping, no disk
- **Cold data** (on NVMe): ~50-100μs — io_uring batch reaping (~10μs) plus NVMe device latency (~50μs), without blocking other requests
- **No user-space block cache by default** — an [experimental compressed block cache](https://github.com/Nextdoor/brr/blob/main/docs/specs/block-cache.md) is available as an opt-in

When `[storage].direct_io = true` is set (or `BRR_DIRECT_IO=1` for `serve-in-place` benchmarks), both mmap and page cache are bypassed entirely, forcing file reads through io_uring with direct I/O (experimental block-cache hits can still avoid I/O).

## Key storage

Keys are stored in SST files **without** the keyspace prefix — only the raw key bytes:

```
Client sends: GET keyspace:raw_key
Server stores: raw_key → value
```

The keyspace prefix is used for routing (selecting the correct storage instance) and hash slot computation. The server strips it before lookup, matching the SST file format produced by the batch layer.

## Hash slot computation

Hash slot is computed on the **full key** (including keyspace prefix):

```
slot = CRC16(keyspace:raw_key) mod 16384
```

Unless a [hash tag](https://valkey.io/topics/cluster-spec/#hash-tags) overrides it — if the key contains `{...}` with non-empty content, only the content between the first `{` and `}` is hashed. This allows related keys to co-locate on the same shard.

The offline batch layer and online serving layer must use identical hash slot computation. Any divergence causes keys to route to the wrong shard.

## Per-keyspace storage

Each keyspace has its own storage instance, providing:

- **Independent updates** — Keyspaces can be refreshed on different schedules without affecting each other
- **Atomic swap by default** — Workers adopt a complete new keyspace snapshot; opt-in progressive activation replaces one slot group at a time. Workers and replicas can switch at different times
- **Content-addressable deduplication** — Unchanged SST files are hard-linked across versions, so page cache entries carry over to the new version without re-reading from disk

## Related

- [Data Model](data-model.md) — Keyspaces, key format, routing
- [Memory Management](../operations/memory.md) — Page cache and sizing guidance
- [Architecture](architecture.md) — Process architecture and thread model
- [Producer Guide](../integration/producer.md) — How datasets are generated
