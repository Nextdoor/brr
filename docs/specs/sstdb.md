# brr-sstdb

This is the server's SST serving engine. The optional userspace block cache
remains experimental and is disabled by default.

A read-only, io_uring-native alternative to the RocksDB read path that serves point lookups and range scans over externally-produced SST files.

## Purpose

RocksDB's read path couples the number of OS threads to disk queue depth: each `MultiGet` call blocks its thread while waiting for I/O, so achieving high disk parallelism requires proportionally many threads. Those same threads also compete for CPU on block cache lookups, decompression, and index traversal. In practice this coupling becomes a bottleneck past ~250K QPS — adding more threads for I/O concurrency adds contention on cache and index structures, while reducing threads to ease contention starves the disk queue.

The SST storage engine breaks this coupling by using io_uring for fully asynchronous, non-blocking disk I/O. A small fixed-size pool of uring threads can sustain high disk queue depth without blocking, while cache and index operations run independently. This lets the engine scale read throughput without the thread-count tradeoff inherent in RocksDB's synchronous model.

## Responsibilities

- Serve point lookups and range scans across one complete snapshot of SST files
- Reserve fixed metadata against a shared memory budget when an `SstCache` is supplied
- Support atomic version swaps without interrupting in-flight queries
- Validate snapshot integrity (non-overlapping file ranges, no tombstones) at build time

**Writes are explicitly out of scope.** SST files are produced externally (by Spark/the write pipeline) and this engine only reads them.

## Tradeoffs and Constraints

- **Memory reservations are conditional on `SstCache`.** When supplied, index
  metadata, bloom filters, and dictionaries reserve against its shared budget;
  opening can fail if that budget is exceeded. The storage coordinator creates
  it only when `experimental_block_cache` is enabled. The optional block cache is
  experimental; when enabled, it participates in the logical budget but
  currently has a resize limitation documented in
  [Block Cache](./block-cache.md#dynamic-capacity).
- **All index data is pinned at open.** Point lookups never do I/O for index resolution, but every open store pays a fixed memory cost for its indices and bloom filters. This favors lookup latency over memory flexibility.
- **io_uring thread pool is fixed-size.** The pool does not grow under load. This bounds resource usage but means throughput is capped by pool size × per-thread concurrency.
- **Single layer only.** The engine serves exactly one complete snapshot. Incremental overlays and deeper LSM hierarchies are not supported.

## Compatibility

The single-file reader ([brr-sstfile spec](./sstfile.md)) defines the supported format versions, compression codecs, checksum types, and explicit rejection rules.

---

## Architecture

The engine has three layers:

1. **SstCache** — an optional process-global memory coordinator (shared across all keyspaces when enabled). Tracks fixed overhead for all open stores and, when enabled, owns the experimental block cache. See [block-cache spec](./block-cache.md) for the cache design and limitations.
2. **ReadOnlySstStore** — per-slot-group, immutable after construction. Holds the flat index and metadata for one complete snapshot of SST files. Thread-safe (`Send + Sync`).
3. **StoreHandle** — per-thread, holds io_uring file descriptors bound to a specific uring thread. Not thread-safe (`!Send`).

---

## Snapshot Store

A store holds exactly one complete snapshot: a set of non-overlapping SST
files that together contain every key of the dataset version being served.
There is no incremental layer — an update replaces the snapshot wholesale
(reusing unchanged files by content address).

**Tombstones are not permitted.** A snapshot is complete, so a deletion entry
is a semantic bug (there is nothing beneath the snapshot to delete). The
engine rejects SST files that report tombstones at build time.

---

## Flat Index

At open time, all separator keys from all SST files are extracted and materialized into a single sorted array. This trades memory (one entry per data block) for zero-varint-decoding on the lookup hot path — a single binary search resolves any key to its data block.

**Construction:** Files are sorted by max key (non-overlapping within a compacted snapshot), all separator key/block handle pairs are extracted, and the raw per-file partition index blocks are dropped.

**Limits:**
| Dimension | Max |
|---|---|
| Files per snapshot | 65,535 |
| Total separator key data per snapshot | 4 GB |
| Single separator key length | 65,535 bytes |

---

## Point Lookup Path

### Bloom Filter vs Index: When Each Applies

The bloom filter and the `SharedIndex` serve different purposes in the lookup path:

- **SharedIndex** resolves a key to the correct **data block**. It always finds a candidate block (via `partition_point`), even if the key doesn't exist in the file — because separator keys define block boundaries, not key membership. It compares the separators from `take_data_block_entries()` bytewise against bare user keys; that is sound because `SstReader::open` rejects files whose index keys are internal keys (`rocksdb.index.key.is.user.key` 0 or absent, i.e. multi-version files), whose trailer-carrying separators would otherwise resolve lookups to the wrong block.
- **Bloom filter** determines whether the key is **actually present in the file**. It can rule out the file entirely, saving a data block read.

RocksDB uses the same two-stage approach: the index finds the block, the bloom filter avoids reading it. The bloom check runs *after* index resolution because the bloom filter is per-file (or per-partition), not per-block.

By default the bloom gates **only the disk read**. The in-memory tiers — block cache, then resident-mmap borrow — already hold the actual block bytes, so they search directly and skip the bloom entirely. This keeps the warm present-key hot path from paying a bloom check it cannot benefit from; the cost is that an absent key whose block is neither cached nor resident pays a cache lookup and a residency probe before the bloom rejects it (e.g. `EXISTS` on a missing cold key). The default sequence is:

```
1. SharedIndex resolves key -> (reader_idx, block_handle)
2. Block cache lookup: on hit, search the cached block bytes
3. Resident-mmap probe: if the block's pages are resident, search them borrowed (no I/O, no allocation)
4. Bloom filter for reader_idx: if definitely absent, skip the read
5. Read data block (uring read -> verify checksum -> decompress -> parse -> insert into cache)
6. Search block for user key
7. If found -> return value
```

GET and multi-GET share this ordering (`try_in_memory`, then bloom, then `read_and_use_data_block`). Range scans use cache -> read with no residency probe and no bloom — their cold, sequential sweeps would mostly waste a per-block probe, and a range has no single key to test.

### Bloom-First Ordering

`[storage].bloom_filters_first = true` (default `false`) moves the bloom probe
ahead of the in-memory tiers: step 4 runs before steps 2–3. A bloom negative is
definitive — there are no false negatives over a complete snapshot — so an
absent key then returns without the block-cache lookup or the residency-probe
syscall. Multi-GET applies the same reordering per block group: bloom-rejected
keys drop out before the group's in-memory search, and a group whose keys are
all rejected is skipped entirely.

The trade, measured by `benches/bloom_vs_read.rs` (1M keys, partitioned bloom
at 10 bits/key, page-cache-resident fixture): an isolated probe costs ~80ns
cache-warm, while the residency syscall alone costs ~200ns and a full resident
lookup ~0.9µs uncompressed (~2.2µs zstd+dict). End to end, bloom-first cuts a
warm absent-key GET from ~1.1µs to ~235ns (uncompressed; ~2.2µs to ~253ns
zstd+dict) and adds ~190–320ns (~14–17%) to a warm present-key GET — more than
the isolated probe, because under real GET traffic the filter partitions
compete for CPU cache with block data. Break-even on this fixture sits near a
15–20% absent-key rate; below that the default ordering is cheaper. False
positives (~1% at 10 bits/key) pay both the probe and the lookup it failed to
skip.

Results are identical under either ordering; only the work performed differs.
The flag has no effect when `use_bloom_filters` is false, and like that flag it
is read at store-open time. For `serve-in-place` benchmarks, which do not read
the TOML config, `BRR_BLOOM_FIRST=1` enables the ordering the same way
`BRR_NO_BLOOM=1` disables filters (only the literal value `1` activates it).

### Disabling Bloom Filters

Bloom filter use is an operator opt-out: `[storage].use_bloom_filters = false`
(default `true`). When disabled, stores open without loading any filter blocks
and the read path behaves exactly as if the SST files carried no filters:

- **Open:** filter blocks are never read or pinned. The store's bloom overhead
  is zero, shrinking its fixed-overhead reservation and leaving more of the
  memory budget for the block cache (or the kernel page cache).
- **Point lookups:** the bloom step (step 4 of the sequence) disappears. A key
  whose block is neither cached nor resident always pays the disk read, even
  when the key is absent from the snapshot.
- **Multi-get:** every block group that misses the in-memory tiers is read,
  even when all of its keys turn out to be absent.
- **Range scans:** unaffected — blooms are never used for scans.
- **Property-driven format acceptance is unchanged.** Files whose properties
  declare an unsupported filter configuration (a Ribbon filter-policy name,
  a prefix-only filter) are still rejected at open. Detection that requires
  parsing filter block contents — a Ribbon filter behind a stale or missing
  policy property — no longer happens, because the blocks are never read.
  This is safe: filter contents are never consulted with the flag off, so an
  undetected unsupported filter cannot influence lookup results.
- **Filter blocks are not verified.** Skipped filter blocks are never read,
  so their checksums are not checked at open. Corruption confined to filter
  blocks goes unnoticed — and is harmless — while the flag is off.

The tradeoff is per-lookup CPU and pinned memory versus absent-key I/O. Every
probe hashes the key on the point-lookup hot path, and pinned filters cost
~10 bits per key per file against the shared memory budget. Because a
snapshot's files are non-overlapping, the index resolves a key to exactly one
candidate block — so a bloom rejection saves at most one read, and only for
keys absent from the snapshot. Workloads that query almost exclusively
present keys pay the probe and pinning cost without ever collecting the saved
read. Workloads with a meaningful absent-key rate (e.g. `EXISTS`-heavy
probing) should keep filters enabled: without them, every cold absent key
becomes a full block read.

The setting is read at store-open time. Changing it affects only stores opened
afterwards; a process restart is required to apply it to already-open stores.

For `serve-in-place` benchmarks, which do not read the TOML config,
`BRR_NO_BLOOM=1` disables bloom filters the same way `BRR_SKIP_CHECKSUMS=1`
disables data-block checksum verification. Only the literal value `1`
activates the override.

### Multi-Get

Batch lookups resolve all keys through the flat index, then group them by `(reader_idx, block_handle)`. Each unique data block is read once, and all keys targeting that block are looked up from the same decompressed block. This explicit block-level deduplication avoids redundant disk reads when keys cluster in the same block — common for keys with shared prefixes.

---

## Range Scan Path

Range scans return key-value pairs in a half-open interval `[start_key, end_key)`, up to a caller-specified `limit`.

1. **Index resolution:** `SharedIndex::resolve_range(start, end)` uses two `partition_point` calls to find all data blocks whose separator key spans overlap the range. This is O(log N) where N is the total number of data blocks in the store.
2. **Block scan:** Each resolved block is read (block cache check → io_uring read on miss → decompress into scratch), then `scan_in_block(start, Some(end))` iterates entries in [start, end) over the borrowed bytes, deduplicating by user key (first entry wins — highest sequence number).
3. **Concatenation:** Because files are non-overlapping and blocks within a file are sorted, the per-block results are already in global sorted order. They are concatenated without re-sorting.
4. **Limit enforcement:** The scan stops once `limit` entries are collected. The caller controls output size to bound memory and latency for large ranges.

### Positioned Scan Cursor

The internal `EngineScanCursor` used by BRR SCAN is a coarse forward-progress
token, not an exact item identifier.

- The cursor encodes the current block index and a quantized intra-block
  position token.
- The quantized token may resume at or before the exact next unread entry in the
  block.
- As a result, resumed scans may return duplicates.
- Resumed scans must not skip unread keys for a stable snapshot.
- If stopping exactly at the requested `limit` would return the same coarse
  resume token, the engine continues scanning within the current bucket and may
  return more than `limit` keys so the next cursor advances.
- As a temporary safety valve, one positioned scan call refuses to materialize
  more than `10000` keys. If a coarse cursor would need more than that to
  advance, the scan returns an error instead of truncating and risking skipped
  keys.

### Bloom Filters

Bloom filters are **not used** during range scans. A bloom filter answers "is this specific key in the file?" — it cannot answer "are there any keys in [start, end)?". Every block in the resolved range is read unconditionally.

### Cost

| Scenario | Index I/O | Data I/O |
|---|---|---|
| All blocks cached | 0 | 0 |
| No blocks cached | 0 | 1 read per block in range |

The number of data blocks read is proportional to the range size, not the total store size.

---

## Memory Budget

When an `SstCache` is supplied, the SST engine reserves fixed store overhead
against its shared memory budget. The server supplies it only when the
experimental block cache is enabled. With the cache disabled, metadata still
consumes memory but no `SstCache` reservation limit is enforced.

### SstCache

The single memory coordinator for the SST read path, created when the experimental block cache is enabled and shared across all keyspaces and version swaps.

- **Fixed-overhead reservations:** When a store opens, it reserves its fixed overhead (index + bloom + dict bytes). When the store is dropped, the reservation is released. Reservation fails if the budget would be exceeded.
- **Experimental block cache:** When enabled, a shared `moka::sync::Cache` stores compressed blocks (`RawBlock`). Data-plane threads read lock-free; inserts and maintenance run on the background core. See the [block-cache spec](./block-cache.md) for the full design and known dynamic-capacity limitation.
- **Observability:** Total budget, committed overhead, effective capacity, current cache weight, and cumulative hit/miss counts.

### Components

| Component | Sizing |
|---|---|
| **Block cache** | Optional and experimental; logical residual after overhead; W-TinyLFU eviction via moka ([spec](./block-cache.md)) |
| **Flat index entries** | 24-byte entries plus 8-byte key prefixes per data block on 64-bit targets, plus a sampled search index |
| **Flat index key data** | Sum of all separator key bytes |
| **Bloom filters** | ~10 bits per key per file, pinned at open; zero when `use_bloom_filters = false` |
| **Compression dictionaries** | One per file (if present), pinned at open |

### Budget Constraint

With the experimental block cache enabled, the logical budget is:

```
total_budget = block_cache_capacity + sum(all stores' overhead)
```

Where each store's overhead is `index_bytes + bloom_bytes + dict_bytes`. The logical block cache capacity is the residual:

```
block_cache_capacity = total_budget - committed_overhead
```

All keyspaces share one block cache. A cold keyspace's blocks are naturally evicted to make room for a hot keyspace — no explicit rebalancing needed.

### Reserve/Release Protocol

When a store opens, it reserves its fixed overhead from the `SstCache`. When a store is dropped, the `Reservation` handle releases the overhead back.

**Opening a store:**

1. Open all SST files, build `SharedIndex`, extract metadata.
2. Compute fixed overhead: `index_bytes + bloom_bytes + dict_bytes`.
3. Call `sst_cache.try_reserve(overhead)`:
   - Acquires mutex, checks `committed + overhead <= total_budget`.
   - If insufficient, returns error with a breakdown of what's committed.
   - Updates committed total, releases mutex.
   - If the experimental block cache is enabled, the logical residual capacity becomes `total_budget - new_committed`. The underlying moka cache is not resized yet; see [Block Cache: Dynamic Capacity](./block-cache.md#dynamic-capacity).
   - Returns `Reservation` handle.
4. Store holds the `Reservation`; dropping the store drops the reservation.

**Version swap across keyspaces:**

```
                        committed_overhead    logical cache capacity
initial:                0                     1000
keyspace A opens:       200                   800
keyspace B opens:       200 + 150 = 350       650
keyspace A swaps v2:    350 + 220 = 570       430   (old A still alive)
keyspace A v1 drops:    570 - 200 = 370       630   (reservation released)
```

Multiple stores from different keyspaces can be alive simultaneously. During a version swap within one keyspace, both the old and new store for that keyspace are briefly alive, further reducing the cache. This is expected and bounded.

### Block Cache Capacity Limitation

The residual cache capacity is currently logical only. Moka 0.12 does not
expose a public resize API, so reserving fixed overhead does not immediately
evict blocks from the underlying cache. This limitation applies only when the
experimental block cache is enabled and is documented in
[Block Cache: Dynamic Capacity](./block-cache.md#dynamic-capacity).

### Observability

Metrics are split across two levels:

**Global (from `SstCache`):** aggregate cache state, no per-store attribution.

| Method | Returns |
|---|---|
| `total_budget()` | Total memory budget at creation |
| `committed_overhead()` | Sum of all live stores' reserved overhead |
| `effective_capacity()` | Logical block cache capacity (budget - overhead) |
| `weighted_size()` | Current weight of cached blocks when the experimental cache is enabled |
| `stats()` | Cumulative `(hits, misses)` |

The block cache is a shared pool — there is no per-store or per-keyspace breakdown of cache usage. Hot keyspaces naturally dominate via eviction.

**Per-store:** Fixed overhead breakdown (flat index, bloom filters, compression dicts) plus logical block cache capacity and usage. This allows operators to see which stores are consuming overhead budget and how much headroom remains for block caching.

`ReadOnlySstStore::memory_usage()` returns this breakdown as a
`MemoryUsage { index_bytes, bloom_filter_bytes, compression_dict_bytes }`.
The storage layer sums it across a keyspace's slot-group stores and exports it
per keyspace at load time as `keyspace.memory_bytes{keyspace, component}` (see
[KeyspaceStore: Metrics](./keyspace-store.md#metrics)).

---

## Opening the Store

Opening is a two-phase process:

1. **Build the store:** Open all SST files, build the flat index, validate snapshot integrity (non-overlapping ranges, no tombstones), extract metadata, compute fixed overhead, and reserve it against the memory budget. If an `SstCache` is supplied and its budget would be exceeded, the open fails. The resulting store is thread-safe and immutable. A `verify_checksums` flag controls whether data-block reads verify checksums on the hot path; metadata checksums are always verified at open time regardless. Computing checksums on each block contributes a significant fraction of CPU and can reduce throughput in CPU-bound scenarios by ~10%, but is the safest option and generally performant enough to not be noticed. Operators can disable data-block checksums for throughput-critical deployments via `[storage].verify_checksums = false` in the TOML config (or `BRR_SKIP_CHECKSUMS=1` for `serve-in-place` benchmarks). When `use_bloom_filters = false`, file opens additionally skip all filter block reads (see [Disabling Bloom Filters](#disabling-bloom-filters)).
2. **Create per-thread handles:** Each uring worker thread opens its own file descriptors, reusing the file IDs from step 1 so all threads share block cache entries.

With buffered mmap enabled, metadata opening also acquires a shared serial
`brr-mmap-reclaim` thread on the control plane. Each worker still maps every SST
independently; no mapping or reference-count operation is added to the GET path.
The reclaimer inherits control-plane scheduling and CPU affinity (and is included
in the server's startup pinning transition). Direct I/O and mmap-disabled stores
do not acquire a reclaimer.

---

## Per-Entry Size Limits

`ReadOnlySstStore` carries an `EntrySizeLimits { max_user_key_size, max_value_size }` policy that is applied on every data-block entry walked while serving a request. Defaults are 1 MiB for both, matching the documented storage spec; operators can override either via `[storage].max_user_key_size` and `[storage].max_value_size` (accepted as plain integers or Kubernetes-style quantity strings like `"8Ki"` / `"16Mi"`).

The check has to happen at read time. SST metadata records `min_user_key` / `max_user_key` per file but no aggregate "largest entry" stat, so there is nothing usable to validate at open. The varint length prefix is decoded per entry as the block is walked anyway, so enforcement is a single comparison on a number already in hand — dominated by the varint decode and key compare that happen on the same entry.

The caps fire on every entry encountered on the search path, not only the matched entry. An oversize entry that the lookup walks past is either a producer that ignored the contract or block-level corruption that decoded to a giant varint; both cases are fatal for the request, surfaced as `Error::KeyTooLarge` / `Error::ValueTooLarge` with the offending size and the configured limit attached. Callers (the BRR serving layer today) can distinguish "too big" from generic format corruption by matching on the variant.

Why a cap matters at all:

- A single oversize value is a single oversize allocation on the serving thread. The cap turns "one bad entry" into a bounded, single-request failure instead of an OOM that takes the process down.
- Tail latency depends on the value-copy cost having a ceiling. Without the cap, P99/P9999 is governed by whatever the largest entry any producer ever wrote happens to be.
- The producer-side contract (documented as max 1 MiB) is unenforceable without a read-time check. Reads attribute violations to the responsible request rather than surfacing them as a vague downstream outage.

Limits apply only to data-block reads (the borrowed-buffer `walk::{get_in_block, scan_in_block}`, and the owned-`Block` wrappers `get_with_context` / `scan_entries` that delegate to them). Index, metaindex, properties, and filter blocks are explicitly excluded — they don't hold user payloads.

---

## Direct Handle Access

The serving model is thread-per-core: each uring network thread opens
its own `StoreHandle` directly from the shared `ReadOnlySstStore`. There is no
separate dispatch pool. On refresh, the coordinator publishes a new
`Arc<ReadOnlySstStore>` snapshot and each serving thread reopens handles only for
the keyspaces whose `Arc` changed.

For non-uring callers (tests and compatibility paths), `TokioStoreHandle` offers
the same read semantics over the shared `ReadOnlySstStore` using Tokio-backed
file I/O rather than thread-bound uring file descriptors.

---

## File Bounds Accessor

Every SST already carries `min_user_key` and `max_user_key` in its
metadata after `SstReader::open` (populated by reading the first and
last data blocks at open time). The store exposes those bounds through
a generic accessor so callers that need per-file key boundaries — slot
routing validation today, anything else later — can read them without
re-opening files or scanning data blocks.

**Shape:** `file_bounds()` on the sstdb snapshot returns a sequence of
structs, one per SST, carrying `(file_id, min_user_key, max_user_key)`.

**Semantic neutrality:** the accessor does not dedupe single-key files
(where `min == max`), does not reject empty keys, and does not impose
any sampling, validation, or correctness framing on the data it
returns. Those decisions are caller concerns. This is deliberate:
keeping the sstdb API agnostic of any one consumer's semantics lets the
same accessor serve unrelated callers without each one having to opt
out of the previous consumer's framing. See
[Slot Routing Validation](./slot-routing-validation.md#what-the-validator-samples)
for the first consumer.

---

## Thread Safety

| Component | Send | Sync | Reason |
|---|---|---|---|
| Memory coordinator (SstCache) | Yes | Yes | Shared across all keyspaces |
| Store (ReadOnlySstStore) | Yes | Yes | Immutable after construction |
| Per-thread handle (StoreHandle) | No | No | io_uring file descriptors are thread-bound |
| Tokio compatibility handle (TokioStoreHandle) | No | No | Reuses local decompression state and Tokio file readers |

---

## Performance Characteristics

### Point Lookup Cost (Single File)

| Scenario | Index I/O | Data I/O | Total |
|---|---|---|---|
| Cache hit | 0 (in memory) | 0 (cached) | 0 reads |
| Resident-mmap hit | 0 (in memory) | 0 (page cache, borrowed) | 0 reads |
| Bloom filter rejects | 0 | 0 (probe-only: cache lookup + residency check) | 0 reads |
| Cache miss | 0 (in memory) | 1 block read | 1 read |

All index blocks are pinned in memory at open time, so index lookups never
cause I/O. The in-memory tiers run before the bloom check, so a bloom
rejection still pays the cache lookup and residency probe it follows.

With bloom filters disabled (`use_bloom_filters = false`), the "bloom filter
rejects" row disappears: a cold absent key costs one block read, the same as
a cold hit.

### Multi-File Lookup Cost

| Scenario | Work |
|---|---|
| Hit, in memory | 1 `partition_point` + cache/residency hit + 0 reads (no bloom) |
| Hit, from disk | 1 `partition_point` + in-memory probes + bloom check + 1 block read |
| Miss | Index/bloom rejection can avoid I/O; a bloom false positive or absent filter can require one block read |

With bloom filters disabled, the bloom check drops out of the from-disk rows
and a cold miss costs 1 block read instead of 0.

---

## Version Lifecycle

The SST engine integrates with brr's manifest-driven reconciliation system. Version transitions are described in the [Coordinator spec](./coordinator.md#version-lifecycle). This section covers SST-engine-specific behavior during transitions.

### Store Replacement

Stores are immutable once opened. Version transitions build a replacement store and swap it in atomically:

1. Download new SST files to the content-addressable store
2. Build the new store, reusing file IDs for unchanged store paths (preserves block cache warmth)
3. Reserve memory for the new store's overhead — both old and new stores are briefly alive
4. Publish the replacement worker-local serving view **before** releasing the old view
5. Old readers drain in-flight requests. Their compio descriptors close locally;
   their private mappings transfer to the serial background reclaimer
6. Asynchronously await completion of those unmaps, then acknowledge retirement
7. GC orphaned store files after every worker acknowledges

**Critical invariant:** Queries in flight against the old store continue to completion. The swap only affects new queries. There is no query interruption.

Retirement does not delay publication: connection tasks can read the new view
while the worker's refresh task awaits old readers or background cleanup. The
acknowledgement gates GC and subsequent activation, not request serving. This
applies to atomic replacement, removal, and progressive activation; reused
handles are not awaited. Each private mapping can be reclaimed once its own
reader drains, without waiting for other workers' mappings of the same file.

The handoff queue never waits for capacity or falls back to inline unmapping.
Successful production refreshes fence cleanup before the next update, so pending
work is limited to handles retiring from the current update. Failed or cancelled
handle opens use the same reader destruction path. Queued work retains the
reclaimer until it drains; the last owner never joins a thread on a worker. If
the reclaimer unexpectedly dies, undeliverable mappings are retained until
process exit and retirement fails, halting reconciliation without GC. Thread
creation failure fails snapshot opening. Descriptor and metadata destruction
remain local, and kernel address-space/TLB effects can still affect other threads;
this change moves mapping destruction, not every possible source of a pause.

### Block Cache Across Versions

The block cache inside `SstCache` is keyed by `(file_id, block_offset)`. The `file_id` is a process-global monotonic counter assigned when `UringBlockReader::open()` is called. All keyspaces share the same block cache, so a hot keyspace naturally gets more cache space than a cold one.

#### File ID Reuse

During version swaps, many SST files are unchanged (an update that touches a few slot groups carries the rest forward byte-identical). To keep block cache entries hot for these files, the new store reuses file IDs from the old store via a path-based mapping. This works because files are stored in a content-addressable store — same content = same path. No checksum comparison is needed.

- **Unchanged files** (same store path): Reused file ID, cache entries carry over and remain hot. This is the critical optimization for updates that leave most files unchanged.
- **Changed files** (different store path): New file ID, old cache entries become dead weight and are evicted as new entries fill in.

**Memory during swap:** While old and new stores overlap briefly, both stores' overhead is reserved, reducing the logical block cache capacity. No double-caching occurs for files with reused IDs. For replaced files, old entries become eligible for natural eviction.

---

## Invariants

These properties must hold for correctness:

1. **No tombstones.** A snapshot is complete, so a deletion entry is a semantic bug — there is nothing beneath the snapshot for it to delete. The engine rejects SST files containing tombstones at build time.

2. **Non-overlapping files.** Files are validated to have non-overlapping key ranges at build time. Overlapping files (e.g., from a compaction bug) are rejected with a clear error.

3. **File identity stability.** All thread-local handles for a given store must use the same file ID for each SST file, so they share block cache entries.

4. **Index completeness.** Every data block in every SST file must be reachable through the flat index. After construction, the per-file partition index blocks are dropped — if the flat index missed any entries, those blocks are permanently unreachable.

5. **Atomic version swap.** Each store handle sees one immutable slot-group snapshot. The storage layer can compose groups from different manifest versions during progressive activation.

6. **Fixed overhead budget respected.** When an `SstCache` is supplied, index, bloom, and dictionary reservations for open stores must not exceed its configured budget. When the experimental block cache is enabled, its logical capacity is the residual after fixed overhead is accounted for; current physical resize limitations are documented in [Block Cache](./block-cache.md#dynamic-capacity).

---

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| Key exists in the snapshot | Returned from the owning file's data block |
| Key absent from the snapshot | Bloom or block search miss; caller sees `None` |
| An SST file contains a tombstone | Rejected at build time with a clear error |
| Files have overlapping key ranges | Rejected at build time with a clear error |
| An `SstCache` is supplied and its memory budget would be exceeded by a new store | `open` fails with an error describing committed vs. available budget |
| Version swap while queries are in flight | In-flight queries complete against old store; new queries use new store |
| Unchanged files across version swap | Block cache entries carry over via file ID reuse; no re-read from disk |
| Worker fails to acknowledge refresh | Coordinator halts reconciliation and preserves files; the release build uses `panic = "abort"`, so a panic terminates the process |
| Range scan spans multiple data blocks | Blocks are read in order; results are concatenated without re-sorting |
| Bloom filter returns "definitely absent" | Disk read is skipped (zero I/O for that file); checked only after the block cache and residency probes miss |
| Bloom filters disabled via `use_bloom_filters = false` | Store opens with zero bloom overhead; a cold absent key pays one block read and returns `None` |
| Bloom filters disabled and an SST's properties declare an unsupported filter (Ribbon policy name, prefix-only) | Still rejected at open — property-driven acceptance does not depend on the flag |
| Bloom filters disabled and a filter block is corrupt | Store opens and serves normally — skipped filter blocks are never read or verified |
