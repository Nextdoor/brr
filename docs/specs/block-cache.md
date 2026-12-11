# Block Cache

> **Status: Experimental.** The block cache is disabled by default and is not
> part of the production serving contract. This spec documents the opt-in
> `experimental_block_cache` path, including known limitations.

A shared, compressed block cache backed by [moka](https://github.com/moka-rs/moka).

## Purpose

The optional mmap read path uses a page-cache residency probe
(`cachestat(2)`, or `mincore(2)` on kernels older than 6.5) to detect
page-cache-resident blocks and borrow their bytes directly from the mapping.  Cache
misses fall back to io_uring.  This works but has drawbacks:

- The residency probe is a syscall on every block read, even for hits.
- The kernel page cache is not frequency-aware — a single full-table scan can
  evict hot blocks.
- Buffered I/O and mmap share the same kernel page cache; neither gives the
  application direct control over admission or eviction. Enabling a userspace
  block cache alongside buffered I/O can hold a second copy of block data.

The block cache adds a userspace cache that stores compressed blocks.  Cache
hits avoid IO, checksumming, and the residency-probe syscall.

## Configuration

Enabled at server startup with `BRR_BLOCK_CACHE=1`. The internal
`StorageConfig.experimental_block_cache` and `block_cache_size` fields are
not exposed through TOML. The default budget is 50% of the detected cgroup
memory limit, with a 1 GiB fallback when no limit can be resolved. An optional
`BRR_BLOCK_CACHE_SIZE` override accepts integer bytes, not quantity strings.
When disabled, the existing read path is unchanged.

```bash
BRR_BLOCK_CACHE=1 BRR_BLOCK_CACHE_SIZE=4294967296 brr /path/to/brr.toml
```

## Design Overview

```
                 Data-plane threads              Background core
                 (uring, per-CPU)                (tokio runtime)

  request ──▶ cache.get(file_id, offset)
                  │
                  ├─ HIT ──▶ decompress into scratch ──▶ walk borrowed bytes ──▶ respond
                  │          (reuses cached BlockMeta)
                  │
                  └─ MISS ─▶ io_uring read_at ──▶ verify checksum
                                │
                                ├──▶ decompress into scratch ──▶ parse BlockMeta ──▶ walk borrowed bytes ──▶ respond
                                │
                                └──▶ insert_tx.try_send(key, raw_block)
                                    │   notify.notify_one()
                                    │                          ▲
                                    │ per-thread channel        │ drain
                                    ▼                          │
                               ┌────────────────────────────────┤
                               │  Background task:              │
                               │    drain channels              │
                               │    cache.insert() per entry    │
                               │    cache.run_pending_tasks()   │
                               │    select! { notified, 100ms } │
                               └────────────────────────────────┘
```

"Walk borrowed bytes" decompresses into a reusable per-thread scratch buffer and
runs the lookup directly over that borrowed `&[u8]` + `BlockMeta` via
`walk::{get_in_block, scan_in_block}`, copying out only
the matched value(s). Neither path constructs an owned `Block` for data-block
reads; `Block` is used only for index/metaindex/properties parsing.

## Cache Type

`moka::sync::Cache<(u64, u64), Arc<CachedBlock>>`, shared across all uring
threads and the background core.

- **Key:** `(file_id: u64, block_offset: u64)` — uniquely identifies a block
  across all SST files.
- **Value:** `Arc<CachedBlock>` where `CachedBlock { raw: RawBlock, meta: BlockMeta }` —
  checksum-verified, compressed block data (with 5-byte trailer stripped) plus
  the pre-validated trailer metadata.  Caching `BlockMeta` avoids re-parsing
  on every hit.  `BlockMeta` is plain old data — restart offsets are not
  materialized but read out of the decompressed block bytes on demand
  (fixed-width LE u32s starting at `entries_end`) — so `cache.get()` is a
  cheap refcount bump with no metadata heap behind it.
- **Weigher:** `|_key, value| value.raw.data.len()` — capacity is measured in
  bytes of compressed data; the metadata has no heap footprint.
- **Eviction:** W-TinyLFU (moka default) — frequency-aware, scan-resistant.

### Why compressed

Storing compressed blocks trades CPU (decompression on every hit) for memory:

- Compressed blocks are typically 2–4× smaller than decompressed, so the cache
  holds 2–4× more blocks in the same memory budget.
- Decompression (zstd) costs ~1–2 µs per block — far cheaper than an IO miss.
- `BlockMeta::parse` (trailer validation, no allocation) costs ~100 ns —
  negligible, and is skipped entirely on a cache hit since the `BlockMeta`
  is cached.

### Why `sync::Cache` (not `future::Cache`)

All moka mutations (`insert`, `run_pending_tasks`) happen on the background
core, which runs a standard tokio runtime.  `sync::Cache` is simpler, has no
async runtime requirements, and avoids the `Send + Sync` constraints of
`future::Cache` on internal maintenance futures.

Data-plane threads only call `cache.get()`, which is lock-free on
`sync::Cache` (see [Contention Model](#contention-model)).

The `sync::Cache` write path calls `std::thread::sleep(50µs)` when the
internal write channel is full.  This would block a data-plane thread — but
data-plane threads never call `insert()`.  Only the background core does, and
blocking there briefly is acceptable.

## Data-Plane Read Path

On each block read:

1. `cache.get(&(file_id, block_offset))` — lock-free lookup.
2. **Hit:** Return the `Arc<CachedBlock>` (`RawBlock` + cached `BlockMeta`).
   Caller decompresses into scratch and walks the borrowed bytes, reusing the
   cached `BlockMeta` — no re-parse.
3. **Miss:** Read via io_uring, verify checksum, then:
   - `insert_tx.try_send((file_id, offset, raw_block.clone()))` — non-blocking.
   - If the channel is full, the send is dropped.  The block is not cached
     this time; a future read will try again.
   - Return the `RawBlock` to the caller.

The data-plane thread never calls `cache.insert()` and never touches moka's
write path.

## Per-Thread Insert Channel

Each uring thread owns one bounded, single-producer channel to the background
core.

- **Bounded:** Fixed capacity (e.g., 256 entries).  Bounds memory committed to
  pending inserts.
- **Single-producer:** Only the owning uring thread pushes.  No cross-thread
  contention on the send side.
- **`try_send` semantics:** If the channel is full, the insert is silently
  dropped.  A dropped insert means one future cache miss — no correctness
  impact.
- **Notify on send:** After a successful `try_send`, the data-plane thread
  calls `notify.notify_one()` on a shared `tokio::sync::Notify`.  This is a
  single atomic store (~5 ns, no syscall) that wakes the background core.

### Why per-thread (not shared)

A single shared channel has all data-plane threads CAS-ing the same tail
pointer.  Under high miss rates (cold start, 16+ threads), this creates
contention.  Per-thread channels eliminate it entirely — each channel's tail
pointer is only ever touched by one thread.

## Background Core

A task running on the process control-plane Tokio runtime:

```
loop {
    // Drain all per-thread channels.
    for rx in &receivers {
        while let Ok((file_id, offset, raw_block)) = rx.try_recv() {
            cache.insert((file_id, offset), raw_block);
        }
    }
    cache.run_pending_tasks();

    // Wait for new data or a periodic maintenance timeout.
    tokio::select! {
        _ = notify.notified() => {}
        _ = tokio::time::sleep(Duration::from_millis(100)) => {}
    }
}
```

The loop is **reactive**: it wakes immediately when a data-plane thread
signals the `Notify` after a successful `try_send`, so there is no fixed
polling delay between a cache miss and the insert.  The 100 ms timeout is a
fallback that ensures `run_pending_tasks()` runs periodically even when there
are no cache misses (e.g., to process eviction after a capacity shrink).

Responsibilities:
- Drain all per-thread insert channels.
- Call `cache.insert()` for each entry — this is the only code path that
  mutates the cache.
- Call `cache.run_pending_tasks()` to run deferred maintenance (frequency
  sketch updates, eviction, deque reordering).

### Maintenance ownership

Moka triggers maintenance opportunistically: after `get()` or `insert()`, the
calling thread `try_lock`s a maintenance mutex.  Because the background core
calls `run_pending_tasks()` frequently, it holds this mutex most of the time.
Data-plane threads' `try_lock` attempts (from `get()`) almost always fail
instantly (~5 ns, one CAS) and skip maintenance.  In the rare case a
data-plane thread wins the lock, the maintenance work is small (just draining
the read buffer — write buffer is only populated by the background core).

## Contention Model

| Operation | Thread | Lock behavior |
|-----------|--------|---------------|
| `cache.get()` | data-plane | Lock-free CHT lookup (atomic loads + crossbeam epoch pin). Read op pushed to lock-free buffer; silently dropped if full. |
| `insert_tx.try_send()` | data-plane | Single-producer channel write. No cross-thread contention. Followed by `notify.notify_one()` (~5 ns atomic store). |
| `cache.insert()` | background | Lock-free CAS into CHT. Write op pushed to bounded channel; may busy-loop with `thread::sleep(50µs)` if full — acceptable on background core. |
| `run_pending_tasks()` | background | Acquires maintenance mutex. Drains read/write buffers, updates frequency sketch, runs eviction. |
| `try_lock(maintenance)` | data-plane | From `get()` path. Fails instantly if background core holds it. ~5 ns. |
| `Arc::clone()` | data-plane | Atomic refcount increment on `Arc<CachedBlock>`. ~5 ns. |

## Invalidation

Entries are **not** explicitly invalidated.  When a snapshot swap replaces an
SST file:

- **Unchanged files** reuse the same `file_id` (path-based mapping in the
  content-addressable store), so their cache entries carry over automatically.
- **Replaced files** get a new `file_id`.  Old entries become dead weight —
  they are never looked up again and are evicted naturally under capacity
  pressure.

No explicit `invalidate()` calls are needed.  This avoids an O(N) scan of the
cache on every snapshot swap.

## Dynamic Capacity

The intended block cache capacity is the residual after index/bloom/dict
overhead is reserved (see [sstdb spec — Memory Budget](./sstdb.md#memory-budget)):

```
block_cache_capacity = total_budget - committed_overhead
```

Known limitation: moka 0.12 does not expose cache resizing publicly, so the
implementation tracks the logical capacity and committed overhead but does not
shrink the underlying moka cache when a store reserves memory. The cache can
remain above `budget - overhead`: natural eviction respects moka's original
maximum, not the reduced logical capacity. This
is one reason the feature remains experimental.

When a store is dropped and releases its reservation, the capacity expands —
no eviction needed.

## Interaction with the mmap fast path

When `experimental_block_cache` is enabled:

- After index resolution (and the bloom probe when `bloom_filters_first` is
  enabled), the block cache is checked before mmap. On a hit, the residency
  probe is skipped.
- On miss, an enabled resident-mmap path can still serve the block. Otherwise,
  after any applicable bloom check, io_uring fetches the block and sends it to
  the background core for caching.
- The mmap residency-probe path remains available as a fallback for blocks not
  in the cache (unless `enable_mmap` is separately set to `false`).

## Behavioral Scenarios

| Scenario | Behavior |
|----------|----------|
| Cache hit | Lock-free get, atomic refcount bump on `Arc<CachedBlock>`, decompress into scratch + walk borrowed bytes (reuses cached `BlockMeta`, skip parse). No IO. |
| Cache miss, channel has space | IO via io_uring, checksum verify, try_send to background core. Block is cached shortly after. |
| Cache miss, channel full | IO via io_uring, checksum verify. Insert is dropped. Block not cached this time. |
| Two threads miss on same block simultaneously | Both read from disk. Both try_send. Background core inserts both; second insert overwrites first (same key, same value). No dedup. |
| Cold start (all misses) | All threads doing IO. Channels may fill; excess inserts are dropped. Cache warms gradually. |
| Snapshot swap, unchanged files | Cache entries carry over via file_id reuse. No cache churn. |
| Snapshot swap, replaced files | Old entries are dead weight, evicted naturally. New files warm on demand. |
| Memory pressure (new store opens) | Committed overhead increases; the logical capacity shrinks, but the underlying moka cache is not resized yet (see [Dynamic Capacity](#dynamic-capacity)). Natural eviction does not enforce the reduced logical capacity. |
| Background core falls behind | Insert channels fill; data-plane threads drop inserts (no blocking). Cache warms more slowly but correctness is unaffected. |
