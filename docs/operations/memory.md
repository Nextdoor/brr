# Memory Management

Brr's SST engine pins index and bloom filter data in memory at open time, so point lookups require at most a single block disk I/O. The primary memory consumers are index entries, bloom filters, compression dictionaries, as well as the kernel's page cache.

## Memory architecture

```
┌──────────────────────────────────────────────────┐
│               Container Memory Limit             │
│                                                  │
│  ┌────────────────────────────────────────────┐  │
│  │       Pinned at open (~2-3% of data)       │  │
│  │                                            │  │
│  │  Index entries     Bloom filters            │  │
│  │  (key → block)     (10 bits/key)            │  │
│  │                                            │  │
│  │  Compression dictionaries (if enabled)     │  │
│  └────────────────────────────────────────────┘  │
│                                                  │
│  ┌────────────────────────────────────────────┐  │
│  │          Remaining memory                  │  │
│  │                                            │  │
│  │  OS page cache (serves hot data reads)     │  │
│  │  Connection buffers · async I/O · runtime  │  │
│  └────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────┘
```

By default, brr uses buffered io_uring reads and the kernel's page cache for data blocks, with an mmap fast path for page-cache-resident blocks. An experimental compressed userspace block cache is a separate opt-in. Allow headroom for runtime allocations and overlapping snapshots; the cgroup limit is not a guarantee against memory pressure or OOM.

## What is pinned in memory

### Index entries

A flat sorted array of (separator key, block handle) across all SST files. A single binary search resolves any key to its data block. On 64-bit targets, the base entry is 24 bytes; an additional 8-byte prefix per block and a sampled search index accelerate lookups. Separator key storage adds further memory.

### Bloom filters

The default Scala producer writes bloom filters at 10 bits/key. When present and `use_bloom_filters` is enabled, they are loaded in full at open time. They avoid unnecessary data block reads for keys that are definitely absent.

### Compression dictionaries

One dictionary per file (if present), pinned at open. Supports both **zstd** and **lz4** dictionary decompression. Dictionary compression is most effective on small values with repetitive structure — typical savings are 60-80% on JSON-like payloads.

## Compression codec guidance

For page-cache-resident workloads, prefer LZ4 with dictionary compression
(`lz4+dict`) as the default. Use uncompressed (`none`) only when CPU headroom is
near zero and disk or memory is abundant.

Zstd usually produces smaller files, but its decompression cost is much higher
than LZ4. On workloads where hot data is already resident in memory, brr is more
likely to be CPU-bound than I/O-bound, so the extra compression ratio may not
pay for itself. LZ4 with dictionaries keeps decompression cheap while still
reducing disk and page-cache footprint.

Consider deviating when the workload is clearly I/O-bound, values are extremely
small, or values are known to be incompressible.

## Index and filter sizing

| Dataset Size | Avg KV Size | Keys | Bloom Filters | Index | Total Overhead |
|:---:|:---:|:---:|:---:|:---:|:---:|
| 1 GiB | 200 B | ~5M | ~6 MiB | ~12 MiB | ~18 MiB (~2%) |
| 10 GiB | 200 B | ~50M | ~60 MiB | ~125 MiB | ~185 MiB (~2%) |
| 10 GiB | 100 B | ~100M | ~120 MiB | ~125 MiB | ~245 MiB (~2.5%) |
| 50 GiB | 200 B | ~250M | ~300 MiB | ~625 MiB | ~925 MiB (~2%) |

These are illustrative estimates, not a fixed ratio. Separator lengths, block size, filter settings, and compression change metadata overhead relative to on-disk data size. Use measured `brr_keyspace_memory_bytes` for sizing.

## Page cache

brr relies on the kernel's page cache as its primary data block cache. SST reads go through buffered I/O on io_uring — hot blocks are served from RAM while cold blocks page in from disk without blocking the serving thread. This avoids the complexity of a user-space cache while allowing brr to utilize all available memory — the kernel reclaims pages automatically under pressure.

`[storage].enable_mmap` (on by default) adds an mmap fast path: page-cache-resident blocks are served via memcpy after a `cachestat(2)` residence check (or `mincore(2)` on kernels older than 6.5). There is a known race between the check and the memcpy that can stall the event loop on a major page fault for a disk read; monitor major page faults. Set it to `false` (or `BRR_ENABLE_MMAP=0` for `serve-in-place` benchmarks) to serve every read through io_uring.

Setting `[storage].direct_io = true` (or `BRR_DIRECT_IO=1` for `serve-in-place` benchmarks) bypasses the page cache entirely, forcing all reads through `O_DIRECT` + io_uring. Useful for cold-cache benchmarking; not recommended for production.

## Memory during version swaps

During a version swap, both old and new stores are briefly open. Both stores' index and bloom overhead is pinned simultaneously. Once the old store closes, its overhead is released. Size memory to accommodate the peak overlap.

## Sizing guidance

1. **Set your container memory limit** generously enough for index/bloom overhead plus connection buffers and OS overhead.
2. **More memory = more page cache.** If the kernel can cache the full dataset, reads can avoid disk I/O; latency still depends on the read mode, payload, and workload. This is the primary performance lever.
3. **Monitor `brr_keyspace_count`** to track active keyspaces and their storage overhead.
4. **Monitor `brr_keyspace_memory_bytes{keyspace,component}`** to see the actual index / bloom / dictionary memory each keyspace pins, rather than estimating from the sizing table above.

## Related

- [Metrics Reference](metrics.md)
- [Deployment](/operations/deployment) — Instance selection and sizing
- [KeyspaceStore Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/keyspace-store.md)
- [brr-sstdb Spec](https://github.com/Nextdoor/brr/blob/main/docs/specs/sstdb.md)
