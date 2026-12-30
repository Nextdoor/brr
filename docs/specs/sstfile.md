# brr-sstfile

This is the single-file parser used by the server's [SST engine](./sstdb.md).

`brr-sstfile` is a read-only parser for a **single** RocksDB BlockBased SSTable file. Its responsibility is parsing the file format, pinning index data, and exposing building blocks for block-level access — but it has no concept of caching, multiple files, version sets, or combined indices. The multi-file store that routes lookups across a snapshot's SSTs lives in [`brr-sstdb`](./sstdb.md).

It supports a deliberate subset of the format — unsupported metadata is rejected at open, and unsupported block codecs or entry types are rejected when encountered. Opening reads metadata and boundary data blocks, not every data block.

## Key Requirements

1. **Bit-exact RocksDB compatibility.** For any supported configuration, `brr-sstfile` must parse and decode data identically to RocksDB. This includes key ordering, value content, tombstone semantics, and bloom filter decisions (except that `brr-sstfile` is more permissive for some empty or damaged filter blocks; see [Compatibility Principles](#compatibility-principles)). Compatibility is not "close enough" — it is byte-for-byte identical.
2. **Fail-fast on unsupported features.** Unsupported format versions, comparators, and index types are rejected while opening. Codecs and entry types are validated when their blocks or entries are decoded; unsupported interior data can therefore fail a later read. Opening is not an exhaustive validation scan.
3. **Data integrity verification.** Block reads are verified against their stored checksum by default. A checksum mismatch is a hard error — corrupted data is never returned to the caller — except in a filter block, which degrades to always maybe present. SST metadata (footer, metaindex, properties, index, bloom, dictionary) is **always** verified at open time, with one exception: when the caller opts out of filter loading, filter blocks are never read at all, so they are neither verified nor parsed (see [Bloom Filters](#bloom-filters)). Data-block checksum verification can be skipped on the read hot path via a `verify_checksum` flag on `read_and_verify_block()`, since data is immutable and already verified at ingest time. Normal-mode operators use `[storage].verify_checksums = false`; `BRR_SKIP_CHECKSUMS=1` applies to `serve-in-place` benchmarks.
4. **All index data pinned at open.** After `open()`, all index blocks (top-level and partitions) are resident in memory. Index resolution requires no I/O — the store uses extracted entries to build its flat index.
5. **I/O abstraction for testability.** All file I/O is abstracted behind the `BlockReader` trait so parsing, decompression, and checksum logic can be unit-tested with an in-memory backend (`MemBlockReader`) without io_uring or filesystem dependencies. The serving hot path uses `UringBlockReader`; metadata opening on the control plane uses `TokioBlockReader`.

## Public API

`brr-sstfile` exists to support [`brr-sstdb`](./sstdb.md). Its public API is the set of building blocks the store consumes — there are no standalone convenience methods like `get(key)` or `range_scan()`. The crate has no concept of caching; that is the store's responsibility.

### SstReader

The primary type. Represents one opened SSTable file.

- **`open(reader)`** — Parse footer, validate properties, pin all index blocks and bloom filters in memory. After this returns, only data block reads require I/O. Filter loading is a per-open choice: a caller can open the file without reading any filter block (the store does this when bloom filters are disabled). Property-driven filter validation still runs either way.
- **`take_data_block_entries()`** — Extract all `(separator_key, BlockHandle)` pairs from the file's index and free the raw index blocks. The store uses these to build its flat index.
- **`take_bloom_filter()`** — Take ownership of the per-file bloom filter. Yields no filter when the file carries none or when filter loading was skipped at open.
- **`take_prepared_dict()`** — Take ownership of the compression dictionary.
- **`key_range()`** — `(min_key, max_key)` exact user key bounds from the first and last data blocks. Used for file sorting and overlap validation.
- **`has_tombstones()`** — True if the properties block reports any deletion entries (`rocksdb.deleted.keys > 0`). The store uses this to reject snapshot files containing tombstones.
- **`footer()`** — Parsed footer metadata (format version, checksum type, context checksum).
- **`reader()`** — Access the underlying `BlockReader` (for file ID).

### Supporting types

- **`BlockReader`** trait — I/O abstraction (`read_exact_at`, `file_size`, `file_id`). Serving implementation: `UringBlockReader` (buffered io_uring, with optional mmap or `O_DIRECT` chosen at open; the server enables mmap by default via `[storage].enable_mmap`).
- **`Block`** — A parsed, decompressed data block. Provides `get_with_context(key)` for point lookups and `scan_entries(start, end)` for range scans within a single block.
- **`read_and_verify_block()`** — Free function: read a block by handle, optionally verify checksum, decompress. Accepts a `verify_checksum` flag; when false, the checksum computation is skipped. The store calls this directly for data block I/O.

### How brr-sstdb consumes this API

1. Open each SST file via `SstReader::open()` — indices are pinned in memory, and blooms too unless the store has bloom filters disabled.
2. Extract all `(separator_key, BlockHandle)` pairs via `take_data_block_entries()`, merge them into a flat index per layer. Raw index blocks are freed during extraction.
3. Move bloom filters, dictionaries, and metadata out of each reader via `take_*` methods.
4. Drop readers (uring file descriptors are thread-bound). Re-open per-thread readers for I/O.
5. For point lookups: flat index resolves key → `(reader, BlockHandle)`, bloom check skips absent files (when filters are loaded), `read_and_verify_block()` fetches the block, `Block::get_with_context()` searches within it.
6. For range scans: flat index resolves range → set of block handles, `read_and_verify_block()` fetches each, `Block::scan_entries()` extracts the range from each block.

## Compatibility Principles

1. **Reject what we don't support.** Unsupported format versions, comparators, index types, and internal-key index separators (`rocksdb.index.key.is.user.key` 0 or absent) produce errors at open. Unsupported compression codecs and entry types fail when decoded. Filter validation follows the rules below. Malformed bloom-filter metadata that RocksDB treats as future-safe degrades to a permissive "always maybe present" bloom filter instead of rejecting the SST, and stale `rocksdb.filter.policy` property strings are ignored in favor of the actual filter block layout. As in RocksDB, an empty full filter block is ignored, and one with no filter bits (1 to 5 bytes, at most the metadata) is a filter with no keys added, so it rejects every key in that SST. A point lookup that consults the filter reports the key absent; scans, and lookups served from a resident block before the filter is consulted, still return it. `brr-sstfile` deliberately departs from RocksDB for two kinds of filter block, which it treats as always maybe present so that they cost extra reads but never hide keys: an empty or damaged filter partition with no filter bits, which RocksDB treats as having no keys, and a new-format filter whose data length is not a multiple of 64 bytes, which RocksDB still consults. A filter block, filter partition or filter index that cannot be read, or fails its checksum, is also treated as always maybe present, and so is a filter index block without a valid restart array, for which RocksDB rejects the file. A malformed entry in the filter index rejects the file, as in RocksDB. Filter rejection has two tiers: property-driven checks (a Ribbon filter-policy name, a prefix-only filter) run whenever a filter block is present in the metaindex, even when filter loading is skipped; content-driven detection (a Ribbon filter with filter bits, behind a stale or missing policy property) runs only when filter blocks are actually parsed.
2. **Oracle-style testing.** Every supported feature must have integration tests that write data through RocksDB (the reference implementation) and read it back through `brr-sstfile`. This ensures bit-exact compatibility, not just "looks right."
3. **Unit tests for internals.** Parsing, checksum, compression, and bloom filter logic each have isolated unit tests independent of the integration suite.

## Supported Feature Matrix

| Dimension | Supported | Not Supported (errors clearly) |
|---|---|---|
| **Format version** | v5, v6, v7 | v1-v4 |
| **Index type** | BinarySearch, BinarySearchWithFirstKey, TwoLevelIndexSearch | HashSearch |
| **Compression** | None, Snappy, Zstd, Zstd+dict, LZ4, LZ4HC | Zlib, Bz2, Xpress |
| **Checksum** | CRC32c, XXHash, XXHash64, XXH3, NoChecksum | -- |
| **Comparator** | `leveldb.BytewiseComparator` | All others (rejected at open) |
| **Entry types** | Value (0x1), Deletion (0x0), SingleDeletion (0x7), DeletionWithTimestamp (0x14), WideColumnEntity (0x16, default column only), ValuePreferredSeqno (0x18) | Merge (0x2), BlobIndex (0x11) |
| **Range deletes** | -- | Detected and rejected at open |
| **Multi-version files** | -- | Internal-key index separators (`rocksdb.index.key.is.user.key` 0 or absent) rejected at open |
| **Data block index** | BinarySearch, BinaryAndHash | -- |
| **Block encoding** | Standard (3-varint), Delta (2-varint) | -- |
| **Bloom filter** | Full, Partitioned (whole-key builtin bloom) | Ribbon, prefix-only bloom filters |
| **Operations** | Block-level get, scan | Iteration (cursor-based) |

---

## File Layout

An SST file is an immutable, sorted key-value store organized into blocks. Keys are stored in lexicographic order with prefix compression within blocks. Each block is independently compressed and checksummed.

```
+---------------------------+
| Data Block 0              |  <- key-value pairs, prefix-compressed
| Data Block 1              |
| ...                       |
| Data Block N              |
+---------------------------+
| Index Blocks (tree)       |  <- separator keys -> data block handles
+---------------------------+
| Metaindex Block           |  <- maps metadata names -> block handles
+---------------------------+
| Properties Block          |  <- file metadata (comparator, etc.)
+---------------------------+
| Compression Dict (opt.)   |  <- Zstd dictionary, stored uncompressed
+---------------------------+
| Bloom Filter Block(s)     |  <- full or partitioned bloom filters
+---------------------------+
| Footer (53 bytes)         |  <- magic, version, checksum type, handles
+---------------------------+
```

### Block Trailer

Every block (data, index, metaindex, etc.) is followed by a 5-byte trailer:

```
[block data (N bytes)][compression_type: 1B][checksum: 4B LE]
```

### Footer (53 bytes)

Two layouts depending on format version:

**v5:** `[1B checksum_type][40B handles][4B version][8B magic]`
- handles = `[metaindex varint pair][index varint pair][padding to 40B]`

**v6/v7:** `[1B checksum_type][4B ext_magic][4B footer_cksum][4B base_ctx_cksum][4B metaindex_size][24B padding][4B version][8B magic]`
- Index handle moved to metaindex block under the key `"rocksdb.index"`.
- `base_ctx_cksum` is used for offset-dependent context checksums.

**Magic number:** `0x88e241b785f4cff7` (RocksDB BlockBased table format).

---

## Block Types

### Data Blocks

Store actual key-value pairs using prefix compression.

**Entry format (standard, 3-varint):**
```
[shared_len varint][non_shared_len varint][value_len varint][key_delta bytes][value bytes]
```

- At restart points, `shared_len = 0` and the key is stored in full.
- Between restart points, keys share a prefix with the previous entry.
- Restart points are stored as a footer within the block for binary search:

```
[entries...][restart_offset_0 (u32 LE)]...[restart_offset_N (u32 LE)][packed_footer (u32 LE)]
```

**Data block footer:** The last 4 bytes encode both the restart count and the data block index type. Bit 31 indicates hash index presence; bits 0-30 store `num_restarts`.

**Hash index (kDataBlockBinaryAndHash):** When bit 31 is set, a compact hash table is inserted between the restart offsets and the footer:

```
[entries...][restart_offsets][hash_buckets (1B each)][num_buckets (u16 LE)][packed_footer (u32 LE)]
```

Each bucket is a `uint8_t` restart index. Special values: `0xFF` = empty, `0xFE` = collision (fall back to binary search). Hash blocks are limited to 64 KiB and 253 restart points. brr uses the hash index when present: it hashes the user key to a bucket, returns `NotFound` immediately on `0xFF`, falls back to a binary search over the restart array on a `0xFE` collision marker, and otherwise jumps straight to the indicated restart point — skipping the binary search — before scanning that one restart interval.

Point lookups compare a restart entry's full key directly from the block.
Key-reconstruction scratch is allocated only when the walk continues past such
an entry, retaining a minimum initial capacity of 64 bytes. Direct restart hits,
restart tombstones, and misses that stop before the first key avoid this scratch
allocation; a found value is still copied into owned storage.

### Index Blocks

Map separator keys to data block handles. Two modes:

- **Flat (BinarySearch / BinarySearchWithFirstKey):** A single index block points directly to data blocks. `BinarySearchWithFirstKey` stores an additional length-prefixed `first_internal_key` in each index value to reduce seek-time block reads.
- **Partitioned (TwoLevelIndexSearch):** A top-level index points to partition index blocks, which point to data blocks.

**Entry format:** index values carry `BlockHandle`s in one of two encodings. The writer records its choice in the `rocksdb.index.value.is.delta.encoded` property (`1` = delta-encoded; `0` or absent = full-handle, RocksDB's default for the property), and brr honors it for every index-shaped block in the file: the top-level index, partition indexes, and the partitioned bloom filter's index.

**Full-handle (standard 3-varint, property `0` or absent):** the same entry format as data blocks; every entry's value is a complete `BlockHandle` (offset + size as two varints).

**Delta-encoded (2-varint, property `1`):**
```
[shared_len varint][non_shared_len varint][key_delta bytes][value varints]
```

At restart points (`shared_len = 0`), value is a full `BlockHandle` (offset + size as two varints). Between restart points, value is a ZigZag-encoded signed size-delta varint; the offset is inferred from `prev.offset + prev.size + BLOCK_TRAILER_LEN` and the size is reconstructed as `prev.size + delta`.

RocksDB delta-encodes index values for format v4+ **except** when the table is built with `block_align`: alignment padding between data blocks breaks the `prev.offset + prev.size + BLOCK_TRAILER_LEN` inference, so aligned tables — written so one random block read costs exactly one device page — carry full-handle index values. brr accepts both encodings; block-aligned SSTs open and serve normally.

Index keys in format v3+ are *usually* user keys (no RocksDB internal key trailer), but not always: when any user key spans a data-block boundary (multiple versions of one key in the file), RocksDB falls back to full internal keys for **all** index keys — including the partitioned bloom filter's index — and records the choice in the `rocksdb.index.key.is.user.key` property (`1` = user keys; `0` or absent = internal keys). brr's read paths compare index separators bytewise against bare user keys, so `open()` rejects files whose index keys are internal keys instead of silently mis-routing lookups. brr's producer cannot create such files (`SstFileWriter` forbids duplicate user keys); they only arise from real RocksDB databases.

### Metaindex Block

Maps well-known metadata block names to `BlockHandle` pairs:

| Key | Purpose |
|---|---|
| `rocksdb.index` | Top-level index block (v6+ only) |
| `rocksdb.properties` | File properties |
| `rocksdb.compression_dict` | Zstd compression dictionary |
| `rocksdb.range_del` | Range deletion markers (rejected) |
| `fullfilter.rocksdb.BuiltinBloomFilter` | Full bloom filter block |
| `partitionedfilter.rocksdb.BuiltinBloomFilter` | Partitioned bloom filter index |

### Properties Block

Key-value metadata. The critical validation performed at open time is that `rocksdb.comparator` equals `leveldb.BytewiseComparator`. Any other comparator is rejected because it would produce incorrect key ordering.

---

## Internal Key Format

RocksDB wraps every user key in an "internal key" with an 8-byte trailer:

```
[user_key bytes][8-byte trailer]
  trailer = (sequence_number << 8) | value_type
```

**Value types handled:**
| Type | Byte | Behavior |
|---|---|---|
| Value | 0x01 | Return the value |
| Deletion | 0x00 | Return `None` (key deleted) |
| SingleDeletion | 0x07 | Return `None` (key deleted) |
| DeletionWithTimestamp | 0x14 | Return `None` (key deleted) |
| WideColumnEntity | 0x16 | Return the default-column value |
| ValuePreferredSeqno | 0x18 | Return the plain value after stripping trailing packed metadata |
| Merge | 0x02 | Error (unsupported) |
| BlobIndex | 0x11 | Error (unsupported) |

The user key is extracted by stripping the 8-byte trailer before comparisons.

---

## Checksum Verification

By default, every block read is verified against its stored checksum. The `verify_checksum` parameter on `read_and_verify_block()` allows callers to skip verification for data-block reads on the hot path. All metadata block reads during `SstReader::open()` always verify checksums regardless of this flag.

**Supported algorithms:**

| Type | Byte | Method |
|---|---|---|
| NoChecksum | 0x00 | Skipped |
| CRC32c | 0x01 | CRC32c with RocksDB mask: `rotate_right(15) + 0xa282ead8` |
| XXHash | 0x02 | 32-bit XXHash (seed 0) |
| XXHash64 | 0x03 | 64-bit XXHash (seed 0), truncated to u32 |
| XXH3 | 0x04 | Hash all-but-last-byte with XXH3_64, XOR-mix last byte |

**Context checksums (v6+):** A per-block modifier is computed from the footer's `base_context_checksum` and the block's file offset:

```
modifier = base_context_checksum ^ (lower32(offset) + upper32(offset))
expected = computed_checksum + modifier
```

This provides defense against block misplacement within a file.

---

## Compression

Block decompression is applied after checksum verification.

| Type | Byte | Implementation |
|---|---|---|
| None | 0x00 | Passthrough |
| Snappy | 0x01 | `snap` crate, no size prefix |
| LZ4 | 0x04 | `lz4_flex` crate, varint32 size prefix |
| LZ4HC | 0x05 | Same decompression as LZ4 |
| Zstd | 0x07 | `zstd` crate, varint32 size prefix, optional dictionary |

**Size prefix:** An LZ4 or Zstd payload must decode to exactly the number of bytes its size prefix declares, as in RocksDB. A shorter or longer result is a `Decompression` error, regardless of what the reusable buffer held before.

**Compression dictionary:** Loaded from the `rocksdb.compression_dict` metaindex entry at open time. The raw dictionary bytes are passed to `zstd::bulk::Decompressor::with_dictionary()` for Zstd blocks. LZ4 dictionary decompression uses `lz4_flex::decompress_with_dict()`. A dictionary that carries the zstd dictionary magic (`0xEC30A437`) but a corrupt body cannot be digested into a decoder dictionary; the Zstd path surfaces this as a decompression error rather than aborting, and the LZ4 path is unaffected (it consumes the raw bytes directly).

---

## Bloom Filters

Bloom filters accelerate point lookups by skipping data block reads for keys that are definitely not in a file. A `false` result is treated as definitive; a `true` result means "maybe present." The one filter that returns `false` for keys that are present is a full filter block with no filter bits (see [Compatibility Principles](#compatibility-principles)).

Loading them is a per-open choice. The store opts out when the operator disables bloom filters ([sstdb: Disabling Bloom Filters](./sstdb.md#disabling-bloom-filters)); the file then behaves as if it carried no filter — filter blocks are never read, checksum-verified, or parsed, and `take_bloom_filter()` yields nothing. Validation that depends only on file properties (Ribbon policy name, prefix-only filters) is unaffected by the choice.

### Variants

- **Full filter:** A single bloom filter covering the entire SST file, stored under `fullfilter.rocksdb.BuiltinBloomFilter`.
- **Partitioned filter:** Multiple bloom filters (one per index partition), stored under `partitionedfilter.rocksdb.BuiltinBloomFilter`. The correct partition is selected via binary search on separator keys. Separators are bare user keys — guaranteed because `open()` rejects files whose index keys are internal keys. Comparing a raw internal-key separator against a lookup user key would mis-route keys that extend a separator's user key with a byte below the trailer's value-type byte, producing a bloom false negative for a present key.

Partition selection precomputes a dense array of big-endian eight-byte separator
prefixes at open, after stripping the prefix common to all separators. Lookup
compares these integers first and compares the full separator only on a tie.
Keys shorter than or outside the common prefix retain bytewise ordering; equal
separators select the first matching partition, queries above every separator
use the last partition, and an empty partition list remains permissive. The
extra memory (eight bytes per partition plus the common prefix) is included in
`SstBloomFilter::heap_size()`. Filter bits, hashing, and compatibility fallbacks
are unchanged.

### Metadata Formats

**New format (RocksDB 8.x+, marker byte == 0xFF):**
```
[data: N * 64 bytes][0xFF][sub_impl: 1B][block_and_probes: 1B][reserved: 2B]
  num_probes = block_and_probes & 0x1F
  num_lines = data_len / 64
```

**Legacy format (marker byte >= 1):**
```
[data: num_lines * 64 bytes][num_probes: u8][num_lines: u32 LE]
```

### Probe Algorithm

1. Hash the user key with **XXPH3_64bits** (RocksDB's forked preview XXH3, different from stable xxHash >= 0.8.0). This uses a C FFI wrapper around RocksDB's `xxph3.h` for exact compatibility.
2. Split the 64-bit hash: `h1 = lower 32 bits`, `h2 = upper 32 bits`.
3. Select cache line: `line_idx = fastrange32(h1, num_lines)` where `fastrange32(hash, range) = (hash as u64 * range as u64) >> 32` (no modulo bias).
4. For each of `num_probes` probes:
   - `bit_pos = h2 >> 23` (top 9 bits select one of 512 bits in the 64-byte cache line)
   - If the bit is unset, return `false` (definitely not present)
   - Advance: `h2 = h2.wrapping_mul(0x9e3779b9)`
5. If all probes hit set bits, return `true` (may be present).

### XXPH3 Hash Compatibility

RocksDB's bloom filter uses a forked preview version of XXH3 called "XXPH3" that produces different outputs from the final/stable XXH3 (xxHash >= 0.8.0). brr includes a C FFI wrapper around RocksDB's `xxph3.h` header to ensure bit-exact bloom filter compatibility.

---

## Block I/O Abstraction

All file I/O is abstracted behind the `BlockReader` trait:

```rust
pub trait BlockReader {
    fn read_exact_at(&self, offset: u64, len: usize) -> impl Future<Output = io::Result<bytes::Bytes>>;
    fn file_size(&self) -> u64;
    fn file_id(&self) -> u64;
}
```

The trait also offers an optional `resident_slice(offset, len) -> Option<&[u8]>`
for synchronous borrowed mmap access. `read_exact_at` must return owned storage.

This makes the parsing/decompression stack generic over the I/O backend. Three readers exist; the I/O backend determines which is used:

- **`UringBlockReader`** (production hot path) — uses `compio::fs::File` with buffered I/O and optional mmap or `O_DIRECT` (the server opens with mmap unless `enable_mmap = false` or `direct_io` is set), scoped to a single compio data-plane thread.
- **`TokioBlockReader`** (production open path) — uses `tokio::fs::File`, scheduled on tokio's blocking pool. Called from the coordinator (a tokio runtime) when opening a store, for the one-shot metadata reads (footer, metaindex, index, filter, dict).
- **`SyncBlockReader`** (test-only / compio-only contexts) — uses `std::fs::File` directly. Same surface as `TokioBlockReader` but does not require a tokio runtime, for callers that run inside a compio-only context (e.g. the `brr_testutil::uring::start_compio` test harness).

The hot-path reader (`UringBlockReader`) is what carries the O_DIRECT, alignment, and zero-copy details below:

- When direct I/O is enabled, files are opened with `O_DIRECT` to bypass the kernel page cache; mmap is disabled in that mode.
- Alignment is detected at open time from the device's logical block size (via sysfs), falling back to 512 bytes.
- Aligned read buffers use an `AlignedBuf` wrapper that allocates via `std::alloc::alloc` with the exact O_DIRECT alignment `Layout` and deallocates with the matching layout in `Drop`. Since `tikv_jemallocator` is the global allocator, this routes through jemalloc's thread-cache (tcache), enabling fast recycling of similarly-sized aligned buffers on the hot read path. `AlignedBuf` implements compio's buffer traits — `IoBuf` (`as_init` exposes the filled prefix), `IoBufMut` (`as_uninit` exposes the full aligned capacity the kernel reads into), and `SetLen` (`set_len` commits the bytes the read filled) — so it can be passed directly to io_uring reads, which return it alongside the result via `BufResult`.
- Each reader is `!Send` -- bound to the compio thread that created it.
- A globally unique `file_id` is assigned per reader for diagnostics.

---

## `SstReader` Open Sequence

`SstReader<R: BlockReader>` handles single-file parsing and index pinning.

1. Read the 53-byte footer from the end of the file.
2. Parse and validate the footer (magic number, format version).
3. Read and parse the metaindex block.
4. For v6+, extract the index handle from the metaindex under `"rocksdb.index"`.
5. Reject SSTs with range deletions (`rocksdb.range_del` present).
6. Validate the comparator from the properties block.
7. Load the compression dictionary if present.
8. Load bloom filters (partitioned preferred, then full). Skipped entirely — no filter block reads — when the caller opts out of filters; the property-driven filter validations still run.
9. Read and pin ALL index blocks in memory (top-level + all partitions).
10. Extract the key range (exact user key bounds from the first and last data blocks).

After `open()`, all index data is in memory. The store extracts index entries via `take_data_block_entries()` (which also frees the raw index blocks), then moves bloom filters and dictionaries out via the `take_*` methods before dropping the reader.

---

## RocksDB Compatibility Testing

Compatibility is validated by a differential test suite (35+ configurations) that writes data through RocksDB and reads it back through brr.

### Tested Configurations

- Format versions: v5, v6, v7
- Compressions: None, Snappy, Zstd, Zstd+dict, LZ4, LZ4HC
- Checksums: CRC32c, XXHash, XXHash64, XXH3
- Index types: BinarySearch (flat), BinarySearchWithFirstKey (flat with embedded first-key payloads), TwoLevelIndexSearch (partitioned)
- Bloom filters: Full, Partitioned
- Entry types: Value, Deletion, SingleDeletion, DeletionWithTimestamp, WideColumnEntity (default column), ValuePreferredSeqno
- SST files generated by both C++ RocksDB and Java RocksDB

### Explicit Rejections

- **Range deletions:** Detected at open time. Serving data from an SST with range deletions would produce phantom reads (deleted keys appearing present).
- **Non-bytewise comparators:** Keys would be in the wrong order, causing incorrect binary search results.
- **Merge operator entries:** brr does not implement merge logic; encountering a merge entry is an error.
- **BlobIndex entries:** BlobDB references are not supported.
- **Format versions 1-4:** Too old to be worth supporting.

---

## Error Handling

All errors are surfaced through a single enum:

| Variant | Cause |
|---|---|
| `Io(io::Error)` | File I/O failure |
| `Format(String)` | Malformed SST: bad magic, invalid footer, corrupt blocks, unsupported comparator |
| `Checksum { expected, actual }` | Block checksum mismatch |
| `UnsupportedCompression(u8)` | Unknown compression type byte |
| `UnsupportedEntryType(u8)` | Merge, BlobIndex, or unknown value type |
| `RangeDeletionsNotSupported` | SST contains range deletion markers |
| `Decompression(String)` | Snappy/Zstd/LZ4 decompression failure |
| `KeyTooLarge { size, limit }` | Decoded user key exceeds the caller-supplied size limit |
| `ValueTooLarge { size, limit }` | Decoded value exceeds the caller-supplied size limit |

Errors are fail-fast and descriptive. There is no silent degradation -- a checksum mismatch or unsupported feature is always surfaced. The exception is the damaged and unreadable filter blocks listed under [Compatibility Principles](#compatibility-principles), which are logged and handled as described there.

---

## Per-Entry Size Limits

The data-block read APIs (the borrowed-buffer `walk::{get_in_block, scan_in_block}`, and the owned-`Block` wrappers `get_with_context` / `scan_entries` that delegate to them) take an `EntrySizeLimits { max_user_key_size, max_value_size }` policy and reject any walked entry whose decoded length exceeds the caller's bounds. The check is applied after the varint length prefix is decoded and before any allocation or memcpy, so an oversize entry fails as a typed `KeyTooLarge` / `ValueTooLarge` error rather than producing a runaway allocation.

The caps are enforced on **every entry walked** during a request — not only the entry that matches the lookup key. An oversize entry on the search path either violates a producer contract or is block corruption that decoded to an outsized varint; either case is fatal for the request. This costs one comparison against an integer already on the stack and is dominated by the varint decode and key compare that already run on the same entry.

Limits apply only to data blocks. Index, metaindex, properties, and filter blocks are excluded — they don't hold user payloads, and applying user-facing caps there would conflate format-internal sizes with storage policy.

The caps themselves are policy owned by the caller; this crate enforces them but does not pick the defaults. `brr-sstdb` threads `EntrySizeLimits` through `ReadOnlySstStore`; `brr-storage` exposes the active values through `StorageConfig`.
