# Content Store

The content-addressable file store on disk, and the download pipeline
that fills it from S3 or local sources. These are two collaborating
components:

- **`ContentStore`** — the content-addressable store itself. A
  synchronous, dependency-light on-disk index: path lookup, membership,
  atomic verified insertion, garbage collection, and ownership of the
  staging directory's lifecycle. It does not know how files arrive.
- **`Downloader`** — the pipeline that fills a `ContentStore`. It owns
  the transport (object store, byte-range fanout), the verification
  stage, and the orchestration (file-level concurrency, modes, per-file
  retry, progress). Given a set of `FileInfo` targets it fetches each
  missing file, verifies it, and asks the store to insert it.

The split mirrors the two reasons to change: the store's invariant is
"bytes become visible under their hash only after a verified insert";
the downloader's job is "fill the store fast without evicting the
serving page cache." A [KeyspaceStore](./keyspace-store.md) owns one of
each and drives them from its update path.

## Purpose

The pair is the only path from a manifest's `path` URL to a verified
file on local disk. A [KeyspaceStore](./keyspace-store.md) asks the
downloader to ensure a set of files is present; the downloader fetches
each missing file, verifies its SHA-256 against the manifest's declared
digest, and inserts it into the on-disk store under its
content-addressable name. Files outside the requested set are removed by
the store's garbage collection after a successful version swap.

Files are addressable by SHA-256, so identical content across manifest
versions within one keyspace deduplicates automatically. Each keyspace has its
own store directory; identical content in different keyspaces is stored separately. Insertion into the
store uses a hard-link from staging to the final path, so multiple
in-flight downloads of the same content never corrupt each other and a
crash mid-download cannot leave a partially-written file under its
final name.

## Responsibilities

The **store** (`ContentStore`):

- Lay out and look up files by content-addressable name.
- Atomically insert a verified staging file into the store (hard-link).
- Report membership (present at the expected size).
- Remove store files that are not referenced by the current live set, and
  report what the pass removed: file count, on-disk bytes, and the page-cache
  residency the removal released.
- Own the staging directory's lifecycle (prepare, clear).

The **downloader** (`Downloader`):

- Fetch files from `s3://` and `file://` URLs into the staging directory.
- Verify each downloaded file's SHA-256 against the manifest's declared
  digest before asking the store to insert it.
- Bound resource usage during downloads: bounded per-keyspace concurrency,
  a shared cross-keyspace ceiling on in-flight range fetches, a shared
  cross-keyspace ceiling on concurrent verification hashes, and bounded
  in-flight memory. Steady-state downloads additionally avoid displacing the
  serving page cache by both writing and verify-reading with `O_DIRECT` (see
  [Page Cache Isolation](#page-cache-isolation)).
- Retry transient failures (transport errors, checksum mismatches)
  within a per-file budget; surface non-retryable failures
  (unsupported URL, bad URL) immediately.

## Tradeoffs and Constraints

- Correctness gates visibility. Bytes only become visible under their
  content-addressable name after the full-file SHA-256 matches. A
  partial or corrupt staging file never appears under a final name.
- Download activity should not displace the serving page cache. The
  steady-state hot data the data plane reads from cache is shared
  capacity; a background reconciliation must not evict it. This is the
  design goal; steady-state downloads write with `O_DIRECT` to bypass the
  serving cache, while startup downloads stay buffered to warm it (see
  [Page Cache Isolation](#page-cache-isolation)). The cost of bypassing is a
  cold new version, so garbage collection measures how much residency it
  released and reports it as the budget for the coordinator's warm pass.
- The download path is decoupled from the verification path. Bytes can
  arrive out of order from multiple concurrent ranges; verification
  reads the file back in a separate pass so it never has to reorder.
- Resource use is bounded by mode. The coordinator selects a mode per
  reconciliation (see [Modes](#modes)); file-level concurrency and any
  intra-file fanout override follow the mode. Two bounds are mode-independent:
  a cross-keyspace range budget
  caps the aggregate number of in-flight range fetches, and a
  cross-keyspace verify budget caps the aggregate number of concurrent
  verification hashes, no matter how many keyspaces reconcile at once
  (see [Concurrency Model](#concurrency-model)).

## Pipeline Shape

A file passes through a semaphore-bounded fetch stage followed by a
budget-bounded verification step:

```
manifest target (size and digest declared)
      │
      ▼
┌─ Fetch ── (semaphore-bounded) ─────────────────────────┐
│  acquire a fetch permit                                │
│  open staging file, ftruncate to declared size         │
│  spawn ≤ N range GETs covering [0, size)               │
│    each stream attempt holds a cross-keyspace          │
│      range permit while it streams                     │
│    each range streams its body and writes at offset    │
│    on stream error: retry within range-level budget    │
│  fdatasync; release fetch permit                       │
└────────────────────────────────────────────────────────┘
      │
      ▼  (fetch permit already released)
┌─ Verify ── (cross-keyspace verify budget) ─────────────┐
│  acquire a verify permit                               │
│  sequential read + SHA-256                             │
│  compare to manifest digest; release verify permit     │
│    match → hard-link to store                          │
│    mismatch → delete staging file, surface error       │
└────────────────────────────────────────────────────────┘
```

The manifest's `FileInfo` is the canonical source for size and
expected digest: `size_bytes` feeds `ftruncate` directly and the
declared SHA-256 is the gate the verify step checks against. Any
divergence between what the manifest declares and what the object
actually serves is detected by that hash check.

Each stage is rate-limited by its own explicit gates — the per-keyspace
fetch permit that admits a file, the cross-keyspace range budget that
admits each range's stream, and the cross-keyspace verify budget that
admits each file's hash (see [Concurrency Model](#concurrency-model)).
Once a file's bytes are durably written, its fetch permit is released
*before* the verify permit is requested, so a file queued for
verification never occupies a fetch slot and never blocks another
file's fetch from starting. The two stages run in series per file, but
across files they overlap freely: new files can begin fetching while
older ones are still hashing or waiting to hash.

## Concurrency Model

Four concurrency bounds — two scoped to a keyspace, two shared by
every keyspace on the shard:

- **File-level fanout** (per keyspace): how many distinct files are
  fetching concurrently. Sized to fill the available network bandwidth
  across the file population. Higher during startup (the long tail of
  small files needs many round-trips in parallel to amortize TTFB);
  intentionally lower during steady-state updates so serving work is
  not crowded out.
- **Intra-file fanout** (per file): how many byte ranges of the same
  file are fetching concurrently. Each range writes at its own offset
  and the ranges proceed independently. Bounded so the large-file long
  pole does not serialize on per-connection bandwidth. Startup uses
  `download_intra_file_fanout` (default 16). Steady state uses the optional
  `download_intra_file_fanout_steady_state` override, falling back to the
  startup value when omitted. Both effective limits are clamped to at least 1.
- **Global range budget** (cross-keyspace): a shard-wide ceiling on how
  many byte-range fetches are streaming at once, counted across every
  keyspace's downloads (`download_global_range_concurrency`, default
  256). The two per-keyspace bounds shape how one keyspace spends the
  budget; the budget bounds what all keyspaces spend together.
- **Global verify budget** (cross-keyspace): a shard-wide ceiling on how
  many verification hashes are running at once, counted across every
  keyspace's downloads (`download_verify_concurrency`, default 0 =
  derive from the effective CPU core count at startup). Hashing is
  CPU-bound, so the right ceiling is core count — independent of the
  download bounds, which are sized by the NIC and the request timeout.
  Without it, concurrent hashes are bounded only by the blocking pool's
  thread count, oversubscribing a small-core pod with hash threads and
  crowding the same pool the fetch path needs for staging writes and
  syncs.

The fetch-side ceiling is global rather than per-keyspace because
reconciliation downloads several keyspaces concurrently, so per-keyspace
ceilings (file-level fanout × intra-file fanout) multiply by the
keyspace count into an unbounded aggregate. Each stream attempt must
deliver its full range before the per-request timeout
(`s3_request_timeout_secs`) expires; past the point where the aggregate
stream count starves per-stream throughput below
`range size / timeout`, streams time out en masse, discard their
partial bytes, and refetch — the NIC runs saturated while goodput
collapses toward zero. The global budget keeps every in-flight stream
fast enough to beat the timeout regardless of how many keyspaces
reconcile at once.

Budget accounting rules callers and operators can rely on. For the
range budget:

- A budget slot is held per stream attempt, only while the attempt is
  streaming. A range waiting out a retry backoff holds no slot, so a
  failing range never blocks a live stream while it sleeps.
- Admission is first-come, first-served: when the budget is exhausted,
  additional ranges wait and are admitted in arrival order as slots
  free up, so no keyspace's ranges are starved indefinitely.
- The budget is mode-independent — startup and steady-state downloads
  draw from the same ceiling.
- A configured value below 1 is clamped to 1, so downloads always make
  progress.

For the verify budget:

- A slot is held per file, only while its hash is actually running. The
  slot is requested *after* the file's fetch permit has been released,
  so a file queued for verification blocks neither its own keyspace's
  next fetch nor any other keyspace's.
- Admission is first-come, first-served across keyspaces, so no
  keyspace's verifies are starved indefinitely.
- The budget is mode-independent — startup and steady-state downloads
  draw from the same ceiling, and it is independent of the download
  bounds: retuning fetch fanout or the range budget never changes how
  many hashes run at once, and vice versa.
- `download_verify_concurrency = 0` (the default) derives the ceiling
  from the effective CPU core count at startup — the pod's cgroup CPU
  budget where one is set, never the affinity of a pinned calling
  thread — with a floor of 1, so hashing always makes progress.

Files smaller than the configured range size degenerate to a single
range — intra-file fanout has no effect on them and the fetch reduces
to a single streaming GET. No special-case is needed for small files;
the fanout cap is the only ceiling.

## Page Cache Isolation

The download write strategy depends on the reconciliation mode (see
[Modes](#modes)): startup writes buffered, steady-state writes with `O_DIRECT`.

- **Writes**: each byte range streams from the transport and `pwrite`s at its
  offset into the pre-allocated staging file. A final `fdatasync` flushes the
  file for durability before it becomes eligible for insertion.
- **Verification reads**: the staging file is read back once, sequentially, to
  compute its SHA-256. This read follows the same mode split as the write —
  buffered on startup (served from the warm cache the write just populated),
  `O_DIRECT` on steady-state so the verify pass does not pull the
  cache-bypassing bytes the write just wrote back into the serving cache.
- **Startup — buffered I/O is a feature.** There is no serving traffic to
  protect yet, and the bytes we just paid S3 egress and disk I/O to fetch stay
  resident, so the freshly-started process gets a warm page cache for free. The
  residency is arbitrary — it reflects download order, not access frequency —
  but a random-but-warm cache beats a cold one: the first reads hit cache
  instead of faulting from disk. Demoting them would only force re-faults once
  serving begins.
- **Steady-state — `O_DIRECT` bypasses the cache.** A background update must not
  evict the warm pages the data plane is actively serving from. Steady-state
  downloads (Linux) open the staging file with `O_DIRECT`, so writes bypass the
  page cache entirely rather than transiting it. Because `O_DIRECT` requires the
  write offset, length, and source buffer to each be a multiple of the device
  block size, the path buffers the transport's arbitrary-sized chunks into
  `DIO_ALIGN`-aligned (4 KiB) blocks, keeps each range's start aligned, and
  pre-extends the file to a block multiple so the final sub-block tail can be
  written whole — then `set_len` trims it back to the true size before
  `fdatasync`. If the filesystem rejects `O_DIRECT` (`EINVAL` — tmpfs, some
  overlay/network filesystems), the open falls back to buffered I/O, so the
  download still succeeds; isolation is then best-effort rather than guaranteed.

### Garbage collection measures released residency

Bypassing the cache on the way in means a freshly-swapped version starts cold,
so the coordinator warms it back afterwards (see [Coordinator: Post-GC Page
Cache Warming](./coordinator.md#post-gc-page-cache-warming)). That warm pass
needs a budget, and garbage collection is where the budget is measured.

A GC pass reports, alongside the count and on-disk bytes it removed, the
**page-cache residency of the files it deleted**, measured immediately before
each unlink. Because unlinking the last reference to an inode releases its
cached pages, that number is the size of the page-cache hole the pass opened —
the amount of cache a warm pass can refill without growing total occupancy.

Two properties matter to callers:

- **Only deleted files count.** A file shared with the incoming version is
  neither deleted nor counted. Its pages stay warm and were never part of the
  hole, so counting them would inflate the budget and turn warming into a net
  increase in cache pressure.
- **Unmeasurable reads as zero, and zero means "do not warm".** Residency
  measurement is best-effort: an unopenable file, a kernel without
  `cachestat(2)` (Linux 6.5+), or a filesystem that does not report residency
  all contribute nothing. A reported residency of zero is therefore ambiguous
  between "nothing was cached" and "could not measure", and callers must treat
  both the same way — no budget, no warm pass. There is no fallback estimate:
  a hole that cannot be measured is not a hole that can be safely refilled.

The measurement is also reported **per deleted file**, keyed by content hash,
alongside the total. The total answers "how much cache was freed"; the breakdown
answers "from which parts of the key space", which is what lets a warm pass aim a
partial budget at the ranges that were actually being served rather than at
whichever files happen to come first in manifest order (see
[Coordinator: Order](./coordinator.md#order)). Only files with non-zero residency
appear in it.

Measurement is observational only. It never changes which files GC deletes, and
a failure to measure never fails the GC pass.

## Verification

SHA-256 is computed on a sequential post-write pass over the staging
file and compared to the digest declared in the manifest. Verification
is never interleaved with byte arrival, so concurrent ranges are free
to write out of order.

A mismatch is treated as a transient transport corruption: the staging
file is deleted and the failure is surfaced to the per-file retry
budget defined in [Retry Policy](#retry-policy) below. A subsequent
retry refetches the file from the source and runs verification fresh.

A file becomes a member of the store only after a successful match.
Until then it lives only in staging; if the process crashes, staging
files are removed during the next reconciliation cycle.

## Retry Policy

File downloads use a two-level retry strategy:

1. **Transport level.** Each HTTP request is retried by the S3 client
   under its own retry budget (`s3_max_retries`,
   `s3_retry_timeout_secs`). Within a single attempt, a per-request
   hard timeout (`s3_request_timeout_secs`) bounds connect, headers,
   and body together, so a stuck connection cannot occupy a fetch
   slot indefinitely. The HTTP idle-connection pool is held to a
   shorter idle timeout (`s3_pool_idle_timeout_secs`) than S3's
   server-side keep-alive close, so half-dead sockets are reaped
   locally before reuse rather than converting keep-alive churn into
   retry storms during fanout.

   Real AWS S3 uses virtual-hosted addressing
   (`<bucket>.s3.<region>.amazonaws.com`); when a custom endpoint is
   configured (`AWS_ENDPOINT`, `AWS_ENDPOINT_URL`, or
   `AWS_ENDPOINT_URL_S3`), path-style is used automatically.

2. **Per-file level.** A file that exhausts the transport-level
   budget is retried by the content store up to 3 times with
   exponential backoff (500 ms base, 2× growth, 10 s cap). Retryable
   failures include I/O errors, transient object-store failures, and
   checksum mismatches (mismatches re-fetch fresh bytes; the next
   attempt may verify cleanly). Non-retryable failures (unsupported
   URL scheme, malformed URL) surface immediately.

A file that exhausts the per-file budget causes the keyspace's update
action to fail. Files that already verified during the same action
remain in the content-addressable store and are reused by the next
reconciliation attempt — partial progress is never thrown away.

## Modes

The coordinator's `Phase` selects the operating mode (see
[Coordinator: Execution Loop](./coordinator.md#execution-loop)). The
downloader exposes two configurations:

| Property | Startup | Steady-state |
|---|---|---|
| File-level fanout (fetch semaphore) | High — sized to keep the NIC busy across the file population and amortize TTFB over the small-file tail | Bounded low so serving workers are not crowded out |
| Intra-file fanout | `download_intra_file_fanout` | `download_intra_file_fanout_steady_state` when set; otherwise inherits the startup value |
| Cross-keyspace range budget | Same shared ceiling in both modes — the budget bounds aggregate in-flight ranges, not a per-mode rate (see [Concurrency Model](#concurrency-model)) | Same |
| Verification concurrency | Same shared ceiling in both modes — the CPU-derived verify budget caps aggregate concurrent hashes across all keyspaces regardless of mode (see [Concurrency Model](#concurrency-model)) | Same. Dispatch differs only in placement: startup hashes run while the data plane has not yet spawned; steady-state hashes run on the control-plane runtime, never on a data-plane worker |
| Page cache | Buffered — warms the cache (no serving traffic to protect) | `O_DIRECT` (Linux) so a background update bypasses, not evicts, serving residency; falls back to buffered if the filesystem rejects `O_DIRECT` |

Specific numeric bounds for the fetch semaphore, intra-file fanout,
range size, the cross-keyspace range budget, and the cross-keyspace
verify budget are exposed as configuration knobs (see
[StorageConfig](../../crates/brr-storage/src/config.rs)) so the
operator can tune without recompiling. The spec pins only the shape:
fetch is semaphore-gated, intra-file fanout is bounded, aggregate
in-flight ranges are capped shard-wide, and aggregate concurrent
verification hashes are capped shard-wide by a CPU-derived budget.

## Storage Layout

Two distinct sub-trees of the data directory — the canonical
content-addressable store, and a per-keyspace staging area:

```
<data_dir>/store/<keyspace>/
    <sha256-hex>.sst                    ← canonical, verified
    <sha256-hex>.sst

<data_dir>/<keyspace>/staging/          ← parallel to store/, NOT under it
    <sha256-hex>.sst                    ← in-flight or awaiting verification
    <sha256-hex>.sst                    ← failed verification — cleaned up next cycle
```

Filenames are the SHA-256 of the file's contents (with `.sst` suffix).
Staging files use the same naming because the expected digest is known
up front from `FileInfo`.

Insertion uses `hard_link`. If the destination already exists with the
expected size, the staging copy is discarded and the existing one
retained — concurrent reconciliations or restarts converge on the same
file without overwriting. Hard-linking means the inode survives until
all references are dropped, so an in-flight engine handle reading from
a soon-to-be-GC'd file continues to read correct bytes (see
[KeyspaceStore: Store Garbage
Collection](./keyspace-store.md#store-garbage-collection)).

## Failure Model

| Failure | Surface |
|---|---|
| Single range stream errors mid-transfer | The range is retried within the range-level retry budget — either by resuming from the `consumed` offset or by refetching the full range, at the implementation's discretion. Sibling ranges of the same file keep going. Exceeding the budget fails the file. |
| A range delivers the wrong number of bytes | A response that hands back more or fewer bytes than the requested range (e.g. a mis-resumed fetch that returns a full-object `200` instead of a `206`) is rejected before the over-long bytes are written, and treated as a retryable range-level error. Recovery is scoped to that one range rather than deferred to the whole-file SHA-256. Exceeding the range-level budget fails the file. |
| All ranges complete but checksum mismatches | Staging file is deleted; the failure is surfaced as a transient error to the per-file retry layer. |
| Manifest URL has unsupported scheme | Permanent error; the per-file retry layer does not retry it. |
| Process crashes mid-fetch | The next reconciliation cycle finds a leftover staging file and removes it before starting. No partial file is ever named under its final SHA. |
| Storage runs out of disk space | The fetch fails; the staging file is removed; the per-file retry surfaces the error to the keyspace store. |

## Observability

The pipeline exposes three layers of structured log output.

**Per-file phase events** (DEBUG by default; INFO for failures). Each
file carries a span with its store filename, size, and keyspace:

```
phase=fetch.start  ranges=N  range_size=...
phase=fetch.range.retry  range_idx=K/N  attempt=...  reason=...
phase=fetch.done   bytes=...  duration=...  effective_mbps=...
phase=verify.done  duration=...  effective_mbps=...
phase=verify.mismatch  expected=...  observed=...
phase=link.done    total_duration=...
```

**Periodic pipeline status** (INFO, emitted every few seconds while
reconciliation is in progress). One structured line that captures
where the bottleneck is right now:

```
phase=reconcile.status  mode=startup
  elapsed_secs=...  remaining_files=...
  fetch_in_flight=...  fetch_limit=...  fetch_mbps=...
  verify_in_flight=...  verify_mbps=...
  bytes_total=...  bytes_done=...  aggregate_mbps=...
```

`verify_in_flight` counts files actually hashing — files holding a
verify-budget slot — not files queued waiting for one, so it never
exceeds the verify budget. Both stages can show backpressure:
`fetch_in_flight` pinned at its limit means fetch admission is the
bottleneck; `verify_in_flight` pinned at the verify budget means
hashing is.

**Final summary** (INFO, on reconciliation completion). One line that
records the wall-clock outcome, total retries observed, and the slowest
file. Used both by humans and by CI regression detectors.

Counter metrics expose at minimum:
- `brr_content_store_fetch_bytes_total` (counter)
- `brr_content_store_verify_bytes_total` (counter)
- `brr_content_store_fetch_retries_total` (counter, labeled `kind=range|file`)
- `brr_content_store_verify_mismatch_total` (counter)
- `brr_content_store_fetch_in_flight` (gauge)
- `brr_content_store_verify_in_flight` (gauge)
- `brr_content_store_file_duration_seconds` (histogram, per file)

**Per-keyspace fetch progress** (gauges, labelled `keyspace`). Each
fetch cycle — one `downloading` phase of a keyspace update — stamps its
workload up front and advances as files land:

- `keyspace.update.files_expected` (gauge)
- `keyspace.update.files_done` (gauge)
- `keyspace.update.bytes_expected` (gauge)
- `keyspace.update.bytes_done` (gauge)

At cycle start the `*_expected` gauges are set to the cycle's actual
workload — only the files missing from the content store, and their
manifest-declared bytes, not the full snapshot — and the `*_done`
gauges reset to zero. A cycle with nothing to fetch stamps `0 / 0`, so
a previous cycle's values never linger. The `*_done` gauges advance
once per file, after the file has been fetched, verified, and inserted
into the store; progress is per-file, so a cycle dominated by a single
large file shows no movement until that file completes.

`done == expected` means the cycle finished. `done < expected` holding
flat means the fetch is stalled or has failed. Because verified files
persist across failed attempts, each retry cycle stamps a smaller
`expected` until the keyspace converges. These gauges complement
`coordinator.up_to_date_age_seconds` (see
[Coordinator: Time since up to date](./coordinator.md#time-since-up-to-date)):
the coordinator gauge says *whether* reconciliation is stalled
shard-wide; the per-keyspace gauges attribute a stall to a keyspace and
show how far its fetch got. Between cycles the gauges hold the last
cycle's final values.

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| A keyspace requests a file already present in the store with the expected size | No download is performed; the file is reused as-is |
| A file is fetched successfully and verifies | It is hard-linked into the store under its SHA-256 name and the staging copy is removed |
| Two concurrent reconciliations request the same file | One wins the hard-link; the other observes the destination already exists and reuses it without overwriting |
| A range fails mid-transfer with a transport error | The range is retried within the range-level budget; sibling ranges of the same file are unaffected |
| A file's final SHA-256 does not match the manifest | The staging file is deleted; the failure is surfaced as transient to the per-file retry budget |
| All retries of a single file are exhausted | The update action that requested it fails; other files that already verified remain in the store for reuse |
| The process restarts mid-download | The leftover staging file is removed before the next fetch begins; no partially-written file is ever exposed under a final name |
| A large file is fetched during startup | Multiple ranges fetch concurrently; the file's wall-clock duration is bounded by the slowest single range plus verification, not by `size / per-connection bandwidth` |
| A small file (smaller than the range size) is fetched | A single GET runs; intra-file fanout has no effect; the per-file path otherwise behaves identically |
| A steady-state update runs while the shard is serving | Verification runs on the control-plane runtime's blocking pool, never on a data-plane worker. Serving page-cache residency is protected from the update by writing the download with `O_DIRECT` (see [Page Cache Isolation](#page-cache-isolation)), so the steady-state download bypasses the serving cache rather than transiting it |
| Initial reconciliation completes and a new manifest arrives | Subsequent downloads use the steady-state file concurrency and optional per-file range fanout override; the global range budget still bounds their aggregate |
| The configured fetch concurrency is reached | Additional files wait for a fetch permit; the status log shows `fetch_in_flight = limit` |
| Several keyspaces reconcile concurrently | The number of byte-range fetches streaming at once, summed across all keyspaces, never exceeds `download_global_range_concurrency`; per-keyspace fanout only shapes each keyspace's share of that budget |
| The global range budget is exhausted | New ranges wait for a budget slot and are admitted in arrival order as streams complete; no keyspace's ranges are starved indefinitely |
| A range is waiting out a retry backoff | It holds no budget slot during the backoff, so the sleeping range does not block other ranges from streaming |
| Verification falls behind fetching | At most the verify budget's worth of hashes run at once; additional fetched files wait for a verify slot without holding a fetch permit. Fetching continues while the verify queue drains, bounded by the per-keyspace in-flight file window (2 × file-level fanout) — a verify backlog larger than the file-level fanout therefore throttles new fetch admissions, which is the intended backpressure when hashing, not the network, is the bottleneck |
| Several keyspaces have files awaiting verification concurrently | The number of hashes running at once, summed across all keyspaces, never exceeds the verify budget; waiting files are admitted in arrival order, so no keyspace's verifies are starved indefinitely |
| `download_verify_concurrency` is 0 (the default) | The verify ceiling is derived from the effective CPU core count at startup (cgroup CPU budget when set), with a floor of 1 |
| A slow hash occupies a verify slot | Only concurrent hashing is throttled; new files keep acquiring fetch permits and streaming ranges, because a file releases its fetch permit before requesting a verify slot |
| A custom S3 endpoint is configured | Path-style addressing is used automatically; otherwise virtual-hosted addressing targets the bucket subdomain |
| An S3 request stalls past `s3_request_timeout_secs` on a single attempt | The attempt is cancelled and surfaces as a transient error; retry policy applies and the next attempt opens a fresh connection |
| S3 has silently closed a connection that brr's HTTP pool still holds | The pool reaps the connection before reuse rather than handing it to a new request, so a fresh connection is opened instead of a hung request |
| The manifest URL has an unsupported scheme | The fetch fails immediately and the error is not retried |
| A fetch cycle begins with some requested files already in the store | `keyspace.update.files_expected` / `bytes_expected` stamp only the missing files and their bytes; the `*_done` gauges reset to zero |
| A cycle is requested where every file is already in the store | The progress gauges stamp `0 / 0`; no download runs |
| A fetch stalls or a file exhausts its retries | The `*_done` gauges stop short of `*_expected` and hold flat until a later cycle restamps them |
| A failed cycle is retried after partial progress | The retry stamps a smaller `*_expected` — files verified in the earlier attempt are no longer missing |
| GC deletes orphaned files that were page-cache resident | The pass reports their residency as released bytes, sized from a measurement taken before each unlink |
| A file is referenced by both the outgoing and incoming version | It is not deleted, and its residency is not reported as released — its pages stay warm |
| Residency cannot be measured (no `cachestat(2)`, unsupported filesystem, unopenable file) | GC still deletes the orphans and succeeds; released residency is reported as zero, which callers must read as "do not warm" rather than "nothing was cached" |

## Related Documentation

- [Coordinator](./coordinator.md) — owns action selection and the
  `Phase` that selects the download mode
- [KeyspaceStore](./keyspace-store.md) — the caller; owns lifecycle
  state, update pipeline phases, and store garbage collection
- [Memory Management](../operations/memory.md) — page cache contract
  context
