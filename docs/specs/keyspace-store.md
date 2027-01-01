# KeyspaceStore

Owns one keyspace's published state and transitions it from one manifest version
to the next.

## Purpose

`KeyspaceStore` is the executor for one keyspace. It downloads SST files,
builds store versions, publishes the current engine snapshot, and tracks the
keyspace lifecycle. The [Coordinator](./coordinator.md) tells the store *what*
target to reconcile; the store decides *how* to reach it.

The store does **not** poll manifests, decide when to update, or coordinate
with other keyspaces. That orchestration belongs to the coordinator. The store
also does not execute data reads directly; data-plane workers read through the
storage-owned access facade built from the store's published snapshot.

## Responsibilities

- Execute the update pipeline: download files → verify checksums → build SST store → publish atomically by default, or progressively when opted in
- Publish the current engine snapshot for data-plane access
- Track lifecycle state (`initializing` → `ready` → `updating` → `degraded`)
- Handle update failures without interrupting reads
- Reuse previously downloaded files via the content-addressable store
- Expose per-keyspace status for the coordinator to aggregate

## Tradeoffs and Constraints

- Availability takes priority over freshness. During an update or a retryable
  failure, the store continues publishing the last successful version when one
  exists. Once progressive activation starts, reads may mix source and target
  versions across slot groups until the rollout completes.
- Updates are isolated per keyspace. Different keyspaces may legitimately serve
  different versions at the same time.
- The newest target wins. If a new target arrives while an older update
  is still being prepared, the coordinator coalesces pending work toward the
  latest target. An active progressive rollout completes before another target
  is prepared; it is not interrupted mid-activation.
- Local files are content-addressable and reused across versions so overlapping
  manifests do not force redundant downloads.

## Exposed State

Lifecycle states:

| State | Meaning | Reads? |
|-------|---------|----------|
| `initializing` | No successful version has been loaded yet | No published snapshot |
| `ready` | Normal operation | Current published snapshot |
| `updating` | A new target is being prepared or activated | Previous snapshot during preparation; mixed snapshot during progressive activation |
| `degraded` | Repeated retryable failures, or a halted progressive activation | Stale or partially activated published snapshot |
| `error` | Reserved; risks returning incorrect data | No published snapshot |

Update phases reported while `status = updating` (a halted progressive update
retains `activating` while `status = degraded`):

- `downloading`
- `verifying` *(defined but never entered; per-file checksum verification is reported under `downloading`, and startup store verification runs before the pipeline)*
- `ingesting`
- `activating` *(opt-in progressive steady-state updates only)*
- `cleanup`

During progressive activation, status includes an `activation` object with
`source_version`, `target_version`, `completed_groups`, `total_groups`, and
`elapsed_seconds`. Progress advances only after worker retirement and GC. The
completed version remains the source until every changed group is acknowledged;
completion clears `activation`. A halted rollout retains this object for diagnosis.

## Update Pipeline

An update proceeds through sequential phases. Each phase can fail, and
preparation failure leaves the published version unchanged. Atomic publication
is the default, including startup and initial loads. Progressive publication
starts only after the complete target is downloaded, verified, opened, and validated.

| Phase | Work | Failure effect |
|-------|------|----------------|
| `downloading` | Fetch files from S3 or local filesystem into a staging directory, verify checksums, then hard-link into the content-addressable store. The [Content Store](./content-store.md) pipeline uses concurrent byte-range fetches followed by a separate full-file SHA-256 verification pass; steady-state S3 staging uses direct I/O where supported, while `file://` sources are copied with buffered I/O. | Files that downloaded successfully remain in the store for reuse; the update is recorded as failed |
| `ingesting` | Open the new SST files, build a `ReadOnlySstStore`, validate that sampled keys from each SST hash into the slot range its slot group advertises (see [Slot Routing Validation](./slot-routing-validation.md)), and publish atomically unless progressive activation is enabled; progressive targets remain unpublished here | The unpublished `ReadOnlySstStore` is dropped; the staging directory is cleaned up by the `cleanup` phase; hard-linked files in the content-addressable store are retained for reuse by a future manifest (GC removes them later if no live version references them); the update is recorded as failed; the previous published version (if any) remains active |
| `activating` | Prepare all worker handles, then publish one changed slot group at a time; wait for replaced readers to retire, GC obsolete files, and pause between swaps | Worker failure or timeout halts reconciliation, immediately marks the store degraded, and preserves the current mixed view and all staged files |
| `cleanup` | Remove the staging directory | A cleanup failure is logged but does not fail the update |

After an atomic store update completes, the coordinator broadcasts an access
refresh to all data-plane workers, waits for every worker to ack, then runs
store garbage collection (see [Store Garbage Collection](#store-garbage-collection)
below). These steps are part of the coordinator's reconciliation pipeline, not
the store's phase machine.

For progressive updates, staging cleanup runs after preparation and records a
`cleanup` histogram sample without changing the `activating` status. The
`activating` duration includes worker preparation, pacing, retirement, and GC,
and is recorded on completion, failure, or cancellation. The live file set
protects every prepared target file plus source files still serving; each
acknowledged step can collect only the replaced source files. Slot-group count
and local assignment must stay unchanged, or preparation fails before publication.

When opening grouped engine snapshots, slot-group assignment comes from the
manifest's explicit slot-group metadata. File and directory names are only for
human convenience and must not affect routing or ownership.

On an atomic update or progressive preparation failure:

1. The staging directory is cleaned up.
2. `consecutive_failures` is incremented.
3. If `consecutive_failures` reaches the degraded threshold (default 3), the
   store transitions to `degraded`.
4. The previous published version (if any) remains active.

A successful update resets `consecutive_failures` to zero and clears stored
error context (`last_error`, `last_error_ts`, `last_error_version`).

## Store Verification

On startup, before the first update pipeline runs, each keyspace's store
directory is verified against the manifest. This one-time pass catches
corruption and orphaned files that accumulated from previous runs.
Steady-state reconciliation trusts files that were verified after download and before insertion.

**Verification algorithm per keyspace (two phases):**

1. Build the expected file set from the manifest (checksums and sizes). In
   multi-shard mode, only files for the local shard's owned slot groups are
   included.
2. **Scan** (fast, sequential): list `.sst` files in the store directory.
   - Skip files that do not match the `<64 hex chars>.sst` pattern (log
     warning).
   - Checksum not in expected set → **delete** (orphan).
   - Checksum in expected set → collect for integrity check.
   - Clean up the staging directory if present.
3. **Hash** (CPU-bound, concurrent): for each collected file, verify size
   then SHA256 via the blocking thread pool (`spawn_blocking`).
   - Size mismatch → **delete** (truncated).
   - SHA256 mismatch → **delete** (corrupt).
   - Both log at ERROR.

Missing files are not flagged — `ensure_files` re-downloads them during
the subsequent update. No data-plane workers are running during verification,
so files can be deleted immediately.

**Error handling:**

- **Store directory unreadable** (e.g. permission denied, or an I/O error
  partway through the listing) → startup aborts. Files after such an error
  would otherwise go unverified. The same goes for the directory of a
  keyspace in the manifest that cannot be examined.
- **Individual file I/O error** (stat or read failure) → treated as corrupt,
  deleted, and re-downloaded. An unreadable file might be valid, but we
  cannot prove it — deleting and re-downloading is safe.
- **Corrupt file cannot be deleted** → startup aborts. A corrupt file that
  survives verification would pass the size-only `contains()` check and be
  served, defeating the purpose of verification.
- **Check does not finish** (the hashing task panics) → the file stays in the
  store and is reported as unverified. Only debug builds can get here; release
  builds abort on a panic.

## Failure Classification

**Recoverable failures** — the store remains available:

- Download failures (network errors, S3 throttling, transient I/O errors)
- Checksum mismatches on downloaded files
- SST open failures (corrupt file, unsupported format)
- Slot-routing mismatches detected at open time (sampled keys hash outside the slot group their SST advertises — see [Slot Routing Validation](./slot-routing-validation.md))
- Disk-space rejections at the manifest level

These increment `consecutive_failures` and are retried on the next
reconciliation cycle. The store keeps publishing its current version. Verified
files remain in the store across failed updates — they are correct by
construction and re-downloading would produce identical content.

Progressive worker preparation/refresh failures and acknowledgement timeouts
halt coordinator reconciliation permanently. They mark the affected store
`degraded` on the first failure because a mixed version may be serving and no
retry will restore freshness. A restart loads the latest complete manifest through
the atomic startup path. The `error` state remains reserved; these failures retain
read availability through the current published view.

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| A keyspace is created with no successful load yet | It starts in `initializing` and publishes no readable snapshot |
| The first manifest for a keyspace reconciles successfully | The store becomes `ready` and publishes that version |
| The requested target version is already published | No update work is performed |
| A new target arrives during progressive activation | Finish the active rollout, then reconcile the newest pending target |
| A client reads during an update | The previous version serves until atomic cutover; opted-in progressive updates serve source and target groups during activation |
| An update completes successfully | The store finishes atomic cutover or the final progressive acknowledgement, records the target version, and returns to `ready` |
| A recoverable update failure occurs after a version is already published | The store keeps publishing the current version and records the failure |
| Three consecutive update failures occur | The store becomes `degraded` and continues publishing stale data |
| A later update succeeds after degradation | The store returns to `ready` and clears the accumulated failure state |
| The store detects it may return incorrect data | The store enters `error` and stops publishing |
| The keyspace is removed | The store is closed and its data directory (store + staging) is deleted from disk |
| Download of 3 of 5 files succeeds but the 4th fails | The 3 successful files remain in the store for reuse on the next attempt; the update is recorded as failed |
| A version update replaces files A,B,C with B,C,D | After cutover, file A is deleted from the store; files B and C are retained |
| GC encounters a store file it cannot parse | The file is skipped (not deleted) and a warning is logged |
| An SST file passes checksum verification but fails to open | The update is recorded as failed; store files are retained; the previous version remains active |
| An SST contains keys that hash outside its slot group's slot range | The unpublished snapshot is dropped; the update is recorded as failed; hard-linked store files are retained (content-addressable, may be reused by a future manifest; GC removes them later if unreferenced); the previous version remains active; the reconciler retries after reconciliation backoff |
| A checksum mismatch is detected during download | The file is retried (same as other download errors); if all retries fail the update fails |
| Startup verification finds an orphaned file in the store | The file is deleted before the first update runs |
| Startup verification finds a corrupt file (right size, wrong checksum) | The file is deleted; `ensure_files` re-downloads it |
| Startup verification finds a truncated file (wrong size) | The file is deleted; `ensure_files` re-downloads it |
| Startup verification finds a staging directory leftover | The staging directory is cleaned up |
| Startup verification finds no issues | Verification completes with no deletions; startup proceeds normally |
| A store directory does not exist for a keyspace in the manifest | Verification skips that keyspace; the directory is created by `ensure_files` |
| Startup verification encounters an I/O error reading a file | The file is treated as corrupt and deleted; `ensure_files` re-downloads it |
| Startup verification detects corruption but cannot delete the file | Startup aborts — a corrupt file that survives would be served |
| Startup verification cannot list the store directory completely (permission denied, or an I/O error partway), or cannot examine the directory of a keyspace in the manifest | Startup aborts with an error |

## Store Garbage Collection

After a successful version swap, the coordinator removes store files that are no
longer referenced by the current version. The store is per-keyspace, so GC only
needs to consider one keyspace's file set.

**Trigger:** GC runs after every successful atomic update action or acknowledged
progressive group activation. There is no periodic
sweep or separate background task.

**Ordering — broadcast, ack, then GC:**

1. The coordinator broadcasts a storage-owned access refresh to all data-plane
   workers via their SPSC channels.
2. Each worker refreshes its `EngineKeyspaceAccessCell` on its own runtime, opening
   new file descriptors only for keyspaces whose published snapshot changed.
   It publishes the new serving view first, then asynchronously waits for old
   readers to drain and their private mappings to be unmapped by the serial
   background reclaimer. Connection tasks can serve the new view during this wait.
3. The coordinator waits until **all** workers have acknowledged the refresh,
   with the timeout defined by the coordinator refresh path. The ack is part of
   the reconciliation pipeline, and cleanup is not allowed until every worker
   has confirmed.
4. Only then does GC run.

This ordering guarantees that no data-plane worker will try to open new file
descriptors to orphaned store files — they have all switched to the new access
state before any files are deleted.

**GC algorithm:**

1. Build the live set from `current_files`: the just-activated version for atomic
   updates, or the remaining source files plus all prepared target files during
   progressive activation.
2. Scan the store directory for `.sst` files.
3. Parse each filename back to a checksum. Skip files that do not match the
   expected `<64 hex chars>.sst` pattern.
4. Delete any file whose checksum is not in the live set.

**Safety invariant — old access is dropped:** The data-plane worker ack
guarantees every worker has replaced its access facade and dropped old
runtime-local handles. The `KeyspaceStore` has already published the new engine
snapshot. Once all references are released, the old runtime-local store handles
are freed and their file descriptors close.

**Safety invariant — open file descriptors:** On Linux, `unlink` removes the
directory entry but the kernel keeps the inode alive until all file descriptors
close. In-flight reads that still hold an open FD complete normally. The files
are only truly freed when the last FD closes.

**Safety invariant — no concurrent downloads:** Updates are serialized per
keyspace. Atomic GC runs after the new version commits; progressive GC runs
after a group acknowledgement, with all target downloads already complete.
Neither can overlap a download hard-linking into the same store.

**Outcome reporting:** On success GC reports the count of removed files, their
total on-disk bytes, and the page-cache residency the removal released (see
[Content Store: Garbage collection measures released
residency](./content-store.md#garbage-collection-measures-released-residency)).
The coordinator uses the released residency to size a page-cache warm pass for
the version just activated. On failure GC returns the first I/O error
encountered (a store directory that cannot be listed completely, or a
`remove_file` failure) and the coordinator retries. See
[Coordinator: Cleanup retry](./coordinator.md#cleanup-retry) and
[Coordinator: Post-GC Page Cache
Warming](./coordinator.md#post-gc-page-cache-warming).

**Keyspace removal:** When a keyspace is removed entirely, the coordinator
deletes the keyspace's data directory (store + staging) from disk.

## Data-Plane Access Support

The store exposes runtime-neutral inputs for `brr_storage::access`:

- `published_snapshot()` returns the published engine snapshot and stable access
  identifiers for a loaded keyspace.
- `query_activity_tracker(worker_slot)` returns a per-worker activity marker.
  `KeyspaceAccess` flips this marker on the hot path; storage flushes the
  marker into `last_query_secs` during reconciliation.

Command counters and query-activity marking live in the storage-owned access facade,
not in `KeyspaceStore` or command execution. `KeyspaceStore` only owns
lifecycle state and exposes the per-worker activity marker that the access
facade flips on the hot path.

## Metrics

The storage-owned access facade emits per-keyspace counters, recorded through
the shared [metrics infrastructure](./metrics.md):

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `command.count` | Counter | `cmd`, `keyspace` | Total commands executed, by command type and keyspace |
| `keyspace.key.read` | Counter | `keyspace`, `result` | Key lookups by outcome (`result=hit\|miss`), counted per key rather than per command: a GET contributes one sample, an MGET or EXISTS one per key. A key whose keyspace is configured but has no loaded handle counts as a miss (the client sees a null); a key naming an *unknown* keyspace is not counted at all — keyspace names are client data there, and counting them would be unbounded label cardinality. A failed per-keyspace access records no outcomes for that access; successful sibling keyspace accesses in the same command may still be counted |

The update pipeline emits per-keyspace reconciliation signals:

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `keyspace.update.result` | Counter | `keyspace`, `result`, `reason` | Outcome of every attempted update; the alertable failure signal (see [Slot Routing Validation: Metrics](./slot-routing-validation.md#metrics)) |
| `keyspace.update.phase_duration_seconds` | Histogram | `keyspace`, `phase` | Wall-clock time per update phase (`downloading` / `ingesting` / `activating` / `cleanup`) |
| `keyspace.update.files_expected`, `keyspace.update.files_done` | Gauge | `keyspace` | Current fetch cycle's file workload — stamped at cycle start with only the files missing from the content store — and files completed so far (see [Content Store: Observability](./content-store.md#observability)) |
| `keyspace.update.bytes_expected`, `keyspace.update.bytes_done` | Gauge | `keyspace` | Same contract in manifest-declared bytes |
| `keyspace.memory_bytes` | Gauge | `keyspace`, `component` | Memory pinned at open by the keyspace's currently published snapshot, broken down by `component` (`index` / `bloom` / `dict`) and summed across the keyspace's slot groups. Stamped at ingest on every successful update, so it always reflects the live snapshot; a version swap overwrites it with the new snapshot's footprint. The `bloom` series is `0` when the keyspace opened with `use_bloom_filters = false` (see [brr-sstdb: Observability](./sstdb.md#observability)) |

`files_done < files_expected` holding flat identifies which keyspace a
stalled reconciliation is stuck on and how far its fetch got;
`coordinator.up_to_date_age_seconds` (see
[Coordinator: Metrics](./coordinator.md#metrics)) is the shard-wide
stall alarm these gauges complement.

## Related Documentation

- [Coordinator](./coordinator.md)
- [Data Model](../concepts/data-model.md)
- [Memory Management](../operations/memory.md)
