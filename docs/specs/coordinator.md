# Coordinator

Coordinates manifest reconciliation, keyspace lifecycle, and aggregate status
across all keyspaces on a shard.

## Purpose

`Coordinator` is the shard-level storage orchestrator. It owns the outer
reconciliation loop: poll manifests, diff against current state, decide what
action to take (add, update, or remove a keyspace), then delegate the
per-keyspace data work to a [KeyspaceStore](./keyspace-store.md). After the
store finishes, the coordinator broadcasts a storage-owned access refresh to
data-plane workers, waits for acknowledgements, and runs garbage collection.

The coordinator does **not** download files, build SST stores, open
runtime-local read handles, or execute data reads. The split is:

| Concern | Owner |
|---|---|
| Manifest polling and discovery | Coordinator |
| Diff manifests vs current stores → action selection | Coordinator |
| Startup readiness (all keyspaces reconciled) | Coordinator |
| Removal grace for keyspaces whose manifest disappears | Coordinator |
| Post-action broadcast → data-plane worker ack → GC | Coordinator |
| Post-GC page-cache warming of a newly-activated version | Coordinator |
| Download files, verify checksums | KeyspaceStore |
| Build SST store versions and publish engine snapshots | KeyspaceStore |
| Track per-keyspace lifecycle state and failures | KeyspaceStore |
| Hot-path reads, scan state, command metrics, query marking | `brr_storage::access` hosted by data-plane workers |

## Responsibilities

- Poll and validate manifests for all keyspaces assigned to the shard
- Diff manifest state against current stores to produce add/update/remove actions
- Delegate actions to per-keyspace stores and orchestrate the post-action pipeline
- Protect against unsafe removals via query recency tracking
- Enforce startup readiness: every discovered keyspace that can load has loaded
- Expose aggregate shard status for HTTP and RESP status surfaces

## Tradeoffs and Constraints

- Startup favors correctness over fast readiness, but a few keyspaces cannot
  hold the shard unready. The shard begins serving once every discovered
  keyspace that can load has loaded and the ones it lacks fit the startup
  allowance (by default at most 3 and at most 5% of the set, so none in a set
  under 20; see [Startup Readiness](#startup-readiness)); a keyspace that is
  held back or keeps failing to load is reported and retried in the background.
  A shard that cannot load any keyspace stays unready.
- Steady-state operation favors availability over freshness. Once serving has
  started, manifest fetch, parse, or reconciliation failures leave the current
  data in place and are retried.
- One keyspace's problem holds back only that keyspace. Every other add,
  update, and removal in the same manifest set still applies (see [Holding Back
  a Keyspace](#holding-back-a-keyspace)). Only an empty manifest set is
  rejected as a whole, because it means listing failed.
- Removals are driven by manifest absence. A keyspace is removed once its
  manifest has been missing for the removal grace period, whether or not it is
  still being read; when many manifests go missing at once, they wait a much
  longer bulk grace (see [Removal Grace](#removal-grace)).
- Download range and verification limits are shared across keyspaces. File reuse
  is scoped to each keyspace's content store.
- Page-cache warming after an update is best-effort and never authoritative.
  It requires measured residency released by GC and uses the budget described
  below. The atomic path launches a cancellable pass without awaiting it;
  progressive activation bounds warming by the activation pause. A global rate
  ceiling applies. A shard that skips
  warming entirely is fully correct, only colder.
- Stable `KeyspaceIdentifier` values are 16-bit and never reused within a
  process lifetime. A single process can therefore create at most `65,535`
  keyspaces before restart; once that space is exhausted, newly discovered
  keyspaces are rejected and existing served keyspaces remain unchanged.

## Manifest Discovery and Acceptance

- Manifest discovery is non-recursive: only direct child `*.json` manifests at
  the configured manifest path are considered.
- An empty manifest set is rejected as a whole and does not satisfy startup
  readiness. Nothing is added, updated, or removed.
- Manifests must be well-formed and use allowed file references. Each must
  declare `version`, `num_slot_groups`, and a complete `slot_groups` list. A
  manifest that cannot be parsed, or that fails the reconciler's checks
  (slot-group count, file references), holds back its keyspace, which keeps
  serving its current version; the rest of the set still applies.
- Each keyspace name may appear once in the set. A name that appears more than
  once is held back and keeps serving its current version.
- A keyspace is removed by deleting its manifest file; see the
  [producer manifest contract](../integration/producer.md#keyspace-lifecycle).
  Legacy `remove: true` manifests are still accepted and treated the same as
  a missing manifest (they are dropped at manifest discovery).
- Manifest `num_slot_groups` must match the runtime topology exactly.
- Slot-group entries must be canonical for the declared `num_slot_groups`:
  ordered, contiguous, non-overlapping, and covering `0..16383` exactly once.
- The local shard identity must already have been validated against the runtime
  topology before reconciliation begins.
- When a storage capacity budget is configured, changes are admitted in a
  fixed order while the peak on-disk footprint (files in the current store and
  the admitted changes, deduped by checksum) stays within that budget. A change
  that does not fit is held back until a later cycle; see [Storage Capacity
  Check](./storage-capacity-check.md).
- Accepted manifests are executed until the system reaches a quiescent state
  with no remaining actions.

## Holding Back a Keyspace

The reconciler evaluates each keyspace on its own. When one keyspace's change
cannot apply, that keyspace is **held back**: it keeps serving whatever version
it serves now (or stays absent if it was never loaded), and every other add,
update, and removal from the same manifest set applies as usual. A held-back
keyspace is reconsidered from scratch on every reconciliation cycle, so it
applies as soon as its problem clears.

| Reason | `reason` label | Held until |
|---|---|---|
| Its manifest is gone | `pending_removal` | It has been missing for the removal grace period, then it is removed (see [Removal Grace](#removal-grace)) |
| Its manifest is gone, along with more others than the bulk-removal limit | `pending_bulk_removal` | It has been missing for the bulk removal grace period (default 1 day), then it is removed |
| Its manifest cannot be parsed (malformed JSON, non-canonical slot groups, a `keyspace` field that differs from the file name), or fails the reconciler's checks (slot-group count, file references) | `invalid` | A valid manifest replaces it |
| Its name appears more than once in the set | `invalid` | Only one manifest declares the name |
| Its add or update does not fit in the storage budget after the changes admitted before it | `over_budget` | Enough space frees up, typically after the admitted changes cut over and garbage-collect their previous versions |
| Its add or update failed; the hold lasts through its retries (see [Failure](#failure)) | `failed_to_load` | A retry succeeds, or the manifest moves to a new version |

Only an empty manifest set is still rejected as a whole: it means listing
failed, and accepting it would remove every keyspace on the shard.

The storage budget admits changes in a fixed order: updates to keyspaces the
shard already serves, then new keyspaces, each by keyspace name. A change that
does not fit is skipped and the next one is still tried, so a change that fits
is never held back because of one that does not. Removals free space only after
they cut over, so they are not credited toward the changes in the same cycle;
the next cycle sees the freed space.

Each hold is logged at WARN when it starts or changes reason and at INFO when
it clears, and is exported as `keyspace.held_back_seconds{keyspace,reason}`
(see [Metrics](#metrics)). While anything is held back the shard is not up to
date, so `coordinator.up_to_date_age_seconds` keeps growing.

A cold pod can become ready without a few held-back keyspaces; see
[Startup Readiness](#startup-readiness).

## Startup Readiness

A cold pod becomes ready (`wait_for_initial_reconcile` returns and the Redis data
plane starts) at the first reconciliation cycle where all of the following
hold:

- The manifest set was accepted (an empty set never satisfies readiness), and
  it comes from the latest fetch, which succeeded: while manifest fetches fail,
  retries of an older listing cannot open startup.
- Every action has been tried: nothing is left to run except keyspaces waiting
  out a retry backoff.
- Every keyspace still failing to load has kept failing for the startup
  failed-load wait (`startup_failed_load_wait_secs`, default 2 minutes): its
  first and latest failures are at least that far apart. A keyspace still
  failing as the wait ends is retried at that moment, so the decision rests on
  a failure at the end of the wait, and an object-store error shorter than the
  wait cannot leave the pod without the keyspace.
- At least one keyspace of the current manifest set has loaded.
- The keyspaces of the current manifest set the pod does not serve, whether held
  back or failing to load, number at most `startup_max_missing_keyspaces`
  (default 3) and at most `startup_max_missing_percent` of the manifest set
  (default 5, rounded down, so a set of fewer than 20 keyspaces must load
  completely). A keyspace that serves an older version while its update is held
  back counts as served. A manifest that fails to parse is part of the current
  set. A store kept through its removal grace after its manifest disappeared is
  not part of it, so it counts neither as served nor toward the size of the set.

A pod over that allowance stays unready, logs `Startup blocked` at WARN with
the counts, and keeps retrying; it becomes ready once enough keyspaces load.
Missing more than a few keyspaces points at the pod or a shared dependency
(credentials, network, object store, disk) rather than at individual datasets,
and an unready pod stalls a rollout instead of replacing serving pods with ones
that lack the data.

`startup_ignore_missing_limit` (default `false`) is an emergency override that
lifts the allowance: the pod becomes ready without every keyspace it does not
serve, however many, once the other conditions hold (the failed-load wait still
applies, and at least one keyspace must load). A pod with it on logs a WARN at
start.

Whatever is still held back when the pod becomes ready is logged at WARN, keeps
its `keyspace.held_back_seconds` series, and keeps retrying in the background;
it starts serving as soon as it loads.

## Startup Store Verification

Before reconciling the first successful listing (the initial fetch, or the
first poll to succeed after it failed), the coordinator runs a one-time
verification pass. This
ensures that files left on disk from previous process lifecycles are
consistent with the current manifest.

For each keyspace that appears in the manifest and has an existing store
directory on disk, the coordinator runs the store verification algorithm
(see [Store Verification](./keyspace-store.md#store-verification)).
Keyspaces are scanned sequentially, then all file integrity checks run
concurrently via the blocking thread pool. At startup all cores are idle
(data-plane workers haven't spawned yet), so the pool saturates available CPUs.
Keyspaces without an existing store directory are skipped — the directory
will be created during the first update.

Store directories on disk that do not appear in the current manifest are
deleted entirely — they are leftovers from a previously removed keyspace.

A keyspace whose manifest is listed but fails to parse is deliberately treated
the same way, even when every listed manifest fails to parse (verification is
skipped only when the listing is empty): its store directory is deleted, and it re-downloads once the
manifest is fixed. Unlike steady state, where an `invalid` hold keeps serving
the data already loaded in memory, a restarted process cannot serve it either
way, because there is no parsed manifest to load it from. Keeping the
directory would only save a download within the same pod (a replaced pod
starts with an empty volume) and only if the fixed manifest names the same
files, and it would skip the integrity check that store verification gives
files left by a crash, while leaving them outside the storage budget.

When verification ends, one log line reports what it found: the store
directories, orphaned files and corrupt files it removed, the valid files it
kept, and any files whose check did not finish (which stay in the store;
release builds abort on a panic, so they never report any).

Startup verification is always enabled and delays the first reconciliation
cycle. Since the shard does not serve traffic until initial reconciliation
completes, this does not affect availability.

## Manifest Fetch Failure Handling

- **During startup:** A manifest fetch failure blocks startup. The shard does
  not begin serving until a fetch succeeds and [startup
  readiness](#startup-readiness) is reached.
- **Post-startup:** A failure to list or read the manifests is logged and the
  shard continues serving current data. Polling continues on the configured
  interval and the next successful fetch resumes normal reconciliation.
- **Either phase:** A manifest that is read but cannot be parsed fails only
  its own keyspace, which is held back (`invalid`) and keeps serving its
  current version; the rest of the set applies. The keyspace is named after
  the manifest's file name, so a bad file is never mistaken for a deleted one.
  At startup its store directory is still deleted (see
  [Startup Store Verification](#startup-store-verification)), and it counts
  toward the [startup allowance](#startup-readiness) as a keyspace the pod
  does not serve.
- S3 credential and permission errors are classified with diagnostic hints
  (missing credentials, access denied, expired token, IMDS unreachable) to
  aid operator debugging.

## Execution Loop

The coordinator converges toward the desired state declared by manifests
using a level-triggered control loop. The reconciler is a pure function of
`(manifests, stores) → plan` — it compares the latest manifests against
the current store map and returns a plan of add/update/remove actions,
or an empty plan if the system is already converged. Startup executes actions
with bounded concurrency; steady state executes one keyspace action at a time.

```
loop:
    plan = reconcile(latest_manifests, current_stores)
    if plan is empty: wait for the next manifest observation
    else: execute plan with bounded concurrency, then reconcile again
```

The reconciler re-derives the plan from current state on each iteration.
Manifest changes can arrive while a plan is executing; that execution completes
before the next iteration plans against the latest manifest snapshot.

### Action priority

The reconciler emits adds and updates before removes. This guarantees that
replacement data is available before old stores are torn down.

### After each action

Each successful action triggers a five-step cutover before the loop
continues:

1. **Fan-out.** Send an opaque access refresh command to every **active** data-plane
   worker (those promoted by `await_access_workers_ready`) through its dedicated SPSC
   channel, bundled with an acknowledgement sender for the worker to report
   completion.
2. **Await completion.** Join all acknowledgement receivers concurrently with a
   120-second per-worker timeout. Each worker materializes a fresh
   `KeyspaceAccess` on its own runtime and sends `Ok(())` or `Err(e)` on the
   acknowledgement sender. The new serving view is published first. Successful
   retirement additionally waits for replaced readers and serial background
   unmapping; these asynchronous waits do not block connection tasks from using
   the new view. Reused handles do not participate in the retirement barrier.
3. **Handle failures.** If any worker reports a handle-open error, the
   coordinator treats the fan-out as failed. Timeouts, dead workers (channel
   closed), and unresponsive workers (channel full) also fail immediately. A
   failed fan-out halts reconciliation permanently and skips cleanup for the
   batch (see [Data-plane refresh failure](#data-plane-refresh-failure)).
4. **Cleanup** (only when all workers succeed)**.**
   - **Update:** Garbage-collect files from the previous version that are no
     longer referenced.
   - **Remove:** Delete the keyspace's store and staging directories from
     disk.
   - **Add:** Nothing — there is no previous version to clean up.

   If cleanup fails (filesystem error during GC or directory deletion), the
   coordinator retries the cleanup inline until it succeeds. See
   [Cleanup retry](#cleanup-retry).

5. **Warm** (Updates only)**.** Start a paced page-cache warm pass over the
   newly-activated version, sized by the page-cache residency the Update's GC
   just released. The pass is fire-and-forget: the coordinator does not wait for
   it and the next reconciliation iteration begins immediately. See [Post-GC
   Page Cache Warming](#post-gc-page-cache-warming).

### Failure

- A failed **add** removes the partially created store from the store map so
  it does not serve incomplete data. On the next iteration the reconciler
  sees the keyspace is still missing and emits a new add.
- A failed **update** leaves the store publishing its previous version and
  records the failure via `fail_update()` (see
  [KeyspaceStore: Update Pipeline](./keyspace-store.md#update-pipeline)).
  The reconciler still sees a version mismatch and emits a new update.
- After a failure, that keyspace waits before its next attempt, to avoid
  spinning when failures resolve synchronously (e.g., a missing `file://`
  path). The wait starts at 50 ms and doubles per consecutive failed attempt at
  the same target version up to a 300 s ceiling, so a failure that clears on
  the next attempt is barely delayed while a target that can never be reached
  (for example a manifest whose checksums do not match the objects it points
  at) stops refetching every file every few seconds.
- The wait is per keyspace. While one keyspace waits, it is held back
  (`failed_to_load`) and every other keyspace's actions keep running, so one
  broken target does not slow the rest. A success, or a manifest that moves the
  keyspace to a different version, ends the wait at once.
- The hold lasts from the first failure until a retry succeeds or the target
  version changes, including while a retry runs, so its WARN is logged once and
  its `keyspace.held_back_seconds` clock keeps running across failed retries.
- Until a keyspace has kept failing for the startup failed-load wait, its next
  retry is never scheduled past the end of that wait, so one retry lands as the
  wait ends (see [Startup Readiness](#startup-readiness)).
- The wait is enforced by leaving the keyspace out of each plan until its retry
  time, not by sleeping, so a manifest notification cannot cut it short. It is
  left out before storage-budget admission, so a change waiting out its backoff
  reserves no budget and cannot hold back a healthy change as `over_budget`. When
  nothing else can run, the loop sleeps until the earliest retry time, the next
  manifest notification, or shutdown.
- Waits longer than the 50 ms base emit `phase=reconcile.backoff` at WARN with
  the keyspace, its consecutive-failure count, and the chosen delay.

### Cleanup retry

A cleanup failure is handled separately from action failure because the
action itself has already succeeded. Data-plane workers have rotated off the
previous version (Update) or off the keyspace entirely (Remove); only the
disk state has not yet caught up to the in-memory model.

Silent cleanup failure leaks files: dead previous-version files for
Updates, and entire store directories for Removes (the latter would also
collide with a future re-add of the same keyspace name). To prevent
divergence, each post-fan-out cleanup is retried inline until it
succeeds, with a 50 ms pause between attempts and the failing error
logged on every retry and counted in `keyspace.cleanup_retries_total`.

Cleanups for sibling actions in the same execution run concurrently, so
one stuck keyspace does not block cleanup for others. The current
execution does not return — and the next reconciliation iteration does
not run — until every cleanup has completed. This preserves the
invariant that reconciliation never advances past unfinished disk work.

Retries are unbounded by design — the underlying condition (out-of-disk,
permissions, hardware fault) is operator-resolvable, and a process
restart re-derives the correct state from manifests anyway.

The invariant covers **disk state only**. The post-GC warm pass that follows
cleanup is explicitly outside it (see [Post-GC Page Cache
Warming](#post-gc-page-cache-warming)): it changes no on-disk state, only page
cache, so reconciliation is free to advance while it is still running.

## Post-GC Page Cache Warming

A steady-state update leaves the incoming version cold: its files were
downloaded and verified with `O_DIRECT`, and the serving path disables
readahead, so cache residency only rebuilds where traffic happens to land. On a
keyspace that is actively served from cache, the version swap therefore shows up
as a hit-rate cliff that recovers one block at a time.

After a successful **Update** — and only after that Update's GC has deleted the
outgoing version — the coordinator starts a warm pass over the new version's
files. Warming runs after GC by design: the outgoing version's pages are only
released once it is unlinked, so warming into that hole keeps total page-cache
occupancy roughly flat instead of adding pressure on top of a still-resident
previous version.

### Budget

The budget is **measured, not configured**: its floor is the page-cache residency
GC observed on the files it deleted (see [Content Store: Garbage collection
measures released residency](./content-store.md#garbage-collection-measures-released-residency)),
and it is capped at the total size of the newly-activated version — there is
nothing else to warm.

Refilling exactly the hole is the right budget when memory is tight, because it
keeps occupancy flat and anything more would mean evicting to make room. It is
too timid when memory is not tight: residency only ever reflects what traffic has
already touched, so on a node whose dataset fits comfortably under its limit, the
hole is smaller than the free space and most of the incoming version would stay
cold for no reason. The budget is therefore the **larger** of the released hole
and half the container's current free memory, still capped at the version size.

Half, not all: page cache is charged to the memory cgroup, so filling the free
space exactly would drive `memory.current` to the limit and trigger the reclaim
this design exists to avoid. Free memory is read from the cgroup
(`memory.max` − `memory.current`, with the v1 equivalents as fallback); where no
limit can be read — an uncapped host, or cgroup files absent — the budget is the
released hole alone, unchanged.

### Order

Files are visited **in descending order of their slot group's released
residency**, not in manifest order.

Ordering is invisible when the budget covers the whole version, and decisive when
it does not — which is the normal case, since a hot set is usually a strict
subset of the data. Manifest order is slot-group order, so a partial budget spent
that way warms a systematically chosen prefix of the slot space and leaves the
rest stone cold, with no relationship to where traffic actually lands. On a
keyspace whose hot keys are spread across the key space, that recovers roughly
the fraction of the version the budget covers, and skews which slots recover.

Garbage collection reports the residency it released **per deleted file**
(`GcOutcome::resident_by_checksum`), and the store retains the outgoing version's
checksum → slot-group layout across the swap. Joining the two gives released
residency per slot group — an empirical read of which key ranges this shard was
actually serving warm. The incoming version's files are sorted by that, so a
partial budget lands on the ranges that were hot.

Slot groups with no attributable residency sort last, and ties keep manifest
order, so the plan is deterministic. When nothing can be attributed at all — no
residency measured, or checksums that predate the retained layout — the order
degrades to manifest order, which is the previous behaviour.

**Only non-resident bytes are charged.** The version being warmed is not all
new: the content store deduplicates by SHA-256, so files carried over from the
previous version were never collected, are still cache-warm, and are not part of
the measured hole. The pass therefore probes each chunk before advising it, skips
the ones already fully resident, and charges the budget only for what it actually
requests. Without this, a handful of carried-over files early in manifest order
could consume the entire budget and leave the genuinely cold new files
untouched — the exact problem the pass exists to solve. When residency cannot be
probed the chunk is advised rather than skipped, so an unmeasurable filesystem
degrades to the previous behaviour rather than to warming nothing.

### Fire-and-forget, and why

The coordinator starts the pass and moves on. Reconciliation does not await it,
and the pass is deliberately **not** covered by the "reconciliation never
advances past unfinished disk work" invariant that governs [cleanup
retry](#cleanup-retry). Two reasons:

- Warming touches no on-disk state. Nothing about the shard's disk contents or
  published versions depends on the pass finishing, so a slow or stuck pass has
  no correctness consequence.
- A paced pass over a large version runs for minutes. Blocking reconciliation on
  advisory cache work would convert a best-effort optimisation into an
  availability risk.

Consequences the operator should expect: a warm pass can still be running when
the next reconciliation cycle starts, a pass can be superseded or abandoned
before it finishes its budget, and warming failures are never surfaced as
reconciliation failures. Warming is best-effort throughout — a file that cannot
be opened (for example, one a newer version has already collected) is skipped
and the pass continues with the rest.

Warming issues advisory readahead hints rather than reading the files, so the
kernel may drop the request under memory pressure. This is intentional
self-throttling: on a node too tight to hold the data, warming quietly does
nothing instead of forcing reclaim. It also means bytes *advised* are an upper
bound on bytes that become resident, which is why the metric is named
`advised_bytes_total`. Hints apply only to the warm pass's own descriptors and
never alter the readahead behavior of the descriptors the data plane serves
from.

### Hint size

The pass advises and advances in **256 KiB** chunks. Linux caps each
`POSIX_FADV_WILLNEED` request at the larger of the descriptor's readahead window
and the backing device's I/O limit (`force_page_cache_ra`). `SEQUENTIAL` doubles
the default readahead window, but does not make arbitrarily large hints take
effect. Advancing by more than the kernel accepts leaves cold gaps while still
charging the full requested length to the budget.

On Linux 6.12.94 with NVMe-backed XFS, `read_ahead_kb=128` and
`max_sectors_kb=128`, 256 KiB was the largest page-aligned hint that populated an
entire cold 64 MiB file. At 260 KiB only 98.46% became resident; at 512 KiB,
50%; at the previous 8 MiB hint size, 3.125%. These measurements used a separate
warm descriptor with `SEQUENTIAL` and did not read the file to fill gaps.
The limit depends on the filesystem and device settings, and successful hints
remain advisory under memory pressure.

The ignored storage test `proof_warm_pass_populates_all_files` checks the
production warm loop over four cold SST-sized files totaling 64 MiB. It waits
for and asserts full residency, independently of the advised-byte metric. Run
it on a measurable disk-backed filesystem with sufficient free page cache:

```sh
direnv exec . env TMPDIR=/scratch cargo test -p brr-storage proof_warm_pass_populates_all_files -- --ignored --nocapture
```

### Rate ceiling

Pacing is enforced against a **global** byte-rate ceiling
(`warm_rate_bytes_per_sec`, default `200Mi`), not a per-keyspace one. At most
one warm pass advises at a time on the shard; passes for sibling keyspaces queue
behind it. Because cleanups for several keyspaces in the same batch complete
concurrently, a per-keyspace ceiling would multiply into an unbounded aggregate
rate. Issuing readahead as fast as the device allows can outrun background
reclaim and push allocating threads into direct reclaim, which is the stall the
pacing exists to avoid.

A queued pass holds its budget until it acquires the permit; it can be
superseded or cancelled while queued, in which case it never advises anything.

### Skip reasons

A pass is skipped — and the reason counted on
`keyspace.warm.skipped_total{reason}` — when:

| `reason` | Condition |
|---|---|
| `disabled` | `warm_after_gc = false` |
| `direct_io` | The keyspace serves its SSTs with `O_DIRECT`, so there is no page cache to warm |
| `not_queried` | The keyspace was not queried within the query-activity window (5 minutes) — a cold keyspace does not earn cache |
| `no_budget` | GC released no measurable residency: nothing was collected, the outgoing version was not cache-resident, or the store's filesystem does not report residency (see the caveat below) |
| `cachestat_unavailable` | The `cachestat(2)` syscall itself is unusable — it requires Linux 6.5+, and a sandbox can deny it — so no budget can be trusted |
| `superseded` | A newer update for the same keyspace replaced this pass before or during its run |
| `shutdown` | The coordinator began shutting down before or during the pass |

`no_budget` and `cachestat_unavailable` are distinguished so an operator can
tell a too-old or restricted kernel from a genuinely cold keyspace from metrics
alone. Both are treated as "do not warm": an unmeasurable hole is not a hole
that can be safely refilled.

Availability is a property of the *filesystem*, not just the kernel: on
overlayfs — every container rootfs, including the file behind `/proc/self/exe`
— `cachestat(2)` succeeds but reports zero cached pages, because the page
cache is accounted to the backing inode rather than the overlay file's
mapping. The coordinator therefore probes availability once at startup against
`data_dir` itself: it dirties one page of a short-lived file there and
requires the syscall to see it. The probe result is logged at startup
(`Probed cachestat(2) against the data directory`), so a node that reports
`cachestat_unavailable` on every update tells you the *data* filesystem cannot
be measured (or the kernel is older than 6.5 / the syscall is seccomp-denied)
— not that the syscall happened to be blind on some unrelated file.
`no_budget` means measurement is available but GC released no measured resident
bytes, or the replacement version has no bytes to warm. A per-file measurement
failure can also contribute zero.

Adds and Removes never warm. An Add has no previous version to free, and a
Remove is deleting the keyspace.

### Cancellation

An in-flight pass is abandoned when it is no longer warming the version the
shard serves:

- A newer update for the same keyspace supersedes it (the older pass may be
  advising files the new update just collected).
- Removing the keyspace cancels it before the store directory is deleted.
- Shutdown cancels every in-flight pass; passes also stop between chunks when
  shutdown is signalled, rather than being interrupted mid-syscall.

A cancelled pass does no cleanup work and leaves no state behind. Whatever it
already advised simply stays in cache and is reclaimed normally.

### Configuration

Both knobs live in `[storage]`:

| Key | Default | Effect |
|---|---|---|
| `warm_after_gc` | `true` | Whether a post-GC warm pass runs at all. `false` counts every candidate as `skipped_total{reason="disabled"}` |
| `warm_rate_bytes_per_sec` | `200Mi` | Global byte-rate ceiling for warming, as a plain integer or Kubernetes-style quantity. Must be greater than zero |

## Removal Grace

- A keyspace whose manifest disappears is held back (`pending_removal`) and
  keeps serving until its manifest has been missing for the removal grace
  period (default 5 minutes, `[reconciler] removal_grace_secs`), counted from
  the first listing that found it missing. It is then removed. `0` removes it
  on the first cycle. The grace is measured between listings, by when each
  fetch started, not by the clock: only a listing taken after the grace ends
  can remove the keyspace, so re-planning an old listing while later fetches
  fail never runs the grace out.
- Reads do not extend the grace. Every pod sees the same manifest listing, so
  replicas stop serving a removed keyspace at about the same time, the same as
  a freshly started pod that never loads it. The grace exists to ride out a
  bad poll.
- When more manifests are missing at once than the bulk-removal limit, every
  missing keyspace is held back (`pending_bulk_removal`) for the bulk removal
  grace period instead (default 1 day, `removal_bulk_grace_secs`). The limit
  defaults to the same values as the [startup allowance](#startup-readiness):
  at most `removal_bulk_max_keyspaces` (default 3) and at most
  `removal_bulk_max_percent` of the keyspaces the pod serves (default 5,
  rounded down, so on a pod serving fewer than 20 keyspaces every removal
  waits the bulk grace). Many manifests vanishing together is more likely a
  mistake (a wrong manifest path, a cleanup that deleted too much) than a
  retirement, and the bulk grace leaves time to notice before every pod drops
  them. A legitimate bulk retirement completes a day later. The count is taken
  every cycle, so a keyspace already waiting the normal grace moves to the bulk
  grace if more go missing before it is removed. Once a keyspace is waiting
  the bulk grace it keeps it until its manifest returns or it is removed, so
  removing the first keyspaces of a staggered disappearance does not cut the
  wait of the ones that went missing later.
- If the keyspace was read within the last 5 minutes when it is removed, an
  error is logged: something still depends on it.
- If the manifest comes back first, the count restarts the next time it goes
  missing. This holds even when the execution loop never plans the listing
  where it came back (it plans only the latest listing): the poller records
  when each keyspace was last listed, and a keyspace listed after it went
  missing starts a new grace.
- A plan starts its removals before its downloads and updates, with or
  without progressive activation, so a removal is cut over right after it is
  planned, on the listing it was planned from; the next cycle plans against
  whatever listing arrives meanwhile.
- Normal reads mark a keyspace as recently queried; untracked reads do not.
  Recency feeds the removal error log and the post-GC warm pass.

## Data-Plane Access Integration

The coordinator communicates with data-plane workers through per-worker SPSC
(single-producer, single-consumer) channels. Each channel carries commands
from the coordinator to exactly one data-plane worker. Responses flow back through
acknowledgement channels bundled with each command.

### Channel architecture

Each active data-plane worker (promoted via `await_access_workers_ready`) owns one end
of a dedicated SPSC channel. The coordinator holds the sender side; the worker
holds the receiver. The SPSC and acknowledgement channels are defined by the
runtime-neutral `brr_storage::access` API, not Tokio, so the storage-owned
access handoff does not commit the data plane to the control-plane runtime.

The atomic path uses the following command:

| Command | Payload | Response |
|---------|---------|----------|
| `Refresh` | opaque storage-owned access update + ack sender | `Ok(())` on success, `Err(e)` on handle-open failure |

Progressive activation additionally uses `PrepareActivation` and `ReleasePrepared` commands
to stage and release worker-local target handles before and after group swaps.

### Registration (two-phase)

Registration is two-phase to prevent the coordinator from sending commands
to a worker that isn't fully operational.

Each data-plane worker's bootstrap sequence runs in order:

1. Pin CPU and create the `compio` io_uring runtime.
2. Bind the `TcpListener` (via `SO_REUSEPORT`).
3. Call `register_access_worker` (phase 1) and materialize the initial
   `KeyspaceAccess`.
4. Send `Ok(())` on the registration acknowledgement channel.
5. Start the command loop.
6. **Wait on the serve gate** — block until the server signals that all
   workers passed `await_access_workers_ready`.
7. Enter the accept loop and begin serving.

A failure at any step before the acknowledgement is sent (runtime creation,
bind, handle opening) causes the worker to exit without signaling readiness.
The worker is never promoted and the coordinator never holds a sender to a dead
channel.

The serve gate (a `watch` channel) prevents any worker from accepting
connections before the server has confirmed that all N workers are
operational. If startup fails (any worker fails readiness), the gate
sender is dropped, closing the channel, and waiting workers exit.

**Phase 1 — register.** `register_access_worker(worker_id)` creates the SPSC
pair and a registration ack channel, captures the worker's initial opaque
access update, then returns a `KeyspaceAccessRegistration` containing the SPSC
receiver, the registration ack sender, the initial update, and a stable worker
slot. The SPSC sender is stored in a **pending** area, not in the active worker
list. The coordinator cannot send `Refresh` commands to pending workers.

**Phase 2 — promote.** After spawning all threads, the server calls
`await_access_workers_ready()`. This waits for exactly N registrations to arrive in
the pending list (where N is the expected worker count set before
spawning), then drains the list and awaits each worker's registration
acknowledgement. Successful workers are promoted into the active worker list.
Only promoted workers receive `Refresh` commands. Workers that fail or
die during bootstrap are never promoted — their SPSC sender is dropped,
and the coordinator never learns about them.

A registration failure causes `await_access_workers_ready()` to return `Err`, which
the server propagates as a startup failure.

### Access refresh delivery

- `access_update_for_worker(worker_slot)` returns an opaque storage-owned
  refresh input for one data-plane worker.
- The update contains the stable keyspace identifier, optional published
  snapshot identifier, optional immutable engine snapshot, and query-activity
  marker needed by the worker's `EngineKeyspaceAccessCell`. Those fields are
  interpreted by `brr-storage`, not by command code.
- After each successful action, the coordinator fans out a `Refresh` command
  to every active worker, each carrying that worker's current access update and
  a fresh acknowledgement sender. All acknowledgement receivers are joined
  concurrently.
- A worker asks `brr-storage` to materialize the next access facade.
  Materialization reuses an existing per-keyspace handle only when the previous
  `snapshot_identifier` for that keyspace matches the new one. If the
  identifier changed, the worker opens a fresh handle on its own runtime.
- On success, all workers have switched to the new access facade values and
  cleanup proceeds safely.

### Data-plane refresh failure

Failures during data-plane access refresh fall into two categories:

**Handle-open failure (reconciliation halts).** The worker responded but failed to
open new file descriptors:

1. The worker keeps serving stale handles for availability.
2. The worker keeps SCAN metadata and snapshot bookkeeping on the last
   committed snapshot so a later process or retry path cannot skip the failed
   target.
3. The worker sends `Err(e)` on the acknowledgement sender so the coordinator
   knows.
4. The coordinator halts reconciliation permanently. Cleanup for the batch is
   skipped; a process restart re-derives the desired state from manifests after
   the operator resolves the underlying problem.

**Non-retryable (fatal).** The worker is unreachable or stuck:

- **Channel closed** — the worker's SPSC receiver was dropped (worker
  exited).
- **Channel full** — the worker has not consumed the previous command
  (worker stuck in a blocking operation or deadlocked).
- **Timeout** — the worker accepted the command but did not respond within
  120 seconds.
- **Ack sender dropped** — the worker accepted the command but dropped the
  acknowledgement sender without responding (worker crashed mid-refresh).

All four cases return an error immediately without retry. The coordinator
sets a permanent poison flag and the reconciliation loop exits. No further
actions are attempted — reconciliation is halted permanently. The process
stays up so operators can diagnose via metrics and health endpoints, but
the shard stops updating keyspaces until the process is restarted.

Additionally, `await_access_workers_ready` applies a single 60-second deadline that
covers both waiting for N registrations and awaiting each worker's
readiness acknowledgement. If a worker exits before registering (e.g. bind
failure), the count never reaches N and the wait times out. If a worker
registers but hangs during handle opening, the readiness await times out.
Both cases fail startup.

### Future direction

Long-term, the coordinator will stage manifest changes without committing
them until all data-plane workers acknowledge. This eliminates the window where
committed state and thread state diverge, making true retry possible after
transient failures.

## Observability

- The coordinator exposes aggregate status for `/status` and `BRR STATUS`.
- Manifest rejections and reconciliation progress are logged for operators.
- Repeated manifest rejections (empty sets) are counted so they can trigger
  alerts.
- Held-back keyspaces are logged when the hold starts, changes reason, or
  clears, and exported per keyspace and reason as
  `keyspace.held_back_seconds` so a monitor can fire on a hold that lasts.
- Cleanup retries log a warning on each attempt that includes the action
  type and the underlying error, so a stuck cleanup is visible in logs
  even though no metric currently tracks it.

### Summary aggregates

The cross-keyspace summary read by the frequently-polled `INFO` command
(`# Keyspace` totals — keyspace count, total SST file count, total dataset
size — and `# Reconciliation` per-state keyspace counts) is **pre-computed and
sampled**, not computed per request. The coordinator recomputes the summary
from the live store set on its metrics sampling cadence (the same loop that
samples `keyspace.count`; see [Metrics](#metrics)) and publishes it into a
lock-free cell. `INFO` reads that cell as a single O(1) load and never iterates
the store map or any store's file list on the request-serving path, so it stays
cheap to poll regardless of how many keyspaces or files the shard holds.

Because the value is sampled, it carries the same freshness guarantee as the
coordinator's other sampled gauges: it lags live state by at most one sampling
interval, and reads back the zero-valued default until the first sample after
startup. This staleness is acceptable for an observability summary; callers
that need an exact, point-in-time view (the per-keyspace detail in `BRR STATUS`
/ `/status`) recompute directly instead of reading the sampled summary.

### Time since up to date

The coordinator exposes a gauge measuring how long it has been since the
shard was last observed to be up to date with its declared manifests. This
gauge is the operator's primary alarm for reconciliation health: it grows
monotonically whenever reconciliation has stalled, regardless of the
underlying cause (fetch failures, persistent action failures, poisoned
loop, stuck downloads, etc.).

The shard is **up to date** when both of the following hold simultaneously:

- The most recent manifest fetch attempt against the configured manifest
  source succeeded. A subsequent failed fetch attempt invalidates the
  up-to-date condition even if the previously fetched manifests are still
  in memory, because the shard can no longer attest that local state
  matches the source of truth.
- The reconciler, evaluated against the most recently fetched manifest
  snapshot and the current store state, returned a plan with zero actions
  and nothing held back (the system is converged on those manifests). A
  held-back keyspace is not converged, so the gauge keeps growing for as
  long as any keyspace is held back.

Behavior of the gauge:

- The gauge value is derived at observation time as the elapsed time
  since the last moment the up-to-date condition was observed to hold.
- Each successful zero-action observation stamps that moment, so the
  gauge resets near zero and then grows until the next stamp. In steady
  state this sawtooths between roughly `0` and the manifest poll
  interval (a successful poll returns the same manifests, the
  reconciler emits a zero-action plan, the gauge resets).
- While the shard is not up to date, the gauge grows without bound until
  a fresh successful zero-action observation re-establishes the
  condition.
- Before the shard has ever been up to date (including during startup,
  before the first successful full reconciliation), the gauge reflects
  elapsed time since process start.
- The gauge keeps advancing even when the reconciliation loop has exited
  (e.g. after a poisoned-loop halt), because the value is derived at
  observation time rather than from a flag updated by the loop.
- Both conditions must hold together for the gauge to reset. A
  successful fetch alone does not reset it; a zero-action plan derived
  from a snapshot that has since been superseded (by a newer fetch
  attempt, success or failure) does not reset it.

| Scenario | Gauge Behavior |
|----------|----------------|
| Steady state, manifests unchanged, reconciler returns no actions | Gauge sawtooths near zero, resetting on each zero-action observation and growing toward the next poll |
| Manifest fetch fails for several cycles | Gauge grows until a fetch succeeds and the resulting plan against that snapshot is empty |
| Manifest fetch succeeds but reconciler emits actions | Gauge keeps growing until those actions complete and a subsequent cycle returns an empty plan |
| Every other keyspace has applied but one is held back | Gauge keeps growing until the hold clears |
| Reconciliation loop is poisoned and halted | Gauge keeps advancing at observation time until the process is restarted |
| Process has just started and has not yet completed first reconciliation | Gauge reflects time since process start |

### Time since progress

A second gauge, `coordinator.progress_age_seconds`, follows the same rules
as the up-to-date gauge with one difference: a plan whose only remainder is
held-back keyspaces resets it. It answers whether the shard is still applying
what it can, where the up-to-date gauge answers whether it has applied
everything. Each hold has its own `keyspace.held_back_seconds` series, so
alerting on this gauge does not re-alert on every held keyspace, while it still
catches what never shows as a hold: failing manifest fetches, an action that
never finishes (a download that hangs), and a halted loop.

### Manifest age

Each successful listing records when every listed manifest object was last
written (the object store's last-modified time, or the file's modification
time on a filesystem source), for unparseable manifests too. A manifest the
coordinator downloads is dated by that download instead, so an object
overwritten between listing and download is dated by the version read. A legacy
`remove: true` manifest counts as deleted here as everywhere else, so its
keyspace reports no age even though the object is still listed. The coordinator
samples, per keyspace, how old that is (`keyspace.manifest_age_seconds`) and,
when the manifest declares `stale_after_secs`, how far past it the manifest is
(`keyspace.manifest_overdue_seconds`). Ages are computed against the wall
clock at observation time, so they keep growing while listings fail. When a
manifest is no longer listed, both gauges drop to `0`, as they do when the
listing cannot tell when the manifest was written. Exporters keep sending a
gauge's last value, so a removed keyspace would otherwise keep looking old.

The write time is the object store's, but each pod computes the age against
its own wall clock, from its own latest successful listing. Pods can briefly
report different ages for one manifest: after it is rewritten, until each pod
lists it again, while one pod's listings fail, and by however far a pod's clock
is off. With that margin, the age approximates the clock an object-lifecycle
rule that expires manifests by age uses, so the gauge can warn before a
deletion. `stale_after_secs` is never acted on; it only feeds the overdue
gauge, so a dataset that stopped publishing can alert at its own cadence.

## Metrics

The coordinator samples its own state into gauges on a 5-second interval — it
owns this cadence, and the [metrics facade](./metrics.md) only records and
exports the values. Both `keyspace.count` and `coordinator.up_to_date_age_seconds`
are sampled gauges (the age is computed at observation time), so they are
refreshed on a timer rather than emitted on an event.

| Metric | Type | Meaning |
|--------|------|---------|
| `keyspace.count` | Gauge | Number of active keyspaces |
| `coordinator.up_to_date_age_seconds` | Gauge | Seconds since the shard was last observed up to date with its declared manifests (see [Time since up to date](#time-since-up-to-date)) |
| `coordinator.progress_age_seconds` | Gauge | Like `coordinator.up_to_date_age_seconds`, but held-back keyspaces do not stop it resetting (see [Time since progress](#time-since-progress)) |
| `keyspace.manifest_age_seconds{keyspace}` | Gauge | Seconds since the keyspace's manifest object was last written; `0` once it is no longer listed (see [Manifest age](#manifest-age)) |
| `keyspace.manifest_overdue_seconds{keyspace}` | Gauge | Seconds the manifest is past its declared `stale_after_secs`; `0` while it is not, when it declares none, and once it is no longer listed |
| `keyspace.held_back_seconds{keyspace,reason}` | Gauge | Seconds the keyspace has been held back for `reason` (`pending_removal`, `pending_bulk_removal`, `invalid`, `over_budget`, `failed_to_load`; see [Holding Back a Keyspace](#holding-back-a-keyspace)). Set when the hold starts, re-sampled on the 5-second cadence, and dropped to `0` when the hold clears or changes reason |
| `cache.capacity_bytes` | Gauge | SST cache capacity in bytes (configured at startup) |

Failures are counted as they happen, not sampled:

| Metric | Type | Meaning |
|--------|------|---------|
| `coordinator.manifest_fetch_failures_total{reason}` | Counter | Manifest fetches that failed, at startup or on a poll. `reason` is `access_denied`, `credentials_unavailable`, `expired_token`, `object_store` (any other object-store error), `filesystem`, `invalid_location` (an `s3://` path that is not a valid URL or names no bucket; any path that does not start with `s3://` is read as a local directory, so it fails as `filesystem`) or `other` (a fallback that no current failure uses). A manifest that is read but cannot be parsed is not counted: it holds back its keyspace (`invalid`) |
| `coordinator.worker_refresh_failures_total{reason}` | Counter | Refreshes of the data-plane workers that failed, including the steps of a progressive activation, by the first worker failure met: `channel_closed`, `channel_full`, `failed`, `died` or `timed_out`. One failure halts reconciliation until a restart |
| `keyspace.cleanup_retries_total{keyspace}` | Counter | Failed attempts to delete a keyspace's unused files after an update or removal. The series first appears with the keyspace's first failed attempt |

The `coordinator.*` series are exported as `0` from startup.

The `keyspace.warm.*` family is recorded by the post-GC warm pass itself as it
runs, not sampled. All four are labelled `keyspace`.

| Metric | Type | Meaning |
|--------|------|---------|
| `keyspace.warm.advised_bytes_total` | Counter | Bytes handed to the kernel as readahead hints by warm passes. An upper bound on bytes that became resident — the hint is advisory and may be dropped under memory pressure |
| `keyspace.warm.budget_bytes` | Gauge | Budget the most recent warm pass started with: the larger of released residency and half the available cgroup memory headroom, capped at the new version's size. A pass still requires nonzero released residency. Holds the last pass's value between updates |
| `keyspace.warm.duration_seconds` | Histogram | Wall-clock duration of a warm pass, from the moment it starts advising to the moment it ends. Time spent queued behind the global rate permit is excluded, and a cancelled pass records nothing |
| `keyspace.warm.skipped_total{reason}` | Counter | Warm passes that did not run, or did not finish, by [skip reason](#skip-reasons) |

Because every skip is counted, "warming never happens on this shard" is
diagnosable from metrics alone: compare the update rate against
`advised_bytes_total` and read the dominant `skipped_total{reason}`.

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| A new keyspace appears in the manifest set | A store is created and reconciled toward that manifest |
| A manifest matches the keyspace versions already published | No data-plane change is applied |
| A keyspace is omitted from the manifest set | That keyspace is held back (`pending_removal`) and keeps serving; every other change in the set applies |
| A keyspace has been missing from the manifest set for the removal grace period | It is removed, whether or not it is still being read; if it was read in the last 5 minutes, an error is logged |
| A keyspace's manifest comes back within the removal grace period | The hold clears and the keyspace keeps serving |
| More manifests go missing at once than the bulk-removal limit | Every missing keyspace is held back (`pending_bulk_removal`) and keeps serving for the bulk removal grace period (default 1 day), then is removed |
| A manifest has the wrong `num_slot_groups` or invalid file references | That keyspace is held back (`invalid`) and keeps serving its current version; every other change in the set applies |
| A manifest's slot groups do not align with the runtime topology's owned range for the local shard | That keyspace is held back (`invalid`) by the slot-group count check and keeps serving its current version |
| A manifest has non-canonical slot-group coverage, malformed JSON, or a `keyspace` field that differs from its file name | That keyspace is held back (`invalid`) and keeps serving its current version; every other change in the set applies |
| A keyspace name appears more than once in the manifest set | That name is held back (`invalid`) and keeps serving its current version; every other change in the set applies |
| The manifest set's changes do not all fit in the configured disk safety budget | Changes are admitted in order (updates to served keyspaces, then new keyspaces, each by name) while they fit; the rest are held back (`over_budget`) until space frees up |
| The manifest set is empty | The whole set is rejected; nothing is added, updated, or removed |
| Startup sees no actionable manifests | Startup remains blocked and the shard does not begin serving |
| Startup reconciles every keyspace it can, but one is held back by the reconciler | The shard becomes ready without it if the keyspaces it lacks fit the startup allowance (default at most 3 and at most 5% of the set); the hold is logged and retried in the background |
| Startup can reconcile some discovered keyspaces but at least one keeps failing | Once it has kept failing for the startup failed-load wait (default 2 minutes, ending with a retry), the shard becomes ready without it if the keyspaces it lacks fit the startup allowance; it keeps retrying with backoff and starts serving once it loads |
| A transient object-store error during startup fails a few keyspaces for less than the startup failed-load wait | The shard stays unready until their retries succeed, then becomes ready with every keyspace |
| Startup lacks more keyspaces than the startup allowance (for example during a partial object-store outage) | The shard stays unready, logs `Startup blocked` at WARN with the counts, and keeps retrying |
| Startup lacks more keyspaces than the startup allowance, with `startup_ignore_missing_limit` on | The shard becomes ready without them once the failed-load wait ends; they keep retrying in the background |
| Startup cannot load any keyspace | The shard stays unready and keeps retrying |
| A post-start manifest listing or read fails | Existing data keeps serving and polling continues |
| A file download fails transiently during an update | The file is retried up to 3 times with exponential backoff; if all retries fail the update action fails |
| A file download fails with a checksum mismatch | The download is retried (checksum mismatches are retryable); if all retries fail the update action fails |
| An update action for one keyspace fails but others succeed | Successful actions are committed; the failed keyspace records the failure and keeps publishing its previous version |
| A keyspace add action fails (first load) | The partially created store is removed; the keyspace is held back (`failed_to_load`) and retried with backoff |
| Multiple keyspaces need updating and the second one fails | The first update is already committed; the second records a failure and is retried with backoff while later changes to other keyspaces apply without waiting for it |
| First startup with empty data directory | Verification finds no store directories; reconciliation proceeds immediately |
| Restart after a clean shutdown | Verification confirms all files valid; reconciliation reopens snapshots using those files without downloading them again |
| Restart after a crash during download | Staging leftovers are cleaned up; store files that passed post-download verification on the previous run are confirmed valid |
| Restart after a crash during GC | Orphaned files that should have been GC'd are caught and removed by verification |
| Manifest changes between restarts | Old-version files are removed as orphans; new files are downloaded by `ensure_files` |
| Corrupt file detected during startup verification | File is deleted; reconciliation re-downloads it; startup latency increases by the re-download time |
| Store directory exists for a keyspace not in the manifest | The entire store directory is deleted |
| Cleanup after a successful update fails (orphan GC) | Keyspace serves the new version; the cleanup is retried inline every 50 ms until it succeeds; reconciliation cannot advance until then |
| Cleanup after a successful remove fails (directory deletion) | Keyspace is absent from serving; the directory deletion is retried inline every 50 ms until it succeeds; reconciliation cannot advance until then |
| Cleanups for several keyspaces fail in the same execution | Each cleanup retries independently and concurrently; one stuck keyspace does not block the others |
| An update succeeds on a recently-queried keyspace and its GC frees resident pages | A warm pass starts over the new version, budgeted at the larger of freed residency and half the available cgroup headroom (capped at the version's size); reconciliation continues without waiting for it |
| A warm pass is still running when the next reconciliation cycle begins | Reconciliation proceeds normally; the pass is not disk work and does not gate the loop |
| A second update lands on a keyspace whose warm pass is still running | The older pass is abandoned mid-budget and counted as `skipped_total{reason="superseded"}`; the newer version's pass starts |
| A keyspace is removed while its warm pass is running | The pass is cancelled before the store directory is deleted; no partially-warmed state or error is surfaced |
| Shutdown begins during a warm pass | The pass stops between chunks (not mid-syscall), counts `skipped_total{reason="shutdown"}`, and shutdown is not delayed by warming |
| Updates land on several keyspaces in the same batch | Their warm passes serialize behind a single global permit, so `warm_rate_bytes_per_sec` remains an aggregate ceiling rather than a per-keyspace one |
| An update's GC deletes no files, or the outgoing version was not cache-resident | No warm pass runs; `skipped_total{reason="no_budget"}` is counted |
| The kernel does not support `cachestat(2)` | No warm pass ever runs; every candidate update counts `skipped_total{reason="cachestat_unavailable"}` |
| A keyspace has not been queried within the query-activity window | No warm pass runs; `skipped_total{reason="not_queried"}` is counted |
| A keyspace serves with `direct_io = true` | No warm pass runs; `skipped_total{reason="direct_io"}` is counted |
| A warm pass cannot open one of the version's files | That file is skipped and the pass continues with the rest; the update is unaffected |
| A data-plane refresh fails, so cleanup is skipped for the batch | No GC runs and therefore no warm pass starts |
| A data-plane worker fails to open handles during refresh | Worker keeps stale handles and committed scan metadata; coordinator halts reconciliation and skips cleanup until restart |
| A data-plane worker dies (SPSC receiver dropped) | Coordinator poisoned; reconciliation loop exits permanently |
| A data-plane worker does not respond within 120 seconds | Coordinator poisoned; reconciliation loop exits permanently |
| A data-plane worker's channel is full (worker unresponsive) | Coordinator poisoned; reconciliation loop exits permanently |
| A data-plane worker fails before registering (bind or runtime failure) | `await_access_workers_ready` detects the count mismatch; server startup fails |
| A data-plane worker fails to open initial handles at registration | Worker is never promoted to active; `await_access_workers_ready()` returns `Err`; server startup fails |

## Version Lifecycle

A keyspace's manifest declares a version, and each version specifies the
complete snapshot's SST files per slot group. The storage system must handle
all valid transitions between manifest states. Each shard first derives its
owned slot-group range from topology, then loads only the files for those
groups.

### Manifest Data States

A `SlotGroupStorageSpec` has one file list: `base`, the slot group's complete
snapshot. The valid data configurations are:

| State | `base` | Meaning |
|---|---|---|
| **Empty** | `[]` | Slot group exists but has no data yet |
| **Snapshot** | `[files...]` | Complete dataset for the slot group |

Delta updates (an incremental `delta` file list layered over `base`) are no
longer supported. A manifest carrying a non-empty `delta` array is rejected at
validation time, so a stale producer fails loudly instead of having its delta
content silently dropped; the empty legacy `"delta": []` key is tolerated.

### Version Transitions

When the reconciler detects a version change, it triggers an update. The storage backend must handle every valid transition:

| # | From | To | What changes |
|---|---|---|---|
| 1 | (none) | Snapshot | **Initial load.** Download and ingest snapshot files. |
| 2 | (none) | Empty | **No-op.** Store created with no data. |
| 3 | Snapshot | Snapshot (new version) | **Snapshot swap.** Changed files replace old ones; files shared with the previous version are reused by checksum. The steady-state update. |
| 4 | Snapshot | Empty | **Data removed.** All files gone but keyspace still exists. |
| 5 | Empty | Snapshot | **Data arrives.** |
| 6 | Any | (manifest deleted) | **Keyspace deleted.** Store dropped entirely. |

### Backend-Specific Behavior

The `ReadOnlySstStore` is immutable — version transitions build a new store and swap it atomically. See [brr-sstdb: Version Lifecycle](./sstdb.md#version-lifecycle) for engine-specific details.

### Invariants

These properties must hold:

1. **Atomic swap by default.** With progressive activation disabled, a query sees one complete manifest version. Opt-in progressive steady-state activation publishes immutable mixed views: each slot group is entirely old or new, while different groups may serve different manifest versions. Startup and initial loads remain atomic.
2. **No query interruption.** In-flight queries against the old version complete using old data. Only new queries see the new version.
3. **Store deduplication.** Files shared between versions (same checksum) are downloaded once and stored once in the content-addressable store.
4. **Update overlap.** Old and new metadata and handles can coexist during transitions. Unchanged files retain cache residency, while replacement files may start cold. Size memory for overlapping snapshots.

### Opt-in progressive steady-state activation

`storage.progressive_activation_steady_state` defaults to `false`. When enabled,
`storage.activation_interval_steady_state_ms` must be positive. Every target SST
is downloaded, checksum-verified, opened, and slot-routing-validated before any
serving group changes. Workers prepare replacement handles, then each refresh
activates one changed local slot group and acknowledges only after old readers
release the replaced handle and background unmapping completes. Publication
precedes that wait, so new reads already use the replacement mappings. GC retains
remaining old groups and all prepared target files. Bounded warming targets the
activated group during the pause.

Only one keyspace is prepared/activated at a time, preserving steady-state
memory bounds. The pause applies across keyspaces and batches. Layout changes
are rejected; unchanged groups keep their handles. A worker failure halts
reconciliation and retains files for incomplete propagation. The complete target
version is recorded only after the final group is acknowledged and collected.
`/status` and `BRR STATUS` expose `phase: activating` with source/target versions,
completed/total groups, and elapsed time, including a halted partial activation.

Progressive SCAN uses stable local group ordinals (including empty groups) and
per-group content generations. A changed cursor group restarts at its beginning;
other group activations do not invalidate it. At most 128 local groups are
supported; the five-bit generation retains the finite stale-cursor limit of 32
updates to the same group. See [progressive activation](../development/progressive-keyspace-activation.md)
for the consistency, recovery, configuration, and performance-validation details.

## Related Documentation

- [KeyspaceStore](./keyspace-store.md)
- [Storage Capacity Check](./storage-capacity-check.md)
- [ShardServer](./shard-server.md)
- [Data Model](../concepts/data-model.md)
