# Progressive keyspace activation

Status: implemented as an opt-in feature; disabled by default. Separate from
the steady-state download concurrency controls (`download_concurrency_steady_state`,
`download_intra_file_fanout_steady_state`). Load-test a deployment's own workload
before choosing its pacing interval.

Atomic whole-keyspace activation remains the default and preserves today's
behavior. Progressive steady-state activation requires an explicit opt-in;
setting a pacing interval alone never enables it.

## Objective

Reduce the burst of cache misses when a steady-state update starts serving an
entire cold keyspace. Download and verify all target files before changing any
serving data, then activate smaller portions with pacing between them.

This spreads the cold-read work over time; it does not eliminate that work.
The expected reduction in peak misses and read latency must be measured under
load. The tradeoff is a longer interval before the entire target version is
visible, with old and new data coexisting during that interval.

## Atomic path and shared preparation

- `KeyspaceStore::update_inner` in `crates/brr-storage/src/keyspace_store/store.rs`
  downloads and checksum-verifies missing files, opens the complete candidate
  snapshot, and validates slot routing before publishing it. Existing files
  already verified in the content store are reused.
- `KeyspaceEngineSnapshot` in `crates/brr-storage/src/engine.rs` already contains
  an independent `SstDbSnapshot` for each slot group. Each group has its own SST
  index; SST key ranges within that group must not overlap.
- `Coordinator::execute_plan` publishes an access refresh after update work.
  It waits for worker acknowledgements before collecting obsolete files, then
  starts a paced, best-effort warm pass without waiting for it to finish.
- The atomic path opens replacement keyspace handles during refresh. Progressive
  activation instead prepares changed group handles once and shares unchanged
  handles across intermediate views.

## Activation unit: one file, identified by its slot group

The current producer emits one SST per non-empty slot group. `BrrWriter.scala`
partitions all keys for a slot group into one Spark partition, and
`BrrWriterTest.scala` explicitly tests "produces one SST per slot group". Empty
slot groups contain no file.

With the same slot-group count and routing, slot ownership is stable between
versions. Replacing a group's old SST with its new SST is therefore a safe
activation unit even when its minimum and maximum keys change. Identify the
replacement by slot-group ID, not by file position or matching key boundaries.
Handle transitions to or from an empty group as the same group-level operation.

For the current producer, progressive slot-group activation is precisely the
requested file-at-a-time activation. Check that the layouts match before using
this path; a layout change needs separate handling. The general manifest format
can represent multiple SSTs per group, in which case all files for that group
must move together. Arbitrary split/merge handling within a group is unnecessary
for the current producer and is outside the first implementation's scope.

## Prepare once, activate incrementally

Keep the existing atomic path whenever progressive activation is disabled,
and for startup and initial keyspace loads even when it is enabled. Progressive
activation applies only to explicitly opted-in steady-state updates of an
already-serving keyspace with the same slot-group layout and locally assigned
groups. Reject a layout mismatch with a clear reason; do not silently fall back
to a whole-keyspace swap when progressive activation was requested. Existing topology validation still applies.

1. **Prepare the complete target.** Fetch and checksum-verify every missing
   target file, open all candidate group snapshots, and run the existing SST
   and slot-routing validation. Nothing is published on preparation failure.
   Identify unchanged groups by their file sets and reuse them.
2. **Prepare worker handles.** Open target handles on each worker's own runtime
   and acknowledge preparation before the first activation. This catches
   handle-open failures before readers see a partial update. Share unchanged
   group handles; retain prepared target handles without rebuilding them for
   each step. This extends the period of old/new descriptor overlap, so FD and
   memory limits must be checked.
3. **Activate one changed group.** Construct an immutable mixed snapshot by
   replacing that group's complete snapshot. Publish it, switch each worker
   to the corresponding mixed handle. Each in-flight operation retains its
   previous immutable view. Progressive refresh acknowledgements include the
   reader-retirement barrier described below.
4. **Retire that group's obsolete files.** Progressive refresh acknowledgements
   wait for the replaced group's final handle to drop, after closing its file
   descriptors and mappings. This covers both publication and reader retirement;
   no separate retirement command is needed. A retirement timeout stops
   advancement and retains files. The live set includes remaining old groups
   and the complete prepared target; shared checksums remain live. Do not keep
   the original whole-keyspace handle for the entire rollout, which would
   prevent group retirement until the rollout ended.
5. **Warm and pace.** Reuse the retired group's measured resident bytes to
   budget warming of its replacements. Apply the existing global warm rate
   limit during the configured pause before the next activation. Warming is
   advisory: completion means requests were issued, not that bytes are resident.
   Missing residency measurements or disabled warming still leave the pause.
   Bound the group warm attempt by that pause and cancel unfinished work before
   the next activation; a slow warm pass must not block rollout indefinitely.
6. **Complete the version.** After every changed group is acknowledged, mark
   the target manifest version complete and clear the activation state.

A rapid loop through every group would simply recreate the original cache-miss
spike. Initial pacing should be explicit and measurable; a fixed interval is a
simple first control, with its value selected through the benchmark below.
Large differences in group size may later justify a byte-based activation
budget. Avoid introducing a feedback controller before establishing a useful
baseline.

## Pacing and configuration

Separate enablement from pacing:

| TOML `[storage]` | Wrapper-chart Helm value | Meaning |
|---|---|---|
| `progressive_activation_steady_state` | `brr.config.storage.progressiveActivationSteadyState` | Boolean, default `false`. Only explicit `true` enables progressive steady-state activation. |
| `activation_interval_steady_state_ms` | `brr.config.storage.activationIntervalSteadyStateMs` | Pause in milliseconds. Required and greater than zero when progressive activation is enabled; otherwise ignored. |

Omitting the enable setting or setting it to `false` uses the existing atomic
publication, worker refresh, cleanup, warming, and SCAN behavior. A positive
interval on its own has no effect. Reject an enabled configuration with a missing
or zero interval at startup. The base chart keeps the feature disabled;
deployment wrapper charts opt in explicitly.

An example opt-in configuration is:

```toml
[storage]
progressive_activation_steady_state = true
activation_interval_steady_state_ms = 1000
```

With the feature enabled, `1000` gives the newly activated group at least one
second after retirement/GC before the next group is published. This is an
illustrative trial value, not a measured production recommendation. Select a
production value from load tests. With N changed groups in one keyspace and no other queued work,
the pauses add at least `(N - 1) * interval` to its activation time, plus worker
acknowledgement, reader retirement, and cleanup time.

Keep the existing steady-state action concurrency of one: prepare and finish one
keyspace before preparing another. Preparing every keyspace in a batch up front
would multiply index and descriptor overlap beyond the current memory bound.
Within that keyspace, activate changed local groups in manifest order. The
process-wide next-activation time is retained across keyspaces and reconciliation
batches. Unchanged groups consume no activation turns; an all-unchanged update
only advances version bookkeeping and collects orphaned files.

Downloads retain their own concurrency controls. The interval paces publication,
not fetching, and is independent of `download_concurrency_steady_state` and
`download_intra_file_fanout_steady_state`. Startup and first loads remain atomic.
There is no fleet-wide activation barrier or claim that one cold file bounds
cache misses: group sizes and traffic skew still matter.

The opt-in coordinator path issues a refresh per group activation. The disabled
path retains the existing batched refresh. Each progressive warm attempt targets
only the group just activated, shares the existing global warm rate limit, and
expires at the next activation deadline, including after the final group.

## Consistency and recovery

Progressive mode explicitly relaxes the existing whole-keyspace manifest-version
invariant in `docs/specs/coordinator.md`. A request sees one immutable view, but
that view may contain different manifest versions for different groups. GETs
remain coherent; storage operations spanning groups may combine old and new
values. RESP MGET/EXISTS require a single hash slot, so a same-keyspace request
uses one group; requests spanning keyspaces still lack cross-keyspace consistency.
These visibility rules are part of the feature contract.

Track source version, target version, activation progress, the active mixed
layout, and the complete prepared target separately. `current_version` must not
claim the target is fully installed until all groups finish. Storage-capacity
checks and GC must include both the active files and staged target files;
reusing today's `current_files`-only live set would delete future target groups.

Before activation, failures leave the original version fully active. After the
first step, an error cannot honestly report that the whole original version is
still serving. Worker refresh failures retain the existing halt-and-preserve-files
behavior. Some workers may have applied the failing step while others retain
its predecessor; preserve files for both views and report incomplete propagation.
Do not retire the affected group's files when acknowledgements fail, and do not
promise rollback after earlier groups' old files have been collected.

Finish the selected target before accepting a newer target for that keyspace.
The poller may continue recording newer manifests, including deletion; apply
the latest desired state after the selected target finishes. On restart, use the
normal startup reconciliation against the latest manifest and do not advertise
ready until a complete version is loaded; durable mid-rollout resume is not
required for a first implementation. Reads continue during a healthy rollout;
report `activating` rather than dropping serving readiness.

## SCAN compatibility

The current wire cursor has a five-bit version, derived from the keyspace
snapshot identifier. Incrementing that version per group can wrap within one
rollout of 32 or more groups. Keeping it constant would reuse physical file
positions against replacement files. The current group ordinal also indexes
only non-empty groups, so empty-group transitions can shift later positions.

For the opt-in path, separate SCAN identity from access-refresh identity;
retain the existing SCAN behavior when the feature is disabled. Keep a stable
cursor ordinal for every locally assigned group, including empty groups, and
associate the cursor's version with that group's content generation.
A replacement increments only that group's generation. If it changed, restart
that group; if it became empty, advance to the next assigned group. Each returned
cursor carries the generation of the group it resumes, even when the current
SCAN call traversed several groups. Unchanged groups retain their generation.

This avoids 32 different groups exhausting one shared generation during a
single rollout and lets scans make forward progress through other groups.
SCAN across requests still does not promise a single manifest version and may
repeat keys when its current group changes. Do not pin an entire old snapshot
for a multi-request scan, since that would prevent incremental retirement.

The seven-bit group ordinal supports at most 128 locally assigned groups in
progressive mode, counting empty groups. A larger local layout is rejected before
publication. Both keyspace-specific and global SCAN use the same per-group resume
policy. The
five-bit field still aliases after 32 replacements of the *same* group; this
retains an existing finite-generation limitation rather than solving arbitrary
stale cursors. A stronger stale-cursor guarantee would require separate cursor
format or session-state work. Access-refresh snapshot IDs continue to increment
per publication; SCAN generations are independent of those IDs in progressive mode.

## Implementation boundaries

- Split store update preparation from publication and final version completion.
- Add group composition and identity to engine snapshots, and reference-counted
  group handles so unchanged groups can be reused by worker refreshes.
- Extend the worker protocol with target preparation and prepared-handle release;
  progressive refresh acknowledgements include old-handle retirement.
- Keep progressive activation, pacing, and scoped post-ack cleanup in the
  coordinator, which already owns worker acknowledgement ordering.
- Track prepared and active file retention explicitly. Adapt GC/warm planning
  to the group retired in each step rather than only the previous full version.
- Expose an `activating` phase with target version, completed/total groups, and
  activation duration. Report failures after partial progress accurately.
- Add stable group cursor positions and per-group SCAN generations; update the
  documented consistency contract before enabling the feature in production.

## Validation

Configuration and compatibility tests must show that omitted or false
`progressive_activation_steady_state` preserves atomic activation and existing
SCAN behavior, even with a positive interval configured; explicit enablement
requires a positive interval; and startup and initial loads remain atomic when
the feature is enabled. Helm rendering must preserve the disabled default.

Progressive correctness tests must cover: no publication before the final target
file and metadata validation complete; intended mixed views between steps; coherent
in-flight reads; stable group ownership despite changing key bounds; layout
mismatch rejection; empty-group transitions; checksum reuse; retention of
not-yet-activated target files; all-worker acknowledgement and reader-retirement
barriers; preparation and mid-rollout failures; restart and superseding manifests;
SCAN across more than 32 group activations, current-group changes, empty groups,
and both SCAN modes; and no repeated handle opens for unchanged groups. Use a
controlled clock/gate to assert pacing, including concurrent keyspaces, pauses
across batches, disabled warming, and slow warm attempts.

Compare atomic activation with progressive activation under the same workload,
manifest, warm policy, and download limits. Measure peak cold-read rate and
p95/p99 latency, major page faults, read IOPS, cache residency, reclaim stalls,
FD/index-memory peaks, and time until the complete target version is visible.
Include skewed hot groups using the current one-SST-per-group layout. The success
criterion is a lower latency/miss peak at an acceptable freshness cost, not just
that publication happened in multiple steps.

## Deployment

The base chart keeps the feature disabled. Deployment wrapper charts enable it
per cluster with `activationIntervalSteadyStateMs` values that have ranged from
250 ms to 2000 ms. As a worked example, take 750 ms and three shards: with 64 slot
groups, Maglev assigns 21 or 22 groups per shard. If every local group changes, pacing
alone adds 20 or 21 pauses (15 or 15.75 seconds) within the keyspace; preparation,
retirement, GC, and pacing carried over from prior work add further time. Enabling it
accepts mixed manifest versions across slot groups during activation. Select
a pacing interval through the workload comparison above; the implementation and
correctness tests do not establish a production latency benefit or a universal
interval. Configuration is loaded at startup; changing modes requires restart.
