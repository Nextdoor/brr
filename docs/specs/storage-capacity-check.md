# Storage Capacity Check

Holds back a keyspace's change before execution when applying it would push the
shard's on-disk footprint past the configured storage budget. Every change that
fits still applies.

## Purpose

This check prevents the shard from accepting an update that would fill the
storage allocated to it. It sits in the reconciliation step so the guard
fires before any download or ingestion work begins, leaving the currently
served data in place for a change that would not fit. It works per keyspace:
a set that does not fit as a whole still applies the part that does.

The check is driven by an explicit operator-configured budget rather than
the filesystem view. The reconciler does not consult `statvfs` or any other
filesystem-level query, because many deployments run on volumes whose real
ceiling is enforced elsewhere:

- A Kubernetes ephemeral-storage limit where the kubelet, not the
  filesystem, enforces the cap.
- A PersistentVolumeClaim whose requested size is smaller than the
  underlying storage class's reported capacity.
- A shared volume where another workload also writes into the same
  filesystem.

In all of those cases, the filesystem view overstates what the shard is
actually allowed to use. A single source of truth, passed in via config,
avoids that divergence.

## Responsibilities

- Admit each keyspace's add or update, in a fixed order, while the peak
  on-disk footprint, deduplicated by file checksum, stays within the
  configured storage budget.
- Hold back each change that does not fit, before any download or ingestion
  work begins, and keep trying the changes after it.
- Skip the check when no budget is configured.

## Tradeoffs and Constraints

- The check evaluates tracked current files plus incoming files, rather than
  subtracting old files before cutover. It is an estimate, not a filesystem quota.
- Accounting deduplicates by checksum across all keyspaces. Physical stores are
  per-keyspace, however, so identical files in different keyspaces occupy separate
  space even though this estimate counts them once. Untracked orphan files and
  filesystem overhead are also outside the estimate. Allow operational headroom;
  this check does not guarantee that writes cannot exhaust the volume.
- The budget is a ceiling on the calculated estimate. Choose it with the
  backing volume and the accounting limitations above in mind.
- Holding back is soft. The held keyspace keeps serving its current data and
  its change is reconsidered on every reconciliation cycle, so it applies once
  space frees up. It is reported as
  `keyspace.held_back_seconds{reason="over_budget"}` (see
  [Coordinator: Holding Back a Keyspace](./coordinator.md#holding-back-a-keyspace)).
- The check is skipped when `storage_capacity` is unset. Deployments that
  have exclusive use of a dedicated volume may choose to run without it.

## Budget Rules

Changes are admitted in this order:

1. Updates to keyspaces the shard already serves, by keyspace name.
2. New keyspaces, by keyspace name.

Serving keyspaces go first so a backlog of new keyspaces cannot starve the
data the shard is already answering for. Keyspace name is a stable tiebreak,
so every shard and every cycle admits in the same order.

The peak on-disk footprint starts as the files tracked by every keyspace on
this shard, and each admitted change adds its files:

```text
peak_bytes = sum of file sizes, deduped by checksum, across
             files tracked by the current store and files referenced
             by the changes admitted so far
```

In multi-shard mode, only files in slot groups owned by the local shard are
counted.

A change is held back when admitting it would make:

```text
peak_bytes > storage_capacity
```

A held-back change adds nothing to `peak_bytes`, and the next change in the
order is still tried, so a change that fits is never held back because of one
that does not. A change whose files are all already counted (shared by
checksum, or an empty version) always fits, even when the files already on
disk exceed the budget (for example after the budget is lowered): it cannot
grow the peak, and its cutover may free space.

Files that may be deleted after cutover do not reduce `peak_bytes` for
the current update — the shard must be able to hold both the current
and the incoming working set simultaneously during the transition.

Staging does not add to `peak_bytes`. New files land in a per-keyspace
staging directory under `data_dir` and are then hard-linked into the
content-addressable store, so staging and store share blocks during the
move. Files already present in the store are not re-downloaded, so
staging never holds a duplicate copy of a deduplicated file.

## Configuration

```toml
[storage]
storage_capacity = "100Gi"
```

Behavior:

- Default: unset. The capacity check is skipped entirely.
- Accepts Kubernetes-style quantity strings:
  - Binary suffixes: `Ki`, `Mi`, `Gi`, `Ti`, `Pi`, `Ei` (powers of 1024).
  - Decimal SI suffixes: `k`/`K`, `M`, `G`, `T`, `P`, `E` (powers of 1000).
  - Plain integer bytes (no suffix).
  - Fractional mantissas (for example `"1.5Gi"`).
- Invalid or unsupported suffixes fail config parsing at startup.

The Helm chart exposes the budget as `config.storage.storageCapacity`. It is
passed through verbatim and must be set explicitly by the operator —
the chart does not infer it from PVC size or `ephemeral-storage`
limits, so the reconciler's budget stays a single, explicit source of
truth.

## Behavioral Scenarios

| Scenario | Expected Behavior |
|----------|-------------------|
| A change only references tracked current files | It adds no new bytes to the estimate, so it fits |
| Multiple keyspaces reference the same new file | The estimate counts it once, although separate keyspace stores occupy separate disk space |
| A change would fit only if old files were deleted first | It is still held back because the check uses peak usage |
| The configured budget covers every change | Every change proceeds to normal reconciliation |
| The changes together exceed the budget | Changes are admitted in order while they fit; the rest are held back before execution and their keyspaces keep serving current data |
| A large change does not fit but a later, smaller one does | The large one is held back and the smaller one is admitted |
| Files are removed after cutover, reducing the footprint | A held-back change may be admitted on a later reconciliation cycle |
| `storage_capacity` is unset | No capacity check is performed; other reconciliation rules still apply |

## Related Documentation

- [Coordinator](./coordinator.md)
- [KeyspaceStore](./keyspace-store.md)
