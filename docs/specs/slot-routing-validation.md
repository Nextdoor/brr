# Slot Routing Validation

Open-time validation that each SST's keys actually hash into the slot range
the manifest claims that SST owns. Closes a silent-corruption gap where a
producer-side bug could route keys into the wrong slot group with no visible
error — server reads would return RESP `nil`, indistinguishable from cache
misses.

## Issue

brr's correctness depends on the producer and the server agreeing on a
four-step chain for every key:

1. The producer constructs the routing key as
   `keyspace + ":" + storage_key` (matching `routingKey` in
   `producer-scala/src/main/scala/com/brr/producer/HashSlot.scala`).
2. The producer hashes the routing key with CRC-16/XMODEM modulo
   `HASH_SLOT_COUNT = 16384` to compute the slot.
3. The producer maps the slot to a slot group via floor division by
   `16384 / num_slot_groups`.
4. The producer writes the storage key into the SST file registered under
   that slot group in the manifest.

The server later runs the same chain in reverse: clients send the prefixed
key `keyspace:storage_key`, the server hashes it, finds the owning slot
group, and reads from the SSTs in that group.

CRC-16/XMODEM is well defined and has an external oracle
(`redis-cli CLUSTER KEYSLOT`). Without the sampling validation described below,
bugs in the remaining steps can silently misroute keys. Examples include:

- The producer computes `routingKey` differently from the server's prefix
  convention.
- The producer's `slotToGroup` formula diverges from the server's.
- The producer's Spark partitioner places a row in the wrong partition.
- A future keyspace name contains `{` or `}`, changing how
  `extract_hash_tag` partitions.

In every case, keys are written into the wrong SST file. The server reads
the right SST for the requested slot, finds the key absent, and returns
`nil`. No log, no metric, no alarm — just an elevated miss rate.

## Approach

After the new keyspace snapshot's SST indices are loaded into memory but
before the snapshot is published to data-plane access workers, sample keys
from every SST in every slot group, recompute their slot via
`compute_slot(keyspace + ":" + storage_key)`, and confirm the slot falls
inside `[start_slot, end_slot]` for the slot group the SST is advertised
under. Mismatches are batched into a single error and rejected via the
keyspace store's existing failure path: the previous published snapshot remains
active and the reconciler retries after reconciliation backoff.

Validation is a server-side defense in depth. It does not require a
coordinated rollout with the producer.

## When validation runs

The validator runs inside `KeyspaceStore::update_inner`, between the
`ingesting` phase's `KeyspaceEngineSnapshot::open_sstdb_grouped` returning
and the snapshot being published to data-plane access workers. At that point:

- All SST files have been downloaded, checksum-verified, and their indices
  loaded into memory by `SstReader::open`.
- The new `KeyspaceEngineSnapshot` exists but is not yet visible to any
  data-plane access worker.
- Every slot group's `(start_slot, end_slot)` range is available from the
  `VersionedFileSet` driving the update.

A failure at this point cannot affect the data plane. The snapshot is
discarded, the previous published snapshot stays in place,
`consecutive_failures` increments, and the reconciler retries the same target on
its next attempt after reconciliation backoff; manifest polling is separate.

The validator does **not** run during startup verification — that pass
checks only file integrity (SHA-256 + size). Slot routing is a
manifest-acceptance concern, not a file-corruption concern.

## What the validator samples

Each `SstReader::open` already reads the first and last data blocks to
populate `min_user_key` and `max_user_key` for the file. The validator
re-uses those bounds with no extra block reads.

**Data source contract.** `brr-sstdb` exposes a generic per-file bounds
accessor — `file_bounds()` on the sstdb snapshot, returning a sequence
of structs carrying `(file_id, min_user_key, max_user_key)` per
SST. The accessor does not know what
"sampling" means: it does not dedupe, does not reject empty keys, and
does not impose slot-validation framing of any kind. All slot-validation
semantics live in this validator. Keeping the sstdb API
validation-agnostic lets the same accessor serve any future caller that
needs file bounds for an unrelated reason.

**Sampling rules** (owned by the validator, not the sstdb):

- For every SST in every slot group, sample `min_user_key` and
  `max_user_key`.
- A degenerate single-key SST contributes one sample (min == max);
  dedup happens here, not in the sstdb.
- An empty `storage_key` (zero user-key bytes) is a valid sample, not a
  shape error. It hashes to `compute_slot("keyspace:")` — a well-defined
  slot under the producer's contract — and is validated against the
  advertised range like any other sample. Some keyspaces (e.g.
  prefix-probability tables) legitimately store a row for the empty
  prefix, so rejecting on empty `min_user_key` would refuse correct
  manifests.

This gives two samples per SST in the typical case. The cost per keyspace
update is negligible (a CRC-16 and prefix concatenation per sample —
microseconds for thousands of SSTs).

**What bounds sampling does and does not give us.** SSTs are sorted
lexicographically by `storage_key`. Slot membership is determined by
`CRC-16(keyspace:storage_key)`, which has no correlation with byte order.
`min_user_key` and `max_user_key` are therefore not "slot-space extremes" —
they are simply two arbitrary samples per file, chosen because they are
already cached after `SstReader::open`. The validation guarantees that **at
least these two sampled keys per SST hash into the advertised slot group**.
It does *not* prove that every interior key does.

Sampling reliably detects a file when all of its keys are outside its advertised
range. It is not guaranteed to detect every prefix, hash-tag, or partitioning
bug: such bugs can misroute only some keys while both sampled bounds still
happen to belong to the advertised group. Interior-key misrouting can therefore
pass this check.

If that threat model changes, additional sampling tiers can be added
without changing the validator's contract:

- **Tier B**: per-block first keys for SSTs whose index sets
  `index_values_include_first_key` (already in memory after open, no extra
  block reads).
- **Tier C**: a uniformly-spaced sample of N interior data blocks (one
  block read + decompression per sample).

These additions are out of scope for the initial implementation.

## Key reconstruction

SSTs store only `storage_key`, so before computing the slot the validator
prepends the keyspace prefix to recover the routing key the producer
hashed (see [Issue](#issue) for the four-step chain). It then delegates
to `compute_slot` (`crates/brr-protocol/src/hash.rs`) — the same function
the command path uses — so hash-tag handling and any future change to
`compute_slot` apply uniformly to both sides.

Hashing `storage_key` directly (without the prefix) would give a
different slot and reject every manifest; tests confirm the reconstruction
pattern.

## Failure handling

The validator returns `Err(report)` for two distinct rejection cases —
both must reject the manifest so the previous published snapshot remains
active:

1. **Per-key mismatches.** When any sampled key produces a slot outside
   its advertised range, the validator continues processing the remaining
   samples (no early exit) and collects every mismatch into one
   `SlotValidationReport`. Operators see a single error with up to the
   first five mismatches inline.
2. **Shape errors.** When a manifest is malformed (invalid
   `num_slot_groups`, inverted slot range, owned slot group whose
   `per_group` entry is out of bounds or reports `Some(empty)` samples),
   the validator returns a shape-error report and records the count of
   offending groups on the report itself (`shape_skipped_groups()`) so
   callers can distinguish "one stray group" from "every group". Even
   when no per-key mismatches are found, the manifest is rejected because
   the validator cannot prove the unreached groups are correctly routed.
   Silently accepting on shape errors would defeat the feature's purpose.

In both cases:

- The keyspace store maps the report to `UpdateError::SlotRouting(report)`,
  preserving the structured `SlotValidationReport` (with `mismatches()`,
  `shape_message()`, `is_shape_error()`, `keyspace()`, `version()`
  accessors) so downstream callers and tests can inspect individual
  failures rather than parsing a stringified `Display`.
- `KeyspaceStore::update` invokes `fail_update`, which increments
  `consecutive_failures` and (after the degraded threshold) transitions
  the lifecycle to `degraded`. The previous published snapshot is untouched.
- The reconciler retries the same manifest after reconciliation backoff. If the
  producer corrects the SSTs and re-publishes, the next attempt validates
  cleanly and the keyspace returns to `ready`.

The full mismatch count, keyspace name, and version are included so the
producer-side fix can be pinpointed.

## Metrics

Two high-level signals cover the reconciliation pipeline. Slot-routing
surfaces in both without introducing a metric of its own — as one
`reason` value on the result counter, and as wall time inside the
`ingesting` phase on the phase histogram.

**`keyspace.update.result`** (counter), labelled:

- `keyspace` — keyspace name.
- `result` — `success` or `failure`.
- `reason` — empty on success; on failure, one of the recoverable
  failure classes from
  [KeyspaceStore: Failure Classification](./keyspace-store.md#failure-classification):
  `download_error`, `checksum_mismatch`, `sst_open`, `slot_routing`,
  `disk_space`.

Incremented exactly once per attempted update — at the point the update
either commits its new snapshot (success) or aborts via `fail_update`
(failure). This is the alertable signal for operators — "did this
update succeed, and if not, why?" Slot-routing rejections fire
`result=failure, reason=slot_routing`; rate of `failure` broken down by
`reason` is the production alert.

**`keyspace.update.phase_duration_seconds`** (histogram), labelled:

- `keyspace` — keyspace name.
- `phase` — `downloading`, `ingesting`, `activating` (progressive updates), or `cleanup`.

Records wall-clock time per phase per update. Surfaces latency
degradation that the result counter alone cannot — a successful update
that has crept from a one-second `ingesting` phase to thirty seconds is
still a `result=success`, but the phase histogram catches it.
Slot-routing validation runs inside `ingesting` and does not get its
own bucket.

The `downloading` phase additionally exposes per-keyspace
fetch-progress gauges — `keyspace.update.files_expected` /
`files_done` and `keyspace.update.bytes_expected` / `bytes_done` —
whose contract is specified in
[Content Store: Observability](./content-store.md#observability).
Slot-routing validation runs after every file is already in the store,
so it never moves them.

The rejection log line driven by `Display` on `SlotValidationReport`
(keyspace, version, total mismatch count, first five offenders) lands
alongside both metrics and carries the per-key detail needed to triage
a producer-side bug.

Per-validation counters (sampled-key counts, slot-routing-specific
duration histograms, per-group shape-error counters) are intentionally
not introduced. If any become operationally important they can be
added later without changing the contract above.

## Out of scope

- Producer-side validation. The producer is the source of truth for slot
  computation; this spec validates only that the server's view of an SST
  matches the manifest's claim about it.
- Per-key validation on the read path. Validation is a one-time
  manifest-acceptance check, not a per-request check.
- Sampling beyond `min_user_key` / `max_user_key`. Tier B and Tier C
  sampling are described above for context but are not implemented.
- Cross-language CRC oracle tests. Those are valuable but live with the
  protocol implementations, not the manifest pipeline.

## Related Documentation

- [KeyspaceStore](./keyspace-store.md) — the update pipeline that hosts
  this validation.
- [Coordinator](./coordinator.md) — the manifest acceptance layer.
