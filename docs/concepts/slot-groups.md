# Slot Groups

## What is a slot group?

A slot group is a non-overlapping partition of keys backed by its own set of SST files. Each slot group contains all keys whose Valkey hash slot falls within a contiguous range — and maps to its own immutable `brr-sstdb` snapshot. This means reads within a slot group never touch data from another slot group.

Slot groups sit between hash slots and shards:

```
  16,384 hash slots
       │
       ▼
  64 slot groups (default)    ← producer writes these
       │
       ▼
  N shards                    ← operator controls this at runtime
```

## Why slot groups exist

Without slot groups, producer output is coupled directly to shard count. Any resharding event requires regenerating all SST files for the new layout.

Slot groups decouple those concerns:

- **Producers** partition data into a fixed number of slot groups. Each slot group gets its own SST files. This output never changes when you reshard.
- **Operators** assign slot groups to shards at runtime (by Maglev hashing). Resharding changes routing metadata and local file selection — not producer output.

## How they map to hash slots

`num_slot_groups` divides the 16,384 hash-slot space into fixed contiguous ranges. Each slot group owns exactly one range:

```
slots_per_group = 16384 / num_slot_groups
```

With the default `num_slot_groups = 64`, each slot group covers 256 slots:

| Slot Group | Hash Slots |
|---|---|
| 0 | 0–255 |
| 1 | 256–511 |
| ... | ... |
| 63 | 16128–16383 |

`num_slot_groups` must be a power of two (so every group has equal width). Valid range: `1..16384`, default: `64`. At runtime, the derived layout must assign at most `128` slot groups to any shard, validated at startup. Because the assignment keeps per-shard counts within one of each other (see below), the hottest shard owns exactly `ceil(num_slot_groups / shard_count)` groups and no shard is ever left empty while `shard_count <= num_slot_groups`.

## Runtime shard assignment

At runtime, brr assigns each slot group to a shard using **Maglev hashing** (Eisenbud, Yi, et al., NSDI 2016). This replaces an earlier naive split that gave each shard a single contiguous block of adjacent slot groups.

The assignment has to do two things at once, and they pull against each other:

- **Balance** — shards should own roughly equal numbers of slot groups, or one shard becomes a hotspot.
- **Minimal movement on reshard** — when the shard count changes, as few slot groups as possible should change owners, so a future online reshard can run with each shard temporarily serving the union of its "before" and "after" groups and the transient extra load is small.

The two obvious algorithms each give up one of these:

- A **contiguous split** is perfectly balanced, but a reshard re-cuts every boundary and moves ~50–95% of all groups (worst on shrink — dropping a shard at a high shard count reshuffles nearly everything).
- **Jump-consistent hashing** (Lamping & Veach) moves the theoretical minimum on a reshard, but with brr's fixed `num_slot_groups = 64` it is only *near*-uniform: the hottest shard runs 1.5–4× the mean past ~5 shards, and it strands shards entirely (zero groups) at 22+ shards.

**Maglev gives both.** We size its lookup table to exactly `num_slot_groups`, so the table *is* the slot-group → shard map. Maglev fills the table by letting each shard claim one free slot per round in a fixed pseudo-random permutation, which makes per-shard counts differ by **at most one** — balance identical to the contiguous split — while keeping reshard movement down in jump-hash's range (roughly 15–35% group-by-group, versus 50–95% for contiguous). Because every shard claims a slot each round, no shard is stranded while `shard_count <= num_slot_groups`, so there is no shard-count ceiling short of `num_slot_groups` itself. This is what makes future low-impact resharding possible (see [Clustering → Changing shard count](/concepts/clustering)).

The trade-offs we accept: Maglev does not give jump-hash's *strict* guarantee that a reshard moves groups only onto the brand-new shard (a few may shuffle between surviving shards), and it costs an `O(num_slot_groups)` table build per topology change — negligible at 64 groups, and done once per change, not per lookup.

Because ownership is no longer a single contiguous block, a shard generally owns several non-contiguous slot ranges — `CLUSTER SLOTS` / `CLUSTER SHARDS` report each range, and adjacent groups that happen to share a shard are merged so the metadata stays compact.

Each shard only downloads and serves the SST files for its assigned slot groups. The **same** assignment drives `MOVED` routing, `CLUSTER` slot metadata, and which files each shard fetches from the manifest — routing and storage compute it from one shared function, so a shard can never route a key whose data it did not fetch.

## Related

- [Clustering](/concepts/clustering) — Shard topology and scaling
- [Storage](/concepts/storage) — SST file format and read path
- [Producer Guide](/integration/producer) — How to generate slot-group-partitioned data
