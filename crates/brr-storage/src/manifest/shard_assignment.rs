//! Slot-group → shard assignment.
//!
//! brr partitions the keyspace into a fixed number of *slot groups* (the
//! producer's unit of output) and assigns each slot group to a *shard* at
//! runtime. The same assignment is needed on two paths that must always agree:
//!
//! - the storage path, here in `brr-storage` — which SST files a shard
//!   downloads (the reconciler filters the manifest by the slot groups this
//!   shard owns, via `KeyspaceManifest::owned_slot_groups`), and
//! - the routing path in `brr-server` (`CLUSTER` metadata and `MOVED`), which
//!   depends on `brr-storage` and calls this function.
//!
//! If those two ever disagree, a shard would route a key it never fetched the
//! data for, returning a spurious miss. It lives here, beside the slot-group
//! *geometry* (`slot_to_group` / `get_slot_group_ranges` in the `keyspace`
//! module), because a slot group is a storage/manifest concept — this is just
//! the other half of the slot-group math.
//!
//! ## Why Maglev hashing
//!
//! The assignment has to satisfy two goals at once:
//!
//! 1. **Balance** — shards should own roughly equal numbers of slot groups, or
//!    one shard becomes a hotspot.
//! 2. **Minimal movement on reshard** — when the shard count changes, as few
//!    slot groups as possible should change owners, so a future online reshard
//!    can run with each shard temporarily serving the union of its "before" and
//!    "after" groups and the transient extra load is small.
//!
//! These pull against each other, and the two obvious algorithms each sacrifice
//! one:
//!
//! - A **contiguous split** (each shard owns one adjacent block of groups) is
//!   perfectly balanced, but a reshard re-cuts every boundary and moves
//!   ~50–95% of all groups — and on shrink it is worst (dropping a shard at high
//!   shard counts reshuffles nearly everything).
//! - **Jump-consistent hashing** (Lamping & Veach) moves the theoretical
//!   minimum on a reshard, but it is only *near*-uniform: with brr's fixed
//!   `num_slot_groups = 64` the hottest shard runs 1.5–4× the mean once you pass
//!   ~5 shards, and it strands shards entirely (zero groups) at 22+ shards.
//!
//! **Maglev hashing** (Eisenbud, Yi, et al., "Maglev: A Fast and Reliable
//! Software Network Load Balancer", NSDI 2016) gets both. We size its lookup
//! table to exactly `num_slot_groups`, so the table *is* the slot-group → shard
//! map. Maglev fills the table by letting each shard claim one free slot per
//! round in a fixed pseudo-random permutation, which makes the per-shard counts
//! differ by at most one — i.e. balance identical to the contiguous split — while
//! keeping reshard movement down in jump-hash's range (a small fraction above
//! the strict minimum). Because every shard claims a slot every round, no shard
//! is ever stranded as long as `num_shards <= num_slot_groups`.
//!
//! The trade-offs we accept: Maglev does not give jump-hash's *strict* guarantee
//! that a reshard moves groups only onto the brand-new shard (a few may shuffle
//! between surviving shards), and it costs an `O(num_slot_groups)` table build
//! per topology change — negligible at 64 groups, and done once per change, not
//! per lookup. The balance and no-stranding properties are worth that.

/// SplitMix64 finalizer — turns a small integer (a shard ordinal) into a
/// well-spread 64-bit value for deriving that shard's table permutation.
const fn mix(value: u64) -> u64 {
    let mut z = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Greatest common divisor, used to keep each shard's table skip coprime to the
/// table size so its permutation visits every slot exactly once.
const fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        let t = b;
        b = a % b;
        a = t;
    }
    a
}

/// Maglev permutation parameters for one shard: a starting `offset` and a
/// `skip` that is coprime to `table_size`, so `(offset + j*skip) mod table_size`
/// enumerates the whole table as `j` increases.
fn permutation(shard: u32, table_size: usize) -> (usize, usize) {
    let table = table_size as u64;
    let offset = (mix(u64::from(shard).wrapping_add(1)) % table) as usize;
    // Two independent derivations so offset and skip aren't correlated.
    let mut skip = (mix(u64::from(shard).wrapping_mul(0x9e37_79b9).wrapping_add(2)) % (table - 1))
        as usize
        + 1;
    while gcd(skip, table_size) != 1 {
        skip = skip % (table_size - 1) + 1;
    }
    (offset, skip)
}

/// Returns the owning shard for each slot group, indexed by slot-group ordinal
/// `0..num_slot_groups`.
///
/// This is the single source of truth for slot-group ownership; both the
/// routing and storage paths route through it so their views can never drift.
/// The result is a Maglev lookup table sized to `num_slot_groups`, so per-shard
/// counts differ by at most one and every shard owns at least one group.
///
/// # Panics
///
/// Panics if `num_shards` is zero, `num_slot_groups` is zero, or
/// `num_shards > num_slot_groups` (a shard could not be filled).
pub fn slot_group_assignments(num_shards: u32, num_slot_groups: u32) -> Vec<u32> {
    assert!(num_shards > 0, "num_shards must be > 0");
    assert!(num_slot_groups > 0, "num_slot_groups must be > 0");
    assert!(
        num_shards <= num_slot_groups,
        "num_shards ({num_shards}) must be <= num_slot_groups ({num_slot_groups})"
    );

    let table_size = num_slot_groups as usize;
    let shards = num_shards as usize;
    if shards == 1 {
        return vec![0; table_size];
    }

    let params: Vec<(usize, usize)> = (0..num_shards)
        .map(|shard| permutation(shard, table_size))
        .collect();
    let mut next = vec![0_usize; shards];
    let mut table = vec![u32::MAX; table_size];
    let mut filled = 0_usize;

    // Round-robin fill: each shard claims its next free permutation slot per
    // round. This is what makes the counts differ by at most one.
    'fill: loop {
        for (shard, (offset, skip)) in params.iter().enumerate() {
            let mut candidate = (offset + next[shard] * skip) % table_size;
            while table[candidate] != u32::MAX {
                next[shard] += 1;
                candidate = (offset + next[shard] * skip) % table_size;
            }
            table[candidate] = shard as u32;
            next[shard] += 1;
            filled += 1;
            if filled == table_size {
                break 'fill;
            }
        }
    }

    table
}

/// Returns the number of slot groups assigned to each of `num_shards` shards;
/// index `i` is the count for shard `i`. Test-only helper — under Maglev these
/// differ by at most one.
#[cfg(test)]
fn slot_group_counts(num_shards: u32, num_slot_groups: u32) -> Vec<u32> {
    let mut counts = vec![0_u32; num_shards as usize];
    for shard in slot_group_assignments(num_shards, num_slot_groups) {
        counts[shard as usize] += 1;
    }
    counts
}

#[cfg(test)]
mod tests;
