use super::*;

fn moved(a: &[u32], b: &[u32]) -> usize {
    a.iter().zip(b).filter(|(x, y)| x != y).count()
}

#[test]
fn single_shard_owns_every_group() {
    for num_slot_groups in [1u32, 4, 64, 1024] {
        let a = slot_group_assignments(1, num_slot_groups);
        assert!(a.iter().all(|&s| s == 0));
        assert_eq!(a.len(), num_slot_groups as usize);
    }
}

#[test]
fn assignment_is_in_range_and_deterministic() {
    for num_slot_groups in [4u32, 8, 64, 128] {
        for num_shards in 1..=num_slot_groups {
            let a = slot_group_assignments(num_shards, num_slot_groups);
            assert_eq!(a.len(), num_slot_groups as usize);
            assert!(a.iter().all(|&s| s < num_shards));
            // Deterministic: same inputs, same table.
            assert_eq!(a, slot_group_assignments(num_shards, num_slot_groups));
        }
    }
}

/// The defining Maglev property for brr: per-shard group counts differ by at
/// most one — balance as tight as the old contiguous split.
#[test]
#[cfg_attr(
    miri,
    ignore = "O(n^2) sweep to 1,024 shards; no_shard_is_stranded covers the same code"
)]
fn balance_is_within_one_group() {
    for num_slot_groups in [4u32, 8, 16, 64, 128, 1024] {
        for num_shards in 1..=num_slot_groups {
            let counts = slot_group_counts(num_shards, num_slot_groups);
            let max = *counts.iter().max().unwrap();
            let min = *counts.iter().min().unwrap();
            assert!(
                max - min <= 1,
                "num_slot_groups={num_slot_groups} num_shards={num_shards}: counts spread \
                 {min}..{max} exceeds 1 ({counts:?})"
            );
        }
    }
}

/// No shard is ever stranded (zero groups) while `num_shards <= num_slot_groups`
/// — the empty-shard failure mode that jump-consistent hashing had cannot occur.
#[test]
fn no_shard_is_stranded() {
    for num_slot_groups in [4u32, 16, 64, 128] {
        for num_shards in 1..=num_slot_groups {
            let counts = slot_group_counts(num_shards, num_slot_groups);
            assert!(
                counts.iter().all(|&c| c >= 1),
                "num_slot_groups={num_slot_groups} num_shards={num_shards} stranded a shard: \
                 {counts:?}"
            );
        }
    }
}

#[test]
fn counts_cover_every_group_exactly_once() {
    for num_slot_groups in [1u32, 4, 16, 64, 128] {
        for num_shards in 1..=num_slot_groups {
            let counts = slot_group_counts(num_shards, num_slot_groups);
            assert_eq!(counts.len(), num_shards as usize);
            assert_eq!(
                counts.iter().sum::<u32>(),
                num_slot_groups,
                "counts must sum to num_slot_groups ({num_slot_groups}) for {num_shards} shards"
            );
        }
    }
}

/// A single-shard reshard step moves only a small fraction of groups — far
/// below the ~50–95% a contiguous re-cut would move — in *both* directions.
/// Grow (`n -> n+1`) and shrink (`n+1 -> n`) move the same set of groups (the
/// positions where the two independently-built tables disagree), so we assert
/// both framings across the full shard range to lock the shrink direction the
/// spec claims, not just grow. This is a sanity bound, not Maglev's exact
/// (low-but-not-minimal) movement.
#[test]
fn reshard_movement_is_low() {
    let num_slot_groups = 64u32;
    for num_shards in 2..num_slot_groups {
        let smaller = slot_group_assignments(num_shards, num_slot_groups);
        let larger = slot_group_assignments(num_shards + 1, num_slot_groups);
        let grow = moved(&smaller, &larger) as f64 / f64::from(num_slot_groups);
        let shrink = moved(&larger, &smaller) as f64 / f64::from(num_slot_groups);
        assert!(
            grow < 0.5,
            "grow {num_shards}->{} moved {grow:.2} of groups (expected well under half)",
            num_shards + 1
        );
        assert!(
            shrink < 0.5,
            "shrink {}->{num_shards} moved {shrink:.2} of groups (expected well under half)",
            num_shards + 1
        );
    }
}

/// Golden tables pin the exact assignment. A silent change here would remap
/// slot groups across a rolling deploy — some nodes routing by the old map,
/// some by the new — so this must change only deliberately.
///
/// The `num_slot_groups = 8` cases keep the tables readable; the
/// `num_slot_groups = 64` cases pin the *production* geometry
/// ([`crate::config::DEFAULT_NUM_SLOT_GROUPS`] on the server) so a change that
/// perturbs the shipped table cannot slip through even if the small tables
/// happen to be unaffected.
#[test]
fn golden_assignments() {
    assert_eq!(slot_group_assignments(2, 8), vec![0, 0, 0, 0, 1, 1, 1, 1]);
    assert_eq!(slot_group_assignments(3, 8), vec![2, 0, 0, 0, 1, 2, 1, 1]);

    assert_eq!(
        slot_group_assignments(2, 64),
        vec![
            0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 1, 0, 0, 1, 1, 0, 0, 0, 1, 1, 1, 1, 0, 0, 1, 1, 0, 1, 1,
            0, 1, 0, 0, 1, 1, 1, 0, 0, 0, 1, 1, 0, 1, 0, 0, 1, 0, 0, 1, 1, 1, 0, 0, 1, 1, 1, 1, 0,
            0, 1, 1, 0, 1, 1,
        ]
    );
    assert_eq!(
        slot_group_assignments(3, 64),
        vec![
            2, 0, 0, 0, 2, 1, 0, 0, 2, 2, 2, 0, 2, 1, 1, 2, 0, 0, 1, 2, 1, 1, 0, 2, 2, 1, 0, 1, 1,
            0, 2, 0, 2, 1, 2, 1, 0, 0, 0, 2, 1, 0, 1, 2, 2, 2, 0, 0, 1, 1, 2, 0, 2, 1, 2, 1, 1, 0,
            0, 2, 1, 0, 1, 1,
        ]
    );
}
