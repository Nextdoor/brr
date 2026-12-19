use super::*;

fn single_shard_topology() -> Topology {
    Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "node1".to_string(),
                host: "127.0.0.1".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap()
}

#[test]
fn test_single_shard() {
    let topo = single_shard_topology();
    let shard = topo.get_shard_for_key(b"mykey");
    assert_eq!(shard.id, 0);
}

#[test]
fn test_moved_redirect() {
    let topo = single_shard_topology();
    let redirect = topo.moved_redirect(b"mykey");
    let redirect = redirect.expect("available shard should produce MOVED");
    assert!(redirect.starts_with("MOVED "));
    assert!(redirect.contains("127.0.0.1:6379"));
}

#[test]
fn test_moved_redirect_unavailable_shard() {
    let topo = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "node1".to_string(),
                host: "127.0.0.1".to_string(),
                port: 6379,
                health: NodeHealth::Failed,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap();
    assert!(topo.moved_redirect(b"mykey").is_none());
}

#[test]
fn test_online_peer_skips_self_and_failed_nodes() {
    let node = |id: &str, health| Node {
        id: id.to_string(),
        host: id.to_string(),
        port: 6379,
        health,
        ip: None,
        hostname: None,
    };
    let shard = Shard {
        id: 0,
        slots: vec![(0, 16383)],
        primary: node("p", NodeHealth::Online),
        replicas: vec![node("a", NodeHealth::Failed), node("b", NodeHealth::Online)],
    };

    assert_eq!(shard.online_peer("p").map(|n| n.id.as_str()), Some("b"));
    assert_eq!(shard.online_peer("b").map(|n| n.id.as_str()), Some("p"));

    let last_copy = Shard {
        replicas: vec![node("a", NodeHealth::Failed)],
        ..shard
    };
    assert!(last_copy.online_peer("p").is_none());
}

#[test]
fn test_multi_shard() {
    let topo = Topology::new(
        vec![
            Shard {
                id: 0,
                slots: vec![(0, 5631)],
                primary: Node {
                    id: "node1".to_string(),
                    host: "127.0.0.1".to_string(),
                    port: 6379,
                    health: NodeHealth::Online,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            },
            Shard {
                id: 1,
                slots: vec![(5632, 11007)],
                primary: Node {
                    id: "node2".to_string(),
                    host: "127.0.0.1".to_string(),
                    port: 6380,
                    health: NodeHealth::Online,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            },
            Shard {
                id: 2,
                slots: vec![(11008, 16383)],
                primary: Node {
                    id: "node3".to_string(),
                    host: "127.0.0.1".to_string(),
                    port: 6381,
                    health: NodeHealth::Online,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            },
        ],
        64,
    )
    .unwrap();

    // Different keys should potentially map to different shards
    let slot1 = compute_slot(b"key1");
    let slot2 = compute_slot(b"key2");
    let shard1 = topo.get_shard_for_slot(slot1);
    let shard2 = topo.get_shard_for_slot(slot2);
    // Both should find a shard (regardless of which one)
    assert!(shard1.id <= 2);
    assert!(shard2.id <= 2);
}

#[test]
fn test_slot_map_from_slot_ranges() {
    let ranges = vec![vec![(0, 5460)], vec![(5461, 16383)]];
    let slot_map = SlotMap::from_slot_ranges(&ranges).unwrap();
    assert_eq!(slot_map.get(0), 0);
    assert_eq!(slot_map.get(5460), 0);
    assert_eq!(slot_map.get(5461), 1);
    assert_eq!(slot_map.get(16383), 1);
}

#[test]
fn test_overlapping_slots_rejected() {
    let ranges = vec![vec![(0, 8000)], vec![(7000, 16383)]];
    let err = SlotMap::from_slot_ranges(&ranges).unwrap_err();
    assert!(
        err.to_string().contains("assigned to both shard"),
        "expected overlap error, got: {err}"
    );
}

#[test]
fn test_incomplete_coverage_rejected() {
    // Only covers 0..5460, missing 5461..16383
    let ranges = vec![vec![(0, 5460)]];
    let err = SlotMap::from_slot_ranges(&ranges).unwrap_err();
    assert!(
        err.to_string().contains("incomplete slot coverage"),
        "expected coverage error, got: {err}"
    );
}

/// Flatten every shard's ranges into a slot→shard table and assert the ranges
/// tile `0..=16383` exactly once, and that each slot routes to the shard the
/// canonical (storage-side) assignment picks for its slot group.
fn assert_tiles_and_matches_assignment(per_shard: &[Vec<(u16, u16)>], num_slot_groups: u32) {
    let slots_per_group = u32::from(HASH_SLOT_COUNT) / num_slot_groups;
    let mut owner = vec![u32::MAX; HASH_SLOT_COUNT as usize];
    for (shard, ranges) in per_shard.iter().enumerate() {
        for &(start, end) in ranges {
            for slot in start..=end {
                assert_eq!(
                    owner[slot as usize],
                    u32::MAX,
                    "slot {slot} assigned to multiple shards"
                );
                owner[slot as usize] = shard as u32;
            }
        }
    }
    let assignments =
        brr_storage::manifest::slot_group_assignments(per_shard.len() as u32, num_slot_groups);
    for (slot, &shard) in owner.iter().enumerate() {
        assert_ne!(shard, u32::MAX, "slot {slot} unassigned");
        let group = slot as u32 / slots_per_group;
        assert_eq!(
            shard, assignments[group as usize],
            "slot {slot} (group {group}) routed to the wrong shard"
        );
    }
}

#[test]
fn test_compute_slot_ranges_single() {
    // One shard owns every group; its scattered groups collapse into one range.
    let ranges = compute_slot_ranges(1, 64).unwrap();
    assert_eq!(ranges, vec![vec![(0, 16383)]]);
}

#[test]
fn test_compute_slot_ranges_tiles_slot_space() {
    for num_shards in [2usize, 3, 4, 8] {
        let ranges = compute_slot_ranges(num_shards, 64).unwrap();
        assert_eq!(ranges.len(), num_shards);
        assert_tiles_and_matches_assignment(&ranges, 64);
    }
}

#[test]
fn test_compute_slot_ranges_covers_all_slots() {
    // Maglev ownership is non-contiguous, but the per-shard ranges must still
    // tile the whole slot space for every shard count. Miri samples the
    // counts (each check walks all 16,384 slots under the interpreter).
    let shard_counts: Vec<usize> = if cfg!(miri) {
        vec![1, 2, 3, 5, 8, 13, 16]
    } else {
        (1..=16).collect()
    };
    for n in shard_counts {
        let ranges = compute_slot_ranges(n, 64).unwrap();
        assert_eq!(ranges.len(), n);
        assert_tiles_and_matches_assignment(&ranges, 64);
    }
}

#[test]
fn test_compute_slot_ranges_zero_rejected() {
    let err = compute_slot_ranges(0, 64).unwrap_err();
    assert!(err.to_string().contains("num_shards must be > 0"));
}

#[test]
fn test_no_empty_shard_up_to_slot_group_count() {
    // Maglev never strands a shard while num_shards <= num_slot_groups, so even
    // an aggressive 64-shard / 64-group layout gives every shard one group.
    let ranges = compute_slot_ranges(64, 64).unwrap();
    assert_eq!(ranges.len(), 64);
    assert!(
        ranges.iter().all(|r| !r.is_empty()),
        "every shard must own at least one slot group"
    );
    assert_tiles_and_matches_assignment(&ranges, 64);
}

#[test]
fn test_slot_map_for_equal_shards_matches_assignment() {
    let map = SlotMap::for_equal_shards(3, 64).unwrap();
    let assignments = brr_storage::manifest::slot_group_assignments(3, 64);
    let slots_per_group = u32::from(HASH_SLOT_COUNT) / 64;
    for slot in [0u16, 255, 5632, 11008, 16383] {
        let group = u32::from(slot) / slots_per_group;
        assert_eq!(map.get(slot), assignments[group as usize] as usize);
    }
}

#[test]
fn test_slot_map_for_equal_shards_single() {
    let map = SlotMap::for_equal_shards(1, 64).unwrap();
    // Every slot maps to shard 0
    assert_eq!(map.get(0), 0);
    assert_eq!(map.get(8191), 0);
    assert_eq!(map.get(16383), 0);
}

#[test]
fn test_too_many_slot_groups_per_shard_rejected() {
    let err = compute_slot_ranges(1, 256).unwrap_err();
    assert!(
        err.to_string()
            .contains("maximum supported is 128 per shard"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_shard_owns_slot() {
    let shard = Shard {
        id: 0,
        slots: vec![(100, 200), (500, 600)],
        primary: Node {
            id: "node1:6379".to_string(),
            host: "127.0.0.1".to_string(),
            port: 6379,
            health: NodeHealth::Online,
            ip: None,
            hostname: None,
        },
        replicas: vec![],
    };

    // Within first range
    assert!(shard.owns_slot(100));
    assert!(shard.owns_slot(150));
    assert!(shard.owns_slot(200));
    // Within second range
    assert!(shard.owns_slot(500));
    assert!(shard.owns_slot(550));
    assert!(shard.owns_slot(600));
    // Outside all ranges
    assert!(!shard.owns_slot(0));
    assert!(!shard.owns_slot(99));
    assert!(!shard.owns_slot(201));
    assert!(!shard.owns_slot(499));
    assert!(!shard.owns_slot(601));
    assert!(!shard.owns_slot(16383));
}

#[test]
fn test_slot_map_default_has_unassigned_entries() {
    let slot_map = SlotMap::default();
    // All entries should be UNASSIGNED (u16::MAX).
    // Verify via the get method — every slot maps to the UNASSIGNED
    // sentinel interpreted as a usize.
    assert_eq!(slot_map.get(0), UNASSIGNED as usize);
    assert_eq!(slot_map.get(8191), UNASSIGNED as usize);
    assert_eq!(slot_map.get(16383), UNASSIGNED as usize);
}

#[test]
fn test_slot_map_debug_impl() {
    // A fully assigned slot map should show the assigned count.
    let slot_map = SlotMap::for_equal_shards(2, 64).unwrap();
    let debug_str = format!("{:?}", slot_map);
    assert!(
        debug_str.contains("assigned"),
        "Debug output should contain 'assigned', got: {debug_str}"
    );
    assert!(
        debug_str.contains("16384"),
        "Debug output should show 16384 assigned slots, got: {debug_str}"
    );

    // A default (unassigned) slot map should show 0 assigned.
    let default_map = SlotMap::default();
    let debug_str = format!("{:?}", default_map);
    assert!(
        debug_str.contains("assigned"),
        "Debug output should contain 'assigned', got: {debug_str}"
    );
    assert!(
        debug_str.contains("0"),
        "Debug output should show 0 assigned slots, got: {debug_str}"
    );
}

#[test]
fn test_with_slot_map_reuses_mapping() {
    let original = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "old-primary:6379".to_string(),
                host: "old-primary".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap();

    let shared_map = Arc::clone(original.slot_map());

    // Rebuild with new nodes but same slot map
    let rebuilt = Topology::try_with_slot_map(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "new-primary:6379".to_string(),
                host: "new-primary".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        shared_map,
    )
    .unwrap();

    assert_eq!(
        rebuilt.get_shard_for_key(b"test").primary.host,
        "new-primary"
    );
    // Both topologies share the same underlying slot map allocation
    assert!(Arc::ptr_eq(original.slot_map(), rebuilt.slot_map()));
}
