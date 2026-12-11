//! Fuzz target for keyspace-manifest parsing and validation.
//!
//! Manifests arrive from object storage and are the trust boundary between
//! the producer and the server: everything the coordinator downloads, opens,
//! and serves is decided by what `KeyspaceManifest::from_json` accepts. This
//! target feeds it arbitrary JSON and holds accepted manifests to the
//! contracts the rest of the system assumes:
//!
//! 1. **Validation postconditions.** An accepted manifest has a non-empty
//!    keyspace; a removal manifest is empty of content; a content manifest
//!    has a version, a power-of-two slot-group count, and slot groups on
//!    exactly the canonical ranges. (Delta-bearing manifests must be
//!    rejected — #884 — which the parser enforces; rejection is the
//!    untested-input case here, so it needs no assert.)
//! 2. **Routing agreement.** `slot_to_group` and `SlotGroupSpec::contains_slot`
//!    must agree — a slot must land in the group that claims it.
//! 3. **Shard ownership partitions.** For every shard count, the per-shard
//!    owned ranges must tile `[0, num_slot_groups)` exactly — no gaps, no
//!    overlap. A hole here silently drops slot groups from serving.
//! 4. **Roundtrip identity.** `to_json` → `from_json` must reproduce the
//!    manifest exactly. Serialize is hand-written (removal manifests emit a
//!    two-field form) while Deserialize routes through raw-form validation —
//!    precisely the kind of pair that drifts.
//!
//! Run with:
//!   cd crates/brr-storage && cargo fuzz run manifest_parse

#![no_main]

use brr_storage::manifest::keyspace::{
    get_slot_group_ranges, is_valid_slot_group_count, slot_to_group,
};
use brr_storage::manifest::KeyspaceManifest;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Ok(json) = std::str::from_utf8(data) else {
        return;
    };
    // Rejection must be a clean Err, never a panic; rejected inputs are done.
    let Ok(manifest) = KeyspaceManifest::from_json(json) else {
        return;
    };

    assert!(
        !manifest.keyspace.is_empty(),
        "accepted manifest with empty keyspace name"
    );

    if manifest.remove {
        assert!(manifest.is_removal());
        assert!(
            manifest.version.is_empty()
                && manifest.num_slot_groups == 0
                && manifest.slot_groups.is_empty(),
            "removal manifest carries content"
        );
    } else {
        assert!(!manifest.version.is_empty(), "accepted manifest without version");
        assert!(
            is_valid_slot_group_count(manifest.num_slot_groups),
            "accepted invalid slot-group count {}",
            manifest.num_slot_groups
        );
        assert_eq!(
            manifest.slot_groups.len(),
            manifest.num_slot_groups as usize,
            "slot_groups length disagrees with num_slot_groups"
        );
        let canonical = get_slot_group_ranges(manifest.num_slot_groups);
        for (group, expected) in manifest.slot_groups.iter().zip(canonical) {
            assert_eq!(
                group.slot_range(),
                expected,
                "accepted non-canonical slot-group range"
            );
        }

        // A slot must be contained by the group that slot_to_group routes it
        // to — the two mappings are maintained separately.
        for slot in [0u16, 1, 8191, 8192, 16382, 16383] {
            let idx = slot_to_group(u32::from(slot), manifest.num_slot_groups);
            assert!(
                manifest.slot_groups[idx].contains_slot(slot),
                "slot {slot} routed to group {idx}, which does not contain it"
            );
        }

        // Shard ownership must partition the group list exactly: under Maglev
        // a shard generally owns non-contiguous groups, but across the fleet
        // every group is owned by exactly one shard — no gaps, no overlaps. A
        // gap means a slot group is silently unserved; an overlap means it is
        // doubly served.
        let groups = manifest.num_slot_groups as usize;
        for shard_count in [1usize, 2, 3, groups] {
            if shard_count > groups {
                continue;
            }
            let mut owner = vec![None::<usize>; groups];
            for shard_id in 0..shard_count {
                for group in KeyspaceManifest::owned_slot_group_indices_for(
                    shard_id as u32,
                    shard_count,
                    manifest.num_slot_groups,
                ) {
                    assert!(
                        owner[group].is_none(),
                        "group {group} owned by both shard {} and shard {shard_id} \
                         at shard_count {shard_count}",
                        owner[group].unwrap()
                    );
                    owner[group] = Some(shard_id);
                }
            }
            for (group, owned_by) in owner.iter().enumerate() {
                assert!(
                    owned_by.is_some(),
                    "group {group} owned by no shard at shard_count {shard_count}"
                );
            }
        }
    }

    // Derived views agree and never panic on accepted manifests.
    let per_group_total: usize = manifest.slot_groups.iter().map(|g| g.base.len()).sum();
    assert_eq!(
        manifest.all_files().len(),
        per_group_total,
        "all_files disagrees with per-group file counts"
    );
    let _ = manifest.versioned_files();

    // Serialize → parse must be identity: the hand-written Serialize and the
    // validating Deserialize are separate code paths over the same schema.
    let rejson = manifest
        .to_json()
        .expect("accepted manifest must serialize");
    let reparsed = KeyspaceManifest::from_json(&rejson).unwrap_or_else(|err| {
        panic!("serialized form of an accepted manifest was rejected: {err}\n{rejson}")
    });
    assert_eq!(
        reparsed, manifest,
        "manifest changed across a serialize/parse roundtrip"
    );
});
