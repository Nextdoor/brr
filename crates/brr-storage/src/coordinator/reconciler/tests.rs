use super::*;
use crate::manifest::{keyspace::get_slot_group_ranges, FileInfo, SlotGroupSpec};
use tempfile::TempDir;

fn make_file_info(filename: &str) -> FileInfo {
    let url = format!("file:///test/{}", filename);
    FileInfo::new(
        &url,
        "sha256:1111111111111111111111111111111111111111111111111111111111111111",
        1024,
    )
    .unwrap()
}

fn make_versioned_files_with_version(paths: &[&str], version: &str) -> VersionedFileSet {
    VersionedFileSet::single_group(
        version.to_string(),
        paths.iter().map(|p| make_file_info(p)).collect(),
    )
}

fn make_versioned_files(paths: &[&str]) -> VersionedFileSet {
    make_versioned_files_with_version(paths, "v1")
}

/// Create a KeyspaceManifest from base file paths with a specific version
fn make_keyspace_manifest_with_version(
    keyspace: &str,
    paths: &[&str],
    version: &str,
) -> KeyspaceManifest {
    KeyspaceManifest {
        keyspace: keyspace.to_string(),
        version: version.to_string(),
        remove: false,
        num_slot_groups: 1,
        slot_groups: vec![SlotGroupSpec {
            start_slot: 0,
            end_slot: 16383,
            base: paths.iter().map(|p| make_file_info(p)).collect(),
        }],
        stale_after_secs: None,
    }
}

/// Create a KeyspaceManifest from base file paths
fn make_keyspace_manifest(keyspace: &str, paths: &[&str]) -> KeyspaceManifest {
    make_keyspace_manifest_with_version(keyspace, paths, "v1")
}

/// Create a KeyspaceManifest with a specific number of slot groups.
fn make_keyspace_manifest_with_slot_group_count(
    keyspace: &str,
    slot_group_count: usize,
) -> KeyspaceManifest {
    let mut slot_groups = Vec::with_capacity(slot_group_count);
    for (slot_group_idx, (start_slot, end_slot)) in get_slot_group_ranges(slot_group_count as u32)
        .into_iter()
        .enumerate()
    {
        slot_groups.push(SlotGroupSpec {
            start_slot,
            end_slot,
            base: vec![make_file_info(&format!("group{}_snap.sst", slot_group_idx))],
        });
    }

    KeyspaceManifest {
        keyspace: keyspace.to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: slot_group_count as u32,
        slot_groups,
        stale_after_secs: None,
    }
}

/// Create a store with specific version set
fn make_store_with_files(
    keyspace: &str,
    files: &VersionedFileSet,
    tmp: &TempDir,
) -> Arc<KeyspaceStore> {
    let store = Arc::new(KeyspaceStore::new(keyspace.to_string(), tmp.path()));
    store.mark_ready();
    // Manually set the version as if it were loaded
    store.set_current_version(files.version.clone());
    store
}

/// Create an empty stores map
fn empty_stores() -> HashMap<String, Arc<KeyspaceStore>> {
    HashMap::new()
}

fn accepted(result: ReconciliationResult) -> ReconciliationPlan {
    match result {
        ReconciliationResult::Accepted(plan) => plan,
        ReconciliationResult::Rejected(rejection) => {
            panic!("expected the set to be accepted, got {rejection:?}")
        }
    }
}

fn hold_reason<'a>(plan: &'a ReconciliationPlan, keyspace: &str) -> &'a HoldReason {
    &plan
        .held
        .iter()
        .find(|held| held.keyspace == keyspace)
        .unwrap_or_else(|| {
            panic!(
                "expected '{keyspace}' to be held back, held: {:?}",
                plan.held
            )
        })
        .reason
}

fn held_names(plan: &ReconciliationPlan) -> Vec<&str> {
    let mut names: Vec<&str> = plan
        .held
        .iter()
        .map(|held| held.keyspace.as_str())
        .collect();
    names.sort();
    names
}

fn action_for<'a>(plan: &'a ReconciliationPlan, keyspace: &str) -> Option<&'a KeyspaceAction> {
    plan.actions
        .iter()
        .find(|action| action.keyspace() == keyspace)
}

#[test]
fn test_reconciliation_plan_new() {
    let plan = ReconciliationPlan::new();
    assert!(!plan.has_actions());
    assert_eq!(plan.action_count(), 0);
}

#[test]
fn test_keyspace_action_helpers() {
    let add = KeyspaceAction::Add {
        keyspace: "ns1".to_string(),
        files: make_versioned_files(&["snap.sst"]),
    };
    assert!(add.is_add());
    assert!(!add.is_update());
    assert!(!add.is_remove());
    assert_eq!(add.keyspace(), "ns1");

    let update = KeyspaceAction::Update {
        keyspace: "ns2".to_string(),
        files: make_versioned_files(&["snap.sst"]),
    };
    assert!(!update.is_add());
    assert!(update.is_update());
    assert!(!update.is_remove());

    let remove = KeyspaceAction::Remove {
        keyspace: "ns3".to_string(),
    };
    assert!(!remove.is_add());
    assert!(!remove.is_update());
    assert!(remove.is_remove());
}

#[test]
fn test_manifest_rejection_display() {
    let rejection = ManifestRejection::EmptyManifest;
    assert_eq!(rejection.to_string(), "manifest contains zero keyspaces");
}

#[test]
fn test_reconcile_empty_manifest_rejected() {
    let mut reconciler = Reconciler::new();

    // Empty manifest (no keyspaces)
    let manifests: Vec<KeyspaceManifest> = vec![];

    let stores = empty_stores();
    let result = reconciler.reconcile(&manifests, &[], &stores, None);

    assert!(result.is_rejected());
    assert!(matches!(
        result.rejection(),
        Some(ManifestRejection::EmptyManifest)
    ));
}

#[test]
fn test_empty_set_is_rejected_as_a_whole_even_with_served_keyspaces() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_with_files("ns1", &make_versioned_files(&["snap.sst"]), &tmp),
    );

    let result = reconciler.reconcile(&[], &[], &stores, Some(0));
    assert!(
        matches!(
            result,
            ReconciliationResult::Rejected(ManifestRejection::EmptyManifest)
        ),
        "an empty listing must not remove every served keyspace: {result:?}"
    );
}

#[test]
fn test_reconcile_add_keyspace() {
    let mut reconciler = Reconciler::new();

    let stores = empty_stores(); // Empty

    let manifests = vec![make_keyspace_manifest("new_ns", &["snap.sst"])];

    let result = reconciler.reconcile(&manifests, &[], &stores, None);

    assert!(result.is_accepted());
    let plan = result.plan().unwrap();
    assert_eq!(plan.action_count(), 1);
    assert!(plan.actions[0].is_add());
    assert_eq!(plan.actions[0].keyspace(), "new_ns");
}

#[test]
fn test_reconcile_update_keyspace() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    // Local has ns1 with old version
    let old_files = make_versioned_files_with_version(&["old_snap.sst"], "v1");
    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_with_files("ns1", &old_files, &tmp),
    );

    // Manifest has ns1 with new version
    let manifests = vec![make_keyspace_manifest_with_version(
        "ns1",
        &["new_snap.sst"],
        "v2",
    )];

    let result = reconciler.reconcile(&manifests, &[], &stores, None);

    assert!(result.is_accepted());
    let plan = result.plan().unwrap();
    assert_eq!(plan.action_count(), 1);
    assert!(plan.actions[0].is_update());
}

#[test]
fn test_reconcile_no_change() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    // Local has ns1 with same files as manifest
    let files = make_versioned_files(&["snap.sst"]);
    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_with_files("ns1", &files, &tmp),
    );

    let manifests = vec![make_keyspace_manifest("ns1", &["snap.sst"])];

    let result = reconciler.reconcile(&manifests, &[], &stores, None);

    assert!(result.is_accepted());
    let plan = result.plan().unwrap();
    assert_eq!(plan.action_count(), 0); // No actions needed
}

#[test]
fn test_consecutive_rejections() {
    let mut reconciler = Reconciler::new();

    // Empty manifest - will be rejected
    let manifests: Vec<KeyspaceManifest> = vec![];

    let stores = empty_stores();

    assert_eq!(reconciler.consecutive_rejections(), 0);

    reconciler.reconcile(&manifests, &[], &stores, None);
    assert_eq!(reconciler.consecutive_rejections(), 1);

    reconciler.reconcile(&manifests, &[], &stores, None);
    assert_eq!(reconciler.consecutive_rejections(), 2);

    reconciler.reconcile(&manifests, &[], &stores, None);
    assert_eq!(reconciler.consecutive_rejections(), 3);

    assert!(reconciler.should_alert());

    // One accepted set ends the run of rejections.
    let manifests = vec![make_keyspace_manifest("ns1", &["snap.sst"])];
    accepted(reconciler.reconcile(&manifests, &[], &stores, None));
    assert_eq!(reconciler.consecutive_rejections(), 0);
    assert!(!reconciler.should_alert());
}

#[test]
fn test_one_invalid_manifest_among_valid_ones_holds_only_that_keyspace() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "served".to_string(),
        make_store_with_files("served", &make_versioned_files(&["old.sst"]), &tmp),
    );
    stores.insert(
        "bad".to_string(),
        make_store_with_files("bad", &make_versioned_files(&["old.sst"]), &tmp),
    );

    let bad = KeyspaceManifest {
        keyspace: "bad".to_string(),
        version: "v2".to_string(),
        remove: false,
        num_slot_groups: 1,
        slot_groups: vec![SlotGroupSpec {
            start_slot: 0,
            end_slot: 16383,
            base: vec![FileInfo::new(
                "ftp://invalid/file.sst",
                "sha256:1111111111111111111111111111111111111111111111111111111111111111",
                1024,
            )
            .unwrap()],
        }],
        stale_after_secs: None,
    };
    let manifests = vec![
        bad,
        make_keyspace_manifest_with_version("served", &["new.sst"], "v2"),
        make_keyspace_manifest("added", &["snap.sst"]),
    ];

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, None));

    assert!(matches!(
        hold_reason(&plan, "bad"),
        HoldReason::Invalid(ManifestRejection::InvalidFileReference { .. })
    ));
    assert_eq!(held_names(&plan), vec!["bad"]);
    assert!(
        action_for(&plan, "bad").is_none(),
        "an invalid manifest neither updates nor removes its keyspace"
    );
    assert!(action_for(&plan, "served").is_some_and(KeyspaceAction::is_update));
    assert!(action_for(&plan, "added").is_some_and(KeyspaceAction::is_add));
    assert_eq!(plan.action_count(), 2);
}

#[test]
fn test_unparseable_manifest_holds_its_keyspace_instead_of_removing_it() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    for keyspace in ["broken", "served"] {
        stores.insert(
            keyspace.to_string(),
            make_store_with_files(keyspace, &make_versioned_files(&["old.sst"]), &tmp),
        );
    }
    let manifests = vec![make_keyspace_manifest_with_version(
        "served",
        &["new.sst"],
        "v2",
    )];
    let invalid = vec![InvalidManifest {
        keyspace: "broken".to_string(),
        reason: "Failed to parse manifest for 'broken': expected value".to_string(),
    }];

    let plan = accepted(reconciler.reconcile(&manifests, &invalid, &stores, None));

    assert_eq!(
        hold_reason(&plan, "broken"),
        &HoldReason::Invalid(ManifestRejection::InvalidFormat(
            "Failed to parse manifest for 'broken': expected value".to_string()
        ))
    );
    assert!(
        action_for(&plan, "broken").is_none(),
        "an unparseable manifest is not a missing one"
    );
    assert!(action_for(&plan, "served").is_some_and(KeyspaceAction::is_update));
}

#[test]
fn test_set_of_only_unparseable_manifests_is_not_rejected_as_empty() {
    let mut reconciler = Reconciler::new();
    let invalid = vec![InvalidManifest {
        keyspace: "broken".to_string(),
        reason: "bad".to_string(),
    }];

    let plan = accepted(reconciler.reconcile(&[], &invalid, &empty_stores(), None));
    assert_eq!(held_names(&plan), vec!["broken"]);
    assert_eq!(reconciler.consecutive_rejections(), 0);
}

#[test]
fn test_duplicate_keyspace_name_is_held_and_keeps_its_current_version() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "dup".to_string(),
        make_store_with_files("dup", &make_versioned_files(&["a.sst"]), &tmp),
    );
    stores.insert(
        "other".to_string(),
        make_store_with_files("other", &make_versioned_files(&["a.sst"]), &tmp),
    );

    let manifests = vec![
        make_keyspace_manifest_with_version("dup", &["b.sst"], "v2"),
        make_keyspace_manifest_with_version("dup", &["c.sst"], "v3"),
        make_keyspace_manifest_with_version("other", &["b.sst"], "v2"),
    ];

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, None));

    assert_eq!(
        hold_reason(&plan, "dup"),
        &HoldReason::Invalid(ManifestRejection::DuplicateKeyspaceName {
            keyspace: "dup".to_string()
        })
    );
    assert_eq!(held_names(&plan), vec!["dup"], "the name is held once");
    assert!(
        action_for(&plan, "dup").is_none(),
        "a duplicated name is neither updated nor removed"
    );
    assert!(action_for(&plan, "other").is_some_and(KeyspaceAction::is_update));
}

#[test]
fn test_reconcile_slot_group_count_mismatch_holds_that_keyspace() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        expected_slot_group_count: Some(1),
        ..ReconcilerConfig::default()
    });

    let manifests = vec![
        make_keyspace_manifest_with_slot_group_count("ns1", 4),
        make_keyspace_manifest("ns2", &["snap.sst"]),
    ];

    let stores = empty_stores();
    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, None));

    assert_eq!(
        hold_reason(&plan, "ns1"),
        &HoldReason::Invalid(ManifestRejection::SlotGroupCountMismatch {
            keyspace: "ns1".to_string(),
            expected_slot_groups: 1,
            actual_slot_groups: 4,
        })
    );
    assert!(action_for(&plan, "ns1").is_none());
    assert!(action_for(&plan, "ns2").is_some_and(KeyspaceAction::is_add));
}

// ========================================================================
// Storage capacity check tests
// ========================================================================

/// Create a FileInfo with a unique checksum derived from an index and a given size.
fn make_file_with_size(index: u8, size_bytes: u64) -> FileInfo {
    let hex = format!("{:0>64}", format!("{:x}", index));
    let checksum = format!("sha256:{}", hex);
    FileInfo::new(
        &format!("file:///test/file_{}.sst", index),
        &checksum,
        size_bytes,
    )
    .unwrap()
}

/// Create a manifest with files of specific sizes.
fn make_manifest_with_sizes(
    keyspace: &str,
    files: Vec<FileInfo>,
    version: &str,
) -> KeyspaceManifest {
    KeyspaceManifest {
        keyspace: keyspace.to_string(),
        version: version.to_string(),
        remove: false,
        num_slot_groups: 1,
        slot_groups: vec![SlotGroupSpec {
            start_slot: 0,
            end_slot: 16383,
            base: files,
        }],
        stale_after_secs: None,
    }
}

/// Create a store that tracks the given files as its current store contents.
fn make_store_tracking_files(
    keyspace: &str,
    files: &[&FileInfo],
    version: &str,
    tmp: &TempDir,
) -> Arc<KeyspaceStore> {
    let store = Arc::new(KeyspaceStore::new(keyspace.to_string(), tmp.path()));
    store.mark_ready();
    store.set_current_version(version.to_string());
    store.set_current_files(files);
    store
}

#[test]
fn test_storage_capacity_holds_a_change_whose_peak_exceeds_budget() {
    let mut reconciler = Reconciler::new();

    // Manifest with 500 MiB of files.
    let f1 = make_file_with_size(1, 250 * 1024 * 1024);
    let f2 = make_file_with_size(2, 250 * 1024 * 1024);
    let manifests = vec![make_manifest_with_sizes("ns1", vec![f1, f2], "v1")];

    let stores = empty_stores();
    let capacity = 400 * 1024 * 1024; // 400 MiB budget, need 500 MiB.

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(capacity)));
    assert!(!plan.has_actions());
    assert_eq!(
        hold_reason(&plan, "ns1"),
        &HoldReason::OverBudget {
            required_bytes: 500 * 1024 * 1024,
            available_bytes: capacity,
        }
    );
}

#[test]
fn test_storage_capacity_accepts_an_exact_fit() {
    let size = 100 * 1024 * 1024;
    let manifests = vec![make_manifest_with_sizes(
        "ns1",
        vec![make_file_with_size(1, size)],
        "v1",
    )];

    let plan = accepted(Reconciler::new().reconcile(&manifests, &[], &empty_stores(), Some(size)));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(action_for(&plan, "ns1").is_some_and(KeyspaceAction::is_add));

    // One byte less no longer fits.
    let plan =
        accepted(Reconciler::new().reconcile(&manifests, &[], &empty_stores(), Some(size - 1)));
    assert!(!plan.has_actions());
    assert_eq!(held_names(&plan), vec!["ns1"]);
}

#[test]
fn test_storage_capacity_deduplicates_across_keyspaces() {
    let mut reconciler = Reconciler::new();

    // Two keyspaces sharing the same file (same checksum).
    let shared = make_file_with_size(1, 500 * 1024 * 1024);
    let manifests = vec![
        make_manifest_with_sizes("ns1", vec![shared.clone()], "v1"),
        make_manifest_with_sizes("ns2", vec![shared], "v1"),
    ];

    let stores = empty_stores();

    // Budget just above a single copy: double-counting would hold ns2 back (1
    // GiB needed), but dedup makes the real footprint 500 MiB — fits in 700 MiB.
    let capacity = 700 * 1024 * 1024;

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(capacity)));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert_eq!(plan.action_count(), 2);
    for keyspace in ["ns1", "ns2"] {
        assert!(action_for(&plan, keyspace).is_some_and(KeyspaceAction::is_add));
    }
}

#[test]
fn test_storage_capacity_counts_current_plus_new() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();

    // Store currently holds file_1 (300 MiB).
    let f1 = make_file_with_size(1, 300 * 1024 * 1024);
    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_tracking_files("ns1", &[&f1], "v1", &tmp),
    );

    // New manifest keeps file_1 and adds file_2 (200 MiB).
    let f2 = make_file_with_size(2, 200 * 1024 * 1024);
    let manifests = vec![make_manifest_with_sizes("ns1", vec![f1, f2], "v2")];

    // Peak footprint = 500 MiB (300 current + 200 new).
    // 450 MiB budget is not enough for the peak even though the delta fits.
    let capacity = 450 * 1024 * 1024;
    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(capacity)));
    assert!(!plan.has_actions());
    assert_eq!(
        hold_reason(&plan, "ns1"),
        // The peak footprint (500 MiB), not the delta, against the budget.
        &HoldReason::OverBudget {
            required_bytes: 500 * 1024 * 1024,
            available_bytes: capacity,
        }
    );

    // 600 MiB budget fits the peak.
    let capacity = 600 * 1024 * 1024;
    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(capacity)));
    assert!(plan.held.is_empty());
    assert!(action_for(&plan, "ns1").is_some_and(KeyspaceAction::is_update));
}

#[test]
fn test_over_budget_applies_the_part_that_fits() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();
    let mib = 1024 * 1024;

    let served_old = make_file_with_size(1, 200 * mib);
    let mut stores = HashMap::new();
    stores.insert(
        "zz_served".to_string(),
        make_store_tracking_files("zz_served", &[&served_old], "v1", &tmp),
    );

    let manifests = vec![
        make_manifest_with_sizes("aa_new", vec![make_file_with_size(3, 400 * mib)], "v1"),
        make_manifest_with_sizes("bb_new", vec![make_file_with_size(4, 50 * mib)], "v1"),
        make_manifest_with_sizes(
            "zz_served",
            vec![served_old.clone(), make_file_with_size(2, 400 * mib)],
            "v2",
        ),
    ];

    let capacity = 700 * mib;
    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(capacity)));

    let order: Vec<&str> = plan.actions.iter().map(KeyspaceAction::keyspace).collect();
    assert_eq!(
        order,
        vec!["zz_served", "bb_new"],
        "updates to served keyspaces are admitted before new keyspaces"
    );
    assert!(plan.actions[0].is_update());
    assert!(plan.actions[1].is_add());
    assert_eq!(held_names(&plan), vec!["aa_new"]);
    assert_eq!(
        hold_reason(&plan, "aa_new"),
        &HoldReason::OverBudget {
            required_bytes: 1000 * mib,
            available_bytes: capacity,
        }
    );
}

#[test]
fn test_a_change_adding_no_files_fits_while_usage_is_over_budget() {
    let mut reconciler = Reconciler::new();
    let tmp = TempDir::new().unwrap();
    let mib = 1024 * 1024;

    let kept = make_file_with_size(1, 300 * mib);
    let dropped = make_file_with_size(2, 300 * mib);
    let mut stores = HashMap::new();
    stores.insert(
        "shrinks".to_string(),
        make_store_tracking_files("shrinks", &[&kept, &dropped], "v1", &tmp),
    );
    stores.insert(
        "empties".to_string(),
        make_store_tracking_files("empties", &[&make_file_with_size(3, 300 * mib)], "v1", &tmp),
    );
    let manifests = vec![
        make_manifest_with_sizes("empties", vec![], "v2"),
        make_manifest_with_sizes("shrinks", vec![kept], "v2"),
    ];

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, Some(500 * mib)));

    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(action_for(&plan, "empties").is_some_and(KeyspaceAction::is_update));
    assert!(action_for(&plan, "shrinks").is_some_and(KeyspaceAction::is_update));
}

#[test]
fn test_a_deferred_load_reserves_no_budget() {
    let mut reconciler = Reconciler::new();
    let mib = 1024 * 1024;
    let manifests = vec![
        make_manifest_with_sizes("aa_broken", vec![make_file_with_size(1, 400 * mib)], "v1"),
        make_manifest_with_sizes("bb_healthy", vec![make_file_with_size(2, 400 * mib)], "v1"),
    ];
    let hold = HoldReason::FailedToLoad {
        attempts: 2,
        error: "missing file".to_string(),
    };
    reconciler.defer_loads(HashMap::from([(
        "aa_broken".to_string(),
        DeferredLoad {
            version: "v1".to_string(),
            hold: hold.clone(),
        },
    )]));

    let plan = accepted(reconciler.reconcile(&manifests, &[], &empty_stores(), Some(500 * mib)));

    let runnable: Vec<&str> = plan.actions.iter().map(KeyspaceAction::keyspace).collect();
    assert_eq!(runnable, vec!["bb_healthy"]);
    assert_eq!(hold_reason(&plan, "aa_broken"), &hold);

    reconciler.defer_loads(HashMap::new());
    let plan = accepted(reconciler.reconcile(&manifests, &[], &empty_stores(), Some(500 * mib)));
    let runnable: Vec<&str> = plan.actions.iter().map(KeyspaceAction::keyspace).collect();
    assert_eq!(runnable, vec!["aa_broken"], "a due retry is admitted again");
}

#[test]
fn test_a_deferred_load_does_not_hold_a_new_version() {
    let mut reconciler = Reconciler::new();
    let manifests = vec![make_keyspace_manifest_with_version("ks", &["a.sst"], "v2")];
    reconciler.defer_loads(HashMap::from([(
        "ks".to_string(),
        DeferredLoad {
            version: "v1".to_string(),
            hold: HoldReason::FailedToLoad {
                attempts: 1,
                error: String::new(),
            },
        },
    )]));

    let plan = accepted(reconciler.reconcile(&manifests, &[], &empty_stores(), None));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(action_for(&plan, "ks").is_some_and(KeyspaceAction::is_add));
}

#[test]
fn test_storage_capacity_disabled_when_none() {
    let mut reconciler = Reconciler::new();

    // Manifest with huge files.
    let f1 = make_file_with_size(1, u64::MAX / 2);
    let manifests = vec![make_manifest_with_sizes("ns1", vec![f1], "v1")];

    let stores = empty_stores();

    // None = no budget configured; should accept regardless of size.
    let result = reconciler.reconcile(&manifests, &[], &stores, None);
    assert!(result.is_accepted());
}

// ========================================================================
// local_shard_id filtering tests
// ========================================================================

#[test]
fn test_local_shard_id_filters_to_matching_shard() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        local_shard_id: Some(1),
        shard_count: Some(3),
        ..ReconcilerConfig::default()
    });

    let manifests = vec![make_keyspace_manifest_with_slot_group_count("ns1", 4)];
    let stores = empty_stores();

    let result = reconciler.reconcile(&manifests, &[], &stores, None);
    assert!(result.is_accepted());

    let plan = result.plan().unwrap();
    assert_eq!(plan.action_count(), 1);
    match &plan.actions[0] {
        KeyspaceAction::Add { files, .. } => {
            // Shard 1 owns whichever of the 4 groups the canonical Maglev
            // assignment maps to it (same function the routing path uses).
            // all_files() preserves ascending canonical order.
            let assignments = crate::manifest::slot_group_assignments(3, 4);
            let expected: Vec<usize> = (0..4).filter(|&g| assignments[g] == 1).collect();
            assert!(
                !expected.is_empty(),
                "shard 1 should own at least one group"
            );
            let base = files.all_files();
            assert_eq!(base.len(), expected.len());
            for (file, group) in base.iter().zip(&expected) {
                let name = format!("group{group}_snap.sst");
                assert!(
                    file.url().as_str().contains(&name),
                    "expected {name}, got {}",
                    file.url().as_str()
                );
            }
        }
        other => panic!("Expected Add, got {:?}", other),
    }
}

#[test]
fn test_local_shard_id_none_loads_all_shards() {
    let mut reconciler = Reconciler::new(); // local_shard_id = None

    let manifests = vec![make_keyspace_manifest_with_slot_group_count("ns1", 4)];
    let stores = empty_stores();

    let result = reconciler.reconcile(&manifests, &[], &stores, None);
    assert!(result.is_accepted());

    let plan = result.plan().unwrap();
    assert_eq!(plan.action_count(), 1);
    match &plan.actions[0] {
        KeyspaceAction::Add { files, .. } => {
            // Should have all 4 slot-group files.
            assert_eq!(files.all_files().len(), 4);
        }
        other => panic!("Expected Add, got {:?}", other),
    }
}

#[test]
#[should_panic(expected = "shard_id (99) must be < shard_count (3)")]
fn test_local_shard_id_out_of_range_panics() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        local_shard_id: Some(99), // does not exist in manifest
        shard_count: Some(3),
        ..ReconcilerConfig::default()
    });

    let manifests = vec![make_keyspace_manifest_with_slot_group_count("ns1", 4)];
    let stores = empty_stores();

    let result = reconciler.reconcile(&manifests, &[], &stores, None);
    let _ = result;
}

// ========================================================================
// Removal grace tests
//
// Spec: docs/specs/coordinator.md, "Removal Grace"
// ========================================================================

fn mark_recently_queried(store: &Arc<KeyspaceStore>) {
    store.mark_queried();
    assert!(store.flush_query_flag());
}

fn grace() -> Duration {
    ReconcilerConfig::default().removal_grace
}

fn bulk_grace() -> Duration {
    ReconcilerConfig::default().removal_bulk_grace
}

/// Default bulk limit, but counted as a share of every keyspace, so a test
/// set of a few keyspaces can lose one without tripping it.
fn small_set_reconciler() -> Reconciler {
    Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    })
}

fn stores_named(names: &[&str], tmp: &TempDir) -> HashMap<String, Arc<KeyspaceStore>> {
    names
        .iter()
        .map(|name| {
            (
                name.to_string(),
                make_store_with_files(name, &make_versioned_files(&["snap.sst"]), tmp),
            )
        })
        .collect()
}

fn is_remove(plan: &ReconciliationPlan, keyspace: &str) -> bool {
    matches!(
        action_for(plan, keyspace),
        Some(KeyspaceAction::Remove { .. })
    )
}

#[test]
fn test_missing_manifest_is_held_then_removed_after_the_grace() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_with_files("ns1", &make_versioned_files(&["snap.sst"]), &tmp),
    );
    let manifests = vec![make_keyspace_manifest("ns2", &["snap.sst"])];

    let t0 = Instant::now();
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0));
    assert_eq!(hold_reason(&plan, "ns1"), &HoldReason::PendingRemoval);
    assert!(action_for(&plan, "ns1").is_none());

    let almost = t0 + grace() - Duration::from_secs(1);
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, almost));
    assert_eq!(hold_reason(&plan, "ns1"), &HoldReason::PendingRemoval);

    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0 + grace()));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(is_remove(&plan, "ns1"));
}

#[test]
fn test_reads_do_not_delay_removal() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();

    let files = make_versioned_files(&["snap.sst"]);
    let read = make_store_with_files("read", &files, &tmp);
    mark_recently_queried(&read);
    let mut stores = HashMap::new();
    stores.insert("read".to_string(), read);
    stores.insert(
        "unread".to_string(),
        make_store_with_files("unread", &files, &tmp),
    );
    let manifests = vec![make_keyspace_manifest("keep", &["snap.sst"])];

    let t0 = Instant::now();
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0));
    assert_eq!(held_names(&plan), vec!["read", "unread"]);

    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0 + grace()));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(is_remove(&plan, "read"));
    assert!(is_remove(&plan, "unread"));
}

#[test]
fn test_zero_grace_removes_immediately() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_grace: Duration::ZERO,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();

    let hot = make_store_with_files("hot", &make_versioned_files(&["snap.sst"]), &tmp);
    mark_recently_queried(&hot);
    let mut stores = HashMap::new();
    stores.insert("hot".to_string(), hot);
    let manifests = vec![make_keyspace_manifest("other", &["snap.sst"])];

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, None));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(is_remove(&plan, "hot"));
}

#[test]
fn test_pending_removal_is_not_a_set_rejection() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "ns1".to_string(),
        make_store_with_files("ns1", &make_versioned_files(&["snap.sst"]), &tmp),
    );
    let manifests = vec![make_keyspace_manifest("ns2", &["snap.sst"])];

    reconciler.reconcile(&manifests, &[], &stores, None);
    reconciler.reconcile(&manifests, &[], &stores, None);
    assert_eq!(reconciler.consecutive_rejections(), 0);
    assert!(!reconciler.should_alert());
}

#[test]
fn test_pending_removal_next_to_an_update_that_still_applies() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "gone".to_string(),
        make_store_with_files("gone", &make_versioned_files(&["snap.sst"]), &tmp),
    );
    stores.insert(
        "served".to_string(),
        make_store_with_files(
            "served",
            &make_versioned_files_with_version(&["old.sst"], "v1"),
            &tmp,
        ),
    );
    let manifests = vec![make_keyspace_manifest_with_version(
        "served",
        &["new.sst"],
        "v2",
    )];

    let plan = accepted(reconciler.reconcile(&manifests, &[], &stores, None));

    assert_eq!(hold_reason(&plan, "gone"), &HoldReason::PendingRemoval);
    assert!(action_for(&plan, "gone").is_none());
    assert!(action_for(&plan, "served").is_some_and(KeyspaceAction::is_update));
    assert_eq!(plan.action_count(), 1);
}

#[test]
fn test_grace_restarts_when_the_manifest_comes_back() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();

    let mut stores = HashMap::new();
    stores.insert(
        "flaky".to_string(),
        make_store_with_files("flaky", &make_versioned_files(&["snap.sst"]), &tmp),
    );
    let without = vec![make_keyspace_manifest("other", &["snap.sst"])];
    let with = vec![
        make_keyspace_manifest("flaky", &["snap.sst"]),
        make_keyspace_manifest("other", &["snap.sst"]),
    ];

    let t0 = Instant::now();
    accepted(reconciler.reconcile_at(&without, &[], &stores, None, t0));
    let back = t0 + grace() - Duration::from_secs(10);
    let plan = accepted(reconciler.reconcile_at(&with, &[], &stores, None, back));
    assert!(plan.held.is_empty());

    let gone_again = back + Duration::from_secs(1);
    accepted(reconciler.reconcile_at(&without, &[], &stores, None, gone_again));
    let plan = accepted(reconciler.reconcile_at(
        &without,
        &[],
        &stores,
        None,
        gone_again + grace() - Duration::from_secs(1),
    ));
    assert_eq!(hold_reason(&plan, "flaky"), &HoldReason::PendingRemoval);
}

#[test]
fn test_a_return_seen_only_by_the_poller_restarts_the_grace() {
    let mut reconciler = small_set_reconciler();
    let tmp = TempDir::new().unwrap();
    let stores = stores_named(&["flaky", "other"], &tmp);
    let without = vec![make_keyspace_manifest("other", &["snap.sst"])];

    let t0 = Instant::now();
    accepted(reconciler.reconcile_at(&without, &[], &stores, None, t0));

    // The manifest came back in a listing the loop never planned, then went
    // missing again before the next planned listing.
    let returned = t0 + grace() / 2;
    reconciler.note_last_listed(Arc::new(HashMap::from([("flaky".to_string(), returned)])));
    let gone_again = t0 + grace();
    let plan = accepted(reconciler.reconcile_at(&without, &[], &stores, None, gone_again));
    assert_eq!(
        hold_reason(&plan, "flaky"),
        &HoldReason::PendingRemoval,
        "the grace restarts at the first planned listing after the return"
    );
    assert_eq!(plan.action_count(), 0);

    let plan =
        accepted(reconciler.reconcile_at(&without, &[], &stores, None, gone_again + grace()));
    assert!(is_remove(&plan, "flaky"));
}

#[test]
fn test_bulk_removal_allowance_is_the_smaller_of_count_and_percent() {
    let reconciler = Reconciler::new();
    assert_eq!(reconciler.bulk_removal_allowance(200), 3);
    assert_eq!(reconciler.bulk_removal_allowance(40), 2);
    assert_eq!(reconciler.bulk_removal_allowance(20), 1);
    assert_eq!(reconciler.bulk_removal_allowance(19), 0);
}

#[test]
fn test_more_missing_than_the_bulk_limit_waits_the_bulk_grace() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_keyspaces: 1,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();
    let stores = stores_named(&["a", "b", "keep"], &tmp);
    let manifests = vec![make_keyspace_manifest("keep", &["snap.sst"])];
    let bulk = HoldReason::PendingBulkRemoval {
        missing: 2,
        allowed: 1,
    };

    let t0 = Instant::now();
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0));
    assert_eq!(hold_reason(&plan, "a"), &bulk);
    assert_eq!(hold_reason(&plan, "b"), &bulk);

    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0 + grace()));
    assert_eq!(held_names(&plan), vec!["a", "b"]);
    assert_eq!(plan.action_count(), 0);

    let almost = t0 + bulk_grace() - Duration::from_secs(1);
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, almost));
    assert_eq!(held_names(&plan), vec!["a", "b"]);

    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0 + bulk_grace()));
    assert!(plan.held.is_empty(), "held: {:?}", plan.held);
    assert!(is_remove(&plan, "a"));
    assert!(is_remove(&plan, "b"));
}

#[test]
fn test_missing_within_the_bulk_limit_uses_the_normal_grace() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_keyspaces: 1,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();
    let stores = stores_named(&["a", "keep"], &tmp);
    let manifests = vec![make_keyspace_manifest("keep", &["snap.sst"])];

    let t0 = Instant::now();
    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0));
    assert_eq!(hold_reason(&plan, "a"), &HoldReason::PendingRemoval);

    let plan = accepted(reconciler.reconcile_at(&manifests, &[], &stores, None, t0 + grace()));
    assert!(is_remove(&plan, "a"));
}

#[test]
fn test_a_bulk_disappearance_keeps_the_bulk_grace_after_some_are_removed() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_keyspaces: 1,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();
    let mut stores = stores_named(&["a", "b", "keep"], &tmp);
    let without_a = vec![
        make_keyspace_manifest("b", &["snap.sst"]),
        make_keyspace_manifest("keep", &["snap.sst"]),
    ];
    let without_both = vec![make_keyspace_manifest("keep", &["snap.sst"])];
    let bulk = HoldReason::PendingBulkRemoval {
        missing: 2,
        allowed: 1,
    };

    let t0 = Instant::now();
    accepted(reconciler.reconcile_at(&without_a, &[], &stores, None, t0));
    let b_gone = t0 + Duration::from_secs(4 * 60);
    let plan = accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, b_gone));
    assert_eq!(hold_reason(&plan, "a"), &bulk);
    assert_eq!(hold_reason(&plan, "b"), &bulk);

    let plan =
        accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, t0 + bulk_grace()));
    assert!(is_remove(&plan, "a"));
    assert_eq!(hold_reason(&plan, "b"), &bulk);
    stores.remove("a");

    let plan = accepted(reconciler.reconcile_at(
        &without_both,
        &[],
        &stores,
        None,
        b_gone + bulk_grace() - Duration::from_secs(1),
    ));
    assert_eq!(
        hold_reason(&plan, "b"),
        &bulk,
        "b keeps the bulk grace once a is removed"
    );
    assert_eq!(plan.action_count(), 0);

    let plan =
        accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, b_gone + bulk_grace()));
    assert!(is_remove(&plan, "b"));
}

#[test]
fn test_a_returning_manifest_clears_the_bulk_grace() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_keyspaces: 1,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();
    let stores = stores_named(&["a", "b", "keep"], &tmp);
    let all = vec![
        make_keyspace_manifest("a", &["snap.sst"]),
        make_keyspace_manifest("b", &["snap.sst"]),
        make_keyspace_manifest("keep", &["snap.sst"]),
    ];
    let without_both = vec![make_keyspace_manifest("keep", &["snap.sst"])];
    let without_a = vec![
        make_keyspace_manifest("b", &["snap.sst"]),
        make_keyspace_manifest("keep", &["snap.sst"]),
    ];

    let t0 = Instant::now();
    accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, t0));
    accepted(reconciler.reconcile_at(&all, &[], &stores, None, t0 + Duration::from_secs(1)));

    let a_gone = t0 + Duration::from_secs(2);
    let plan = accepted(reconciler.reconcile_at(&without_a, &[], &stores, None, a_gone));
    assert_eq!(hold_reason(&plan, "a"), &HoldReason::PendingRemoval);
    let plan = accepted(reconciler.reconcile_at(&without_a, &[], &stores, None, a_gone + grace()));
    assert!(is_remove(&plan, "a"));
}

#[test]
fn test_a_further_disappearance_moves_pending_removals_to_the_bulk_grace() {
    let mut reconciler = Reconciler::with_config(ReconcilerConfig {
        removal_bulk_max_keyspaces: 1,
        removal_bulk_max_percent: 100,
        ..ReconcilerConfig::default()
    });
    let tmp = TempDir::new().unwrap();
    let stores = stores_named(&["a", "b", "keep"], &tmp);
    let without_a = vec![
        make_keyspace_manifest("b", &["snap.sst"]),
        make_keyspace_manifest("keep", &["snap.sst"]),
    ];
    let without_both = vec![make_keyspace_manifest("keep", &["snap.sst"])];

    let t0 = Instant::now();
    let plan = accepted(reconciler.reconcile_at(&without_a, &[], &stores, None, t0));
    assert_eq!(hold_reason(&plan, "a"), &HoldReason::PendingRemoval);

    let later = t0 + grace() - Duration::from_secs(1);
    accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, later));
    let plan = accepted(reconciler.reconcile_at(&without_both, &[], &stores, None, t0 + grace()));
    assert_eq!(held_names(&plan), vec!["a", "b"]);
    assert_eq!(plan.action_count(), 0);
}

#[test]
fn test_an_empty_keyspace_name_is_held() {
    let mut reconciler = Reconciler::new();
    let manifests = vec![
        make_keyspace_manifest("", &["a.sst"]),
        make_keyspace_manifest("ok", &["b.sst"]),
    ];
    let plan = accepted(reconciler.reconcile(&manifests, &[], &empty_stores(), None));
    assert_eq!(
        hold_reason(&plan, ""),
        &HoldReason::Invalid(ManifestRejection::InvalidFormat(
            "keyspace name cannot be empty".to_string()
        ))
    );
    assert_eq!(plan.action_count(), 1);
    assert!(action_for(&plan, "ok").is_some());
}
