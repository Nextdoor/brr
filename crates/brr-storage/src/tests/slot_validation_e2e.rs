//! End-to-end tests for open-time slot-routing validation.
//!
//! These exercise `KeyspaceStore::update` with multi-slot-group manifests
//! and confirm: (1) correctly-routed SSTs publish; (2) misrouted SSTs are
//! rejected and the previous version keeps serving; (3) recovery after a
//! rejected update works.

use brr_protocol::compute_slot;
use brr_testutil::sst::create_sst_file;
use sha2::Digest;
use std::path::Path;
use tempfile::TempDir;

use crate::keyspace_store::{DownloadMode, KeyspaceLifecycleState, KeyspaceStore, UpdateError};
use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet, VersionedSlotGroup};

const KEYSPACE: &str = "vk";

/// Find storage_keys whose `compute_slot(keyspace + ":" + key)` falls inside
/// `[start, end]`. Searches a deterministic sequence and returns the first
/// `count` that match.
fn keys_in_slot_range(keyspace: &str, start: u16, end: u16, count: usize) -> Vec<String> {
    let mut found = Vec::with_capacity(count);
    for i in 0u32..2_000_000 {
        let key = format!("k{i:08}");
        let mut buf = Vec::with_capacity(keyspace.len() + 1 + key.len());
        buf.extend_from_slice(keyspace.as_bytes());
        buf.push(b':');
        buf.extend_from_slice(key.as_bytes());
        let slot = compute_slot(&buf);
        if slot >= start && slot <= end {
            found.push(key);
            if found.len() == count {
                return found;
            }
        }
    }
    panic!("could not find {count} keys in [{start}, {end}] for keyspace {keyspace}");
}

fn build_sst_with_keys(output_dir: &Path, file_prefix: &str, keys: &[String]) -> FileInfo {
    std::fs::create_dir_all(output_dir).unwrap();
    let sst_path = output_dir.join(format!("{file_prefix}.sst"));

    let mut sorted: Vec<String> = keys.to_vec();
    sorted.sort();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = sorted
        .into_iter()
        .map(|k| {
            let value = vec![0u8; 16];
            (k.into_bytes(), value)
        })
        .collect();

    let sst = create_sst_file(&sst_path, entries).unwrap();
    let bytes = std::fs::read(&sst).unwrap();
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&bytes));
    let abs = std::fs::canonicalize(&sst).unwrap();
    let url = format!("file://{}", abs.display());
    FileInfo::with_digest(&url, checksum, bytes.len() as u64).unwrap()
}

fn two_group_canonical_ranges() -> Vec<(u16, u16)> {
    vec![(0, 8191), (8192, 16383)]
}

#[tokio::test]
async fn slot_validation_passes_when_keys_route_correctly() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    let g0_keys = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
    let g1_keys = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);

    let g0_fi = build_sst_with_keys(&src.path().join("g0"), "g0", &g0_keys);
    let g1_fi = build_sst_with_keys(&src.path().join("g1"), "g1", &g1_keys);

    let fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_fi]),
        ],
    );

    store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect("update should succeed");
    assert_eq!(store.current_version(), Some("v1".to_string()));
    assert_eq!(store.update_state().consecutive_failures, 0);
}

#[tokio::test]
async fn slot_validation_rejects_misrouted_sst() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    // Pull eight keys from the [0, 8191] range and split them into two
    // disjoint sets so the manifest has two distinct files: one routed
    // correctly and one whose keys hash outside the slot group it is
    // listed under.
    let mut g0_pool = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 8);
    let misrouted_keys = g0_pool.split_off(4);
    let g0_keys = g0_pool;

    let g0_fi = build_sst_with_keys(&src.path().join("g0"), "g0", &g0_keys);
    let misrouted_fi = build_sst_with_keys(&src.path().join("g1"), "misrouted", &misrouted_keys);

    let fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
            // SlotGroup 1 declares (8192, 16383) but its file contains keys
            // that hash into [0, 8191]. Validation must reject this.
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![misrouted_fi]),
        ],
    );

    let err = store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect_err("update should be rejected");
    let UpdateError::SlotRouting(report) = err else {
        panic!("expected SlotRouting variant");
    };
    assert!(
        !report.mismatches().is_empty(),
        "report must carry at least one mismatch",
    );
    assert!(
        report.mismatches().iter().all(|m| m.group_idx() == 1
            && m.start_slot() == ranges[1].0
            && m.end_slot() == ranges[1].1),
        "every mismatch must reference the misrouted group 1",
    );
    assert_eq!(
        store.current_version(),
        None,
        "no version should be published"
    );
    assert_eq!(store.update_state().consecutive_failures, 1);
}

/// Every key of a keyspace whose name has a hash tag routes to the tag's slot,
/// so validation must hash the name as written, not its encoded form.
#[tokio::test]
async fn slot_validation_uses_the_hash_tag_in_the_keyspace_name() {
    const TAGGED: &str = "app{tag}";

    let ranges = two_group_canonical_ranges();
    let owner = usize::from(compute_slot(b"tag") > ranges[0].1);
    let keys: Vec<String> = (0..16).map(|i| format!("k{i:08}")).collect();
    let src = TempDir::new().unwrap();
    let file = build_sst_with_keys(src.path(), "tagged", &keys);
    let update_with_file_in = |group: usize| {
        let groups = ranges
            .iter()
            .enumerate()
            .map(|(idx, (start, end))| {
                let files = if idx == group {
                    vec![file.clone()]
                } else {
                    vec![]
                };
                VersionedSlotGroup::new(*start, *end, files)
            })
            .collect();
        VersionedFileSet::with_slot_groups("v1".to_string(), 2, groups)
    };

    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new(TAGGED.to_string(), tmp.path());
    store
        .update(&update_with_file_in(owner), DownloadMode::Startup)
        .await
        .expect("every key belongs to the tag's group");
    assert_eq!(store.current_version(), Some("v1".to_string()));

    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new(TAGGED.to_string(), tmp.path());
    let err = store
        .update(&update_with_file_in(1 - owner), DownloadMode::Startup)
        .await
        .expect_err("no key belongs to the other group");
    assert!(matches!(err, UpdateError::SlotRouting(_)), "{err:?}");
    assert_eq!(store.current_version(), None);
}

/// Sharded production replicas receive a `VersionedFileSet` whose
/// `slot_groups.len()` is smaller than `num_slot_groups` (only the slot
/// groups owned by this replica are populated). The validator must still
/// catch a misroute in those owned groups; the previous indexing scheme
/// silently skipped them on every shard except shard 0.
#[tokio::test]
async fn slot_validation_rejects_misroute_in_sharded_view() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    // Simulate a 4-group manifest where this replica owns canonical groups
    // 2 and 3 (slots 8192..=12287 and 12288..=16383). Build one correct
    // SST and one misrouted one.
    let group_2 = (8192u16, 12287u16);
    let group_3 = (12288u16, 16383u16);
    let group_2_keys = keys_in_slot_range(KEYSPACE, group_2.0, group_2.1, 4);
    // This SST lives under canonical group 3 but its keys hash into
    // group 2's range — a misroute the validator must surface.
    let misrouted_keys = keys_in_slot_range(KEYSPACE, group_2.0, group_2.1, 8);
    let misrouted_keys: Vec<String> = misrouted_keys.into_iter().skip(4).collect();

    let g2_fi = build_sst_with_keys(&src.path().join("g2"), "g2", &group_2_keys);
    let g3_misrouted_fi = build_sst_with_keys(&src.path().join("g3"), "misrouted", &misrouted_keys);

    let fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        4,
        vec![
            VersionedSlotGroup::new(group_2.0, group_2.1, vec![g2_fi]),
            VersionedSlotGroup::new(group_3.0, group_3.1, vec![g3_misrouted_fi]),
        ],
    );

    let err = store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect_err("misroute in sharded view should be caught");
    let UpdateError::SlotRouting(report) = err else {
        panic!("expected SlotRouting variant");
    };
    // The mismatch must reference canonical group_idx 3, not the
    // slice-relative index 1.
    // `SlotMismatch` lives in a private module so the closure-free
    // method-pointer form clippy suggests isn't reachable here.
    #[allow(clippy::redundant_closure_for_method_calls)]
    let canonical_indices: Vec<usize> = report.mismatches().iter().map(|m| m.group_idx()).collect();
    assert!(
        canonical_indices.iter().all(|i| *i == 3),
        "expected mismatches under canonical group 3, got {canonical_indices:?}",
    );
    assert!(
        !report.mismatches().is_empty(),
        "expected at least one mismatch"
    );
    assert_eq!(store.update_state().consecutive_failures, 1);
}

#[tokio::test]
async fn slot_validation_recovers_after_misroute() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    let g0_keys = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
    let g1_keys = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);
    let misrouted_keys = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);

    // First attempt: misrouted, must fail.
    let g0_fi_bad = build_sst_with_keys(&src.path().join("bad_g0"), "g0", &g0_keys);
    let misrouted_fi =
        build_sst_with_keys(&src.path().join("bad_g1"), "misrouted", &misrouted_keys);
    let bad_fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![misrouted_fi]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g0_fi_bad]),
        ],
    );
    let err = store
        .update(&bad_fileset, DownloadMode::Startup)
        .await
        .expect_err("misrouted update should fail");
    assert!(
        matches!(err, UpdateError::SlotRouting(_)),
        "expected SlotRouting variant on first attempt, got: {err:?}"
    );
    assert_eq!(store.update_state().consecutive_failures, 1);

    // Second attempt: routed correctly, must succeed and reset failure counter.
    let g0_fi = build_sst_with_keys(&src.path().join("good_g0"), "g0", &g0_keys);
    let g1_fi = build_sst_with_keys(&src.path().join("good_g1"), "g1", &g1_keys);
    let good_fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_fi]),
        ],
    );
    store
        .update(&good_fileset, DownloadMode::Startup)
        .await
        .expect("recovery update should succeed");
    assert_eq!(store.current_version(), Some("v1".to_string()));
    assert_eq!(store.update_state().consecutive_failures, 0);
}

/// The safety property the spec calls out: when v2 is rejected, the
/// previous v1 stays loaded and reads keep hitting v1 data. Existing
/// tests check `current_version() == None` for a first-time failure;
/// this one pins the steady-state "successful version preserved across
/// a failed update" path.
#[tokio::test]
async fn rejection_preserves_previously_published_version() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    let g0_keys = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
    let g1_keys = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);

    // Publish v1 successfully.
    let g0_v1 = build_sst_with_keys(&src.path().join("v1_g0"), "g0", &g0_keys);
    let g1_v1 = build_sst_with_keys(&src.path().join("v1_g1"), "g1", &g1_keys);
    let v1 = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_v1]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_v1]),
        ],
    );
    store
        .update(&v1, DownloadMode::Startup)
        .await
        .expect("v1 publishes");
    assert_eq!(store.current_version(), Some("v1".to_string()));

    // Pick one v1 key per group to verify reads after the v2 rejection.
    let v1_g0_probe = g0_keys[0].as_bytes().to_vec();
    let v1_g1_probe = g1_keys[0].as_bytes().to_vec();
    assert!(crate::testutil::tokio_get(&store, &v1_g0_probe)
        .await
        .unwrap()
        .is_some());
    assert!(crate::testutil::tokio_get(&store, &v1_g1_probe)
        .await
        .unwrap()
        .is_some());

    // Attempt v2 with a misrouted SST in group 1.
    let mut bad_pool = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 8);
    let bad_keys = bad_pool.split_off(4);
    let g0_v2 = build_sst_with_keys(&src.path().join("v2_g0"), "g0", &bad_pool);
    let bad_v2 = build_sst_with_keys(&src.path().join("v2_g1"), "misrouted", &bad_keys);
    let v2 = VersionedFileSet::with_slot_groups(
        "v2".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_v2]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![bad_v2]),
        ],
    );
    let err = store
        .update(&v2, DownloadMode::Startup)
        .await
        .expect_err("v2 must reject");
    assert!(
        matches!(err, UpdateError::SlotRouting(_)),
        "rejection must be slot-routing, got: {err:?}",
    );

    // v1 remains the published version and reads still resolve through it.
    assert_eq!(
        store.current_version(),
        Some("v1".to_string()),
        "v1 must still be the serving version after v2 rejection",
    );
    assert!(
        crate::testutil::tokio_get(&store, &v1_g0_probe)
            .await
            .unwrap()
            .is_some(),
        "v1 g0 keys must still be readable",
    );
    assert!(
        crate::testutil::tokio_get(&store, &v1_g1_probe)
            .await
            .unwrap()
            .is_some(),
        "v1 g1 keys must still be readable",
    );
}

/// The validator's contract is to batch mismatches across all SSTs into a
/// single `SlotValidationReport` (see the module-level doc comment). When
/// misroutes span multiple slot groups, every offending group must surface
/// in one report — not the first one only, and not one report per group.
/// Misroute SSTs in both group 0 and group 1 and assert the single report
/// contains mismatches with both `group_idx == 0` and `group_idx == 1`.
#[tokio::test]
async fn report_aggregates_mismatches_across_multiple_groups() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    // Eight keys per range, then split each pool to keep file contents
    // disjoint (deduplicated key lists would distort the mismatch count).
    let mut g0_range_pool = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 8);
    let g1_misrouted_keys = g0_range_pool.split_off(4); // hash into group 0, placed under group 1
    let mut g1_range_pool = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 8);
    let g0_misrouted_keys = g1_range_pool.split_off(4); // hash into group 1, placed under group 0

    let g0_misrouted_fi =
        build_sst_with_keys(&src.path().join("g0_bad"), "g0_bad", &g0_misrouted_keys);
    let g1_misrouted_fi =
        build_sst_with_keys(&src.path().join("g1_bad"), "g1_bad", &g1_misrouted_keys);

    let fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_misrouted_fi]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_misrouted_fi]),
        ],
    );

    let err = store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect_err("misroutes in both groups must be rejected");
    let UpdateError::SlotRouting(report) = err else {
        panic!("expected SlotRouting variant, got: {err:?}");
    };

    // See note above on the canonical_indices collect: `SlotMismatch`
    // is private so we can't hand clippy a fn-pointer here.
    #[allow(clippy::redundant_closure_for_method_calls)]
    let group_indices: std::collections::BTreeSet<usize> =
        report.mismatches().iter().map(|m| m.group_idx()).collect();
    assert!(
        group_indices.contains(&0),
        "single report must include mismatches under group 0: {:?}",
        report.mismatches(),
    );
    assert!(
        group_indices.contains(&1),
        "single report must include mismatches under group 1: {:?}",
        report.mismatches(),
    );

    // Every mismatch's slot_range must match the range advertised by its
    // group, even though both groups are wrong — a regression that copied
    // group 0's range into every entry would still pass the group_idx
    // assertions above.
    for m in report.mismatches() {
        let (expected_start, expected_end) = ranges[m.group_idx()];
        assert_eq!(
            (m.start_slot(), m.end_slot()),
            (expected_start, expected_end),
            "mismatch {m:?} carries the wrong slot_range",
        );
    }
    assert_eq!(store.current_version(), None);
}

/// Update failures driven by `UpdateError::SlotRouting` must feed the same
/// `consecutive_failures` counter as download/verification failures and
/// transition the keyspace into `Degraded` after the default threshold of
/// three consecutive failures. `update_flow.rs` covers this for download
/// failures; this pins the equivalent path for slot-routing rejections so
/// a regression that classified `SlotRouting` as a non-counting "soft"
/// failure would be caught.
#[tokio::test]
async fn consecutive_slot_routing_failures_trigger_degraded_state() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());

    let ranges = two_group_canonical_ranges();
    let g0_keys = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
    let mut bad_pool = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 8);
    let misrouted_keys = bad_pool.split_off(4);

    // Build the file artifacts once; reuse the same fileset across attempts.
    let g0_fi = build_sst_with_keys(&src.path().join("g0"), "g0", &g0_keys);
    let misrouted_fi =
        build_sst_with_keys(&src.path().join("g1_bad"), "misrouted", &misrouted_keys);

    let make_bad_fileset = || {
        VersionedFileSet::with_slot_groups(
            "v_bad".to_string(),
            2,
            vec![
                VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi.clone()]),
                VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![misrouted_fi.clone()]),
            ],
        )
    };

    // Failure 1: still Ready, counter = 1.
    let err = store
        .update(&make_bad_fileset(), DownloadMode::Startup)
        .await;
    assert!(matches!(err, Err(UpdateError::SlotRouting(_))));
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.update_state().consecutive_failures, 1);

    // Failure 2: still Ready, counter = 2.
    let err = store
        .update(&make_bad_fileset(), DownloadMode::Startup)
        .await;
    assert!(matches!(err, Err(UpdateError::SlotRouting(_))));
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.update_state().consecutive_failures, 2);

    // Failure 3: transitions to Degraded (DEFAULT_DEGRADED_THRESHOLD == 3).
    let err = store
        .update(&make_bad_fileset(), DownloadMode::Startup)
        .await;
    assert!(matches!(err, Err(UpdateError::SlotRouting(_))));
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Degraded);
    assert_eq!(store.update_state().consecutive_failures, 3);

    // A subsequent correctly-routed update returns the keyspace to Ready
    // and zeroes the failure counter.
    let g1_keys = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);
    let g0_good_fi = build_sst_with_keys(&src.path().join("good_g0"), "g0", &g0_keys);
    let g1_good_fi = build_sst_with_keys(&src.path().join("good_g1"), "g1", &g1_keys);
    let good_fileset = VersionedFileSet::with_slot_groups(
        "v_good".to_string(),
        2,
        vec![
            VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_good_fi]),
            VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_good_fi]),
        ],
    );
    store
        .update(&good_fileset, DownloadMode::Startup)
        .await
        .expect("recovery after degraded must succeed");
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.update_state().consecutive_failures, 0);
    assert_eq!(store.current_version(), Some("v_good".to_string()));
}

/// A keyspace name containing `{...}` makes every routing key hash to the
/// same slot (the hash tag's bytes). The unit tests cover the validator
/// directly; this drives the same case through `KeyspaceStore::update` so
/// a regression that, e.g., URL-encoded the keyspace name in the storage
/// path but not in the validator would surface end to end.
#[tokio::test]
async fn slot_validation_handles_hash_tag_keyspace_name() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let keyspace = "{vk}";
    let store = KeyspaceStore::new(keyspace.to_string(), tmp.path());

    // Every key under "{vk}" hashes to the same slot — the slot of "vk".
    let pinned_slot = compute_slot(b"vk");
    let pinned_keys: Vec<String> = (0u32..4).map(|i| format!("k{i:04}")).collect();
    let fi = build_sst_with_keys(&src.path().join("g"), "g", &pinned_keys);
    let fileset = VersionedFileSet::with_slot_groups(
        "v1".to_string(),
        1,
        vec![VersionedSlotGroup::new(0, 16383, vec![fi])],
    );
    store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect("hash-tagged keyspace must validate cleanly");
    assert_eq!(store.current_version(), Some("v1".to_string()));
    // Sanity: the pinned slot is well inside [0, 16383].
    assert!(pinned_slot < 16384);
}

/// Spec contract from `docs/specs/slot-routing-validation.md#metrics`:
/// `keyspace.update.result` is incremented exactly once per attempted
/// update — `result=success, reason=""` on commit, and
/// `result=failure, reason=<class>` on `fail_update`. This drives both
/// branches through `KeyspaceStore::update` and verifies the labels.
#[test]
fn keyspace_update_result_counter_increments_per_update() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let tmp = TempDir::new().unwrap();
                let src = TempDir::new().unwrap();
                let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());
                let ranges = two_group_canonical_ranges();

                // Successful update — emits result=success.
                let g0 = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
                let g1 = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);
                let g0_fi = build_sst_with_keys(&src.path().join("ok_g0"), "g0", &g0);
                let g1_fi = build_sst_with_keys(&src.path().join("ok_g1"), "g1", &g1);
                let ok = VersionedFileSet::with_slot_groups(
                    "v1".to_string(),
                    2,
                    vec![
                        VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
                        VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_fi]),
                    ],
                );
                store
                    .update(&ok, DownloadMode::Startup)
                    .await
                    .expect("v1 publishes");

                // Misroute — emits result=failure, reason=slot_routing.
                let mut pool = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 8);
                let bad = pool.split_off(4);
                let g0_v2 = build_sst_with_keys(&src.path().join("v2_g0"), "g0", &pool);
                let bad_fi = build_sst_with_keys(&src.path().join("v2_g1"), "bad", &bad);
                let v2 = VersionedFileSet::with_slot_groups(
                    "v2".to_string(),
                    2,
                    vec![
                        VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_v2]),
                        VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![bad_fi]),
                    ],
                );
                let _ = store.update(&v2, DownloadMode::Startup).await;
            });
    });

    let mut success_count: u64 = 0;
    let mut slot_routing_failure_count: u64 = 0;
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() != "keyspace.update.result" {
            continue;
        }
        let labels: std::collections::HashMap<&str, &str> =
            key.key().labels().map(|l| (l.key(), l.value())).collect();
        let DebugValue::Counter(n) = value else {
            continue;
        };
        match (labels.get("result").copied(), labels.get("reason").copied()) {
            (Some("success"), Some("")) => success_count = success_count.max(n),
            (Some("failure"), Some("slot_routing")) => {
                slot_routing_failure_count = slot_routing_failure_count.max(n);
            }
            _ => {}
        }
    }
    assert_eq!(
        success_count, 1,
        "exactly one success increment expected from v1 commit",
    );
    assert_eq!(
        slot_routing_failure_count, 1,
        "exactly one slot_routing failure increment expected from v2 rejection",
    );
}

/// A successful update stamps `keyspace.memory_bytes{component}` for the
/// snapshot it just published, summed across both slot groups. The test
/// fixtures carry data (non-empty flat index) but no filter policy and no
/// dictionary, so `index > 0` while `bloom == 0` and `dict == 0`.
#[test]
fn keyspace_memory_bytes_gauge_set_after_update() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let tmp = TempDir::new().unwrap();
                let src = TempDir::new().unwrap();
                let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());
                let ranges = two_group_canonical_ranges();
                let g0 = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
                let g1 = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);
                let g0_fi = build_sst_with_keys(&src.path().join("m_g0"), "g0", &g0);
                let g1_fi = build_sst_with_keys(&src.path().join("m_g1"), "g1", &g1);
                let ok = VersionedFileSet::with_slot_groups(
                    "v1".to_string(),
                    2,
                    vec![
                        VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
                        VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_fi]),
                    ],
                );
                store
                    .update(&ok, DownloadMode::Startup)
                    .await
                    .expect("v1 publishes");
            });
    });

    let mut by_component: std::collections::HashMap<String, f64> = std::collections::HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() != "keyspace.memory_bytes" {
            continue;
        }
        let labels: std::collections::HashMap<&str, &str> =
            key.key().labels().map(|l| (l.key(), l.value())).collect();
        assert_eq!(labels.get("keyspace").copied(), Some(KEYSPACE));
        if let DebugValue::Gauge(v) = value {
            by_component.insert(labels["component"].to_string(), v.0);
        }
    }

    assert!(
        by_component["index"] > 0.0,
        "published snapshot has data, so the flat index pins memory: {by_component:?}"
    );
    assert_eq!(
        by_component["bloom"], 0.0,
        "test fixtures carry no filter policy"
    );
    assert_eq!(
        by_component["dict"], 0.0,
        "test fixtures carry no compression dictionary"
    );
}

/// Spec contract: `keyspace.update.phase_duration_seconds` records wall
/// time for each phase. A successful update exercises all three phases,
/// so the histogram must have at least one observation under each phase
/// label.
#[test]
fn keyspace_update_phase_duration_records_all_phases_on_success() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let tmp = TempDir::new().unwrap();
                let src = TempDir::new().unwrap();
                let store = KeyspaceStore::new(KEYSPACE.to_string(), tmp.path());
                let ranges = two_group_canonical_ranges();
                let g0 = keys_in_slot_range(KEYSPACE, ranges[0].0, ranges[0].1, 4);
                let g1 = keys_in_slot_range(KEYSPACE, ranges[1].0, ranges[1].1, 4);
                let g0_fi = build_sst_with_keys(&src.path().join("p_g0"), "g0", &g0);
                let g1_fi = build_sst_with_keys(&src.path().join("p_g1"), "g1", &g1);
                let ok = VersionedFileSet::with_slot_groups(
                    "v1".to_string(),
                    2,
                    vec![
                        VersionedSlotGroup::new(ranges[0].0, ranges[0].1, vec![g0_fi]),
                        VersionedSlotGroup::new(ranges[1].0, ranges[1].1, vec![g1_fi]),
                    ],
                );
                store
                    .update(&ok, DownloadMode::Startup)
                    .await
                    .expect("v1 publishes");
            });
    });

    let mut seen = std::collections::HashSet::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() != "keyspace.update.phase_duration_seconds" {
            continue;
        }
        let DebugValue::Histogram(samples) = value else {
            continue;
        };
        if samples.is_empty() {
            continue;
        }
        if let Some(phase) = key
            .key()
            .labels()
            .find(|l| l.key() == "phase")
            .map(|l| l.value().to_string())
        {
            seen.insert(phase);
        }
    }
    for phase in ["downloading", "ingesting", "cleanup"] {
        assert!(
            seen.contains(phase),
            "phase_duration_seconds must record on the {phase} phase; got {seen:?}",
        );
    }
}
