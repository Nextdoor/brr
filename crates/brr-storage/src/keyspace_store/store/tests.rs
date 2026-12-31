use super::*;
use tempfile::TempDir;

fn create_test_store() -> (KeyspaceStore, TempDir) {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());
    store.mark_ready();
    (store, tmp)
}

#[test]
fn test_new_store() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    assert_eq!(store.keyspace(), "test_ns");
    assert_eq!(
        store.lifecycle_state(),
        KeyspaceLifecycleState::Initializing
    );
    assert_eq!(store.update_phase(), UpdatePhase::Idle);
    assert!(store.last_query_time().is_none());
    assert!(!store.has_storage());
}

#[test]
fn test_store_mark_ready() {
    let (store, _tmp) = create_test_store();

    assert_eq!(store.keyspace(), "test_ns");
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
}

#[test]
fn test_update_lifecycle() {
    let (store, _tmp) = create_test_store();

    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.update_phase(), UpdatePhase::Idle);

    // Begin update
    store.begin_update();
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Updating);
    assert_eq!(store.update_phase(), UpdatePhase::Downloading);

    // Advance through phases
    store.advance_phase(UpdatePhase::Verifying);
    assert_eq!(store.update_phase(), UpdatePhase::Verifying);

    store.advance_phase(UpdatePhase::Ingesting);
    assert_eq!(store.update_phase(), UpdatePhase::Ingesting);

    store.advance_phase(UpdatePhase::Cleanup);
    assert_eq!(store.update_phase(), UpdatePhase::Cleanup);

    // Complete
    store.complete_update();
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.update_phase(), UpdatePhase::Idle);
    let stamp = store.update_state().last_update_success;
    assert!(stamp.is_some());
    assert_eq!(store.last_update_success(), stamp);
}

#[test]
fn test_failure_handling() {
    let (store, _tmp) = create_test_store();

    // First failure
    store.begin_update();
    store.fail_update(3, "test error", None);
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.consecutive_failures(), 1);

    // Second failure
    store.begin_update();
    store.fail_update(3, "test error", None);
    assert_eq!(store.consecutive_failures(), 2);

    // Third failure - degraded
    store.begin_update();
    store.fail_update(3, "test error", None);
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Degraded);
    assert_eq!(store.consecutive_failures(), 3);

    // Recovery
    store.begin_update();
    store.complete_update();
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert_eq!(store.consecutive_failures(), 0);
}

#[test]
fn test_is_ready() {
    let (store, _tmp) = create_test_store();

    // Ready state
    assert!(store.is_ready());
    assert!(!store.is_unhealthy());

    // Updating state (still ready for queries)
    store.begin_update();
    assert!(store.is_ready());

    // Error state
    store.set_error(None);
    assert!(!store.is_ready());
    assert!(store.is_unhealthy());
}

#[test]
fn test_update_lag() {
    let (store, _tmp) = create_test_store();

    // Just marked ready, lag should be very small
    let lag = store.update_lag_seconds();
    assert!(lag.is_some());
    assert!(lag.unwrap() < 2);

    let hour_ago = store.last_update_success().unwrap() - 3600;
    store.state.write().unwrap().last_update_success = Some(hour_ago);
    let lag = store.update_lag_seconds().unwrap();
    assert!((3600..3610).contains(&lag), "{lag}");
}

/// A setting that is not passed on silently keeps the store's own default, so
/// every value here differs from it.
#[test]
fn test_the_coordinator_passes_every_setting_to_its_stores() {
    let non_zero = |n| std::num::NonZeroU64::new(n).unwrap();
    let dir = TempDir::new().unwrap();
    let (untouched, _tmp) = create_test_store();
    let config = crate::StorageConfig {
        data_dir: dir.path().to_path_buf(),
        progressive_activation_steady_state: !untouched.progressive_activation,
        enable_mmap: !untouched.enable_mmap,
        direct_io: !untouched.direct_io,
        verify_checksums: !untouched.verify_checksums,
        use_bloom_filters: !untouched.use_bloom_filters,
        bloom_filters_first: !untouched.bloom_filters_first,
        download_concurrency: 101,
        download_concurrency_steady_state: 102,
        download_range_size_bytes: non_zero(103),
        download_intra_file_fanout: 104,
        download_intra_file_fanout_steady_state: Some(105),
        download_global_range_concurrency: 106,
        download_verify_concurrency: 107,
        max_user_key_size: 108,
        max_value_size: 109,
        ..Default::default()
    };
    let coordinator = crate::Coordinator::new(config);
    let [store, other] = ["a", "b"].map(|name| coordinator.create_store(name.to_string()).unwrap());

    assert_eq!(
        store.progressive_activation,
        !untouched.progressive_activation
    );
    assert_eq!(store.enable_mmap, !untouched.enable_mmap);
    assert_eq!(store.direct_io, !untouched.direct_io);
    assert_eq!(store.verify_checksums, !untouched.verify_checksums);
    assert_eq!(store.use_bloom_filters, !untouched.use_bloom_filters);
    assert_eq!(store.bloom_filters_first, !untouched.bloom_filters_first);
    let options = &store.downloader.options;
    assert_eq!(options.startup_file_concurrency, 101);
    assert_eq!(options.steady_state_file_concurrency, 102);
    assert_eq!(options.range_size_bytes, non_zero(103));
    assert_eq!(options.intra_file_fanout, 104);
    assert_eq!(options.steady_state_intra_file_fanout, Some(105));
    assert_eq!(store.downloader.range_budget.available_permits(), 106);
    assert_eq!(store.downloader.verify_budget.available_permits(), 107);
    assert_eq!(store.size_limits.max_user_key_size, 108);
    assert_eq!(store.size_limits.max_value_size, 109);

    // The budgets are shared, not copied.
    assert!(Arc::ptr_eq(
        &store.downloader.range_budget,
        &other.downloader.range_budget
    ));
    assert!(Arc::ptr_eq(
        &store.downloader.verify_budget,
        &other.downloader.verify_budget
    ));
}

#[test]
fn test_current_version_initial() {
    let (store, _tmp) = create_test_store();

    // Should be None initially
    assert!(store.current_version().is_none());
}

#[test]
fn test_current_version_after_set() {
    let (store, _tmp) = create_test_store();

    store.set_current_version("v1".to_string());
    assert_eq!(store.current_version(), Some("v1".to_string()));
}

#[tokio::test]
async fn test_snapshot_identifier_advances_on_publish() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new_with_identifier(
        KeyspaceIdentifier::new(7),
        "test_ns".to_string(),
        tmp.path(),
    );
    assert!(store.published_snapshot().is_none());

    let snapshot1 = crate::KeyspaceEngineSnapshot::open_sstdb_grouped(
        "test_ns".to_string(),
        1,
        vec![None],
        &crate::SnapshotOpenOptions {
            direct_io: false,
            verify_checksums: false,
            enable_mmap: false,
            use_bloom_filters: true,
            bloom_filters_first: false,
            size_limits: brr_sstdb::EntrySizeLimits::default(),
        },
    )
    .await
    .unwrap();
    store.publish_engine_snapshot(snapshot1);
    let published1 = store.published_snapshot().unwrap();
    assert_eq!(published1.keyspace_identifier, KeyspaceIdentifier::new(7));
    assert_eq!(
        published1.snapshot_identifier,
        SnapshotIdentifier::initial()
    );

    let snapshot2 = crate::KeyspaceEngineSnapshot::open_sstdb_grouped(
        "test_ns".to_string(),
        1,
        vec![None],
        &crate::SnapshotOpenOptions {
            direct_io: false,
            verify_checksums: false,
            enable_mmap: false,
            use_bloom_filters: true,
            bloom_filters_first: false,
            size_limits: brr_sstdb::EntrySizeLimits::default(),
        },
    )
    .await
    .unwrap();
    store.publish_engine_snapshot(snapshot2);
    let published2 = store.published_snapshot().unwrap();
    assert_eq!(published2.keyspace_identifier, KeyspaceIdentifier::new(7));
    assert_eq!(
        published2.snapshot_identifier,
        SnapshotIdentifier::initial().next()
    );
}

#[test]
fn test_staging_dir_unchanged() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    let staging_path = store.test_staging_dir();
    assert_eq!(staging_path, tmp.path().join("test_ns").join("staging"));
}

#[test]
fn test_was_queried_within() {
    let (store, _tmp) = create_test_store();

    // Not queried yet
    assert!(!store.was_queried_within(Duration::from_secs(60)));

    // Mark queried and flush (simulating what the reconciler does)
    store.mark_queried();
    assert!(store.flush_query_flag());

    // Should be within window
    assert!(store.was_queried_within(Duration::from_secs(60)));
    // A window under one second truncates to zero, which nothing is within.
    assert!(!store.was_queried_within(Duration::from_millis(999)));
}

#[test]
fn test_flush_query_flag_clears_flag() {
    let (store, _tmp) = create_test_store();

    // Not queried — flush returns false
    assert!(!store.flush_query_flag());

    // Mark queried — flush returns true and updates timestamp
    store.mark_queried();
    assert!(store.flush_query_flag());
    assert!(store.last_query_time().is_some());

    // Second flush without new queries — returns false
    assert!(!store.flush_query_flag());
}

#[test]
fn test_flush_query_flag_clears_all_serving_shards() {
    let (store, _tmp) = create_test_store();
    let shard0 = store.query_activity_tracker(0);
    let shard2 = store.query_activity_tracker(2);

    assert!(!store.flush_query_flag());

    shard0.mark_queried();
    shard2.mark_queried();
    assert!(store.flush_query_flag());

    assert!(!store.flush_query_flag());

    // Activity on the last shard alone counts.
    shard2.mark_queried();
    assert!(store.flush_query_flag());
}

#[test]
fn test_clear_query_time() {
    let (store, _tmp) = create_test_store();

    store.mark_queried();
    store.flush_query_flag();
    assert!(store.last_query_time().is_some());

    store.clear_query_time();
    assert!(store.last_query_time().is_none());
}

// ============================================================================
// Warm ordering: aim a partial budget at the ranges that were hot
// ============================================================================

use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet, VersionedSlotGroup};
use sha2::Digest as _;

/// A FileInfo whose checksum is derived from `tag`, so tests can construct
/// stable, distinguishable files without real bytes on disk.
fn warm_file(tag: &str, size: u64) -> FileInfo {
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(tag.as_bytes()));
    FileInfo::with_digest(&format!("file:///tmp/{tag}.sst"), checksum, size).unwrap()
}

/// Four slot groups over the full slot space, one file each.
fn four_group_version(version: &str, tags: [&str; 4]) -> VersionedFileSet {
    let span = 16384 / 4;
    VersionedFileSet {
        version: version.to_string(),
        num_slot_groups: 4,
        slot_groups: tags
            .iter()
            .enumerate()
            .map(|(i, tag)| {
                let start = (i as u16) * span as u16;
                VersionedSlotGroup::new(start, start + span as u16 - 1, vec![warm_file(tag, 1024)])
            })
            .collect(),
    }
}

#[test]
fn test_warm_plan_orders_by_outgoing_residency() {
    let (store, _tmp) = create_test_store();

    // v1 becomes current, then v2 rotates it into the outgoing slot.
    let v1 = four_group_version("v1", ["g0_old", "g1_old", "g2_old", "g3_old"]);
    store.rotate_version_layouts(&v1);
    let v2 = four_group_version("v2", ["g0_new", "g1_new", "g2_new", "g3_new"]);
    store.rotate_version_layouts(&v2);

    // GC freed residency only from slot group 2's old file, so group 2 was the
    // hot one and its new file must be warmed first — even though it sits third
    // in manifest order.
    let mut resident = std::collections::HashMap::new();
    resident.insert(warm_file("g2_old", 1024).checksum.clone(), 900);
    resident.insert(warm_file("g0_old", 1024).checksum.clone(), 100);
    let gc = GcOutcome {
        removed_files: 2,
        removed_bytes: 2048,
        removed_resident_bytes: 1000,
        resident_by_checksum: resident,
    };

    let plan = store.warm_plan(&v2, &gc);
    let names: Vec<String> = plan
        .iter()
        .map(|(p, _)| p.file_stem().unwrap().to_string_lossy().to_string())
        .collect();

    let expect = |tag: &str| -> String { warm_file(tag, 1024).checksum.hex().to_string() };
    assert_eq!(names[0], expect("g2_new"), "hottest group must come first");
    assert_eq!(names[1], expect("g0_new"), "next-hottest group second");
    // The two groups that released nothing keep manifest order behind them.
    assert_eq!(names[2], expect("g1_new"));
    assert_eq!(names[3], expect("g3_new"));
}

#[test]
fn test_warm_plan_falls_back_to_manifest_order_without_attribution() {
    let (store, _tmp) = create_test_store();
    let v1 = four_group_version("v1", ["a", "b", "c", "d"]);
    store.rotate_version_layouts(&v1);
    let v2 = four_group_version("v2", ["e", "f", "g", "h"]);
    store.rotate_version_layouts(&v2);

    // Residency that cannot be attributed to any outgoing file (e.g. the
    // filesystem reported nothing, or checksums predate the layout) must not
    // reorder anything — the plan stays deterministic in manifest order.
    let gc = GcOutcome {
        removed_files: 1,
        removed_bytes: 1024,
        removed_resident_bytes: 512,
        resident_by_checksum: std::collections::HashMap::new(),
    };

    let plan = store.warm_plan(&v2, &gc);
    let names: Vec<String> = plan
        .iter()
        .map(|(p, _)| p.file_stem().unwrap().to_string_lossy().to_string())
        .collect();
    let expect = |tag: &str| -> String { warm_file(tag, 1024).checksum.hex().to_string() };
    assert_eq!(
        names,
        vec![expect("e"), expect("f"), expect("g"), expect("h")]
    );
}

#[test]
fn test_version_size_dedups_files_shared_across_slot_groups() {
    let (store, _tmp) = create_test_store();
    // The same file referenced by two slot groups must be counted once, or the
    // budget cap would be inflated.
    let shared = warm_file("shared", 4096);
    let files = VersionedFileSet {
        version: "v1".to_string(),
        num_slot_groups: 2,
        slot_groups: vec![
            VersionedSlotGroup::new(0, 8191, vec![shared.clone()]),
            VersionedSlotGroup::new(8192, 16383, vec![shared]),
        ],
    };

    assert_eq!(store.version_size_bytes(&files), 4096);
    assert_eq!(store.warm_plan(&files, &GcOutcome::default()).len(), 1);
}

/// A file that is present but cannot be read fails the update as an I/O error,
/// not as a bad SST.
#[tokio::test]
async fn test_unreadable_store_file_is_an_io_error() {
    let (store, _tmp) = create_test_store();
    let mut file = warm_file("unreadable", 0);
    // A directory of the declared size passes for a file already in the store.
    let path = store.content_store.file_path(&file);
    std::fs::create_dir_all(&path).unwrap();
    // Some filesystems size a directory by its entries; make it larger than an
    // SST footer, so that opening it gets as far as reading.
    for i in 0..50 {
        std::fs::write(path.join(format!("entry-{i}")), b"").unwrap();
    }
    file.size_bytes = std::fs::metadata(&path).unwrap().len();
    let files = VersionedFileSet::single_group("v1".to_string(), vec![file]);
    let err = store
        .update(&files, super::super::downloader::DownloadMode::Startup)
        .await
        .unwrap_err();
    assert!(matches!(err, UpdateError::Io(_)), "{err:?}");
    assert_eq!(store.consecutive_failures(), 1);
    assert!(store.published_snapshot().is_none());
}
