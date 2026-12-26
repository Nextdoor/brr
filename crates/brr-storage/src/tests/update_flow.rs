//! Integration tests for the full KeyspaceStore::update() flow.
//!
//! These tests call the actual update() method with real SST files,
//! verifying:
//! - Sequential updates (v1 -> v2 -> v3)
//! - Data queryability after updates
//! - Old serving directory cleanup
//! - Store garbage collection

use crate::keyspace_store::{DownloadMode, KeyspaceStore};
use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet};
use crate::testutil::tokio_get;
use sha2::Digest;
use std::collections::HashMap;
use std::path::Path;
use tempfile::TempDir;

/// Simple deterministic PRNG (xorshift64) for test data generation.
struct Rng {
    state: u64,
}

impl Rng {
    fn new(seed: u64) -> Self {
        Self {
            state: if seed == 0 { 1 } else { seed },
        }
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.state = x;
        x
    }

    fn next_bytes(&mut self, len: usize) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(len);
        while bytes.len() < len {
            let n = self.next_u64();
            for b in n.to_le_bytes() {
                if bytes.len() < len {
                    bytes.push(b);
                }
            }
        }
        bytes
    }
}

/// Compute a FileInfo (with checksum) for a finished SST file on disk.
fn file_info_for_sst(sst_path: &Path) -> FileInfo {
    let file_content = std::fs::read(sst_path).unwrap();
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&file_content));
    let size_bytes = file_content.len() as u64;
    let abs_path = std::fs::canonicalize(sst_path).unwrap();
    let url = format!("file://{}", abs_path.display());
    FileInfo::with_digest(&url, checksum, size_bytes).unwrap()
}

/// Generate an SST file with random key-value pairs.
///
/// Returns the FileInfo and a map of keys to expected values.
pub(crate) fn generate_sst_file(
    output_dir: &Path,
    seed: u64,
    num_keys: usize,
    file_prefix: &str,
) -> (FileInfo, HashMap<String, Vec<u8>>) {
    std::fs::create_dir_all(output_dir).unwrap();
    let sst_path = output_dir.join(format!("{}.sst", file_prefix));

    let mut rng = Rng::new(seed);
    let mut data: HashMap<String, Vec<u8>> = HashMap::new();

    // Generate key-value pairs
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for i in 0..num_keys {
        let key = format!("{}", i);
        let value_len = 32 + (rng.next_u64() % 64) as usize;
        let value = rng.next_bytes(value_len);
        entries.push((key.as_bytes().to_vec(), value.clone()));
        data.insert(key, value);
    }

    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();

    (file_info_for_sst(&sst), data)
}

/// Generate an SST file with key-value pairs for a specific prefixed key range.
///
/// Keys are formatted as `{prefix}{i:03}` so the resulting byte order is
/// lexicographically stable across files.
fn generate_sst_for_prefixed_range(
    output_dir: &Path,
    seed: u64,
    prefix: &str,
    start: usize,
    end: usize,
    file_prefix: &str,
) -> (FileInfo, HashMap<String, Vec<u8>>) {
    std::fs::create_dir_all(output_dir).unwrap();
    let sst_path = output_dir.join(format!("{}.sst", file_prefix));

    let mut rng = Rng::new(seed);
    let mut data: HashMap<String, Vec<u8>> = HashMap::new();
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();

    for i in start..end {
        let key = format!("{prefix}{i:03}");
        let value_len = 32 + (rng.next_u64() % 64) as usize;
        let value = rng.next_bytes(value_len);
        entries.push((key.as_bytes().to_vec(), value.clone()));
        data.insert(key, value);
    }

    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();

    (file_info_for_sst(&sst), data)
}

/// Generate an SST file containing delete tombstones for a key range.
fn generate_sst_deletes_for_range(
    output_dir: &Path,
    start: usize,
    end: usize,
    file_prefix: &str,
) -> FileInfo {
    std::fs::create_dir_all(output_dir).unwrap();
    let sst_path = output_dir.join(format!("{}.sst", file_prefix));

    let mut keys: Vec<String> = (start..end).map(|i| format!("{}", i)).collect();
    keys.sort();

    let opts = rocksdb::Options::default();
    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    for key in &keys {
        builder.delete(key.as_bytes()).unwrap();
    }
    builder.finish().unwrap();

    file_info_for_sst(&sst_path)
}

/// Generate a VersionedFileSet with real SST files.
///
/// Returns the fileset and the expected key-value data for verification.
fn generate_versioned_fileset(
    output_dir: &Path,
    version: &str,
    seed: u64,
    num_keys: usize,
) -> (VersionedFileSet, HashMap<String, Vec<u8>>) {
    let (file_info, data) =
        generate_sst_file(output_dir, seed, num_keys, &format!("data_{}", version));

    (
        VersionedFileSet::single_group(version.to_string(), vec![file_info]),
        data,
    )
}

/// Verify that the expected data is queryable from the store.
async fn verify_data_queryable(store: &KeyspaceStore, expected: &HashMap<String, Vec<u8>>) {
    // Check a sample of keys (all would be slow for large datasets)
    let sample_size = expected.len().min(10);
    for (key, expected_value) in expected.iter().take(sample_size) {
        let result = tokio_get(store, key.as_bytes()).await;
        assert!(result.is_ok(), "Query should succeed for key {}", key);

        let value = result.unwrap();
        assert!(value.is_some(), "Key {} should exist in store", key);
        assert_eq!(
            value.unwrap(),
            *expected_value,
            "Value mismatch for key {}",
            key
        );
    }
}

#[tokio::test]
async fn test_single_update_creates_queryable_data() {
    let tmp = TempDir::new().unwrap();
    let source_dir = TempDir::new().unwrap();

    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Generate and update with v1
    let (fileset_v1, data_v1) = generate_versioned_fileset(source_dir.path(), "v1", 42, 30);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();

    // Verify state
    assert_eq!(store.current_version(), Some("v1".to_string()));
    assert!(store.has_storage());

    // Verify data is queryable
    verify_data_queryable(&store, &data_v1).await;

    // Verify store files persist after update (critical for deduplication)
    let store_dir = tmp.path().join("store").join("test_ns");
    assert!(store_dir.exists(), "Store directory should exist");
    let store_files: Vec<_> = std::fs::read_dir(&store_dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "sst"))
        .collect();
    assert!(
        !store_files.is_empty(),
        "Store should have SST files after update (deduplication working)"
    );
}

#[tokio::test]
async fn test_sequential_updates_v1_v2_v3() {
    let tmp = TempDir::new().unwrap();
    let source_dir = TempDir::new().unwrap();

    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Update v1
    let (fileset_v1, data_v1) =
        generate_versioned_fileset(&source_dir.path().join("v1"), "v1", 42, 30);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.current_version(), Some("v1".to_string()));
    verify_data_queryable(&store, &data_v1).await;

    // Update v2
    let (fileset_v2, data_v2) =
        generate_versioned_fileset(&source_dir.path().join("v2"), "v2", 200, 30);
    store
        .update(&fileset_v2, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.current_version(), Some("v2".to_string()));
    verify_data_queryable(&store, &data_v2).await;

    // Update v3
    let (fileset_v3, data_v3) =
        generate_versioned_fileset(&source_dir.path().join("v3"), "v3", 300, 30);
    store
        .update(&fileset_v3, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.current_version(), Some("v3".to_string()));
    verify_data_queryable(&store, &data_v3).await;
}

#[tokio::test]
async fn test_update_with_empty_fileset() {
    let tmp = TempDir::new().unwrap();

    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Create empty fileset
    let fileset = VersionedFileSet::single_group("v1".to_string(), vec![]);

    // Update should succeed even with empty fileset
    store.update(&fileset, DownloadMode::Startup).await.unwrap();

    assert_eq!(store.current_version(), Some("v1".to_string()));
    assert!(store.has_storage());
}

#[tokio::test]
async fn test_update_preserves_query_tracking() {
    let tmp = TempDir::new().unwrap();
    let source_dir = TempDir::new().unwrap();

    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // First update
    let (fileset_v1, _) = generate_versioned_fileset(&source_dir.path().join("v1"), "v1", 42, 30);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();

    // Query the store and flush the flag to set query time
    let _ = tokio_get(&store, b"0").await;
    store.flush_query_flag();
    assert!(store.last_query_time().is_some());
    let query_time = store.last_query_time();

    // Second update
    let (fileset_v2, _) = generate_versioned_fileset(&source_dir.path().join("v2"), "v2", 200, 30);
    store
        .update(&fileset_v2, DownloadMode::Startup)
        .await
        .unwrap();

    // Query time should be preserved after update
    assert_eq!(store.last_query_time(), query_time);
}

// ---------------------------------------------------------------------------
// Snapshot content validation tests
// ---------------------------------------------------------------------------

/// Snapshots are complete, so an SST carrying delete tombstones is a
/// producer bug — the update must be rejected instead of published.
#[tokio::test]
async fn test_update_rejects_sst_with_tombstones() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    let tombstone_fi = generate_sst_deletes_for_range(src.path(), 10, 20, "deletes");

    let fileset = VersionedFileSet::single_group("v1".to_string(), vec![tombstone_fi]);
    let err = store
        .update(&fileset, DownloadMode::Startup)
        .await
        .expect_err("tombstone-bearing snapshot SST must be rejected");
    assert!(
        err.to_string().contains("tombstones"),
        "unexpected error: {err}"
    );
    assert_eq!(store.current_version(), None);
}

// ---------------------------------------------------------------------------
// Download failure and state degradation tests
// ---------------------------------------------------------------------------

/// Build a FileInfo pointing at a non-existent file (guaranteed download failure).
fn make_bad_file_info() -> FileInfo {
    let fake_checksum = Sha256Digest::parse(
        "sha256:0000000000000000000000000000000000000000000000000000000000000000",
    )
    .unwrap();
    FileInfo::with_digest(
        "file:///nonexistent/does_not_exist.sst",
        fake_checksum,
        1024,
    )
    .unwrap()
}

#[tokio::test(start_paused = true)] // Skips the download retry delays.
async fn test_update_download_failure_causes_degraded_after_threshold() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Successful v1 update first
    let (fileset_v1, data_v1) = generate_versioned_fileset(&src.path().join("v1"), "v1", 42, 20);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();
    verify_data_queryable(&store, &data_v1).await;

    // A leftover partial download must be gone after an update, whether it
    // fails or succeeds.
    let plant_leftover = || {
        std::fs::create_dir_all(store.test_staging_dir()).unwrap();
        std::fs::write(store.test_staging_dir().join("leftover.sst"), b"partial").unwrap();
    };

    // Build a bad fileset that will fail to download
    let bad_fileset = VersionedFileSet::single_group("v2".to_string(), vec![make_bad_file_info()]);

    // Failure 1: state stays Ready
    plant_leftover();
    let err = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(err.is_err());
    assert!(!store.test_staging_dir().exists());
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Ready
    );
    assert_eq!(store.update_state().consecutive_failures, 1);

    // Failure 2: state stays Ready
    let err = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(err.is_err());
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Ready
    );
    assert_eq!(store.update_state().consecutive_failures, 2);

    // Failure 3: state transitions to Degraded
    plant_leftover();
    let err = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(err.is_err());
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Degraded
    );
    assert_eq!(store.update_state().consecutive_failures, 3);

    assert!(!store.test_staging_dir().exists());

    // Successful update recovers to Ready
    plant_leftover();
    let (fileset_v2, data_v2) = generate_versioned_fileset(&src.path().join("v2"), "v2", 200, 20);
    store
        .update(&fileset_v2, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Ready
    );
    assert_eq!(store.update_state().consecutive_failures, 0);
    assert!(!store.test_staging_dir().exists());
    verify_data_queryable(&store, &data_v2).await;
}

#[tokio::test]
async fn test_update_failure_preserves_serving_data() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Successful v1 update
    let (fileset_v1, data_v1) = generate_versioned_fileset(&src.path().join("v1"), "v1", 42, 30);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.current_version(), Some("v1".to_string()));

    // Attempt v2 update with bad file
    let bad_fileset = VersionedFileSet::single_group("v2".to_string(), vec![make_bad_file_info()]);
    let err = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(err.is_err());

    // Version unchanged, data still queryable
    assert_eq!(store.current_version(), Some("v1".to_string()));
    assert!(store.has_storage());
    verify_data_queryable(&store, &data_v1).await;
}

#[tokio::test]
async fn test_update_checksum_mismatch_fails() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Generate a real SST file but create a FileInfo with wrong checksum
    let (good_fi, _data) = generate_sst_file(src.path(), 42, 10, "base");
    let wrong_checksum = Sha256Digest::parse(
        "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    )
    .unwrap();
    let bad_fi = FileInfo::with_digest(
        &format!("file://{}", good_fi.url().path()),
        wrong_checksum,
        good_fi.size_bytes,
    )
    .unwrap();

    let fileset = VersionedFileSet::single_group("v1".to_string(), vec![bad_fi]);

    let err = store.update(&fileset, DownloadMode::Startup).await;
    assert!(err.is_err(), "checksum mismatch should fail the update");

    // Verify the error is specifically a verification failure, not some other error
    let update_err = err.unwrap_err();
    let err_msg = update_err.to_string();
    assert!(
        err_msg.contains("mismatch") || err_msg.contains("Verification"),
        "expected verification/mismatch error, got: {}",
        err_msg
    );

    // Store should not have storage (first update failed)
    assert_eq!(store.current_version(), None);
}

/// After a failed update, successfully downloaded files remain in the store.
/// A retry with the same files plus a fix should only download the new file.
#[tokio::test]
async fn test_store_files_survive_failed_update_for_reuse() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Generate two good SST files with non-overlapping key ranges.
    let (good_fi_1, _) =
        generate_sst_for_prefixed_range(&src.path().join("g1"), 10, "a", 0, 10, "good1");
    let (good_fi_2, data_2) =
        generate_sst_for_prefixed_range(&src.path().join("g2"), 20, "b", 100, 110, "good2");

    // Build a fileset with 2 good files + 1 bad file
    let bad_fileset = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![good_fi_1.clone(), make_bad_file_info(), good_fi_2.clone()],
    );

    let err = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(err.is_err(), "update should fail due to bad file");

    // Both good files should be in store despite the failure.
    let store_dir = tmp.path().join("store").join("test_ns");
    let good_1_in_store = store_dir.join(good_fi_1.store_filename()).exists();
    let good_2_in_store = store_dir.join(good_fi_2.store_filename()).exists();
    assert!(good_1_in_store, "good file 1 should survive in store");
    assert!(good_2_in_store, "good file 2 should survive in store");

    // Now do a correct update with just the 2 good files — they should be
    // reused from store (no re-download).
    let fixed_fileset =
        VersionedFileSet::single_group("v1".to_string(), vec![good_fi_1, good_fi_2]);
    store
        .update(&fixed_fileset, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.current_version(), Some("v1".to_string()));

    // Verify data from the second good file is queryable
    for (key, expected_value) in data_2.iter().take(3) {
        let actual = tokio_get(&store, key.as_bytes()).await.unwrap();
        assert_eq!(actual.as_deref(), Some(expected_value.as_slice()));
    }
}

/// Verify that failure metadata (last_error, last_error_version) is tracked
/// on failure and cleared on success.
#[tokio::test]
async fn test_error_context_tracked_and_cleared() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Successful v1 load
    let (fileset_v1, _data_v1) = generate_versioned_fileset(&src.path().join("v1"), "v1", 42, 10);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();
    assert_eq!(store.update_state().consecutive_failures, 0);
    assert!(store.update_state().last_error.is_none());

    // Fail v2 update
    let bad_fileset =
        VersionedFileSet::single_group("v2_bad".to_string(), vec![make_bad_file_info()]);
    let _ = store.update(&bad_fileset, DownloadMode::Startup).await;

    let state_after_fail = store.update_state();
    assert_eq!(state_after_fail.consecutive_failures, 1);
    assert!(
        state_after_fail.last_error.is_some(),
        "last_error should be set"
    );
    assert!(
        state_after_fail.last_error_ts.is_some(),
        "last_error_ts should be set"
    );
    assert_eq!(
        state_after_fail.last_error_version.as_deref(),
        Some("v2_bad"),
        "last_error_version should match the failed version"
    );

    // Successful v2 update clears error context
    let (fileset_v2, _data_v2) = generate_versioned_fileset(&src.path().join("v2"), "v2", 99, 10);
    store
        .update(&fileset_v2, DownloadMode::Startup)
        .await
        .unwrap();

    let state_after_success = store.update_state();
    assert_eq!(state_after_success.consecutive_failures, 0);
    assert!(
        state_after_success.last_error.is_none(),
        "last_error should be cleared after success"
    );
    assert!(
        state_after_success.last_error_ts.is_none(),
        "last_error_ts should be cleared after success"
    );
    assert!(
        state_after_success.last_error_version.is_none(),
        "last_error_version should be cleared after success"
    );
}

/// A failed first update (initializing → failed) should not leave the store
/// in an inconsistent state. A subsequent correct update should succeed.
#[tokio::test]
async fn test_failed_first_update_recovers_on_retry() {
    let tmp = TempDir::new().unwrap();
    let src = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // First update fails (store has never served)
    let bad_fileset =
        VersionedFileSet::single_group("v1_bad".to_string(), vec![make_bad_file_info()]);
    let _ = store.update(&bad_fileset, DownloadMode::Startup).await;
    assert!(!store.has_storage());
    assert_eq!(store.current_version(), None);

    // Second update with good data succeeds
    let (fileset_v1, data_v1) = generate_versioned_fileset(&src.path().join("v1"), "v1", 42, 20);
    store
        .update(&fileset_v1, DownloadMode::Startup)
        .await
        .unwrap();
    assert!(store.has_storage());
    assert_eq!(store.current_version(), Some("v1".to_string()));
    verify_data_queryable(&store, &data_v1).await;
}
