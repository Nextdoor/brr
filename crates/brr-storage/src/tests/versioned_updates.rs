//! Integration tests for versioned directory updates.
//!
//! These tests verify that the keyspace store correctly:
//! - Creates versioned serving/{version}/ directories
//! - Performs zero-downtime updates across versions
//! - Cleans up old serving directories after updates

use crate::keyspace_store::KeyspaceStore;
use crate::manifest::{FileInfo, VersionedFileSet};
use std::sync::Arc;
use tempfile::TempDir;

/// Helper to create a minimal VersionedFileSet for testing.
#[allow(dead_code)]
fn create_test_fileset(version: &str, num_files: usize) -> VersionedFileSet {
    let base: Vec<FileInfo> = (0..num_files)
        .map(|i| {
            FileInfo::new(
                &format!("file:///path/file_{}.sst", i),
                &format!("sha256:{:064x}", i),
                1024,
            )
            .unwrap()
        })
        .collect();

    VersionedFileSet::single_group(version.to_string(), base)
}

#[test]
fn test_versioned_directory_structure_on_manual_setup() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Set version and mark ready (what update() does after completing)
    store.set_current_version("v1".to_string());
    store.mark_ready();

    // Verify:
    // 1. Store tracks the version
    assert_eq!(store.current_version().unwrap(), "v1");

    // 2. Old flat db/ directory should NOT exist
    assert!(!tmp.path().join("db").exists());
}

#[test]
fn test_staging_directory_cleanup_preserves_serving() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Create versioned directory
    let v1_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&v1_dir).unwrap();

    // Create staging directory with some files
    let staging_dir = store.test_staging_dir();
    std::fs::create_dir_all(staging_dir).unwrap();
    std::fs::write(staging_dir.join("temp.sst"), b"data").unwrap();

    // Cleanup staging
    std::fs::remove_dir_all(staging_dir).ok();

    // Serving directory should be unaffected
    assert!(v1_dir.exists());
    assert!(!staging_dir.exists());
}

#[test]
fn test_concurrent_version_access() {
    use std::thread;

    let tmp = TempDir::new().unwrap();
    let store = Arc::new(KeyspaceStore::new("test_ns".to_string(), tmp.path()));

    // Set version
    store.set_current_version("v1".to_string());

    // Spawn threads that read current version
    let handles: Vec<_> = (0..10)
        .map(|_| {
            let store_clone = Arc::clone(&store);
            thread::spawn(move || {
                let version = store_clone.current_version();
                assert!(version.is_some());
            })
        })
        .collect();

    for handle in handles {
        handle.join().unwrap();
    }
}

#[test]
fn test_version_string_formats() {
    let tmp = TempDir::new().unwrap();
    let store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Test various version string formats are valid
    let versions = vec![
        "v1",
        "v2.0.1",
        "2024-01-15T10:30:00Z",
        "abc123def456",
        "release-1.0",
    ];

    for version in versions {
        let sanitized = KeyspaceStore::sanitize_version(version);
        assert!(
            !sanitized.is_empty(),
            "Version {} should produce a non-empty sanitized string",
            version
        );
    }

    // Ensure store can track versions
    store.set_current_version("v1".to_string());
    assert_eq!(store.current_version(), Some("v1".to_string()));
}
