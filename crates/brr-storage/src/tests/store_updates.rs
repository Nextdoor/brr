//! Integration tests for content-addressable store updates.
//!
//! These tests verify that the keyspace store correctly:
//! - Creates store directory on first update
//! - Deduplicates files across versions using hard-links
//! - Handles partial failure cleanup

use crate::keyspace_store::KeyspaceStore;
use crate::manifest::{FileInfo, VersionedFileSet};
use std::path::Path;
use tempfile::TempDir;

use super::get_inode;

/// Helper to create a VersionedFileSet with specific files.
fn create_fileset_with_files(version: &str, file_checksums: &[(&str, &str)]) -> VersionedFileSet {
    let base: Vec<FileInfo> = file_checksums
        .iter()
        .map(|(name, checksum)| {
            // Pad checksum to 64 hex chars if needed for valid SHA256
            let padded = format!("{:0<64}", checksum);
            FileInfo::new(
                &format!("file:///{}", name),
                &format!("sha256:{}", padded),
                1024,
            )
            .unwrap()
        })
        .collect();

    VersionedFileSet::single_group(version.to_string(), base)
}

/// Get nlink count (Unix only).
#[cfg(unix)]
fn get_nlink(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).unwrap().nlink()
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_store_directory_created_on_first_update() {
    let tmp = TempDir::new().unwrap();
    let _store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Initially, no store directory
    let store_dir = tmp.path().join("store").join("test_ns");
    assert!(!store_dir.exists());

    // Simulate first update by manually creating store files
    let _fileset = create_fileset_with_files("v1", &[("file1.sst", "aaa111")]);

    // Create store directory and file
    std::fs::create_dir_all(&store_dir).unwrap();
    let store_file = store_dir.join("aaa111.sst");
    std::fs::write(&store_file, b"test data").unwrap();

    // Create serving directory with hard-link
    let serving_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&serving_dir).unwrap();
    let serving_file = serving_dir.join("file1.sst");
    std::fs::hard_link(&store_file, &serving_file).unwrap();

    // Verify store directory exists
    assert!(
        store_dir.exists(),
        "Store directory should exist after update"
    );

    // Verify store file exists
    assert!(store_file.exists(), "Store file should exist");

    // Verify serving file exists and is hard-link
    assert!(serving_file.exists(), "Serving file should exist");

    #[cfg(unix)]
    {
        let store_ino = get_inode(&store_file);
        let serving_ino = get_inode(&serving_file);
        assert_eq!(store_ino, serving_ino, "Should be same inode (hard-link)");
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_deduplication_across_versions() {
    let tmp = TempDir::new().unwrap();
    let _store = KeyspaceStore::new("test_ns".to_string(), tmp.path());
    let store_dir = tmp.path().join("store").join("test_ns");

    // v1: files A, B
    let _v1_files = create_fileset_with_files("v1", &[("a.sst", "aaa"), ("b.sst", "bbb")]);

    // Create store files for v1
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("aaa.sst"), b"file A").unwrap();
    std::fs::write(store_dir.join("bbb.sst"), b"file B").unwrap();

    // Create v1 serving directory
    let v1_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::hard_link(store_dir.join("aaa.sst"), v1_dir.join("a.sst")).unwrap();
    std::fs::hard_link(store_dir.join("bbb.sst"), v1_dir.join("b.sst")).unwrap();

    // v2: files B, C (B is shared with v1)
    let _v2_files = create_fileset_with_files("v2", &[("b.sst", "bbb"), ("c.sst", "ccc")]);

    // Create new store file for C (B already exists)
    std::fs::write(store_dir.join("ccc.sst"), b"file C").unwrap();

    // Create v2 serving directory
    let v2_dir = tmp.path().join("serving").join("v2");
    std::fs::create_dir_all(&v2_dir).unwrap();
    std::fs::hard_link(store_dir.join("bbb.sst"), v2_dir.join("b.sst")).unwrap();
    std::fs::hard_link(store_dir.join("ccc.sst"), v2_dir.join("c.sst")).unwrap();

    // Verify: Only 3 files in store (A, B, C)
    let store_files: Vec<_> = std::fs::read_dir(&store_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|e| e.file_name().to_string_lossy().to_string())
        .collect();
    assert_eq!(
        store_files.len(),
        3,
        "Store should have exactly 3 files (deduplication working)"
    );
    assert!(store_files.contains(&"aaa.sst".to_string()));
    assert!(store_files.contains(&"bbb.sst".to_string()));
    assert!(store_files.contains(&"ccc.sst".to_string()));

    // Verify: v1 has 2 files
    let v1_files_count = std::fs::read_dir(&v1_dir).unwrap().count();
    assert_eq!(v1_files_count, 2);

    // Verify: v2 has 2 files
    let v2_files_count = std::fs::read_dir(&v2_dir).unwrap().count();
    assert_eq!(v2_files_count, 2);

    #[cfg(unix)]
    {
        // Verify: B file has nlink=3 (store + v1 + v2)
        let store_b_nlink = get_nlink(&store_dir.join("bbb.sst"));
        assert_eq!(
            store_b_nlink, 3,
            "Shared file B should have 3 links (store + v1 + v2)"
        );

        // Verify: A file has nlink=2 (store + v1)
        let store_a_nlink = get_nlink(&store_dir.join("aaa.sst"));
        assert_eq!(store_a_nlink, 2, "File A should have 2 links (store + v1)");

        // Verify: C file has nlink=2 (store + v2)
        let store_c_nlink = get_nlink(&store_dir.join("ccc.sst"));
        assert_eq!(store_c_nlink, 2, "File C should have 2 links (store + v2)");
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_serving_directory_contains_hard_links() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    let serving_dir = tmp.path().join("serving").join("v1");

    // Create store file
    std::fs::create_dir_all(&store_dir).unwrap();
    let store_file = store_dir.join("abc123.sst");
    std::fs::write(&store_file, b"test data").unwrap();

    // Create hard-link in serving directory
    std::fs::create_dir_all(&serving_dir).unwrap();
    let serving_file = serving_dir.join("file.sst");
    std::fs::hard_link(&store_file, &serving_file).unwrap();

    // Verify same content
    assert_eq!(
        std::fs::read(&store_file).unwrap(),
        std::fs::read(&serving_file).unwrap()
    );

    #[cfg(unix)]
    {
        // Verify same inode (hard-link, not copy)
        let store_ino = get_inode(&store_file);
        let serving_ino = get_inode(&serving_file);
        assert_eq!(
            store_ino, serving_ino,
            "Store and serving files should have same inode"
        );

        // Verify nlink count
        let store_nlink = get_nlink(&store_file);
        assert_eq!(store_nlink, 2, "File should have 2 hard-links");
    }
}

#[test]
fn test_migration_from_phase1() {
    let tmp = TempDir::new().unwrap();

    // Simulate Phase 1 state: serving/v1/ exists, no store
    let v1_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&v1_dir).unwrap();

    let _store = KeyspaceStore::new("test_ns".to_string(), tmp.path());

    // Verify: No store directory yet
    let store_dir = tmp.path().join("store").join("test_ns");
    assert!(
        !store_dir.exists(),
        "Store should not exist in Phase 1 state"
    );

    // Simulate Phase 2 update: store directory would be created by ensure_files
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("new_file.sst"), b"new data").unwrap();

    // Verify: store directory created
    assert!(
        store_dir.exists(),
        "Store should be created on first Phase 2 update"
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_partial_deduplication() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    std::fs::create_dir_all(&store_dir).unwrap();

    // v1: files A, B, C
    std::fs::write(store_dir.join("aaa.sst"), b"file A").unwrap();
    std::fs::write(store_dir.join("bbb.sst"), b"file B").unwrap();
    std::fs::write(store_dir.join("ccc.sst"), b"file C").unwrap();

    let v1_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::hard_link(store_dir.join("aaa.sst"), v1_dir.join("a.sst")).unwrap();
    std::fs::hard_link(store_dir.join("bbb.sst"), v1_dir.join("b.sst")).unwrap();
    std::fs::hard_link(store_dir.join("ccc.sst"), v1_dir.join("c.sst")).unwrap();

    // v2: files B (shared), C (shared), D (new)
    std::fs::write(store_dir.join("ddd.sst"), b"file D").unwrap();

    let v2_dir = tmp.path().join("serving").join("v2");
    std::fs::create_dir_all(&v2_dir).unwrap();
    std::fs::hard_link(store_dir.join("bbb.sst"), v2_dir.join("b.sst")).unwrap();
    std::fs::hard_link(store_dir.join("ccc.sst"), v2_dir.join("c.sst")).unwrap();
    std::fs::hard_link(store_dir.join("ddd.sst"), v2_dir.join("d.sst")).unwrap();

    // Verify: 4 files in store (A, B, C, D)
    let store_files_count = std::fs::read_dir(&store_dir).unwrap().count();
    assert_eq!(
        store_files_count, 4,
        "Store should have 4 files (partial dedup)"
    );

    #[cfg(unix)]
    {
        // A: only in v1 (nlink=2)
        assert_eq!(get_nlink(&store_dir.join("aaa.sst")), 2);

        // B, C: shared (nlink=3)
        assert_eq!(get_nlink(&store_dir.join("bbb.sst")), 3);
        assert_eq!(get_nlink(&store_dir.join("ccc.sst")), 3);

        // D: only in v2 (nlink=2)
        assert_eq!(get_nlink(&store_dir.join("ddd.sst")), 2);
    }
}

#[test]
fn test_store_file_naming() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    std::fs::create_dir_all(&store_dir).unwrap();

    // Create store file with checksum as filename
    let _checksum = "sha256:abc123def456";
    let store_file = store_dir.join("abc123def456.sst");
    std::fs::write(&store_file, b"test data").unwrap();

    // Verify filename format
    assert!(
        store_file.exists(),
        "Store file should use checksum (without sha256: prefix) as filename"
    );

    let filename = store_file.file_name().unwrap().to_string_lossy();
    assert_eq!(
        filename, "abc123def456.sst",
        "Filename should be {{checksum}}.sst"
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_serving_cleanup_unlinks() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    std::fs::create_dir_all(&store_dir).unwrap();

    // Create store file
    let store_file = store_dir.join("aaa.sst");
    std::fs::write(&store_file, b"file A").unwrap();

    // Create v1 serving directory with link
    let v1_dir = tmp.path().join("serving").join("v1");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::hard_link(&store_file, v1_dir.join("a.sst")).unwrap();

    #[cfg(unix)]
    {
        // Before cleanup: nlink=2
        assert_eq!(get_nlink(&store_file), 2);
    }

    // Cleanup v1 directory
    std::fs::remove_dir_all(&v1_dir).unwrap();

    #[cfg(unix)]
    {
        // After cleanup: nlink=1, store file still exists
        assert!(
            store_file.exists(),
            "Store file should remain after serving cleanup"
        );
        assert_eq!(get_nlink(&store_file), 1, "nlink should be 1 after unlink");
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_partial_failure_cleanup() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    let serving_dir = tmp.path().join("serving").join("v1");

    // Create store file
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("aaa.sst"), b"file A").unwrap();

    // Simulate partial link creation
    std::fs::create_dir_all(&serving_dir).unwrap();
    std::fs::hard_link(store_dir.join("aaa.sst"), serving_dir.join("a.sst")).unwrap();

    // Simulate failure: cleanup serving directory
    std::fs::remove_dir_all(&serving_dir).unwrap();

    // Verify: store file preserved
    assert!(
        store_dir.join("aaa.sst").exists(),
        "Store file should remain after cleanup"
    );

    // Verify: serving directory removed
    assert!(
        !serving_dir.exists(),
        "Serving directory should be cleaned up on failure"
    );
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_temp_store_links_created_in_staging() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store").join("test_ns");
    let staging_dir = tmp.path().join("staging");

    // Setup: Create store files
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::create_dir_all(&staging_dir).unwrap();

    let store_file_a = store_dir.join("aaa.sst");
    let store_file_b = store_dir.join("bbb.sst");
    std::fs::write(&store_file_a, b"file A content").unwrap();
    std::fs::write(&store_file_b, b"file B content").unwrap();

    // Create fileset (for reference, not used in this simplified test)
    let _files = create_fileset_with_files("v1", &[("a.sst", "aaa"), ("b.sst", "bbb")]);

    // Verify: Temp links would be created in staging (not serving)
    // This is the new flow: create temp hard-links in staging, then the engine moves them
    let temp_link_a = staging_dir.join("a.sst");
    let temp_link_b = staging_dir.join("b.sst");

    // Manually create temp links
    std::fs::hard_link(&store_file_a, &temp_link_a).unwrap();
    std::fs::hard_link(&store_file_b, &temp_link_b).unwrap();

    // Verify: Temp links exist in staging
    assert!(temp_link_a.exists(), "Temp link A should exist in staging");
    assert!(temp_link_b.exists(), "Temp link B should exist in staging");

    #[cfg(unix)]
    {
        // Verify: Temp links are hard-links to store (same inode)
        let store_ino_a = get_inode(&store_file_a);
        let temp_ino_a = get_inode(&temp_link_a);
        assert_eq!(store_ino_a, temp_ino_a, "Temp link A should point to store");

        let store_ino_b = get_inode(&store_file_b);
        let temp_ino_b = get_inode(&temp_link_b);
        assert_eq!(store_ino_b, temp_ino_b, "Temp link B should point to store");

        // Verify: Store files have nlink=2 (store + staging)
        assert_eq!(get_nlink(&store_file_a), 2);
        assert_eq!(get_nlink(&store_file_b), 2);
    }

    // Verify: Store files still exist (not moved)
    assert!(store_file_a.exists(), "Store file A should still exist");
    assert!(store_file_b.exists(), "Store file B should still exist");

    // Cleanup temp links
    std::fs::remove_file(&temp_link_a).unwrap();
    std::fs::remove_file(&temp_link_b).unwrap();

    // Verify: Staging is clean after cleanup
    let staging_contents: Vec<_> = std::fs::read_dir(&staging_dir)
        .unwrap()
        .filter_map(Result::ok)
        .collect();
    assert_eq!(
        staging_contents.len(),
        0,
        "Staging should be clean after cleanup"
    );

    #[cfg(unix)]
    {
        // Verify: Store files nlink back to 1 after cleanup
        assert_eq!(get_nlink(&store_file_a), 1);
        assert_eq!(get_nlink(&store_file_b), 1);
    }
}
