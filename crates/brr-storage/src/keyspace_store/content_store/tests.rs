//! Tests for the content-addressable store (path layout, insert, GC).
//!
//! Download/verify/fetch behaviour is tested in
//! `keyspace_store::downloader::tests`.

use std::collections::HashSet;
use std::fs;

use sha2::Digest;
use tempfile::TempDir;

use super::*;

fn make_file_info(data: &[u8], filename: &str) -> FileInfo {
    let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(data));
    let url = format!("file:///path/{}", filename);
    FileInfo::with_digest(&url, checksum, data.len() as u64).unwrap()
}

/// Helper to create a ContentStore for tests
fn create_test_store(temp: &TempDir) -> ContentStore {
    ContentStore::new(temp.path().join("store"), temp.path().join("staging"))
}

#[test]
fn test_file_path() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"test", "test.sst");

    let path = store.file_path(&file);
    assert!(path.to_string_lossy().ends_with(".sst"));
    assert!(path.to_string_lossy().contains(file.checksum_hex()));
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_new() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let data = b"test data";
    let source = temp.path().join("source.sst");
    fs::write(&source, data).unwrap();

    let file = make_file_info(data, "source.sst");
    let added = store.insert(&source, &file).unwrap();

    assert!(added);
    assert!(!source.exists());
    assert!(store.contains(&file));
}

#[test]
fn test_insert_duplicate() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let data = b"existing data";
    let file = make_file_info(data, "existing.sst");

    // Create existing store file
    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();
    fs::write(store.file_path(&file), data).unwrap();

    // Create source file with same content
    let source = temp.path().join("source.sst");
    fs::write(&source, data).unwrap();

    // Insert (duplicate)
    let added = store.insert(&source, &file).unwrap();
    assert!(!added, "Should return false for duplicate");

    // Verify source removed
    assert!(!source.exists());
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_size_mismatch_replaces() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let data = b"correct data";
    let file = make_file_info(data, "mismatch.sst");

    // Create a store file with wrong size (simulating corruption/truncation)
    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();
    fs::write(store.file_path(&file), b"short").unwrap();

    // Verify the corrupt file is detected as not valid
    assert!(
        !store.contains(&file),
        "truncated file should not pass size check"
    );

    // Create correct source file
    let source = temp.path().join("source.sst");
    fs::write(&source, data).unwrap();

    // insert should detect size mismatch, remove bad copy, and replace
    let added = store.insert(&source, &file).unwrap();
    assert!(
        added,
        "should report file as newly added after replacing corrupt copy"
    );
    assert!(!source.exists(), "source should be cleaned up");
    assert!(store.contains(&file), "store should now contain valid file");

    // Verify the store file has the correct content
    let stored_content = fs::read(store.file_path(&file)).unwrap();
    assert_eq!(
        stored_content, data,
        "store file should contain correct data"
    );
}

/// Two threads racing on insert for the same store destination from
/// separate staging copies must both succeed — one links, the other
/// detects the winner via the fast-path size check or the EEXIST retry.
#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_concurrent_same_dest() {
    use std::sync::Arc;
    use std::thread;

    let temp = TempDir::new().unwrap();
    let store = Arc::new(create_test_store(&temp));

    let data = b"concurrent race data";
    let file = make_file_info(data, "race.sst");

    // Two distinct staging copies (simulating two concurrent downloads).
    let staging1 = temp.path().join("staging_a.sst");
    let staging2 = temp.path().join("staging_b.sst");
    fs::write(&staging1, data).unwrap();
    fs::write(&staging2, data).unwrap();

    let store1 = Arc::clone(&store);
    let store2 = Arc::clone(&store);
    let file1 = file.clone();
    let file2 = file.clone();

    let h1 = thread::spawn(move || store1.insert(&staging1, &file1));
    let h2 = thread::spawn(move || store2.insert(&staging2, &file2));

    let r1 = h1.join().unwrap();
    let r2 = h2.join().unwrap();

    assert!(r1.is_ok(), "thread 1 insert failed: {:?}", r1);
    assert!(r2.is_ok(), "thread 2 insert failed: {:?}", r2);

    // Store entry must exist with correct content.
    assert!(store.contains(&file), "store should contain the file");
    let stored_content = fs::read(store.file_path(&file)).unwrap();
    assert_eq!(stored_content, data, "store file content must match source");

    // Exactly one thread should have reported "added" (true); the other
    // saw it already in store and returned false. Both outcomes are valid
    // so we just check neither errored (asserted above).
    let either_added = r1.unwrap() || r2.unwrap();
    assert!(either_added, "at least one thread must have added the file");
}

// ========================================================================
// GC tests
// ========================================================================

#[test]
#[cfg_attr(miri, ignore = "calls cachestat (raw syscall 451)")]
fn test_gc_removes_orphaned_files() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    // Add three files to store.
    let data_a = b"file A content";
    let data_b = b"file B content";
    let data_c = b"file C content";
    let fi_a = make_file_info(data_a, "a.sst");
    let fi_b = make_file_info(data_b, "b.sst");
    let fi_c = make_file_info(data_c, "c.sst");

    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();
    fs::write(store.file_path(&fi_a), data_a).unwrap();
    fs::write(store.file_path(&fi_b), data_b).unwrap();
    fs::write(store.file_path(&fi_c), data_c).unwrap();

    // Live set is {B, C} — A should be removed.
    let live: HashSet<Sha256Digest> = [fi_b.checksum.clone(), fi_c.checksum.clone()].into();
    let gc = store.gc_orphaned_files(&live).unwrap();

    assert_eq!(gc.removed_files, 1);
    assert_eq!(gc.removed_bytes, data_a.len() as u64);
    assert!(
        gc.removed_resident_bytes <= gc.removed_bytes,
        "residency cannot exceed the bytes deleted: {gc:?}"
    );
    assert!(!store.file_path(&fi_a).exists());
    assert!(store.file_path(&fi_b).exists());
    assert!(store.file_path(&fi_c).exists());
}

#[test]
fn test_gc_reports_the_residency_of_deleted_files_only() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    // Half of every file is resident, except the 7-byte one, which is cold.
    store
        .residency_override
        .set(|path, size| {
            assert!(path.exists(), "residency must be measured before deletion");
            if size == 7 {
                0
            } else {
                size / 2
            }
        })
        .unwrap();

    let files = [
        &b"orphan of 20 bytes.."[..],
        &b"orphan of thirty bytes........"[..],
        &b"7 bytes"[..],
        &b"a live file that is not deleted"[..],
    ]
    .map(|data| (make_file_info(data, "f.sst"), data));
    fs::create_dir_all(temp.path().join("store")).unwrap();
    for (file, data) in &files {
        fs::write(store.file_path(file), data).unwrap();
    }

    let live: HashSet<Sha256Digest> = [files[3].0.checksum.clone()].into();
    let gc = store.gc_orphaned_files(&live).unwrap();

    assert_eq!(gc.removed_files, 3);
    assert_eq!(gc.removed_bytes, 20 + 30 + 7);
    assert_eq!(gc.removed_resident_bytes, 10 + 15);
    assert_eq!(
        gc.resident_by_checksum,
        [
            (files[0].0.checksum.clone(), 10),
            (files[1].0.checksum.clone(), 15),
        ]
        .into()
    );
}

#[test]
fn test_gc_no_orphans() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let data = b"live file";
    let fi = make_file_info(data, "live.sst");

    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();
    fs::write(store.file_path(&fi), data).unwrap();

    let live: HashSet<Sha256Digest> = [fi.checksum.clone()].into();
    let gc = store.gc_orphaned_files(&live).unwrap();

    assert_eq!(gc.removed_files, 0);
    assert_eq!(gc.removed_bytes, 0);
    assert_eq!(gc.removed_resident_bytes, 0);
    assert!(store.file_path(&fi).exists());
}

#[test]
fn test_gc_empty_store_dir() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    // Store directory does not exist — should report nothing removed, no error.
    let gc = store.gc_orphaned_files(&HashSet::new()).unwrap();
    assert_eq!(gc, crate::keyspace_store::GcOutcome::default());
    assert!(gc.is_empty());
}

#[test]
fn test_gc_skips_non_sst_files() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();

    // Write a non-.sst file into the store directory.
    let non_sst = store_dir.join("metadata.json");
    fs::write(&non_sst, b"{}").unwrap();

    let gc = store.gc_orphaned_files(&HashSet::new()).unwrap();
    assert_eq!(gc.removed_files, 0);
    assert!(non_sst.exists(), "non-SST files should not be deleted");
}

#[test]
fn test_gc_skips_unparseable_filenames() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);

    let store_dir = temp.path().join("store");
    fs::create_dir_all(&store_dir).unwrap();

    // Write an .sst file with a name that isn't a valid checksum.
    let bad_name = store_dir.join("not-a-checksum.sst");
    fs::write(&bad_name, b"data").unwrap();

    let gc = store.gc_orphaned_files(&HashSet::new()).unwrap();
    assert_eq!(gc.removed_files, 0);
    assert!(bad_name.exists(), "unparseable files should not be deleted");
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "spawns a process")]
fn test_gc_fails_when_the_listing_breaks_off() {
    let temp = TempDir::new().unwrap();
    let broken = crate::tests::broken_dir::BrokenDir::new();
    let store = ContentStore::new(broken.path().to_path_buf(), temp.path().join("staging"));
    assert!(store.gc_orphaned_files(&HashSet::new()).is_err());
}

/// The next download then reports the problem; clearing is only a courtesy.
#[test]
fn test_clear_staging_survives_what_it_cannot_remove() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    // A file cannot be removed as a directory.
    fs::write(store.staging_dir(), b"file").unwrap();
    store.clear_staging();
    assert!(store.staging_dir().exists());
}

/// Another writer can create the destination after `insert` found it absent. A
/// dangling symlink stands in for that: it cannot be read, but linking over it
/// fails because the name is taken.
#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_replaces_a_bad_file_that_appeared_after_the_check() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"verified", "a.sst");
    let source = temp.path().join("source.sst");
    fs::write(&source, b"verified").unwrap();
    fs::create_dir(temp.path().join("store")).unwrap();
    std::os::unix::fs::symlink(temp.path().join("nowhere"), store.file_path(&file)).unwrap();

    assert!(store.insert(&source, &file).unwrap());
    let stored = store.file_path(&file);
    assert!(!fs::symlink_metadata(&stored).unwrap().is_symlink());
    assert_eq!(fs::read(&stored).unwrap(), b"verified");
    assert!(!source.exists());
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_replaces_a_truncated_file_that_appeared_after_the_check() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"verified", "a.sst");
    let source = temp.path().join("source.sst");
    fs::write(&source, b"verified").unwrap();
    fs::create_dir(temp.path().join("store")).unwrap();
    fs::write(store.file_path(&file), b"verif").unwrap();

    assert!(store.insert_after_lost_race(&source, &file).unwrap());
    assert_eq!(fs::read(store.file_path(&file)).unwrap(), b"verified");
    assert!(!source.exists());
}

#[test]
fn test_insert_keeps_a_good_file_that_appeared_after_the_check() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"verified", "a.sst");
    let source = temp.path().join("source.sst");
    fs::write(&source, b"verified").unwrap();
    fs::create_dir(temp.path().join("store")).unwrap();
    // Same size, so it counts as valid; different bytes, to tell them apart.
    fs::write(store.file_path(&file), b"winner's").unwrap();

    assert!(!store.insert_after_lost_race(&source, &file).unwrap());
    assert_eq!(fs::read(store.file_path(&file)).unwrap(), b"winner's");
    assert!(!source.exists());
}

#[test]
#[cfg_attr(
    miri,
    ignore = "hard-links files (linkat), which Miri does not support"
)]
fn test_insert_without_a_source_fails() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    let file = make_file_info(b"data", "a.sst");
    let err = store
        .insert(&temp.path().join("missing.sst"), &file)
        .unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotFound);
    assert!(!store.contains(&file));
}

#[test]
fn test_gc_fails_when_the_store_cannot_be_listed() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    fs::write(temp.path().join("store"), b"not a directory").unwrap();

    let err = store.gc_orphaned_files(&HashSet::new()).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::NotADirectory);
}

/// One orphan that cannot be deleted fails the GC, so that it is retried, but
/// does not stop the others from being deleted.
#[test]
fn test_gc_deletes_what_it_can_and_reports_the_failure() {
    let temp = TempDir::new().unwrap();
    let store = create_test_store(&temp);
    store.residency_override.set(|_, _| 3).unwrap();
    let stuck = store.file_path(&make_file_info(b"stuck", "a.sst"));
    // A directory cannot be unlinked.
    fs::create_dir_all(&stuck).unwrap();
    let orphans = [&b"one"[..], b"two"].map(|data| {
        let path = store.file_path(&make_file_info(data, "b.sst"));
        fs::write(&path, data).unwrap();
        path
    });
    let mut unparseable = vec![std::ffi::OsStr::new("not-a-checksum.sst")];
    if cfg!(target_os = "linux") {
        // macOS refuses to create such a name.
        unparseable.push(std::os::unix::ffi::OsStrExt::from_bytes(b"bad\xff.sst"));
    }
    for name in &unparseable {
        fs::write(temp.path().join("store").join(name), b"").unwrap();
    }

    assert!(store.gc_orphaned_files(&HashSet::new()).is_err());
    assert!(stuck.exists());
    assert!(orphans.iter().all(|path| !path.exists()));
    for name in unparseable {
        assert!(temp.path().join("store").join(name).exists());
    }
}

#[test]
fn test_gc_outcome_is_empty_only_without_removals() {
    let one_empty_file = GcOutcome {
        removed_files: 1,
        ..GcOutcome::default()
    };
    assert!(!one_empty_file.is_empty());
    assert!(GcOutcome::default().is_empty());
}

#[test]
#[cfg_attr(miri, ignore = "calls cachestat (raw syscall 451)")]
fn test_measured_residency_is_the_files_own() {
    // tmpfs reports residency; overlayfs, the usual home of temporary files in
    // a container, reports none, and the test could then prove nothing.
    let shm = Path::new("/dev/shm");
    let temp = if shm.is_dir() {
        TempDir::new_in(shm).unwrap()
    } else {
        TempDir::new().unwrap()
    };
    let path = temp.path().join("a.sst");
    let size = 3 * brr_sstfile::pagecache::page_size() as u64 + 1;
    fs::write(&path, vec![1; size as usize]).unwrap();

    // Just written, so all of it is cached wherever that can be measured. The
    // first probe settles the answer for the whole process, so in a process
    // shared with other tests it may be about another filesystem. `cargo nextest`
    // runs each test in its own process, so there this check is never weakened.
    let measurable = brr_sstfile::pagecache::probe_cachestat_in(temp.path());
    let expected = if measurable { size } else { 0 };
    assert_eq!(measure_resident_bytes(&path, size), expected);
    assert_eq!(measure_resident_bytes(&path, 0), 0);

    // Only the first page of this one was ever written.
    let sparse = temp.path().join("sparse.sst");
    let page = brr_sstfile::pagecache::page_size() as u64;
    fs::write(&sparse, vec![1; page as usize]).unwrap();
    let file = fs::OpenOptions::new().write(true).open(&sparse).unwrap();
    file.set_len(size).unwrap();
    let expected = if measurable { page } else { 0 };
    assert_eq!(measure_resident_bytes(&sparse, size), expected);
    assert_eq!(measure_resident_bytes(&temp.path().join("gone"), size), 0);
}
