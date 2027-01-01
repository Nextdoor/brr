use std::io::Write;
use std::path::Path;

use sha2::Digest;
use tempfile::{NamedTempFile, TempDir};

use super::*;

#[test]
fn test_verify_valid_checksum() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"test content").unwrap();
    file.flush().unwrap();

    // SHA256 of "test content"
    let checksum = Sha256Digest::parse(
        "sha256:6ae8a75555209fd6c44157c0aed8016e763ff435a19cf186f76863140143ff72",
    )
    .unwrap();

    assert!(verify_checksum(file.path(), &checksum).is_ok());
}

#[test]
fn test_verify_checksum_mismatch() {
    let mut file = NamedTempFile::new().unwrap();
    file.write_all(b"test content").unwrap();
    file.flush().unwrap();

    let wrong_checksum =
        Sha256Digest::from_hex("0000000000000000000000000000000000000000000000000000000000000000")
            .unwrap();

    let result = verify_checksum(file.path(), &wrong_checksum);
    assert!(result.is_err());

    match result.unwrap_err() {
        VerificationError::ChecksumMismatch { expected, actual } => {
            assert_eq!(expected, wrong_checksum);
            assert_eq!(actual.hex().len(), 64);
        }
        _ => panic!("Expected ChecksumMismatch error"),
    }
}

#[test]
fn test_verify_nonexistent_file() {
    let checksum =
        Sha256Digest::from_hex("0000000000000000000000000000000000000000000000000000000000000000")
            .unwrap();
    let result = verify_checksum(Path::new("/nonexistent/file"), &checksum);
    assert!(matches!(result, Err(VerificationError::IoError(_))));
}

#[test]
fn test_compute_sha256_empty_file() {
    let file = NamedTempFile::new().unwrap();

    // SHA256 of empty file
    let expected = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    let actual = compute_sha256(file.path()).unwrap();

    assert_eq!(actual.hex(), expected);
}

#[test]
fn test_compute_sha256_covers_the_whole_file() {
    // Around the 64 KiB read buffer. The data is not uniform, so hashing the
    // wrong part of the file changes the digest too.
    let data: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
    for len in [0, 65_536, 65_537, 200_000] {
        let mut file = NamedTempFile::new().unwrap();
        file.write_all(&data[..len]).unwrap();
        file.flush().unwrap();

        assert_eq!(
            compute_sha256(file.path()).unwrap(),
            Sha256Digest::from_hash(sha2::Sha256::digest(&data[..len])),
            "{len} bytes"
        );
    }
}

// ========================================================================
// verify_store_dir tests
// ========================================================================

fn make_digest(data: &[u8]) -> Sha256Digest {
    Sha256Digest::from_hash(sha2::Sha256::digest(data))
}

fn write_sst_file(dir: &Path, checksum: &Sha256Digest, data: &[u8]) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join(format!("{}.sst", checksum.hex())), data).unwrap();
}

#[test]
fn test_verify_store_dir_missing_dir() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("nonexistent");
    let staging_dir = tmp.path().join("staging");
    let expected = HashMap::new();

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 0);
    assert_eq!(result.orphans_removed, 0);
}

#[test]
fn test_verify_store_dir_empty_dir() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    std::fs::create_dir_all(&store_dir).unwrap();
    let expected = HashMap::new();

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 0);
    assert_eq!(result.files_valid, 0);
}

#[test]
fn test_verify_store_dir_all_valid() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    let data = b"valid file content";
    let digest = make_digest(data);
    write_sst_file(&store_dir, &digest, data);

    let mut expected = HashMap::new();
    expected.insert(digest.clone(), data.len() as u64);

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 1);
    assert_eq!(result.files_valid, 1);
    assert_eq!(result.orphans_removed, 0);
    assert_eq!(result.corrupt_removed, 0);
}

#[test]
fn test_verify_store_dir_orphan_removed() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    let data = b"orphaned data";
    let digest = make_digest(data);
    write_sst_file(&store_dir, &digest, data);

    // Empty expected set — the file is an orphan.
    let expected = HashMap::new();

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 1);
    assert_eq!(result.orphans_removed, 1);
    assert_eq!(result.bytes_removed, data.len() as u64);
    assert!(!store_dir.join(format!("{}.sst", digest.hex())).exists());
}

#[test]
fn test_verify_store_dir_size_mismatch() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    let data = b"truncated";
    let digest = make_digest(data);
    write_sst_file(&store_dir, &digest, data);

    // Expect a larger file.
    let mut expected = HashMap::new();
    expected.insert(digest.clone(), 9999);

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 1);
    assert_eq!(result.corrupt_removed, 1);
    assert!(!store_dir.join(format!("{}.sst", digest.hex())).exists());
}

#[test]
fn test_verify_store_dir_checksum_mismatch() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    // Write a file named with one checksum but containing different data.
    let real_data = b"actual content";
    let fake_data = b"wrong content!";
    let real_digest = make_digest(real_data);
    // Write wrong content under the real checksum name, but with matching size.
    assert_eq!(
        real_data.len(),
        fake_data.len(),
        "test requires same length"
    );
    write_sst_file(&store_dir, &real_digest, fake_data);

    let mut expected = HashMap::new();
    expected.insert(real_digest.clone(), real_data.len() as u64);

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 1);
    assert_eq!(result.corrupt_removed, 1);
    assert!(!store_dir
        .join(format!("{}.sst", real_digest.hex()))
        .exists());
}

#[test]
fn test_verify_store_dir_skips_unparseable() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    std::fs::create_dir_all(&store_dir).unwrap();

    // Write a file with an invalid checksum name.
    std::fs::write(store_dir.join("not-a-checksum.sst"), b"data").unwrap();

    let expected = HashMap::new();
    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    // Unparseable files are skipped, not counted or removed.
    assert_eq!(result.files_checked, 0);
    assert_eq!(result.orphans_removed, 0);
    assert!(store_dir.join("not-a-checksum.sst").exists());
}

#[test]
fn test_verify_store_dir_skips_non_sst() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    std::fs::create_dir_all(&store_dir).unwrap();

    std::fs::write(store_dir.join("readme.txt"), b"ignored").unwrap();

    let expected = HashMap::new();
    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 0);
    assert!(store_dir.join("readme.txt").exists());
}

#[test]
fn test_verify_store_dir_cleans_staging() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(staging_dir.join("leftover.sst"), b"partial download").unwrap();

    let expected = HashMap::new();
    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert!(result.staging_cleaned);
    assert!(!staging_dir.exists());
}

#[test]
fn test_verify_store_dir_no_staging_to_clean() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    std::fs::create_dir_all(&store_dir).unwrap();
    // No staging directory exists.

    let expected = HashMap::new();
    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert!(!result.staging_cleaned);
}

#[test]
fn test_verify_store_dir_mixed_valid_and_orphan() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    let valid_data = b"keep this file";
    let orphan_data = b"remove this file";
    let valid_digest = make_digest(valid_data);
    let orphan_digest = make_digest(orphan_data);

    write_sst_file(&store_dir, &valid_digest, valid_data);
    write_sst_file(&store_dir, &orphan_digest, orphan_data);

    let mut expected = HashMap::new();
    expected.insert(valid_digest.clone(), valid_data.len() as u64);

    let result = verify_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(result.files_checked, 2);
    assert_eq!(result.files_valid, 1);
    assert_eq!(result.orphans_removed, 1);
    assert!(store_dir
        .join(format!("{}.sst", valid_digest.hex()))
        .exists());
    assert!(!store_dir
        .join(format!("{}.sst", orphan_digest.hex()))
        .exists());
}

// ========================================================================
// scan_store_dir + verify_file_integrity unit tests
// ========================================================================

#[test]
fn test_scan_classifies_orphans_and_expected() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");

    let valid_data = b"expected file";
    let orphan_data = b"orphan file!!";
    let valid_digest = make_digest(valid_data);
    let orphan_digest = make_digest(orphan_data);

    write_sst_file(&store_dir, &valid_digest, valid_data);
    write_sst_file(&store_dir, &orphan_digest, orphan_data);

    let mut expected = HashMap::new();
    expected.insert(valid_digest.clone(), valid_data.len() as u64);

    let scan = scan_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(scan.files_to_verify.len(), 1);
    assert_eq!(scan.orphans_removed, 1);
    assert_eq!(scan.files_to_verify[0].checksum, valid_digest);
}

#[test]
fn test_verify_file_integrity_valid() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");

    let data = b"valid content for integrity check";
    let digest = make_digest(data);
    write_sst_file(&store_dir, &digest, data);

    let file = FileToVerify {
        path: store_dir.join(format!("{}.sst", digest.hex())),
        checksum: digest,
        expected_size: data.len() as u64,
    };

    assert!(matches!(
        verify_file_integrity(file),
        FileVerificationOutcome::Valid
    ));
}

#[test]
fn test_verify_file_integrity_corrupt() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");

    let real_data = b"real data here!";
    let fake_data = b"fake data here!";
    let digest = make_digest(real_data);
    write_sst_file(&store_dir, &digest, fake_data);

    let file = FileToVerify {
        path: store_dir.join(format!("{}.sst", digest.hex())),
        checksum: digest,
        expected_size: real_data.len() as u64,
    };

    assert!(matches!(
        verify_file_integrity(file),
        FileVerificationOutcome::Corrupt { .. }
    ));
}

#[test]
fn test_verify_file_integrity_stat_fails() {
    // File doesn't exist — metadata() fails.
    let digest = make_digest(b"some data");
    let file = FileToVerify {
        path: std::path::PathBuf::from("/nonexistent/path/to/file.sst"),
        checksum: digest,
        expected_size: 9,
    };

    match verify_file_integrity(file) {
        FileVerificationOutcome::Corrupt { reason, size, .. } => {
            assert!(reason.contains("cannot stat file"), "reason: {reason}");
            assert_eq!(size, 0);
        }
        FileVerificationOutcome::Valid => panic!("expected Corrupt"),
    }
}

#[test]
fn test_verify_file_integrity_unreadable_file() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");

    let data = b"secret content!!!";
    let digest = make_digest(data);
    write_sst_file(&store_dir, &digest, data);

    let path = store_dir.join(format!("{}.sst", digest.hex()));

    // Remove read permission.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();

    let file = FileToVerify {
        path: path.clone(),
        checksum: digest,
        expected_size: data.len() as u64,
    };

    match verify_file_integrity(file) {
        FileVerificationOutcome::Corrupt { reason, .. } => {
            assert!(
                reason.contains("cannot read file") || reason.contains("cannot stat"),
                "reason: {reason}"
            );
        }
        FileVerificationOutcome::Valid => panic!("expected Corrupt"),
    }

    // Restore permissions for cleanup.
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
}

#[cfg(target_os = "linux")]
#[test]
fn test_scan_fails_when_the_listing_breaks_off() {
    let tmp = TempDir::new().unwrap();
    let broken = crate::tests::broken_dir::BrokenDir::new();
    let result = scan_store_dir(broken.path(), &tmp.path().join("staging"), &HashMap::new());
    assert!(result.is_err());
}

#[test]
fn an_orphan_that_cannot_be_deleted_is_not_counted_as_removed() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    std::fs::create_dir(&store_dir).unwrap();
    let orphan = store_dir.join(format!("{}.sst", "ab".repeat(32)));
    std::fs::write(&orphan, b"orphan").unwrap();
    let scan = |mode| {
        std::fs::set_permissions(&store_dir, std::fs::Permissions::from_mode(mode)).unwrap();
        let scan = scan_store_dir(&store_dir, &tmp.path().join("staging"), &HashMap::new());
        let scan = scan.unwrap();
        (scan.orphans_removed, scan.orphan_bytes_removed)
    };
    assert_eq!(scan(0o555), (0, 0));
    assert!(orphan.exists());
    assert_eq!(scan(0o755), (1, 6));
    assert!(!orphan.exists());
}

#[test]
fn test_scan_fails_when_the_store_cannot_be_listed() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    std::fs::write(&store_dir, b"not a directory").unwrap();
    let result = scan_store_dir(&store_dir, &tmp.path().join("staging"), &HashMap::new());
    assert_eq!(
        result.err().map(|e| e.kind()),
        Some(io::ErrorKind::NotADirectory)
    );
}

/// Nothing that cannot be cleaned up stops the scan.
#[test]
fn test_scan_continues_past_what_it_cannot_clean_up() {
    let tmp = TempDir::new().unwrap();
    let store_dir = tmp.path().join("store");
    let staging_dir = tmp.path().join("staging");
    // Files are removed as files and directories as directories, so each of
    // these is the wrong kind.
    let orphan = store_dir.join(format!("{}.sst", make_digest(b"orphan").hex()));
    std::fs::create_dir_all(&orphan).unwrap();
    std::fs::write(&staging_dir, b"file").unwrap();
    let mut unparseable = vec![std::ffi::OsStr::new("not-a-checksum.sst")];
    if cfg!(target_os = "linux") {
        // macOS refuses to create such a name.
        unparseable.push(std::os::unix::ffi::OsStrExt::from_bytes(b"bad\xff.sst"));
    }
    for name in &unparseable {
        std::fs::write(store_dir.join(name), b"").unwrap();
    }
    let expected_digest = make_digest(b"expected");
    write_sst_file(&store_dir, &expected_digest, b"expected");

    let expected = HashMap::from([(expected_digest.clone(), 8)]);
    let scan = scan_store_dir(&store_dir, &staging_dir, &expected).unwrap();
    assert_eq!(scan.files_to_verify.len(), 1);
    assert_eq!(scan.files_to_verify[0].checksum, expected_digest);
    assert!(!scan.staging_cleaned);
    assert!(orphan.exists() && staging_dir.exists());
    assert_eq!(scan.orphans_removed, 0);
    for name in unparseable {
        assert!(store_dir.join(name).exists());
    }
}
