use super::*;

fn make_valid_checksum() -> &'static str {
    "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
}

fn make_valid_file_info() -> FileInfo {
    FileInfo::new("file:///path/to/test.sst", make_valid_checksum(), 100).unwrap()
}

// ====================================================================
// Sha256Digest tests
// ====================================================================

#[test]
fn test_sha256_digest_parse_valid() {
    let d = Sha256Digest::parse(
        "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
    )
    .unwrap();
    assert_eq!(
        d.hex(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
}

#[test]
fn test_sha256_digest_parse_no_prefix() {
    let result =
        Sha256Digest::parse("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890");
    assert!(matches!(result, Err(ManifestError::InvalidChecksum(_))));
}

#[test]
fn test_sha256_digest_from_hex_valid() {
    let d =
        Sha256Digest::from_hex("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
            .unwrap();
    assert_eq!(
        d.hex(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
}

#[test]
fn test_sha256_digest_from_hex_wrong_length() {
    let result = Sha256Digest::from_hex("abc123");
    assert!(matches!(result, Err(ManifestError::InvalidChecksum(_))));
}

#[test]
fn test_sha256_digest_from_hex_non_hex() {
    let result =
        Sha256Digest::from_hex("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz");
    assert!(matches!(result, Err(ManifestError::InvalidChecksum(_))));
}

#[test]
fn test_sha256_digest_normalizes_case() {
    let d =
        Sha256Digest::from_hex("ABCDEF1234567890ABCDEF1234567890ABCDEF1234567890ABCDEF1234567890")
            .unwrap();
    assert_eq!(
        d.hex(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
}

#[test]
fn test_sha256_digest_display() {
    let d =
        Sha256Digest::from_hex("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
            .unwrap();
    assert_eq!(
        d.to_string(),
        "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
}

#[test]
fn test_sha256_digest_equality() {
    let a =
        Sha256Digest::from_hex("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
            .unwrap();
    let b = Sha256Digest::parse(
        "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
    )
    .unwrap();
    assert_eq!(a, b);
}

#[test]
fn test_sha256_digest_from_hash() {
    use sha2::{Digest, Sha256};
    let hash = Sha256::digest(b"test content");
    let d = Sha256Digest::from_hash(hash);
    assert_eq!(d.hex().len(), 64);
    assert_eq!(
        d.hex(),
        "6ae8a75555209fd6c44157c0aed8016e763ff435a19cf186f76863140143ff72"
    );
}

#[test]
fn test_sha256_digest_serde_roundtrip() {
    let d =
        Sha256Digest::from_hex("abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890")
            .unwrap();
    let json = serde_json::to_string(&d).unwrap();
    assert_eq!(
        json,
        "\"sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890\""
    );
    let parsed: Sha256Digest = serde_json::from_str(&json).unwrap();
    assert_eq!(d, parsed);
}

// ====================================================================
// FileInfo tests
// ====================================================================

#[test]
fn test_file_info_new_valid() {
    let file = FileInfo::new("s3://bucket/path/file.sst", make_valid_checksum(), 100).unwrap();

    assert_eq!(
        file.checksum_hex(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
    assert_eq!(
        file.store_filename(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890.sst"
    );
}

#[test]
fn test_file_info_new_invalid_checksum_prefix() {
    let result = FileInfo::new("file:///path/file.sst", "md5:abc", 100);
    assert!(matches!(
        result.unwrap_err(),
        ManifestError::InvalidChecksum(_)
    ));
}

#[test]
fn test_file_info_new_invalid_checksum_length() {
    let result = FileInfo::new("file:///path/file.sst", "sha256:abc123", 100);
    assert!(matches!(
        result.unwrap_err(),
        ManifestError::InvalidChecksum(_)
    ));
}

#[test]
fn test_file_info_new_invalid_empty_path() {
    let result = FileInfo::new("", make_valid_checksum(), 100);
    assert!(matches!(result.unwrap_err(), ManifestError::InvalidUrl(_)));
}

#[test]
fn test_file_info_new_invalid_relative_path() {
    // Relative paths are not valid URLs
    let result = FileInfo::new("relative/path.sst", make_valid_checksum(), 100);
    assert!(matches!(result.unwrap_err(), ManifestError::InvalidUrl(_)));
}

#[test]
fn test_file_info_new_invalid_no_path() {
    // URL with just "/" path should be rejected
    let result = FileInfo::new("s3://bucket/", make_valid_checksum(), 100);
    assert!(matches!(result.unwrap_err(), ManifestError::InvalidUrl(_)));
}

#[test]
fn test_file_info_new_rejects_non_roundtripping_url() {
    // Parses to host="a", path="/v|/x", which serializes to
    // `file://a/v|/x` — and reparsing THAT normalizes the WHATWG Windows
    // drive letter `v|` to `v:`, yielding a different path (`/v:/x`).
    // Found by the manifest_parse fuzzer (originally with `file://a//v://x`,
    // which url 2.5.9 made roundtrip-stable).
    let result = FileInfo::new("file://a//v|/x", make_valid_checksum(), 100);
    assert!(matches!(result.unwrap_err(), ManifestError::InvalidUrl(_)));
}

#[test]
fn test_checksum_hex_extraction() {
    let file = make_valid_file_info();
    assert_eq!(
        file.checksum_hex(),
        "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
    );
}

#[test]
fn test_file_info_serde_roundtrip() {
    let file = make_valid_file_info();
    let json = serde_json::to_string(&file).unwrap();

    // Deserialize should re-validate
    let parsed: FileInfo = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed.checksum_hex(), file.checksum_hex());
    assert_eq!(parsed, file);
}

#[test]
fn test_versioned_file_set_total_size() {
    let fileset = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![
            FileInfo::new("file:///a.sst", make_valid_checksum(), 100).unwrap(),
            FileInfo::new("file:///b.sst", make_valid_checksum(), 200).unwrap(),
        ],
    );
    assert_eq!(fileset.total_size(), 300);
}

#[test]
fn test_versioned_file_set_equality() {
    let files1 = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![FileInfo::new("file:///base.sst", make_valid_checksum(), 100).unwrap()],
    );

    let files2 = VersionedFileSet::single_group(
        "v2".to_string(),
        vec![FileInfo::new("file:///base.sst", make_valid_checksum(), 100).unwrap()],
    );

    let files3 = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![FileInfo::new("file:///other.sst", make_valid_checksum(), 200).unwrap()],
    );

    assert_ne!(files1, files2); // Different version
    assert_ne!(files1, files3); // Different files
    assert_eq!(files1, files1); // Same
}

#[test]
fn test_versioned_file_set_all_files() {
    let fileset = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![
            FileInfo::new("file:///a.sst", make_valid_checksum(), 100).unwrap(),
            FileInfo::new("file:///b.sst", make_valid_checksum(), 50).unwrap(),
        ],
    );
    let all = fileset.all_files();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].url().as_str(), "file:///a.sst");
    assert_eq!(all[1].url().as_str(), "file:///b.sst");
}

#[test]
fn test_file_info_scheme() {
    let file = FileInfo::new("file:///path/to/file.sst", make_valid_checksum(), 100).unwrap();
    assert_eq!(file.scheme(), "file");

    let s3_file =
        FileInfo::new("s3://bucket/path/to/file.sst", make_valid_checksum(), 100).unwrap();
    assert_eq!(s3_file.scheme(), "s3");
}

#[test]
fn test_file_info_scheme_case_insensitive() {
    // URL schemes are normalized to lowercase per RFC 3986
    let file = FileInfo::new("FILE:///path/to/file.sst", make_valid_checksum(), 100).unwrap();
    assert_eq!(file.scheme(), "file");

    let s3_file =
        FileInfo::new("S3://bucket/path/to/file.sst", make_valid_checksum(), 100).unwrap();
    assert_eq!(s3_file.scheme(), "s3");
}

#[test]
fn digest_debug_shows_the_hex_without_the_prefix() {
    let digest = Sha256Digest::parse(make_valid_checksum()).unwrap();
    let hex = "abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890";
    assert_eq!(format!("{digest:?}"), format!("Sha256Digest({hex})"));
    assert_eq!(digest.to_string(), make_valid_checksum());
}

#[test]
fn file_set_counts_the_files_of_every_group() {
    let group = |start, end, files: usize| {
        VersionedSlotGroup::new(start, end, vec![make_valid_file_info(); files])
    };
    let empty = VersionedFileSet::with_slot_groups(
        "v1".into(),
        2,
        vec![group(0, 8191, 0), group(8192, 16383, 0)],
    );
    assert!(empty.is_empty());
    assert_eq!(empty.file_count(), 0);

    // Only the last group has files: looking at the first alone is not enough.
    let filled = VersionedFileSet::with_slot_groups(
        "v1".into(),
        3,
        vec![group(0, 1, 0), group(2, 3, 1), group(4, 5, 2)],
    );
    assert!(!filled.is_empty());
    assert_eq!(filled.file_count(), 3);
    assert_eq!(filled.total_size(), 300);
}
