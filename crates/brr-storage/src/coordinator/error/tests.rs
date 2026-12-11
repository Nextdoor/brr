use super::*;

// ---- ManifestRejection Display ----

#[test]
fn test_manifest_rejection_display_invalid_format() {
    let r = ManifestRejection::InvalidFormat("bad json".to_string());
    assert_eq!(r.to_string(), "invalid format: bad json");
}

#[test]
fn test_manifest_rejection_display_checksum_mismatch() {
    let r = ManifestRejection::ChecksumMismatch {
        expected: "abc".to_string(),
        actual: "def".to_string(),
    };
    let s = r.to_string();
    assert!(s.contains("abc"));
    assert!(s.contains("def"));
}

#[test]
fn test_manifest_rejection_display_invalid_file_reference() {
    let r = ManifestRejection::InvalidFileReference {
        path: "ftp://bad".to_string(),
        reason: "unsupported scheme".to_string(),
    };
    let s = r.to_string();
    assert!(s.contains("ftp://bad"));
    assert!(s.contains("unsupported scheme"));
}

#[test]
fn test_manifest_rejection_display_empty_manifest() {
    let r = ManifestRejection::EmptyManifest;
    assert_eq!(r.to_string(), "manifest contains zero keyspaces");
}

#[test]
fn test_manifest_rejection_display_slot_group_count_mismatch() {
    let r = ManifestRejection::SlotGroupCountMismatch {
        keyspace: "users".to_string(),
        expected_slot_groups: 1,
        actual_slot_groups: 3,
    };
    let s = r.to_string();
    assert!(s.contains("users"));
    assert!(s.contains("proposed manifest has 3"));
    assert!(s.contains("configured with 1"));
}

#[test]
fn test_manifest_rejection_display_duplicate_keyspace_name() {
    let r = ManifestRejection::DuplicateKeyspaceName {
        keyspace: "dup".to_string(),
    };
    let s = r.to_string();
    assert!(s.contains("dup"));
    assert!(s.contains("multiple entries"));
}

// ---- RejectionReason Display ----

#[test]
fn test_rejection_reason_display_invalid_checksum() {
    let r = RejectionReason::InvalidChecksum("missing prefix".to_string());
    assert_eq!(r.to_string(), "invalid checksum: missing prefix");
}

#[test]
fn test_rejection_reason_display_invalid_path() {
    let r = RejectionReason::InvalidPath("contains ..".to_string());
    assert_eq!(r.to_string(), "invalid path: contains ..");
}

#[test]
fn test_rejection_reason_display_query_protection() {
    let r = RejectionReason::QueryProtection {
        keyspace: "hot_ns".to_string(),
        last_query_secs_ago: 30,
    };
    let s = r.to_string();
    assert!(s.contains("hot_ns"));
    assert!(s.contains("30s ago"));
}

#[test]
fn test_rejection_reason_display_validation_error() {
    let r = RejectionReason::ValidationError("slots overlap".to_string());
    assert_eq!(r.to_string(), "validation error: slots overlap");
}

// ---- CoordinatorError Display ----

#[test]
fn test_coordinator_error_display() {
    let e = CoordinatorError::Discovery("timeout".to_string());
    assert!(e.to_string().contains("timeout"));

    let e = CoordinatorError::Fetch {
        keyspace: "ns1".to_string(),
        message: "403".to_string(),
    };
    assert!(e.to_string().contains("ns1"));
    assert!(e.to_string().contains("403"));

    let e = CoordinatorError::Parse {
        keyspace: "ns2".to_string(),
        message: "invalid json".to_string(),
    };
    assert!(e.to_string().contains("ns2"));

    let e = CoordinatorError::Reconciliation {
        keyspace: "ns3".to_string(),
        reason: "too many removals".to_string(),
    };
    assert!(e.to_string().contains("ns3"));

    let e = CoordinatorError::Execution {
        keyspace: "ns4".to_string(),
        message: "ingest failed".to_string(),
    };
    assert!(e.to_string().contains("ns4"));

    let e = CoordinatorError::ManifestRejected(ManifestRejection::EmptyManifest);
    assert!(e.to_string().contains("zero keyspaces"));

    let e = CoordinatorError::KeyspaceNotFound("gone".to_string());
    assert!(e.to_string().contains("gone"));

    let e = CoordinatorError::Other("something broke".to_string());
    assert!(e.to_string().contains("something broke"));
}
