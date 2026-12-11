use super::*;
use brr_storage::KeyspaceManifest;
use url::Url;

fn manifest_from_json(json: &str) -> KeyspaceManifest {
    KeyspaceManifest::from_json(json).expect("test manifest should parse")
}

#[test]
fn test_url_to_path() {
    let url = Url::parse("file:///tmp/test.sst").unwrap();
    let path = url_to_path(&url).unwrap();
    assert_eq!(path, PathBuf::from("/tmp/test.sst"));
}

#[test]
fn test_url_to_path_invalid() {
    let url = Url::parse("s3://bucket/key").unwrap();
    let result = url_to_path(&url);
    assert!(result.is_err());
}

#[test]
fn test_load_manifest_to_valkey_returns_zero_for_empty_file_lists() {
    let manifest = manifest_from_json(
        r#"{
            "keyspace": "users",
            "version": "2024-01-15T10:00:00Z",
            "num_slot_groups": 1,
            "slot_groups": [
                {
                    "start_slot": 0,
                    "end_slot": 16383,
                    "base": []
                }
            ]
        }"#,
    );

    let result = load_manifest_to_valkey(
        &manifest,
        "redis://127.0.0.1:6379",
        0,
        &LoadConfig {
            show_progress: false,
            ..LoadConfig::default()
        },
    )
    .expect("empty manifest should short-circuit without Valkey access");

    assert_eq!(result.keys_loaded, 0);
    assert_eq!(result.bytes_loaded, 0);
}

#[test]
fn test_load_manifest_to_valkey_rejects_non_file_urls_before_valkey_connect() {
    let manifest = manifest_from_json(
        r#"{
            "keyspace": "users",
            "version": "2024-01-15T10:00:00Z",
            "num_slot_groups": 1,
            "slot_groups": [
                {
                    "start_slot": 0,
                    "end_slot": 16383,
                    "base": [
                        {
                            "path": "s3://bucket/users/base.sst",
                            "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                            "size_bytes": 1024
                        }
                    ]
                }
            ]
        }"#,
    );

    let err = load_manifest_to_valkey(
        &manifest,
        "redis://definitely-not-a-real-host.invalid:6379",
        0,
        &LoadConfig {
            show_progress: false,
            ..LoadConfig::default()
        },
    )
    .expect_err("non-file URLs should fail before attempting Valkey IO");

    assert!(
        err.to_string().contains("Only file:// URLs are supported"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_manifest_sst_paths_preserve_slot_group_order() {
    let manifest = manifest_from_json(
        r#"{
            "keyspace": "users",
            "version": "2024-01-15T10:00:00Z",
            "num_slot_groups": 2,
            "slot_groups": [
                {
                    "start_slot": 0,
                    "end_slot": 8191,
                    "base": [
                        {
                            "path": "file:///tmp/00000_08191/base.sst",
                            "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                            "size_bytes": 1024
                        }
                    ]
                },
                {
                    "start_slot": 8192,
                    "end_slot": 16383,
                    "base": [
                        {
                            "path": "file:///tmp/08192_16383/base.sst",
                            "checksum": "sha256:fedcba0987654321fedcba0987654321fedcba0987654321fedcba0987654321",
                            "size_bytes": 2048
                        }
                    ]
                }
            ]
        }"#,
    );

    let sst_paths = manifest_sst_paths(&manifest).unwrap();
    assert_eq!(
        sst_paths,
        vec![
            PathBuf::from("/tmp/00000_08191/base.sst"),
            PathBuf::from("/tmp/08192_16383/base.sst"),
        ]
    );
}
