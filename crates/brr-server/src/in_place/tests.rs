use super::*;
use brr_storage::manifest::SlotGroupSpec;

fn make_checksum() -> &'static str {
    "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890"
}

fn make_checksum_2() -> &'static str {
    "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef"
}

#[test]
fn test_parse_args_minimal() {
    let args: Vec<String> = vec!["/data/manifest.json".into()];
    let parsed = parse_args(&args).unwrap();
    assert_eq!(parsed.manifest, PathBuf::from("/data/manifest.json"));
    assert_eq!(parsed.bind, "0.0.0.0:6379".parse::<SocketAddr>().unwrap());
}

#[test]
fn test_parse_args_with_bind() {
    let args: Vec<String> = vec![
        "/data/manifests".into(),
        "--bind".into(),
        "127.0.0.1:6380".into(),
    ];
    let parsed = parse_args(&args).unwrap();
    assert_eq!(parsed.manifest, PathBuf::from("/data/manifests"));
    assert_eq!(parsed.bind, "127.0.0.1:6380".parse::<SocketAddr>().unwrap());
}

#[test]
fn test_parse_args_no_manifest() {
    let args: Vec<String> = vec!["--bind".into(), "0.0.0.0:6379".into()];
    assert!(parse_args(&args).is_err());
}

#[test]
fn test_parse_args_unknown_option() {
    let args: Vec<String> = vec!["/data/m.json".into(), "--unknown".into()];
    assert!(parse_args(&args).is_err());
}

#[test]
fn test_parse_args_bind_requires_value() {
    let args: Vec<String> = vec!["/data/m.json".into(), "--bind".into()];
    let err = parse_args(&args).err().unwrap().to_string();
    assert!(
        err.contains("--bind requires a value"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_parse_args_invalid_bind_address() {
    let args: Vec<String> = vec!["/data/m.json".into(), "--bind".into(), "not-an-addr".into()];
    let err = parse_args(&args).err().unwrap().to_string();
    assert!(
        err.contains("invalid bind address"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_parse_args_last_manifest_wins() {
    let args: Vec<String> = vec![
        "/data/first.json".into(),
        "/data/second.json".into(),
        "--bind".into(),
        "127.0.0.1:6380".into(),
    ];
    let parsed = parse_args(&args).unwrap();
    assert_eq!(parsed.manifest, PathBuf::from("/data/second.json"));
    assert_eq!(parsed.bind, "127.0.0.1:6380".parse::<SocketAddr>().unwrap());
}

#[test]
fn test_manifest_versioned_files() {
    let manifest = KeyspaceManifest {
        keyspace: "ks".to_string(),
        version: "v42".to_string(),
        remove: false,
        num_slot_groups: 2,
        slot_groups: vec![
            SlotGroupSpec {
                start_slot: 0,
                end_slot: 8191,
                base: vec![
                    FileInfo::new("file:///shard0_a.sst", make_checksum(), 100).unwrap(),
                    FileInfo::new("file:///shard0_b.sst", make_checksum_2(), 50).unwrap(),
                ],
            },
            SlotGroupSpec {
                start_slot: 8192,
                end_slot: 16383,
                base: vec![FileInfo::new("file:///shard1_base.sst", make_checksum(), 200).unwrap()],
            },
        ],
        stale_after_secs: None,
    };

    let files = manifest.versioned_files();
    assert_eq!(files.version, "v42");
    assert_eq!(files.all_files().len(), 3);
}

#[test]
fn test_manifest_versioned_files_empty() {
    let manifest = KeyspaceManifest {
        keyspace: "empty".to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: 1,
        slot_groups: vec![],
        stale_after_secs: None,
    };

    let files = manifest.versioned_files();
    assert!(files.is_empty());
    assert_eq!(files.all_files().len(), 0);
}

#[test]
fn test_load_manifests_single_file() {
    let dir = tempfile::tempdir().unwrap();
    let manifest_path = dir.path().join("test.json");
    let json = r#"{
        "keyspace": "myks",
        "version": "v1",
        "num_slot_groups": 1,
        "slot_groups": [
            {
                "start_slot": 0,
                "end_slot": 16383,
                "base": []
            }
        ]
    }"#;
    std::fs::write(&manifest_path, json).unwrap();

    let manifests = load_manifests(&manifest_path).unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "myks");
    assert_eq!(manifests[0].version, "v1");
}

#[test]
fn test_load_manifests_directory() {
    let dir = tempfile::tempdir().unwrap();
    for (name, ks) in [("a.json", "alpha"), ("b.json", "beta")] {
        let json = format!(
            r#"{{
                "keyspace": "{}",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [
                    {{
                        "start_slot": 0,
                        "end_slot": 16383,
                        "base": []
                    }}
                ]
            }}"#,
            ks
        );
        std::fs::write(dir.path().join(name), json).unwrap();
    }

    let manifests = load_manifests(dir.path()).unwrap();
    assert_eq!(manifests.len(), 2);
    let names: Vec<&str> = manifests.iter().map(|m| m.keyspace.as_str()).collect();
    assert!(names.contains(&"alpha"));
    assert!(names.contains(&"beta"));
}

#[test]
fn test_load_manifests_skips_removal() {
    let dir = tempfile::tempdir().unwrap();
    // Normal manifest
    std::fs::write(
        dir.path().join("keep.json"),
        r#"{
            "keyspace": "keep",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{ "start_slot": 0, "end_slot": 16383, "base": [] }]
        }"#,
    )
    .unwrap();
    // Removal manifest
    std::fs::write(
        dir.path().join("remove.json"),
        r#"{ "keyspace": "remove", "remove": true }"#,
    )
    .unwrap();

    let manifests = load_manifests(dir.path()).unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "keep");
}

#[test]
fn test_load_manifests_directory_ignores_non_json_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("keep.json"),
        r#"{
            "keyspace": "keep",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{ "start_slot": 0, "end_slot": 16383, "base": [] }]
        }"#,
    )
    .unwrap();
    std::fs::write(dir.path().join("README.txt"), "not a manifest").unwrap();

    let manifests = load_manifests(dir.path()).unwrap();
    assert_eq!(manifests.len(), 1);
    assert_eq!(manifests[0].keyspace, "keep");
}

#[test]
fn test_load_manifests_nonexistent() {
    let result = load_manifests(Path::new("/tmp/nonexistent_brr_test_path_12345"));
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("does not exist"), "unexpected error: {err}");
}

#[test]
fn test_link_files_to_store_rejects_non_file_url() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&store_dir).unwrap();

    let file = FileInfo::new("s3://bucket/path/data.sst", make_checksum(), 100).unwrap();
    let result = link_files_to_store(&[&file], &store_dir);
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("file://"), "unexpected error: {err}");
}

#[test]
fn test_link_files_to_store_skips_existing_destination() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.sst");
    std::fs::write(&source, b"source-bytes").unwrap();

    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&store_dir).unwrap();
    let url = format!("file://{}", source.display());
    let file = FileInfo::new(&url, make_checksum(), 100).unwrap();

    let dest = store_dir.join(file.store_filename());
    std::fs::write(&dest, b"existing-destination").unwrap();

    link_files_to_store(&[&file], &store_dir).unwrap();
    let kept = std::fs::read(&dest).unwrap();
    assert_eq!(kept, b"existing-destination");
}

#[test]
fn test_link_files_to_store_reports_hardlink_context() {
    let dir = tempfile::tempdir().unwrap();
    let store_dir = dir.path().join("store");
    std::fs::create_dir_all(&store_dir).unwrap();

    let missing = dir.path().join("missing.sst");
    let url = format!("file://{}", missing.display());
    let file = FileInfo::new(&url, make_checksum(), 100).unwrap();

    let err = link_files_to_store(&[&file], &store_dir)
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("failed to hard-link"),
        "unexpected error: {err}"
    );
    assert!(
        err.contains("same filesystem?"),
        "unexpected error context: {err}"
    );
}
