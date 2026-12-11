use super::*;

#[test]
fn test_metadata_path_default() {
    let config = StorageConfig {
        manifest_path: "s3://bucket/manifests/".into(),
        data_dir: PathBuf::from("/data/brr"),
        ..Default::default()
    };

    assert_eq!(
        config.metadata_path(),
        PathBuf::from("/data/brr/metadata.json")
    );
}

#[test]
fn test_metadata_path_explicit() {
    let config = StorageConfig {
        manifest_path: "s3://bucket/manifests/".to_string(),
        data_dir: PathBuf::from("/data/brr"),
        metadata_path: Some(PathBuf::from("/custom/metadata.json")),
        ..Default::default()
    };

    assert_eq!(
        config.metadata_path(),
        PathBuf::from("/custom/metadata.json")
    );
}

#[test]
fn test_size_limits_default_one_mib() {
    let config = StorageConfig::default();
    assert_eq!(config.max_user_key_size, 1 << 20);
    assert_eq!(config.max_value_size, 1 << 20);
}
