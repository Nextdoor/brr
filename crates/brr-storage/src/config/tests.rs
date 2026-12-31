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

#[test]
fn in_place_config_never_polls_or_downloads() {
    let config = StorageConfig::for_in_place(PathBuf::from("/data/in-place"));
    assert_eq!(config.data_dir, PathBuf::from("/data/in-place"));
    assert_eq!(config.poll_interval_secs, 0);
    assert_eq!(config.download_concurrency, 0);
    assert_eq!(config.download_concurrency_steady_state, 0);
    assert_eq!(config.s3_max_retries, 0);
    assert_eq!(config.s3_retry_timeout_secs, 0);
    // Read-path settings keep their defaults.
    assert_eq!(
        config.verify_checksums,
        StorageConfig::default().verify_checksums
    );
}

#[test]
fn progressive_activation_needs_a_positive_interval() {
    let validate = |enabled, interval| {
        StorageConfig {
            progressive_activation_steady_state: enabled,
            activation_interval_steady_state_ms: interval,
            ..StorageConfig::default()
        }
        .validate_activation()
    };
    for interval in [None, Some(0)] {
        let error = validate(true, interval).unwrap_err();
        assert!(
            error.contains("activation_interval_steady_state_ms must be present"),
            "{error}"
        );
        assert_eq!(validate(false, interval), Ok(()));
    }
    assert_eq!(validate(true, Some(1)), Ok(()));
}
