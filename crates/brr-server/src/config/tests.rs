use super::*;

#[test]
fn test_deserialize_with_defaults() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();

    assert_eq!(
        config.server.bind,
        "0.0.0.0:6379".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.server.max_connections, 10000);
    assert_eq!(config.server.propagation_delay_secs, 5);
    assert_eq!(config.server.drain_timeout_secs, 30);
    assert!(config.server.accept_balancing);
    assert_eq!(config.server.connection_limits.write_timeout_secs, 30);
    assert_eq!(config.server.connection_limits.read_timeout_secs, 0);
    assert_eq!(config.server.connection_limits.max_pipeline_depth, 64);
    assert_eq!(
        config.server.connection_limits.client_output_buffer_limit,
        128 * 1024
    );
    assert_eq!(config.server.connection_limits.client_stall_timeout_secs, 5);
    assert_eq!(config.server.connection_limits.keepalive_secs, 300);
    assert_eq!(config.server.connection_limits.max_read_buffer_size, 65_536);
    assert!(!config.server.connection_limits.zerocopy_enabled);
    assert_eq!(
        config.server.connection_limits.zerocopy_flush_threshold,
        16 * 1024
    );
    assert!(!config.server.chunk_yield);
    assert_eq!(config.server.chunk_yield_budget.get(), 16);
    assert!(config.server.uring_event_interval.is_none());
    assert_eq!(config.server.stall_watch_threshold_ms, 50);
    assert_eq!(
        config.status.bind,
        "0.0.0.0:8080".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.storage.manifest_path, "s3://bucket/manifests/");
    assert_eq!(config.storage.data_dir, PathBuf::from("./data"));
    assert_eq!(config.shard_id, 0);
    assert!(config.slot_range.is_none());
    assert!(config.topology.is_none());
    assert_eq!(config.num_slot_groups(), DEFAULT_NUM_SLOT_GROUPS);
}

#[test]
fn test_deserialize_connection_limits() {
    let toml = r#"
        [server]
        write_timeout_secs = 10
        read_timeout_secs = 60
        max_pipeline_depth = 500
        client_output_buffer_limit = 65536
        client_stall_timeout_secs = 3

        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.server.connection_limits.write_timeout_secs, 10);
    assert_eq!(config.server.connection_limits.read_timeout_secs, 60);
    assert_eq!(config.server.connection_limits.max_pipeline_depth, 500);
    assert_eq!(
        config.server.connection_limits.client_output_buffer_limit,
        65536
    );
    assert_eq!(config.server.connection_limits.client_stall_timeout_secs, 3);
}

#[test]
fn test_deserialize_scheduling_settings() {
    let toml = r#"
        [server]
        chunk_yield = true
        chunk_yield_budget = 32
        uring_event_interval = 8

        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(config.server.chunk_yield);
    assert_eq!(config.server.chunk_yield_budget.get(), 32);
    assert_eq!(config.server.uring_event_interval.map(u32::from), Some(8));
}

#[test]
fn test_stall_watch_threshold_can_be_disabled() {
    let toml = r#"
        [server]
        stall_watch_threshold_ms = 0

        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.server.stall_watch_threshold_ms, 0);
}

#[test]
fn test_scheduling_settings_reject_zero() {
    // Zero would mean "yield before every command" / "never poll tasks", both
    // nonsensical; the NonZero types make TOML reject them at parse time so a
    // bad value fails startup with a config error rather than a hang.
    for key in ["chunk_yield_budget", "uring_event_interval"] {
        let toml = format!(
            r#"
            [server]
            {key} = 0

            [storage]
            manifest_path = "s3://bucket/manifests/"
            "#
        );
        let err = toml::from_str::<Config>(&toml).unwrap_err().to_string();
        assert!(err.contains(key), "{key}: {err}");
    }
}

#[test]
fn test_deserialize_full_config() {
    let toml = r#"
        shard_id = 1
        slot_range = [0, 8191]

        [server]
        bind = "127.0.0.1:6380"
        max_connections = 5000

        [status]
        bind = "127.0.0.1:9090"

        [storage]
        manifest_path = "s3://bucket/manifests/"
        data_dir = "/data/brr"
        poll_interval_secs = 60
    "#;

    let config: Config = toml::from_str(toml).unwrap();

    assert_eq!(
        config.server.bind,
        "127.0.0.1:6380".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.server.max_connections, 5000);
    assert_eq!(
        config.status.bind,
        "127.0.0.1:9090".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(config.storage.manifest_path, "s3://bucket/manifests/");
    assert_eq!(config.storage.data_dir, PathBuf::from("/data/brr"));
    assert_eq!(config.storage.poll_interval_secs, 60);
    assert_eq!(config.shard_id, 1);
    assert_eq!(config.slot_range, Some([0, 8191]));
    assert_eq!(config.num_slot_groups(), DEFAULT_NUM_SLOT_GROUPS);
}

// ---- Storage deserialization (migrated from brr-storage) ---------------

#[test]
fn test_storage_deserialize_with_defaults() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();

    assert_eq!(config.storage.manifest_path, "s3://bucket/manifests/");
    assert_eq!(config.storage.data_dir, PathBuf::from("./data"));
    assert_eq!(config.storage.poll_interval_secs, 30);
    assert_eq!(
        config.storage.download_concurrency,
        DEFAULT_DOWNLOAD_CONCURRENCY
    );
    assert_eq!(config.storage.download_concurrency_steady_state, 4);
    assert_eq!(config.storage.download_intra_file_fanout, 16);
    assert_eq!(config.storage.download_intra_file_fanout_steady_state, None);
    assert!(config.storage.enable_mmap);
    assert!(!config.storage.direct_io);
    // verify_checksums defaults to true — the safe choice for production.
    assert!(config.storage.verify_checksums);
    // use_bloom_filters defaults to true — filters help absent-key lookups.
    assert!(config.storage.use_bloom_filters);
    // warm_after_gc defaults to true: the pass is bounded by measured residency,
    // so it refills the hole GC opened rather than growing occupancy.
    assert!(config.storage.warm_after_gc);
    assert_eq!(
        config.storage.warm_rate_bytes_per_sec.get(),
        200 * 1024 * 1024
    );
}

#[test]
fn test_storage_warm_after_gc_disabled() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        warm_after_gc = false
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.storage.warm_after_gc);
}

#[test]
fn test_warm_rate_accepts_quantity_string() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        warm_rate_bytes_per_sec = "64Mi"
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(
        config.storage.warm_rate_bytes_per_sec.get(),
        64 * 1024 * 1024
    );
}

#[test]
fn test_warm_rate_accepts_plain_integer() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        warm_rate_bytes_per_sec = 1048576
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage.warm_rate_bytes_per_sec.get(), 1024 * 1024);
}

#[test]
fn test_warm_rate_rejects_zero() {
    // A zero rate would mean "never make progress" rather than "unpaced", so it
    // is rejected at parse time instead of being silently reinterpreted.
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        warm_rate_bytes_per_sec = 0
    "#;

    let err = toml::from_str::<Config>(toml).expect_err("zero rate must be rejected");
    assert!(
        err.to_string().contains("greater than zero"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_storage_disable_mmap() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        enable_mmap = false
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.storage.enable_mmap);
}

#[test]
fn test_storage_direct_io() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        direct_io = true
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(config.storage.direct_io);
}

#[test]
fn test_storage_verify_checksums_disabled() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        verify_checksums = false
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.storage.verify_checksums);
}

#[test]
fn test_storage_use_bloom_filters_disabled() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        use_bloom_filters = false
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.storage.use_bloom_filters);
}

#[test]
fn test_storage_bloom_filters_first() {
    // Defaults to false: the bloom probe only guards the disk read.
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.storage.bloom_filters_first);

    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        bloom_filters_first = true
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert!(config.storage.bloom_filters_first);
}

// ---- Threading section --------------------------------------------------

#[test]
fn test_threading_section_defaults_to_unpinned() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.threading.pin_cpus);
}

#[test]
fn test_threading_pin_cpus_enabled() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [threading]
        pin_cpus = true
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert!(config.threading.pin_cpus);
}

#[test]
fn test_storage_deserialize_explicit_download_concurrency() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        download_concurrency = 64
    "#;

    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage.download_concurrency, 64);
}

#[test]
fn test_storage_deserialize_explicit_steady_state_download_concurrency() {
    for concurrency in [0, 1, 3, 7] {
        let toml = format!(
            r#"
            [storage]
            manifest_path = "s3://bucket/manifests/"
            download_concurrency = 5
            download_concurrency_steady_state = {concurrency}
            "#
        );

        let config: Config = toml::from_str(&toml).unwrap();
        assert_eq!(config.storage.download_concurrency, 5);
        assert_eq!(
            config.storage.download_concurrency_steady_state,
            concurrency
        );
    }
}

#[test]
fn test_storage_deserialize_steady_state_range_concurrency() {
    for fanout in [None, Some(0), Some(1), Some(4), Some(7)] {
        let mut toml = String::from(
            r#"
            [storage]
            manifest_path = "s3://bucket/manifests/"
            download_intra_file_fanout = 5
            "#,
        );
        if let Some(fanout) = fanout {
            toml.push_str(&format!(
                "download_intra_file_fanout_steady_state = {fanout}\n"
            ));
        }

        let config: Config = toml::from_str(&toml).unwrap();
        assert_eq!(config.storage.download_intra_file_fanout, 5);
        assert_eq!(
            config.storage.download_intra_file_fanout_steady_state,
            fanout
        );
    }
}

// ---- MetricsConfig -------------------------------------------------------

#[test]
fn test_default_config_has_metrics_enabled() {
    let config = MetricsConfig::default();
    assert!(config.enabled);
    assert!(config.prometheus.enabled);
    assert!(config.dogstatsd.is_none());
    assert!(config.global_tags.is_empty());
}

#[test]
fn test_metrics_config_deserializes_from_empty_table() {
    let config: MetricsConfig = toml::from_str("").unwrap();
    assert!(config.enabled);
    assert!(config.prometheus.enabled);
    assert!(config.dogstatsd.is_none());
}

#[test]
fn test_metrics_config_deserializes_disabled() {
    let config: MetricsConfig = toml::from_str("enabled = false").unwrap();
    assert!(!config.enabled);
}

#[test]
fn test_metrics_backward_compat_with_old_exporter_section() {
    let toml_str = r#"
        enabled = true
        [exporter]
        type = "prometheus"
    "#;
    let config: MetricsConfig = toml::from_str(toml_str).unwrap();
    assert!(config.enabled);
    assert!(config.prometheus.enabled);
}

#[test]
fn test_metrics_config_with_dogstatsd() {
    let toml_str = r#"
        enabled = true
        [dogstatsd]
        address = "10.0.0.1:8125"
        prefix = "myapp"
    "#;
    let config: MetricsConfig = toml::from_str(toml_str).unwrap();
    let dsd = config.dogstatsd.unwrap();
    assert_eq!(dsd.address, "10.0.0.1:8125");
    assert_eq!(dsd.prefix.as_deref(), Some("myapp"));
}

#[test]
fn test_metrics_config_dogstatsd_defaults() {
    let toml_str = r#"
        [dogstatsd]
    "#;
    let config: MetricsConfig = toml::from_str(toml_str).unwrap();
    let dsd = config.dogstatsd.unwrap();
    assert_eq!(dsd.address, "127.0.0.1:8125");
    assert!(dsd.prefix.is_none());
}

#[test]
fn test_metrics_config_with_global_tags() {
    let toml_str = r#"
        [global_tags]
        cluster = "shared-default"
        env = "prod"
    "#;
    let config: MetricsConfig = toml::from_str(toml_str).unwrap();
    assert_eq!(config.global_tags.len(), 2);
    assert_eq!(config.global_tags["cluster"], "shared-default");
    assert_eq!(config.global_tags["env"], "prod");
}

#[test]
fn test_metrics_config_prometheus_disabled() {
    let toml_str = r#"
        [prometheus]
        enabled = false
    "#;
    let config: MetricsConfig = toml::from_str(toml_str).unwrap();
    assert!(!config.prometheus.enabled);
}

#[test]
fn test_metrics_to_init_disabled() {
    let config = MetricsConfig {
        enabled: false,
        ..MetricsConfig::default()
    };
    let init = config.to_init();
    assert!(!init.prometheus);
    assert!(init.dogstatsd.is_none());
}

#[test]
fn test_metrics_to_init_prometheus_only() {
    let config = MetricsConfig::default();
    let init = config.to_init();
    assert!(init.prometheus);
    assert!(init.dogstatsd.is_none());
}

#[test]
fn test_metrics_to_init_both_exporters() {
    let config = MetricsConfig {
        enabled: true,
        dogstatsd: Some(DogstatsdConfig {
            address: "127.0.0.1:8125".to_owned(),
            prefix: Some("brr".to_owned()),
        }),
        ..MetricsConfig::default()
    };
    let init = config.to_init();
    assert!(init.prometheus);
    let dsd = init.dogstatsd.unwrap();
    assert_eq!(dsd.address, "127.0.0.1:8125");
    assert_eq!(dsd.prefix.as_deref(), Some("brr"));
}

/// Serializes tests that mutate `DD_ENTITY_ID`. Cargo runs unit tests in
/// parallel within a binary, and the env is process-global.
static ENTITY_ID_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn metrics_config_with_dogstatsd() -> MetricsConfig {
    MetricsConfig {
        enabled: true,
        dogstatsd: Some(DogstatsdConfig {
            address: "127.0.0.1:8125".to_owned(),
            prefix: Some("brr".to_owned()),
        }),
        ..MetricsConfig::default()
    }
}

#[test]
fn test_metrics_to_init_picks_up_dd_entity_id() {
    let _guard = ENTITY_ID_LOCK.lock().unwrap();
    std::env::set_var(DD_ENTITY_ID_ENV, "abcd-1234-pod-uid");
    let init = metrics_config_with_dogstatsd().to_init();
    std::env::remove_var(DD_ENTITY_ID_ENV);
    let dsd = init.dogstatsd.unwrap();
    assert_eq!(dsd.entity_id.as_deref(), Some("abcd-1234-pod-uid"));
}

#[test]
fn test_metrics_to_init_no_entity_id_when_unset() {
    let _guard = ENTITY_ID_LOCK.lock().unwrap();
    std::env::remove_var(DD_ENTITY_ID_ENV);
    let init = metrics_config_with_dogstatsd().to_init();
    let dsd = init.dogstatsd.unwrap();
    assert!(dsd.entity_id.is_none());
}

#[test]
fn test_metrics_to_init_blank_entity_id_treated_as_unset() {
    let _guard = ENTITY_ID_LOCK.lock().unwrap();
    std::env::set_var(DD_ENTITY_ID_ENV, "  \t  ");
    let init = metrics_config_with_dogstatsd().to_init();
    std::env::remove_var(DD_ENTITY_ID_ENV);
    let dsd = init.dogstatsd.unwrap();
    assert!(dsd.entity_id.is_none());
}

#[test]
fn test_full_config_with_metrics_dogstatsd() {
    let toml_str = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [metrics]
        enabled = true

        [metrics.global_tags]
        cluster = "shared-default"

        [metrics.dogstatsd]
        address = "127.0.0.1:8125"
        prefix = "brr"
    "#;
    let config: Config = toml::from_str(toml_str).unwrap();
    assert!(config.metrics.enabled);
    assert_eq!(config.metrics.global_tags["cluster"], "shared-default");
    let dsd = config.metrics.dogstatsd.unwrap();
    assert_eq!(dsd.address, "127.0.0.1:8125");
    assert_eq!(dsd.prefix.as_deref(), Some("brr"));
}

// ---- Storage capacity ----------------------------------------------------

#[test]
fn test_storage_capacity_defaults_to_unset() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().storage_capacity, None);
}

#[test]
fn test_storage_capacity_parses_binary_suffix() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        storage_capacity = "100Gi"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(
        config.storage().storage_capacity,
        Some(100u64 * 1024 * 1024 * 1024)
    );
}

#[test]
fn test_storage_capacity_binary_suffixes_are_exact_powers_of_two() {
    for (raw, expected) in [
        ("1Ki", 1u64 << 10),
        ("1Mi", 1 << 20),
        ("1Gi", 1 << 30),
        ("1Ti", 1 << 40),
        ("1Pi", 1 << 50),
        ("1Ei", 1 << 60),
        ("3Ti", 3 << 40),
    ] {
        assert_eq!(
            parse_k8s_quantity(raw, "storage_capacity"),
            Ok(expected),
            "{raw}"
        );
    }
}

#[test]
fn test_storage_capacity_parses_decimal_suffix() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        storage_capacity = "500M"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().storage_capacity, Some(500_000_000));
}

#[test]
fn test_storage_capacity_parses_plain_bytes() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        storage_capacity = "1073741824"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().storage_capacity, Some(1_073_741_824));
}

#[test]
fn test_storage_capacity_rejects_unknown_suffix() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        storage_capacity = "10Zz"
    "#;
    let err = toml::from_str::<Config>(toml).unwrap_err();
    assert!(err.to_string().contains("suffix"));
}

#[test]
fn test_size_limits_default_to_one_mib() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().max_user_key_size, 1 << 20);
    assert_eq!(config.storage().max_value_size, 1 << 20);
}

#[test]
fn test_size_limits_accept_quantity_string() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        max_user_key_size = "8Ki"
        max_value_size = "16Mi"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().max_user_key_size, 8 * 1024);
    assert_eq!(config.storage().max_value_size, 16 * 1024 * 1024);
}

#[test]
fn test_size_limits_accept_plain_integer() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        max_user_key_size = 4096
        max_value_size = 65536
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(config.storage().max_user_key_size, 4096);
    assert_eq!(config.storage().max_value_size, 65536);
}

#[test]
fn test_max_user_key_size_error_names_its_field() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        max_user_key_size = "8Zz"
    "#;
    let err = toml::from_str::<Config>(toml).unwrap_err().to_string();
    assert!(
        err.contains("max_user_key_size"),
        "error should name the failing field, got: {err}"
    );
    assert!(!err.contains("storage_capacity"));
}

#[test]
fn test_max_value_size_error_names_its_field() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
        max_value_size = ""
    "#;
    let err = toml::from_str::<Config>(toml).unwrap_err().to_string();
    assert!(
        err.contains("max_value_size"),
        "error should name the failing field, got: {err}"
    );
    assert!(!err.contains("storage_capacity"));
}

#[test]
fn test_env_var_expansion_in_config() {
    std::env::set_var("BRR_TEST_HOST", "10.0.0.42");
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [metrics.dogstatsd]
        address = "${BRR_TEST_HOST}:8125"
        prefix = "brr"
    "#;
    let expanded = shellexpand::env(toml).unwrap();
    let config: Config = toml::from_str(&expanded).unwrap();
    let dsd = config.metrics.dogstatsd.unwrap();
    assert_eq!(dsd.address, "10.0.0.42:8125");
    std::env::remove_var("BRR_TEST_HOST");
}

#[test]
fn test_node_hostname_deserializes() {
    let toml_text = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [node]
        hostname = "brr-shard0-0"
    "#;
    let config: Config = toml::from_str(toml_text).unwrap();
    assert_eq!(config.node.hostname.as_deref(), Some("brr-shard0-0"));
}

#[test]
fn progressive_activation_requires_explicit_enablement_and_positive_interval() {
    let parse = |settings: &str| {
        toml::from_str::<Config>(&format!(
            "[storage]\nmanifest_path = 'file:///tmp/manifests'\n{settings}"
        ))
    };
    for settings in [
        "",
        "progressive_activation_steady_state = false",
        "activation_interval_steady_state_ms = 1000",
        "progressive_activation_steady_state = false\nactivation_interval_steady_state_ms = 0",
    ] {
        assert!(
            !parse(settings)
                .unwrap()
                .storage
                .progressive_activation_steady_state
        );
    }
    for settings in [
        "progressive_activation_steady_state = true",
        "progressive_activation_steady_state = true\nactivation_interval_steady_state_ms = 0",
    ] {
        assert!(parse(settings)
            .unwrap_err()
            .to_string()
            .contains("activation_interval_steady_state_ms"));
    }
    let config = parse(
        "progressive_activation_steady_state = true\nactivation_interval_steady_state_ms = 250",
    )
    .unwrap();
    assert!(config.storage.progressive_activation_steady_state);
    assert_eq!(
        config.storage.activation_interval_steady_state_ms,
        Some(250)
    );
}

#[test]
fn progressive_activation_rejects_client_timeouts_at_refresh_deadline() {
    let deadline = brr_storage::coordinator::ACCESS_REFRESH_TIMEOUT.as_secs();
    for field in ["write_timeout_secs", "client_stall_timeout_secs"] {
        for timeout in [deadline - 1, deadline, deadline + 1] {
            for enabled in [false, true] {
                let config = toml::from_str::<Config>(&format!(
                    "[server]\n{field} = {timeout}\n[storage]\nmanifest_path = 'file:///tmp/manifests'\nprogressive_activation_steady_state = {enabled}\nactivation_interval_steady_state_ms = 250"
                ));
                if enabled && timeout >= deadline {
                    let error = config.unwrap_err().to_string();
                    assert!(error.contains(&format!("server.{field}")), "{error}");
                    assert!(
                        error.contains(&format!("less than {deadline} seconds")),
                        "{error}"
                    );
                } else {
                    config.unwrap();
                }
            }
        }
    }
}

#[test]
fn test_removal_grace_defaults_to_storage_default() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(
        config.reconciler().removal_grace,
        brr_storage::ReconcilerConfig::default().removal_grace
    );
}

#[test]
fn test_bulk_removal_limits_parse() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [reconciler]
        removal_bulk_max_keyspaces = 10
        removal_bulk_max_percent = 20
        removal_bulk_grace_secs = 3600
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    let reconciler = config.reconciler();
    assert_eq!(reconciler.removal_bulk_max_keyspaces, 10);
    assert_eq!(reconciler.removal_bulk_max_percent, 20);
    assert_eq!(
        reconciler.removal_bulk_grace,
        std::time::Duration::from_secs(3600)
    );
}

#[test]
fn test_removal_grace_parses_seconds() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [reconciler]
        removal_grace_secs = 900
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert_eq!(
        config.reconciler().removal_grace,
        std::time::Duration::from_secs(900)
    );
}

#[test]
fn test_startup_readiness_limits_parse() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"

        [reconciler]
        startup_max_missing_keyspaces = 5
        startup_max_missing_percent = 10
        startup_failed_load_wait_secs = 300
        startup_ignore_missing_limit = true
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    let reconciler = config.reconciler();
    assert_eq!(reconciler.startup_max_missing_keyspaces, 5);
    assert_eq!(reconciler.startup_max_missing_percent, 10);
    assert_eq!(
        reconciler.startup_failed_load_wait,
        std::time::Duration::from_secs(300)
    );
    assert!(reconciler.startup_ignore_missing_limit);
}

#[test]
fn test_startup_ignore_missing_limit_defaults_off() {
    let toml = r#"
        [storage]
        manifest_path = "s3://bucket/manifests/"
    "#;
    let config: Config = toml::from_str(toml).unwrap();
    assert!(!config.reconciler().startup_ignore_missing_limit);
}

#[test]
fn server_section_accepts_legacy_names() {
    for section in ["server", "valkey", "redis"] {
        let input = format!(
            "[{section}]\nbind = '127.0.0.1:6391'\nmax_connections = 123\nwrite_timeout_secs = 17\nchunk_yield = true\n[storage]\nmanifest_path = 'file:///tmp/manifests'"
        );
        let config: Config = toml::from_str(&input).unwrap();
        assert_eq!(config.server.bind, "127.0.0.1:6391".parse().unwrap());
        assert_eq!(config.server.max_connections, 123);
        assert_eq!(config.server.connection_limits.write_timeout_secs, 17);
        assert!(config.server.chunk_yield);
        assert_eq!(config.server.drain_timeout_secs, 30);
        let invalid = input.replace("chunk_yield = true", "chunk_yield_budget = 0");
        assert!(toml::from_str::<Config>(&invalid).is_err(), "{section}");
    }
}

#[test]
fn server_section_rejects_multiple_names() {
    for (first, second) in [
        ("server", "valkey"),
        ("server", "redis"),
        ("valkey", "redis"),
    ] {
        for (first, second) in [(first, second), (second, first)] {
            let input = format!(
                "[{first}]\nbind = '127.0.0.1:6391'\n[{second}]\nbind = '127.0.0.1:6392'\n[storage]\nmanifest_path = 'file:///tmp/manifests'"
            );
            let error = toml::from_str::<Config>(&input).unwrap_err().to_string();
            assert!(error.contains("duplicate field `server`"), "{error}");
        }
    }
}
