use super::*;

/// Serializes tests that mutate process-global env vars. Cargo runs unit
/// tests in parallel within a binary, so concurrent set/remove of the same
/// var would race.
static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn env_guard() -> std::sync::MutexGuard<'static, ()> {
    ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn in_place_test_config() -> Config {
    Config::for_in_place(
        "127.0.0.1:0".parse().unwrap(),
        std::path::PathBuf::from("/tmp/brr-test"),
    )
}

// ---- BRR_DIRECT_IO env override -----------------------------------------

#[test]
fn apply_direct_io_env_sets_field_when_var_is_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_DIRECT_IO", "1");

    let mut config = in_place_test_config();
    assert!(!config.storage().direct_io);
    apply_direct_io_env(&mut config);
    assert!(config.storage().direct_io);

    std::env::remove_var("BRR_DIRECT_IO");
}

#[test]
fn apply_direct_io_env_leaves_field_when_var_unset() {
    let _guard = env_guard();
    std::env::remove_var("BRR_DIRECT_IO");

    let mut config = in_place_test_config();
    apply_direct_io_env(&mut config);
    assert!(!config.storage().direct_io);
}

#[test]
fn apply_direct_io_env_only_accepts_exactly_one() {
    let _guard = env_guard();
    // Truthy-looking values that aren't exactly "1" must NOT enable direct_io.
    // Operators who set `BRR_DIRECT_IO=true` from a chart expect the value
    // to be honored verbatim; silently treating "true" as on would mask
    // typos.
    for value in ["0", "true", "yes", ""] {
        std::env::set_var("BRR_DIRECT_IO", value);
        let mut config = in_place_test_config();
        apply_direct_io_env(&mut config);
        assert!(
            !config.storage().direct_io,
            "BRR_DIRECT_IO={value:?} unexpectedly enabled direct_io"
        );
    }
    std::env::remove_var("BRR_DIRECT_IO");
}

// ---- BRR_SKIP_CHECKSUMS env override ------------------------------------

#[test]
fn apply_skip_checksums_env_disables_verification_when_var_is_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_SKIP_CHECKSUMS", "1");

    let mut config = in_place_test_config();
    // for_in_place starts with verify_checksums = true (the safe default).
    config.storage_mut().verify_checksums = true;
    apply_skip_checksums_env(&mut config);
    assert!(!config.storage().verify_checksums);

    std::env::remove_var("BRR_SKIP_CHECKSUMS");
}

#[test]
fn apply_skip_checksums_env_leaves_field_when_var_unset() {
    let _guard = env_guard();
    std::env::remove_var("BRR_SKIP_CHECKSUMS");

    let mut config = in_place_test_config();
    config.storage_mut().verify_checksums = true;
    apply_skip_checksums_env(&mut config);
    assert!(config.storage().verify_checksums);
}

// ---- BRR_NO_BLOOM env override -------------------------------------------

#[test]
fn apply_no_bloom_env_disables_bloom_filters_when_var_is_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_NO_BLOOM", "1");

    let mut config = in_place_test_config();
    assert!(config.storage().use_bloom_filters);
    apply_no_bloom_env(&mut config);
    assert!(!config.storage().use_bloom_filters);

    std::env::remove_var("BRR_NO_BLOOM");
}

#[test]
fn apply_no_bloom_env_leaves_field_when_var_unset() {
    let _guard = env_guard();
    std::env::remove_var("BRR_NO_BLOOM");

    let mut config = in_place_test_config();
    apply_no_bloom_env(&mut config);
    assert!(config.storage().use_bloom_filters);
}

// ---- BRR_BLOOM_FIRST env override ----------------------------------------

#[test]
fn apply_bloom_first_env_enables_bloom_first_when_var_is_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_BLOOM_FIRST", "1");

    let mut config = in_place_test_config();
    assert!(!config.storage().bloom_filters_first);
    apply_bloom_first_env(&mut config);
    assert!(config.storage().bloom_filters_first);

    std::env::remove_var("BRR_BLOOM_FIRST");
}

#[test]
fn apply_bloom_first_env_leaves_field_when_var_unset() {
    let _guard = env_guard();
    std::env::remove_var("BRR_BLOOM_FIRST");

    let mut config = in_place_test_config();
    apply_bloom_first_env(&mut config);
    assert!(!config.storage().bloom_filters_first);
}

#[test]
fn apply_bloom_first_env_only_accepts_exactly_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_BLOOM_FIRST", "true");

    let mut config = in_place_test_config();
    apply_bloom_first_env(&mut config);
    assert!(!config.storage().bloom_filters_first);

    std::env::remove_var("BRR_BLOOM_FIRST");
}

#[test]
fn apply_no_bloom_env_only_accepts_exactly_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_NO_BLOOM", "true");

    let mut config = in_place_test_config();
    apply_no_bloom_env(&mut config);
    assert!(config.storage().use_bloom_filters);

    std::env::remove_var("BRR_NO_BLOOM");
}

// ---- BRR_ENABLE_MMAP env override (parity with the two above) -----------

#[test]
fn apply_enable_mmap_env_toggles_field() {
    let _guard = env_guard();

    let mut config = in_place_test_config();
    assert!(config.storage().enable_mmap);

    std::env::set_var("BRR_ENABLE_MMAP", "0");
    apply_enable_mmap_env(&mut config);
    assert!(!config.storage().enable_mmap);

    std::env::set_var("BRR_ENABLE_MMAP", "1");
    apply_enable_mmap_env(&mut config);
    assert!(config.storage().enable_mmap);

    std::env::remove_var("BRR_ENABLE_MMAP");
}

// ---- TOPOLOGY_ZONE env override ------------------------------------------

#[test]
fn apply_topology_zone_env_sets_zone_and_trims() {
    let _guard = env_guard();
    std::env::set_var(TOPOLOGY_ZONE_ENV, " us-west-2a ");

    let mut config = in_place_test_config();
    assert_eq!(config.node.availability_zone, None);
    apply_topology_zone_env(&mut config);
    assert_eq!(config.node.availability_zone.as_deref(), Some("us-west-2a"));

    std::env::remove_var(TOPOLOGY_ZONE_ENV);
}

#[test]
fn apply_topology_zone_env_treats_unset_and_blank_as_none() {
    let _guard = env_guard();

    std::env::remove_var(TOPOLOGY_ZONE_ENV);
    let mut config = in_place_test_config();
    apply_topology_zone_env(&mut config);
    assert_eq!(config.node.availability_zone, None);

    // Blank values (e.g. a downward-API fieldRef resolving to an empty
    // label) must not surface an empty availability_zone in INFO.
    for value in ["", "   "] {
        std::env::set_var(TOPOLOGY_ZONE_ENV, value);
        let mut config = in_place_test_config();
        apply_topology_zone_env(&mut config);
        assert_eq!(
            config.node.availability_zone, None,
            "TOPOLOGY_ZONE={value:?} unexpectedly set availability_zone"
        );
    }
    std::env::remove_var(TOPOLOGY_ZONE_ENV);
}

#[test]
fn valid_shard_id() {
    assert!(validate_local_shard_id(0, 1).is_ok());
}

#[test]
fn valid_shard_id_boundary() {
    assert!(validate_local_shard_id(1, 2).is_ok());
}

#[test]
fn invalid_shard_id_out_of_range() {
    let err = validate_local_shard_id(2, 2).unwrap_err();
    assert!(
        err.to_string()
            .contains("invalid local shard_id 2 for topology with 2 shard(s)"),
        "unexpected: {err}"
    );
}

#[test]
fn invalid_shard_id_zero_count() {
    let err = validate_local_shard_id(0, 0).unwrap_err();
    assert!(err.to_string().contains("0 shard(s)"), "unexpected: {err}");
}

#[tokio::test]
async fn post_serving_http_exit_waits_for_shutdown() {
    let mut http_handle =
        tokio::spawn(async { Err::<(), anyhow::Error>(anyhow::anyhow!("simulated http exit")) });
    let (wait_call_tx, mut wait_call_rx) = tokio::sync::mpsc::unbounded_channel();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

    let mut wait = tokio::spawn(async move {
        wait_for_shutdown_after_serving(&mut http_handle, move || {
            wait_call_tx
                .send(())
                .expect("wait call receiver should stay open");
            let mut shutdown_rx = shutdown_rx.clone();
            async move {
                shutdown_rx
                    .wait_for(|shutdown| *shutdown)
                    .await
                    .expect("shutdown channel should stay open");
            }
        })
        .await;
    });

    tokio::time::timeout(Duration::from_secs(1), wait_call_rx.recv())
        .await
        .expect("initial shutdown wait should be registered")
        .expect("initial shutdown wait call should be sent");
    tokio::time::timeout(Duration::from_secs(1), wait_call_rx.recv())
        .await
        .expect("HTTP status exit should register a second shutdown wait")
        .expect("second shutdown wait call should be sent");

    tokio::time::timeout(Duration::from_millis(50), &mut wait)
        .await
        .expect_err("HTTP status exit should not complete the wait before shutdown");

    shutdown_tx
        .send(true)
        .expect("shutdown receiver should still be waiting");

    tokio::time::timeout(Duration::from_secs(1), wait)
        .await
        .expect("shutdown wait should complete after shutdown signal")
        .expect("shutdown wait task should not panic");
}

// ---- BRR_CHUNK_YIELD / BRR_CHUNK_YIELD_BUDGET / BRR_URING_EVENT_INTERVAL ---

const SCHEDULING_VARS: [&str; 3] = [
    "BRR_CHUNK_YIELD",
    "BRR_CHUNK_YIELD_BUDGET",
    "BRR_URING_EVENT_INTERVAL",
];

fn clear_scheduling_vars() {
    for var in SCHEDULING_VARS {
        std::env::remove_var(var);
    }
}

#[test]
fn apply_scheduling_env_overrides_all_three_settings() {
    let _guard = env_guard();
    clear_scheduling_vars();
    std::env::set_var("BRR_CHUNK_YIELD", "1");
    std::env::set_var("BRR_CHUNK_YIELD_BUDGET", "64");
    std::env::set_var("BRR_URING_EVENT_INTERVAL", "8");

    let mut config = in_place_test_config();
    apply_scheduling_env(&mut config).unwrap();
    assert!(config.server.chunk_yield);
    assert_eq!(config.server.chunk_yield_budget.get(), 64);
    assert_eq!(config.server.uring_event_interval.map(u32::from), Some(8));

    clear_scheduling_vars();
}

#[test]
fn apply_scheduling_env_zero_disables_yield_and_unset_leaves_toml_values() {
    let _guard = env_guard();
    clear_scheduling_vars();

    let mut config = in_place_test_config();
    config.server.chunk_yield = true;
    config.server.chunk_yield_budget = std::num::NonZeroUsize::new(32).unwrap();
    config.server.uring_event_interval = std::num::NonZeroU32::new(4);
    apply_scheduling_env(&mut config).unwrap();
    assert!(config.server.chunk_yield);
    assert_eq!(config.server.chunk_yield_budget.get(), 32);
    assert_eq!(config.server.uring_event_interval.map(u32::from), Some(4));

    std::env::set_var("BRR_CHUNK_YIELD", "0");
    apply_scheduling_env(&mut config).unwrap();
    assert!(!config.server.chunk_yield);
    // The other two survive: BRR_CHUNK_YIELD alone does not reset them.
    assert_eq!(config.server.chunk_yield_budget.get(), 32);
    assert_eq!(config.server.uring_event_interval.map(u32::from), Some(4));

    clear_scheduling_vars();
}

#[test]
fn apply_scheduling_env_rejects_invalid_values_by_name() {
    let _guard = env_guard();
    clear_scheduling_vars();

    // Removed poll-driver modes and non-boolean spellings fail loudly rather
    // than silently running the baseline arm.
    for mode in ["2", "3", "3 16", "", "true"] {
        std::env::set_var("BRR_CHUNK_YIELD", mode);
        let err = apply_scheduling_env(&mut in_place_test_config())
            .unwrap_err()
            .to_string();
        assert!(err.contains("BRR_CHUNK_YIELD"), "{mode:?}: {err}");
    }
    clear_scheduling_vars();

    for var in ["BRR_CHUNK_YIELD_BUDGET", "BRR_URING_EVENT_INTERVAL"] {
        for invalid in ["0", "-1", "", "eight"] {
            std::env::set_var(var, invalid);
            let err = apply_scheduling_env(&mut in_place_test_config())
                .unwrap_err()
                .to_string();
            assert!(err.contains(var), "{var}={invalid:?}: {err}");
        }
        clear_scheduling_vars();
    }

    // compio stores the interval as u32.
    std::env::set_var("BRR_URING_EVENT_INTERVAL", "4294967296");
    assert!(apply_scheduling_env(&mut in_place_test_config()).is_err());
    clear_scheduling_vars();
}

// ---- BRR_ZEROCOPY env override -------------------------------------------

#[test]
fn apply_zerocopy_env_enables_when_var_is_one() {
    let _guard = env_guard();
    std::env::set_var("BRR_ZEROCOPY", "1");

    let mut config = in_place_test_config();
    // Zero-copy send is off by default; the benchmark charts opt in with =1.
    assert!(!config.server.connection_limits.zerocopy_enabled);
    apply_zerocopy_env(&mut config);
    assert!(config.server.connection_limits.zerocopy_enabled);

    std::env::remove_var("BRR_ZEROCOPY");
}

#[test]
fn apply_zerocopy_env_disables_when_var_is_zero() {
    let _guard = env_guard();
    std::env::set_var("BRR_ZEROCOPY", "0");

    let mut config = in_place_test_config();
    config.server.connection_limits.zerocopy_enabled = true;
    apply_zerocopy_env(&mut config);
    assert!(!config.server.connection_limits.zerocopy_enabled);

    std::env::remove_var("BRR_ZEROCOPY");
}

#[test]
fn apply_zerocopy_env_leaves_field_when_var_unset_or_unrecognized() {
    let _guard = env_guard();
    std::env::remove_var("BRR_ZEROCOPY");

    let mut config = in_place_test_config();
    config.server.connection_limits.zerocopy_enabled = true;
    apply_zerocopy_env(&mut config);
    assert!(config.server.connection_limits.zerocopy_enabled);

    std::env::set_var("BRR_ZEROCOPY", "yes");
    apply_zerocopy_env(&mut config);
    assert!(config.server.connection_limits.zerocopy_enabled);

    std::env::remove_var("BRR_ZEROCOPY");
}

fn self_pin_config(
    preferred: crate::topology::PreferredEndpointType,
) -> crate::topology::KubernetesTopologyConfig {
    crate::topology::KubernetesTopologyConfig::from_parts(
        1,
        crate::config::DEFAULT_NUM_SLOT_GROUPS,
        crate::topology::KubernetesConfig {
            namespace: "brr".to_string(),
            port: 6379,
            cluster_domain: "cluster.local".to_string(),
            preferred_endpoint_type: preferred,
            ip_family: crate::topology::IpFamily::Ipv4,
            shards: vec![crate::topology::KubernetesShardConfig {
                service: "brr-shard-0".to_string(),
                port: None,
            }],
        },
    )
}

fn pod_identity() -> SelfIdentity {
    SelfIdentity {
        hostname: Some("brr-shard-0-1".to_string()),
        source: crate::self_identity::IdentitySource::EnvVar,
    }
}

const POD_DNS: &str = "brr-shard-0-1.brr-shard-0.brr.svc.cluster.local";

#[test]
fn spec_self_pin_advertises_the_pod_ip_in_ip_mode() {
    let pin = build_k8s_self_pin(
        &self_pin_config(crate::topology::PreferredEndpointType::Ip),
        0,
        &pod_identity(),
        &["fd00::7".parse().unwrap(), "10.0.0.7".parse().unwrap()],
    )
    .unwrap();
    assert_eq!(pin.node.id, format!("{POD_DNS}:6379"));
    assert_eq!(pin.node.host, "10.0.0.7");
    assert_eq!(pin.node.ip, Some("10.0.0.7".parse().unwrap()));
    assert_eq!(pin.node.hostname.as_deref(), Some(POD_DNS));
}

#[test]
fn spec_self_pin_uses_the_dns_name_without_a_usable_pod_ip() {
    // No pod IP, an IP of the wrong family, and hostname mode all advertise
    // the DNS name; the ID stays DNS-based throughout, and an IP that is
    // known is still recorded.
    let v4: IpAddr = "10.0.0.7".parse().unwrap();
    let v6: IpAddr = "fd00::7".parse().unwrap();
    for (preferred, pod_ips, ip) in [
        (crate::topology::PreferredEndpointType::Ip, vec![], None),
        (
            crate::topology::PreferredEndpointType::Ip,
            vec![v6],
            Some(v6),
        ),
        (
            crate::topology::PreferredEndpointType::Hostname,
            vec![v6, v4],
            Some(v4),
        ),
    ] {
        let pin =
            build_k8s_self_pin(&self_pin_config(preferred), 0, &pod_identity(), &pod_ips).unwrap();
        assert_eq!(pin.node.host, POD_DNS, "{preferred:?} {pod_ips:?}");
        assert_eq!(pin.node.ip, ip, "{preferred:?} {pod_ips:?}");
        assert_eq!(pin.node.id, format!("{POD_DNS}:6379"));
    }
}

#[test]
fn spec_pod_ips_parse_from_the_downward_api_list() {
    assert_eq!(
        parse_pod_ips("10.0.0.7,fd00::7"),
        [
            "10.0.0.7".parse::<IpAddr>().unwrap(),
            "fd00::7".parse().unwrap()
        ]
    );
    assert_eq!(
        parse_pod_ips(" 10.0.0.7 , not-an-ip,"),
        ["10.0.0.7".parse::<IpAddr>().unwrap()]
    );
    assert!(parse_pod_ips("").is_empty());
}

/// The chart sets `BRR_POD_IPS`; the name is spelled out here because the two
/// must agree.
#[test]
fn spec_self_pin_reads_the_pod_ips_from_the_environment() {
    let _guard = env_guard();
    let pin_ip = || {
        k8s_self_pin_from_env(
            &self_pin_config(crate::topology::PreferredEndpointType::Ip),
            0,
            &pod_identity(),
        )
        .unwrap()
        .node
        .ip
    };
    std::env::set_var("BRR_POD_IPS", "10.0.0.7,fd00::7");
    let set = pin_ip();
    std::env::remove_var("BRR_POD_IPS");
    let unset = pin_ip();
    assert_eq!(set, Some("10.0.0.7".parse().unwrap()));
    assert_eq!(unset, None);
}
