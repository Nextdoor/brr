use super::*;
use crate::topology::{IpFamily, KubernetesConfig, KubernetesShardConfig, PreferredEndpointType};

fn kubernetes_topology() -> TopologyConfig {
    TopologyConfig {
        mode: TopologyMode::Kubernetes,
        shard_count: 1,
        static_topology: None,
        kubernetes: Some(KubernetesConfig {
            namespace: "brr".to_string(),
            port: 6379,
            cluster_domain: "cluster.local".to_string(),
            preferred_endpoint_type: PreferredEndpointType::Hostname,
            ip_family: IpFamily::Ipv4,
            shards: vec![KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            }],
        }),
        num_slot_groups: crate::config::DEFAULT_NUM_SLOT_GROUPS,
    }
}

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[test]
fn config_override_wins_over_env() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var(BRR_POD_NAME_ENV, "pod-from-env");
    let cfg = NodeConfig {
        hostname: Some("explicit".to_string()),
        ..NodeConfig::default()
    };
    let identity = SelfIdentity::resolve(&cfg, None).unwrap();
    assert_eq!(identity.hostname.as_deref(), Some("explicit"));
    assert_eq!(identity.source, IdentitySource::ConfigOverride);
    std::env::remove_var(BRR_POD_NAME_ENV);
}

#[test]
fn env_var_when_config_unset() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var(BRR_POD_NAME_ENV, "from-downward-api");
    let topology = kubernetes_topology();
    let identity = SelfIdentity::resolve(&NodeConfig::default(), Some(&topology)).unwrap();
    assert_eq!(identity.hostname.as_deref(), Some("from-downward-api"));
    assert_eq!(identity.source, IdentitySource::EnvVar);
    std::env::remove_var(BRR_POD_NAME_ENV);
}

#[test]
fn env_var_ignored_outside_k8s_mode() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var(BRR_POD_NAME_ENV, "stale-non-k8s-value");
    let identity = SelfIdentity::resolve(&NodeConfig::default(), None).unwrap();
    assert!(identity.hostname.is_none());
    assert_eq!(identity.source, IdentitySource::Unset);
    std::env::remove_var(BRR_POD_NAME_ENV);
}

#[test]
fn unset_ok_outside_k8s_mode() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::remove_var(BRR_POD_NAME_ENV);
    let identity = SelfIdentity::resolve(&NodeConfig::default(), None).unwrap();
    assert!(identity.hostname.is_none());
    assert_eq!(identity.source, IdentitySource::Unset);
}

#[test]
fn unset_rejected_in_k8s_mode() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::remove_var(BRR_POD_NAME_ENV);
    let topology = kubernetes_topology();
    let err = SelfIdentity::resolve(&NodeConfig::default(), Some(&topology)).unwrap_err();
    assert!(
        err.to_string()
            .contains("Kubernetes topology mode requires a self-hostname"),
        "unexpected: {err}"
    );
}

#[test]
fn blank_config_hostname_rejected() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::remove_var(BRR_POD_NAME_ENV);
    let cfg = NodeConfig {
        hostname: Some("   ".to_string()),
        ..NodeConfig::default()
    };
    let err = SelfIdentity::resolve(&cfg, None).unwrap_err();
    assert!(
        err.to_string()
            .contains("config.node.hostname is blank or whitespace-only"),
        "unexpected: {err}"
    );
}

#[test]
fn blank_env_hostname_rejected() {
    let _guard = ENV_LOCK.lock().unwrap();
    std::env::set_var(BRR_POD_NAME_ENV, " \t ");
    let topology = kubernetes_topology();
    let err = SelfIdentity::resolve(&NodeConfig::default(), Some(&topology)).unwrap_err();
    assert!(
        err.to_string()
            .contains("BRR_POD_NAME is blank or whitespace-only"),
        "unexpected: {err}"
    );
    std::env::remove_var(BRR_POD_NAME_ENV);
}
