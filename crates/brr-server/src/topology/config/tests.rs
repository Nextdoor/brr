use super::*;
use crate::config::DEFAULT_NUM_SLOT_GROUPS;

#[test]
fn test_deserialize_static_topology_config() {
    let toml = r#"
type = "static"
shard_count = 2

[static.shards]
0 = { nodes = ["brr-shard0-0.brr.svc:6379", "brr-shard0-1.brr.svc:6379"] }
1 = { nodes = ["brr-shard1-0.brr.svc:6379"] }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let static_cfg = config.static_config().unwrap();
    assert_eq!(config.mode, TopologyMode::Static);
    assert_eq!(config.shard_count, 2);
    assert_eq!(static_cfg.shards.len(), 2);
    assert_eq!(static_cfg.shards[0].nodes.len(), 2);
    assert_eq!(static_cfg.shards[1].nodes.len(), 1);
    assert_eq!(config.num_slot_groups, DEFAULT_NUM_SLOT_GROUPS);
}

#[test]
fn test_deserialize_kubernetes_config() {
    let toml = r#"
type = "kubernetes"
shard_count = 2

[kubernetes]
namespace = "brr"

[kubernetes.shards]
0 = { service = "brr-shard0" }
1 = { service = "brr-shard1" }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let k8s = config.kubernetes_config().unwrap();
    assert_eq!(config.mode, TopologyMode::Kubernetes);
    assert_eq!(config.shard_count, 2);
    assert_eq!(k8s.namespace, "brr");
    assert_eq!(k8s.port, 6379);
    assert_eq!(k8s.cluster_domain, DEFAULT_K8S_CLUSTER_DOMAIN);
    assert_eq!(k8s.shards.len(), 2);
    assert_eq!(k8s.shards[0].service, "brr-shard0");
    assert_eq!(k8s.shards[0].port, None);
    assert_eq!(k8s.shards[1].service, "brr-shard1");
    assert_eq!(config.num_slot_groups, DEFAULT_NUM_SLOT_GROUPS);
}

#[test]
fn test_build_kubernetes_topology_config() {
    let toml = r#"
type = "kubernetes"
shard_count = 2

[kubernetes]
namespace = "brr"
default_port = 7379

[kubernetes.shards]
0 = { service = "brr-shard0" }
1 = { service = "brr-shard1", port = 7380 }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let topology = config.kubernetes_topology().unwrap();
    assert_eq!(topology.shard_count, 2);
    assert_eq!(topology.namespace, "brr");
    assert_eq!(topology.port, 7379);
    assert_eq!(topology.cluster_domain, DEFAULT_K8S_CLUSTER_DOMAIN);
    assert_eq!(topology.shards.len(), 2);
    assert_eq!(topology.shards[1].port, Some(7380));
}

#[test]
fn test_deserialize_kubernetes_config_custom_cluster_domain() {
    let toml = r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"
cluster_domain = "internal.example.com"

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let k8s = config.kubernetes_config().unwrap();
    assert_eq!(k8s.cluster_domain, "internal.example.com");
    let topology = config.kubernetes_topology().unwrap();
    assert_eq!(topology.cluster_domain, "internal.example.com");
}

#[test]
fn test_deserialize_kubernetes_config_rejects_empty_cluster_domain() {
    // An empty (or all-dot) cluster_domain would produce a trailing-dot
    // FQDN like `pod.svc.ns.svc.` that breaks Istio egress matching, TLS
    // SAN validation, and other literal-hostname comparisons. Reject it
    // up-front rather than silently emitting a malformed name.
    for value in ["\"\"", "\".\"", "\"...\""] {
        let toml = format!(
            r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"
cluster_domain = {value}

[kubernetes.shards]
0 = {{ service = "brr-shard0" }}
"#
        );
        let err = toml::from_str::<TopologyConfig>(&toml).unwrap_err();
        assert!(
            err.to_string().contains("cluster_domain must not be empty"),
            "unexpected error for {value}: {err}"
        );
    }
}

#[test]
fn test_deserialize_kubernetes_config_trims_dots_from_cluster_domain() {
    // Tolerate user-supplied leading/trailing dots so the resulting FQDN
    // is well-formed regardless of how the operator writes the suffix.
    let toml = r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"
cluster_domain = ".internal.example.com."

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;
    let config: TopologyConfig = toml::from_str(toml).unwrap();
    assert_eq!(
        config.kubernetes_config().unwrap().cluster_domain,
        "internal.example.com"
    );
}

#[test]
fn test_deserialize_kubernetes_config_explicit_default_port() {
    let toml = r#"
type = "kubernetes"
shard_count = 2

[kubernetes]
namespace = "brr"
default_port = 7379

[kubernetes.shards]
0 = { service = "brr-shard0" }
1 = { service = "brr-shard1", port = 7380 }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let k8s = config.kubernetes_config().unwrap();
    assert_eq!(k8s.port, 7379);
    assert_eq!(k8s.shards[0].port, None);
    assert_eq!(k8s.shards[1].port, Some(7380));
    assert_eq!(config.num_slot_groups, DEFAULT_NUM_SLOT_GROUPS);
}

#[test]
fn test_deserialize_slot_groups_override() {
    let toml = r#"
type = "static"
shard_count = 1
num_slot_groups = 128

[static.shards]
0 = { nodes = ["brr-shard0-0.brr.svc:6379"] }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    assert_eq!(config.num_slot_groups, 128);
}

#[test]
fn test_deserialize_rejects_missing_shard_id() {
    let toml = r#"
type = "static"
shard_count = 2

[static.shards]
0 = { nodes = ["a:6379"] }
"#;

    let err = toml::from_str::<TopologyConfig>(toml).unwrap_err();
    assert!(err
        .to_string()
        .contains("must define exactly 2 shard(s); found 1"));
}

#[test]
fn test_deserialize_rejects_mismatched_mode_section() {
    let toml = r#"
type = "static"
shard_count = 1

[kubernetes]
namespace = "brr"

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;

    let err = toml::from_str::<TopologyConfig>(toml).unwrap_err();
    assert!(err
        .to_string()
        .contains("topology.type = \"static\" must not include [topology.kubernetes]"));
}

#[test]
fn spec_kubernetes_endpoint_settings_default_to_ipv4_addresses() {
    let toml = r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let k8s = config.kubernetes_config().unwrap();
    assert_eq!(k8s.preferred_endpoint_type, PreferredEndpointType::Ip);
    assert_eq!(k8s.ip_family, IpFamily::Ipv4);
}

#[test]
fn test_deserialize_kubernetes_endpoint_settings() {
    let toml = r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"
preferred_endpoint_type = "hostname"
ip_family = "ipv6"

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;

    let config: TopologyConfig = toml::from_str(toml).unwrap();
    let topology = config.kubernetes_topology().unwrap();
    assert_eq!(
        topology.preferred_endpoint_type,
        PreferredEndpointType::Hostname
    );
    assert_eq!(topology.ip_family, IpFamily::Ipv6);
}

#[test]
fn test_deserialize_kubernetes_rejects_unknown_endpoint_type() {
    let toml = r#"
type = "kubernetes"
shard_count = 1

[kubernetes]
namespace = "brr"
preferred_endpoint_type = "dns"

[kubernetes.shards]
0 = { service = "brr-shard0" }
"#;

    let err = toml::from_str::<TopologyConfig>(toml).unwrap_err();
    assert!(err.to_string().contains("dns"), "{err}");
}
