use super::super::config::{IpFamily, KubernetesShardConfig, PreferredEndpointType};
use super::*;
use crate::config::DEFAULT_NUM_SLOT_GROUPS;
use k8s_openapi::api::discovery::v1::{Endpoint, EndpointConditions};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use std::time::Duration;

fn make_endpoint(hostname: Option<&str>, ready: Option<bool>, addresses: Vec<&str>) -> Endpoint {
    Endpoint {
        addresses: addresses.into_iter().map(String::from).collect(),
        conditions: Some(EndpointConditions {
            ready,
            serving: None,
            terminating: None,
        }),
        hostname: hostname.map(String::from),
        ..Default::default()
    }
}

fn make_endpoint_slice(endpoints: Vec<Endpoint>) -> EndpointSlice {
    EndpointSlice {
        address_type: "IPv4".to_string(),
        endpoints,
        metadata: ObjectMeta::default(),
        ports: None,
    }
}

/// Test cluster domain — matches the production default so tests assert
/// the FQDN that the K8s topology code emits at runtime.
const TEST_CLUSTER_DOMAIN: &str = "cluster.local";

fn discovered_endpoint(
    hostname: &str,
    service: &str,
    namespace: &str,
    ready: bool,
) -> DiscoveredEndpoint {
    DiscoveredEndpoint {
        hostname: hostname.to_string(),
        dns_name: format!("{hostname}.{service}.{namespace}.svc.{TEST_CLUSTER_DOMAIN}"),
        addresses: Vec::new(),
        ready,
    }
}

fn test_k8s_topology_config(config: KubernetesConfig) -> KubernetesTopologyConfig {
    KubernetesTopologyConfig::from_parts(config.shards.len(), DEFAULT_NUM_SLOT_GROUPS, config)
}

#[test]
fn test_extract_endpoints_honors_custom_cluster_domain() {
    // When the kubelet is configured with a non-default `clusterDomain`,
    // the FQDN suffix flows through verbatim.
    let slice = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(true),
        vec!["10.0.0.1"],
    )]);

    let endpoints =
        extract_endpoints(&[slice], "brr-shard0", "brr", "internal.example.com").unwrap();
    assert_eq!(
        endpoints[0].dns_name,
        "brr-shard0-0.brr-shard0.brr.svc.internal.example.com"
    );
}

#[test]
fn test_extract_endpoints_basic() {
    let slice = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
        make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
        make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
    ]);

    let endpoints = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 3);
    // Sorted by hostname → ordinal ordering
    assert_eq!(
        endpoints[0].dns_name,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert!(endpoints[0].ready);
    assert_eq!(
        endpoints[1].dns_name,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        endpoints[2].dns_name,
        "brr-shard0-2.brr-shard0.brr.svc.cluster.local"
    );
}

#[test]
fn test_extract_endpoints_preserve_not_ready_health() {
    let slice = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
        make_endpoint(Some("brr-shard0-1"), Some(false), vec!["10.0.0.2"]),
        make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
    ]);

    let endpoints = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 3);
    assert!(endpoints[0].ready);
    assert!(!endpoints[1].ready);
    assert!(endpoints[2].ready);
}

#[test]
fn test_extract_endpoints_nil_ready_treated_as_true() {
    let slice = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        None,
        vec!["10.0.0.1"],
    )]);

    let endpoints = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 1);
    assert!(endpoints[0].ready);
}

#[test]
fn test_extract_endpoints_requires_hostname_identity() {
    let slice = make_endpoint_slice(vec![make_endpoint(None, Some(true), vec!["10.0.0.1"])]);

    let err = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap_err();
    assert!(err
        .to_string()
        .contains("requires StatefulSet hostname identity"));
}

#[test]
fn test_extract_endpoints_multiple_slices() {
    let slice1 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(true),
        vec!["10.0.0.1"],
    )]);
    let slice2 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-1"),
        Some(true),
        vec!["10.0.0.2"],
    )]);

    let endpoints =
        extract_endpoints(&[slice1, slice2], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 2);
    assert_eq!(
        endpoints[0].dns_name,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        endpoints[1].dns_name,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );
}

#[test]
fn test_extract_endpoints_sorts_by_ordinal() {
    // Endpoints arrive out of order
    let slice = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
        make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
    ]);

    let endpoints = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(
        endpoints[0].dns_name,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        endpoints[1].dns_name,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        endpoints[2].dns_name,
        "brr-shard0-2.brr-shard0.brr.svc.cluster.local"
    );
}

fn test_self_pin(shard_id: u32, hostname: &str, service: &str, port: u16) -> SelfPin {
    let host = format!("{hostname}.{service}.brr.svc.{TEST_CLUSTER_DOMAIN}");
    let id = format!("{host}:{port}");
    SelfPin {
        shard_id,
        node: Node {
            id,
            host,
            port,
            health: NodeHealth::Online,
            ip: None,
            hostname: None,
        },
    }
}

/// During shutdown, the kubelet flips us NotReady and the EndpointSlice
/// drops us. Without a pin the local view loses self too. With a pin,
/// self is appended as a replica with Online health so in-flight
/// commands still resolve self in the local Topology.
#[test]
fn test_self_pin_injects_when_self_missing_from_discovery() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let config = test_k8s_topology_config(config);

    // Discovery omits brr-shard0-0 (self). Two other replicas remain.
    let mut endpoints = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-2", "brr-shard0", "brr", true),
        ],
    );

    let pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    let topo = build_topology(&config, &endpoints, None, slot_map, Some(&pin)).unwrap();

    // Pin appended self as a replica; routing target stays the
    // first-online discovered pod (brr-shard0-1).
    let shard = &topo.shards[0];
    assert!(
        shard.nodes().any(|n| n.id == pin.node.id),
        "self should be present in shard 0 nodes after pin"
    );
    let self_node = shard
        .nodes()
        .find(|n| n.id == pin.node.id)
        .expect("self pinned");
    assert_eq!(self_node.health, NodeHealth::Online);
    assert_eq!(
        shard.primary.host, "brr-shard0-1.brr-shard0.brr.svc.cluster.local",
        "primary should remain the discovered first-ready pod"
    );
}

/// When self is already present and Online in the discovery, the pin is
/// a no-op against id and health (don't double-insert).
#[test]
fn test_self_pin_noop_when_self_already_present() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };
    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let config = test_k8s_topology_config(config);

    let mut endpoints = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
        ],
    );

    let pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    let topo = build_topology(&config, &endpoints, None, slot_map, Some(&pin)).unwrap();

    let shard = &topo.shards[0];
    let self_count = shard.nodes().filter(|n| n.id == pin.node.id).count();
    assert_eq!(self_count, 1, "self should appear exactly once");
}

/// When discovery is empty the build falls back to the previous shard
/// with all-Failed health. The pin then promotes self back to Online so
/// in-flight commands targeting our local view still see us as alive.
#[test]
fn test_self_pin_promotes_self_to_online_in_failed_fallback() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };
    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let config = test_k8s_topology_config(config);

    // Initial topology with self as primary.
    let mut endpoints_initial = HashMap::new();
    endpoints_initial.insert(
        "brr-shard0".to_string(),
        vec![discovered_endpoint(
            "brr-shard0-0",
            "brr-shard0",
            "brr",
            true,
        )],
    );
    let pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    let initial = build_topology(
        &config,
        &endpoints_initial,
        None,
        Arc::clone(&slot_map),
        Some(&pin),
    )
    .unwrap();

    // Empty discovery: hits the previous-with-Failed fallback branch.
    let endpoints_empty: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    let topo = build_topology(
        &config,
        &endpoints_empty,
        Some(&initial),
        slot_map,
        Some(&pin),
    )
    .unwrap();

    let shard = &topo.shards[0];
    let self_node = shard
        .nodes()
        .find(|n| n.id == pin.node.id)
        .expect("self should still be present");
    assert_eq!(
        self_node.health,
        NodeHealth::Online,
        "pin should promote self from Failed to Online so the local view \
         does not appear self-unreachable mid-drain"
    );
}

#[test]
fn test_build_topology_basic() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: None,
            },
        ],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
        ],
    );
    endpoints.insert(
        "brr-shard1".to_string(),
        vec![discovered_endpoint(
            "brr-shard1-0",
            "brr-shard1",
            "brr",
            true,
        )],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();

    assert_eq!(topo.shards.len(), 2);

    // Shard 0: primary + 1 replica
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.port, 6379);
    assert_eq!(topo.shards[0].replicas.len(), 1);
    assert_eq!(
        topo.shards[0].replicas[0].host,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );

    // Shard 1: primary only
    assert_eq!(
        topo.shards[1].primary.host,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[1].replicas.len(), 0);
}

#[test]
fn spec_first_ready_ordinal_is_primary() {
    // Spec: "If one or more discovered pods are ready, the first ready ordinal is primary
    // and the remaining discovered pods are replicas"
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", false),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-2", "brr-shard0", "brr", true),
        ],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();
    let shard = &topo.shards[0];

    assert_eq!(
        shard.primary.host,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(shard.primary.health, NodeHealth::Online);
    assert_eq!(shard.replicas.len(), 2);
    assert_eq!(
        shard.replicas[0].host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(shard.replicas[0].health, NodeHealth::Failed);
    assert_eq!(
        shard.replicas[1].host,
        "brr-shard0-2.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(shard.replicas[1].health, NodeHealth::Online);
}

#[test]
fn test_build_topology_uses_config_port() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 7379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![discovered_endpoint(
            "brr-shard0-0",
            "brr-shard0",
            "brr",
            true,
        )],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();
    assert_eq!(topo.shards[0].primary.port, 7379);
    assert_eq!(
        topo.shards[0].primary.id,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local:7379"
    );
}

#[test]
fn test_build_topology_shard_port_overrides_global() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: Some(6380),
            },
        ],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![discovered_endpoint(
            "brr-shard0-0",
            "brr-shard0",
            "brr",
            true,
        )],
    );
    endpoints.insert(
        "brr-shard1".to_string(),
        vec![discovered_endpoint(
            "brr-shard1-0",
            "brr-shard1",
            "brr",
            true,
        )],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();
    assert_eq!(topo.shards[0].primary.port, 6379);
    assert_eq!(topo.shards[1].primary.port, 6380);
}

#[test]
fn test_build_topology_preserves_failed_identity_when_endpoints_disappear() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let previous = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "brr-shard0-0.brr-shard0.brr.svc.cluster.local:6379".to_string(),
                host: "brr-shard0-0.brr-shard0.brr.svc.cluster.local".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![Node {
                id: "brr-shard0-1.brr-shard0.brr.svc.cluster.local:6379".to_string(),
                host: "brr-shard0-1.brr-shard0.brr.svc.cluster.local".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            }],
        }],
        DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap();
    let endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();

    let topo = build_topology(&config, &endpoints, Some(&previous), slot_map, None).unwrap();
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.health, NodeHealth::Failed);
    assert!(!topo.shards[0].is_available());
    assert_eq!(topo.shards[0].replicas.len(), 1);
    assert_eq!(topo.shards[0].replicas[0].health, NodeHealth::Failed);
}

/// Spec scenario: "A previously discovered shard has zero ready endpoints
/// but still has discovered pods" — the shard keeps its node identities
/// with failed health, the lowest ordinal remains primary, and shard
/// routing is unavailable.
#[test]
fn test_build_topology_all_pods_not_ready() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", false),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", false),
            discovered_endpoint("brr-shard0-2", "brr-shard0", "brr", false),
        ],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();
    let shard = &topo.shards[0];

    // Lowest ordinal remains primary with failed health.
    assert_eq!(
        shard.primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(shard.primary.health, NodeHealth::Failed);

    // Remaining discovered pods are replicas, all failed.
    assert_eq!(shard.replicas.len(), 2);
    assert_eq!(shard.replicas[0].health, NodeHealth::Failed);
    assert_eq!(shard.replicas[1].health, NodeHealth::Failed);

    // Shard routing is unavailable.
    assert!(!shard.is_available());
    assert!(shard.routing_target().is_none());
}

/// Spec scenario: "Kubernetes returns an invalid endpoint snapshot after
/// startup, such as a raw IP-only endpoint" — the update is rejected and
/// last-known topology remains in use.
#[test]
fn test_build_topology_rejects_invalid_snapshot_after_startup() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    // Build a valid initial topology (simulates successful startup).
    let mut good_endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    good_endpoints.insert(
        "brr-shard0".to_string(),
        vec![discovered_endpoint(
            "brr-shard0-0",
            "brr-shard0",
            "brr",
            true,
        )],
    );
    let initial =
        build_topology(&config, &good_endpoints, None, Arc::clone(&slot_map), None).unwrap();

    // Now simulate an invalid snapshot: an endpoint without a hostname.
    // extract_endpoints would fail, which means the rebuild would
    // return Err. The caller (watch loop or reconciliation) keeps the
    // previous topology on error.
    let bad_slice = make_endpoint_slice(vec![make_endpoint(
        None, // no hostname — raw IP only
        Some(true),
        vec!["10.0.0.1"],
    )]);
    let result = extract_endpoints(&[bad_slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN);
    assert!(
        result.is_err(),
        "raw IP-only endpoints should be rejected after startup too"
    );

    // Verify the previous topology is still valid and unchanged.
    assert_eq!(
        initial.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert!(initial.shards[0].is_available());
}

/// Spec scenario: "A rolling update temporarily reduces the replica set"
/// — topology reflects the new discovered membership set and recovers
/// automatically when pods return.
#[test]
fn test_build_topology_rolling_update_reduces_then_recovers_replica_set() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    // Initial state: 3 ready pods.
    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-2", "brr-shard0", "brr", true),
        ],
    );
    let initial = build_topology(&config, &endpoints, None, Arc::clone(&slot_map), None).unwrap();
    assert_eq!(initial.shards[0].node_count(), 3);
    assert!(initial.shards[0].is_available());

    // Rolling update: pod-2 is terminated, pod-1 is not ready.
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", false),
        ],
    );
    let during_update = build_topology(
        &config,
        &endpoints,
        Some(&initial),
        Arc::clone(&slot_map),
        None,
    )
    .unwrap();
    assert_eq!(during_update.shards[0].node_count(), 2);
    // Shard is still available because pod-0 is ready and is primary.
    assert!(during_update.shards[0].is_available());
    assert_eq!(
        during_update.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        during_update.shards[0].replicas[0].health,
        NodeHealth::Failed
    );
    // Slot ownership did not change.
    assert_eq!(during_update.shards[0].slots, initial.shards[0].slots);

    // Recovery: all 3 pods are back and ready.
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![
            discovered_endpoint("brr-shard0-0", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-1", "brr-shard0", "brr", true),
            discovered_endpoint("brr-shard0-2", "brr-shard0", "brr", true),
        ],
    );
    let recovered = build_topology(
        &config,
        &endpoints,
        Some(&during_update),
        Arc::clone(&slot_map),
        None,
    )
    .unwrap();
    assert_eq!(recovered.shards[0].node_count(), 3);
    assert!(recovered.shards[0].is_available());
    assert_eq!(recovered.shards[0].slots, initial.shards[0].slots);
}

#[test]
fn test_build_topology_reuses_slot_map() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "shard1".to_string(),
                port: None,
            },
        ],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    // First build
    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "shard0".to_string(),
        vec![discovered_endpoint("host-a", "shard0", "brr", true)],
    );
    endpoints.insert(
        "shard1".to_string(),
        vec![discovered_endpoint("host-b", "shard1", "brr", true)],
    );
    let topo1 = build_topology(&config, &endpoints, None, Arc::clone(&slot_map), None).unwrap();

    // Second build with different nodes
    endpoints.insert(
        "shard0".to_string(),
        vec![discovered_endpoint("host-c", "shard0", "brr", true)],
    );
    let topo2 = build_topology(&config, &endpoints, None, Arc::clone(&slot_map), None).unwrap();

    // Both share the same slot map
    assert!(Arc::ptr_eq(topo1.slot_map(), topo2.slot_map()));
    // But have different nodes
    assert_eq!(
        topo1.shards[0].primary.host,
        "host-a.shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        topo2.shards[0].primary.host,
        "host-c.shard0.brr.svc.cluster.local"
    );
}

#[test]
fn test_validate_and_build_slot_map_valid() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: None,
            },
        ],
    };

    // If construction succeeds, all 16384 slots are covered (validated
    // inside SlotMap::from_slot_ranges).
    assert!(validate_and_build_slot_map(&config).is_ok());
}

#[test]
fn test_validate_and_build_slot_map_empty_shards() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![],
    };

    let result = validate_and_build_slot_map(&config);
    assert!(result.is_err());
}

#[test]
fn test_validate_and_build_slot_map_empty_service_name() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: String::new(),
            port: None,
        }],
    };

    let result = validate_and_build_slot_map(&config);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("non-empty service"));
}

#[test]
fn spec_duplicate_service_names_are_rejected_at_startup() {
    // Spec: "Each configured Kubernetes shard must reference a distinct headless
    // Service. Duplicate service names are rejected at startup."
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
        ],
    };

    let result = validate_and_build_slot_map(&config);
    let err = result.expect_err("should reject duplicate service names");
    let msg = err.to_string();
    assert!(
        msg.contains("shards 0 and 2"),
        "expected shard indices in error, got: {msg}"
    );
    assert!(
        msg.contains("brr-shard0"),
        "expected service name in error, got: {msg}"
    );
}

#[test]
fn spec_numeric_ordinal_sort_places_pod_10_after_pod_9() {
    // Spec: "Ordinal ordering is numeric (pod-10 sorts after pod-9), not
    // lexicographic."
    let slice = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-9"), Some(true), vec!["10.0.0.10"]),
        make_endpoint(Some("brr-shard0-10"), Some(true), vec!["10.0.0.11"]),
        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
        make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
        make_endpoint(Some("brr-shard0-11"), Some(true), vec!["10.0.0.12"]),
    ]);

    let endpoints = extract_endpoints(&[slice], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 5);
    assert_eq!(endpoints[0].hostname, "brr-shard0-0");
    assert_eq!(endpoints[1].hostname, "brr-shard0-2");
    assert_eq!(endpoints[2].hostname, "brr-shard0-9");
    assert_eq!(endpoints[3].hostname, "brr-shard0-10");
    assert_eq!(endpoints[4].hostname, "brr-shard0-11");
}

#[test]
fn test_extract_endpoints_deduplicates_across_slices() {
    // Same pod appears in two EndpointSlices (can happen transiently).
    let slice1 = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
        make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
    ]);
    let slice2 = make_endpoint_slice(vec![
        make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
        make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
    ]);

    let endpoints =
        extract_endpoints(&[slice1, slice2], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(
        endpoints.len(),
        3,
        "duplicate hostname should be deduplicated"
    );
    assert_eq!(endpoints[0].hostname, "brr-shard0-0");
    assert_eq!(endpoints[1].hostname, "brr-shard0-1");
    assert_eq!(endpoints[2].hostname, "brr-shard0-2");
}

#[test]
fn spec_endpoint_slice_readiness_conflict_prefers_ready_copy() {
    // Spec: "Endpoints are deduplicated by hostname before ordinal sorting; when a
    // pod appears in more than one slice with conflicting readiness, the ready copy
    // is preferred."
    let slice1 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(false),
        vec!["10.0.0.1"],
    )]);
    let slice2 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(true),
        vec!["10.0.0.1"],
    )]);

    let endpoints = extract_endpoints(
        &[slice1.clone(), slice2.clone()],
        "brr-shard0",
        "brr",
        TEST_CLUSTER_DOMAIN,
    )
    .unwrap();
    assert_eq!(endpoints.len(), 1);
    assert!(
        endpoints[0].ready,
        "should prefer the ready copy when deduplicating"
    );

    let endpoints =
        extract_endpoints(&[slice2, slice1], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 1);
    assert!(
        endpoints[0].ready,
        "ready copy should win regardless of slice order"
    );
}

#[test]
fn test_extract_ordinal() {
    assert_eq!(extract_ordinal("brr-shard0-0"), Some(("brr-shard0", 0)));
    assert_eq!(extract_ordinal("brr-shard0-10"), Some(("brr-shard0", 10)));
    assert_eq!(extract_ordinal("pod-99"), Some(("pod", 99)));
    assert_eq!(extract_ordinal("no-dash-number"), None);
    assert_eq!(extract_ordinal("nodash"), None);
}

// -- Integration tests using mock K8s API --

use hyper::http::{Request as HttpRequest, Response as HttpResponse};

type ApiServerHandle =
    tower_test::mock::Handle<HttpRequest<kube::client::Body>, HttpResponse<kube::client::Body>>;

fn mock_k8s_client() -> (kube::Client, ApiServerHandle) {
    let (mock_service, handle) = tower_test::mock::pair::<
        HttpRequest<kube::client::Body>,
        HttpResponse<kube::client::Body>,
    >();
    let client = kube::Client::new(mock_service, "test-ns");
    (client, handle)
}

/// Build an EndpointSlice carrying the service-name label the controller sets.
fn labeled_slice(
    name: &str,
    service: &str,
    namespace: &str,
    endpoints: Vec<Endpoint>,
) -> EndpointSlice {
    EndpointSlice {
        address_type: "IPv4".to_string(),
        endpoints,
        metadata: ObjectMeta {
            name: Some(name.to_string()),
            namespace: Some(namespace.to_string()),
            labels: Some(std::collections::BTreeMap::from([(
                SERVICE_NAME_LABEL.to_string(),
                service.to_string(),
            )])),
            ..Default::default()
        },
        ports: None,
    }
}

/// Build an EndpointSliceList JSON response spanning several shard Services,
/// which is what the single whole-release watch returns.
fn endpoint_slice_list(
    namespace: &str,
    per_service: Vec<(&str, Vec<Endpoint>)>,
) -> serde_json::Value {
    let items: Vec<EndpointSlice> = per_service
        .into_iter()
        .map(|(service, endpoints)| {
            labeled_slice(&format!("{service}-abc"), service, namespace, endpoints)
        })
        .collect();
    serde_json::json!({
        "apiVersion": "discovery.k8s.io/v1",
        "kind": "EndpointSliceList",
        "metadata": { "resourceVersion": "1000" },
        "items": items
    })
}

/// Single-service convenience wrapper around [`endpoint_slice_list`].
fn endpoint_slice_list_response(
    service: &str,
    namespace: &str,
    endpoints: Vec<Endpoint>,
) -> serde_json::Value {
    endpoint_slice_list(namespace, vec![(service, endpoints)])
}

/// Respond to the next request on the mock handle with a JSON body.
async fn respond_with_json(handle: &mut ApiServerHandle, body: serde_json::Value) -> String {
    let (request, send) = handle.next_request().await.expect("expected a request");
    let uri = request.uri().to_string();
    let response_bytes = serde_json::to_vec(&body).unwrap();
    send.send_response(
        HttpResponse::builder()
            .status(200)
            .header("content-type", "application/json")
            .body(kube::client::Body::from(response_bytes))
            .unwrap(),
    );
    uri
}

#[tokio::test]
async fn test_start_k8s_watcher_populates_topology() {
    let (client, mut handle) = mock_k8s_client();

    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: None,
            },
        ],
    };

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let topology_check = Arc::clone(&topology);
    let config = test_k8s_topology_config(config);

    // Spawn the watcher startup
    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    // A single list covers every shard Service.
    let uri = respond_with_json(
        &mut handle,
        endpoint_slice_list(
            "brr",
            vec![
                (
                    "brr-shard0",
                    vec![
                        make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
                        make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
                    ],
                ),
                (
                    "brr-shard1",
                    vec![make_endpoint(
                        Some("brr-shard1-0"),
                        Some(true),
                        vec!["10.0.1.1"],
                    )],
                ),
            ],
        ),
    )
    .await;
    assert!(
        uri.contains("brr-shard0") && uri.contains("brr-shard1"),
        "one watch must select every shard Service: {uri}"
    );

    // Wait for start_k8s_watcher to return (it spawns watchers and returns)
    let result = watcher_task.await.unwrap();
    assert!(result.is_ok(), "watcher startup failed: {:?}", result.err());

    // Verify the topology was populated from the initial list
    let topo = topology_check.load();
    assert_eq!(topo.shards.len(), 2);

    // Shard 0: 2 nodes (primary + 1 replica)
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.port, 6379);
    assert_eq!(topo.shards[0].replicas.len(), 1);
    assert_eq!(
        topo.shards[0].replicas[0].host,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );

    // Shard 1: 1 node (primary only)
    assert_eq!(
        topo.shards[1].primary.host,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[1].replicas.len(), 0);

    // Slots are derived from the Maglev assignment over the configured slot
    // groups (non-contiguous), so verify the mapping rather than fixed ranges.
    let num_slot_groups = topo.num_slot_groups();
    let assignments = brr_storage::manifest::slot_group_assignments(2, num_slot_groups);
    let slots_per_group = u32::from(brr_protocol::HASH_SLOT_COUNT) / num_slot_groups;
    for group in 0..num_slot_groups {
        let slot = (group * slots_per_group) as u16;
        assert_eq!(
            topo.get_shard_for_slot(slot).id,
            assignments[group as usize]
        );
    }
}

#[tokio::test]
async fn test_start_k8s_watcher_bootstraps_with_placeholder_for_undiscovered_shard() {
    // When peer shards have not yet scheduled any pods (a fresh K8s
    // deployment), startup must still succeed. Undiscovered shards
    // bootstrap with a placeholder pointing at the StatefulSet's
    // ordinal-0 identity so the watcher can later swap in real
    // endpoints without changing slot ownership.
    let (client, mut handle) = mock_k8s_client();

    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: None,
            },
        ],
    };

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let topology_check = Arc::clone(&topology);
    let config = test_k8s_topology_config(config);
    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    // shard1 has produced no slices at all — it must bootstrap as a placeholder.
    respond_with_json(
        &mut handle,
        endpoint_slice_list_response(
            "brr-shard0",
            "brr",
            vec![make_endpoint(
                Some("brr-shard0-0"),
                Some(false),
                vec!["10.0.0.1"],
            )],
        ),
    )
    .await;

    let result = watcher_task.await.unwrap();
    assert!(result.is_ok(), "watcher startup failed: {:?}", result.err());

    let topo = topology_check.load();
    assert_eq!(topo.shards.len(), 2);

    // Shard 0 has a discovered (but not-ready) endpoint.
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.health, NodeHealth::Failed);

    // Shard 1 is a placeholder pointing at the ordinal-0 pod.
    assert_eq!(
        topo.shards[1].primary.host,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[1].primary.port, 6379);
    assert_eq!(topo.shards[1].primary.health, NodeHealth::Failed);
    assert!(topo.shards[1].replicas.is_empty());
    assert!(!topo.shards[1].is_available());
}

#[test]
fn test_build_topology_bootstraps_placeholders_for_missing_services() {
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![
            KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            },
            KubernetesShardConfig {
                service: "brr-shard1".to_string(),
                port: Some(7000),
            },
        ],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();

    // Only shard0 has been discovered; shard1 has no endpoints yet.
    let mut endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();
    endpoints.insert(
        "brr-shard0".to_string(),
        vec![discovered_endpoint(
            "brr-shard0-0",
            "brr-shard0",
            "brr",
            true,
        )],
    );

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();

    // Shard 0 built from discovery as usual.
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.health, NodeHealth::Online);

    // Shard 1 is a placeholder at ordinal-0 with failed health and the
    // shard's configured port.
    assert_eq!(
        topo.shards[1].primary.host,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[1].primary.port, 7000);
    assert_eq!(
        topo.shards[1].primary.id,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local:7000"
    );
    assert_eq!(topo.shards[1].primary.health, NodeHealth::Failed);
    assert!(topo.shards[1].replicas.is_empty());
    assert!(!topo.shards[1].is_available());
}

#[tokio::test]
async fn spec_hostname_bearing_endpoints_required() {
    // Spec: "Kubernetes topology requires hostname-bearing StatefulSet endpoints. Raw
    // IP-only endpoint discovery is invalid because it does not provide stable node
    // identity."
    let (client, mut handle) = mock_k8s_client();

    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let config = test_k8s_topology_config(config);
    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    respond_with_json(
        &mut handle,
        endpoint_slice_list_response(
            "brr-shard0",
            "brr",
            vec![make_endpoint(None, Some(true), vec!["10.0.0.1"])],
        ),
    )
    .await;

    let result = watcher_task.await.unwrap();
    result.expect_err("startup should fail when hostname identity is missing");
}

/// Respond with a 500 Internal Server Error to simulate an API failure.
async fn respond_with_error(handle: &mut ApiServerHandle, status: u16, message: &str) {
    let (_request, send) = handle.next_request().await.expect("expected a request");
    let body = serde_json::json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": message,
        "code": status,
    });
    let response_bytes = serde_json::to_vec(&body).unwrap();
    send.send_response(
        HttpResponse::builder()
            .status(status)
            .header("content-type", "application/json")
            .body(kube::client::Body::from(response_bytes))
            .unwrap(),
    );
}

#[tokio::test]
async fn test_watcher_handle_drop_stops_tasks() {
    // start_k8s_watcher_with_client returns a handle. When the handle is
    // dropped, the update loop should shut down.
    let (client, mut handle) = mock_k8s_client();

    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let config = test_k8s_topology_config(config);

    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    // Respond to the single initial list.
    respond_with_json(
        &mut handle,
        endpoint_slice_list_response(
            "brr-shard0",
            "brr",
            vec![make_endpoint(
                Some("brr-shard0-0"),
                Some(true),
                vec!["10.0.0.1"],
            )],
        ),
    )
    .await;

    let watcher_handle = watcher_task.await.unwrap().unwrap();

    // Drop the handle — this closes the shutdown channel.
    drop(watcher_handle);

    // The spawned tasks should notice the channel closed and exit.
    // We can't directly join it, but we can verify no panic occurs and no
    // further requests are required.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Since we dropped the handle, the update loop should have exited. We just
    // verify no panic occurred.
}

#[test]
fn test_build_topology_bootstraps_placeholder_when_no_endpoints_and_no_previous() {
    // Startup must succeed even when a shard has no discovered endpoints
    // yet (fresh K8s deployment where peer shards have not scheduled any
    // pods). The shard bootstraps with a placeholder pointing at the
    // StatefulSet's ordinal-0 pod so the watcher can later swap in real
    // endpoints without changing slot ownership.
    let config = KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: "cluster.local".to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    };

    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let endpoints: HashMap<String, Vec<DiscoveredEndpoint>> = HashMap::new();

    let topo = build_topology(&config, &endpoints, None, slot_map, None).unwrap();
    assert_eq!(topo.shards.len(), 1);
    assert_eq!(
        topo.shards[0].primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(topo.shards[0].primary.port, 6379);
    assert_eq!(topo.shards[0].primary.health, NodeHealth::Failed);
    assert!(topo.shards[0].replicas.is_empty());
    assert!(!topo.shards[0].is_available());
}

#[test]
fn test_log_topology_changes_runs_without_panic() {
    // Exercise log_topology_changes across initial, diff, and no-change
    // paths to cover the logging lines. We just verify it doesn't panic.

    let topo = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "node0:6379".to_string(),
                host: "node0".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![Node {
                id: "node1:6379".to_string(),
                host: "node1".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            }],
        }],
        DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap();
    // Initial dump (no previous).
    log_topology_changes(None, &topo);

    // Failover: primary flips to Failed and replica is promoted.
    let topo_failover = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "node1:6379".to_string(),
                host: "node1".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![Node {
                id: "node0:6379".to_string(),
                host: "node0".to_string(),
                port: 6379,
                health: NodeHealth::Failed,
                ip: None,
                hostname: None,
            }],
        }],
        DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap();
    log_topology_changes(Some(&topo), &topo_failover);
}

#[test]
fn test_describe_shard_changes_covers_each_diff_kind() {
    let node = |id: &str, health| Node {
        id: id.to_string(),
        host: id.split(':').next().unwrap().to_string(),
        port: 6379,
        health,
        ip: None,
        hostname: None,
    };

    // Primary moved.
    let old = Shard {
        id: 0,
        slots: vec![(0, 5631)],
        primary: node("shard-0-0:6379", NodeHealth::Online),
        replicas: vec![node("shard-0-1:6379", NodeHealth::Online)],
    };
    let new = Shard {
        id: 0,
        slots: vec![(0, 5631)],
        primary: node("shard-0-1:6379", NodeHealth::Online),
        replicas: vec![node("shard-0-0:6379", NodeHealth::Online)],
    };
    let s = describe_shard_changes(&old, &new);
    assert!(s.contains("primary shard-0-0:6379 → shard-0-1:6379"), "{s}");

    // Primary health flip only.
    let new_failed = Shard {
        primary: node("shard-0-0:6379", NodeHealth::Failed),
        ..old.clone()
    };
    let s = describe_shard_changes(&old, &new_failed);
    assert!(s.contains("primary-health Online → Failed"), "{s}");

    // Replica added and removed.
    let new_replicas = Shard {
        replicas: vec![node("shard-0-2:6379", NodeHealth::Online)],
        ..old.clone()
    };
    let s = describe_shard_changes(&old, &new_replicas);
    assert!(s.contains("added replica shard-0-2:6379"), "{s}");
    assert!(s.contains("removed replica shard-0-1:6379"), "{s}");

    // Pods replaced: same IDs, new endpoints, for primary and replica.
    let mut new_hosts = old.clone();
    new_hosts.primary.host = "10.0.0.8".to_string();
    new_hosts.replicas[0].host = "10.0.0.9".to_string();
    assert_eq!(
        describe_shard_changes(&old, &new_hosts),
        "endpoint of shard-0-0:6379 shard-0-0 → 10.0.0.8, \
         endpoint of shard-0-1:6379 shard-0-1 → 10.0.0.9"
    );

    // Pod replaced while DNS names are advertised: only its IP changes.
    let mut new_ip = old.clone();
    new_ip.primary.ip = Some("10.0.0.8".parse().unwrap());
    assert_eq!(
        describe_shard_changes(&old, &new_ip),
        "ip of shard-0-0:6379 None → Some(10.0.0.8)"
    );

    // Slots rebalanced.
    let new_slots = Shard {
        slots: vec![(0, 8191)],
        ..old.clone()
    };
    let s = describe_shard_changes(&old, &new_slots);
    assert!(s.contains("slots 0-5631 → 0-8191"), "{s}");
}

#[test]
fn test_format_slot_ranges() {
    assert_eq!(format_slot_ranges(&[(0, 5631)]), "0-5631");
    assert_eq!(format_slot_ranges(&[(0, 0)]), "0");
    assert_eq!(
        format_slot_ranges(&[(0, 5631), (8192, 10239)]),
        "0-5631,8192-10239"
    );
    assert_eq!(format_slot_ranges(&[]), "");
}

// -- Single whole-release watch --

#[test]
fn spec_discovery_selects_every_shard_service_in_one_watch() {
    // Spec: "Discovery opens exactly one watch per process, selecting every
    // configured shard Service with a set-based
    // `kubernetes.io/service-name in (...)` selector."
    let shards: Vec<KubernetesShardConfig> = (0..12)
        .map(|idx| KubernetesShardConfig {
            service: format!("brr-shard{idx}"),
            port: None,
        })
        .collect();

    let selector = shard_service_selector(&shards).to_string();

    assert!(
        selector.starts_with("kubernetes.io/service-name in ("),
        "expected a set-based selector, got {selector}"
    );
    for shard_cfg in &shards {
        assert!(
            selector.contains(&shard_cfg.service),
            "selector must cover {}: {selector}",
            shard_cfg.service
        );
    }
}

#[tokio::test]
async fn test_watch_list_phase_is_served_from_the_watch_cache() {
    // The watch's list phase must accept a cached read. Omitting
    // resourceVersion makes the API server pay a quorum round trip to learn a
    // revision it then waits for the cache to reach, on every re-sync.
    let (client, mut handle) = mock_k8s_client();

    let config = test_k8s_topology_config(KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    });

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    let uri = respond_with_json(
        &mut handle,
        endpoint_slice_list_response(
            "brr-shard0",
            "brr",
            vec![make_endpoint(
                Some("brr-shard0-0"),
                Some(true),
                vec!["10.0.0.1"],
            )],
        ),
    )
    .await;

    assert!(
        uri.contains("resourceVersion=0") && uri.contains("resourceVersionMatch=NotOlderThan"),
        "peer discovery must accept a cached read: {uri}"
    );
    // kube-rs silently drops resourceVersion=0 when a page limit is set, which
    // would cancel the cached read and leave a paginated no-resourceVersion
    // list — the one shape the API server still serves straight from etcd.
    assert!(
        !uri.contains("limit="),
        "a page limit would cancel the cached read: {uri}"
    );

    watcher_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn test_startup_fails_when_the_initial_sync_fails() {
    // Startup must fail fast on an unusable API connection rather than come up
    // with an empty topology.
    let (client, mut handle) = mock_k8s_client();

    let config = test_k8s_topology_config(KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    });

    let topology = Arc::new(ArcSwap::from_pointee(Topology::default()));
    let watcher_task =
        tokio::spawn(
            async move { start_k8s_watcher_with_client(config, topology, client, None).await },
        );

    respond_with_error(&mut handle, 500, "Internal Server Error").await;

    let result = watcher_task.await.unwrap();
    result.expect_err("startup should fail when the initial sync fails");
}

// -- Grouping observed slices by shard Service --

fn test_view(shards: Vec<&str>) -> KubernetesConfig {
    KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: PreferredEndpointType::Hostname,
        ip_family: IpFamily::Ipv4,
        shards: shards
            .into_iter()
            .map(|service| KubernetesShardConfig {
                service: service.to_string(),
                port: None,
            })
            .collect(),
    }
}

#[test]
fn test_discovery_from_slices_groups_by_service_label() {
    let config = test_view(vec!["brr-shard0", "brr-shard1"]);

    let slices = [
        labeled_slice(
            "brr-shard0-abc",
            "brr-shard0",
            "brr",
            vec![make_endpoint(
                Some("brr-shard0-0"),
                Some(true),
                vec!["10.0.0.1"],
            )],
        ),
        labeled_slice(
            "brr-shard1-abc",
            "brr-shard1",
            "brr",
            vec![make_endpoint(
                Some("brr-shard1-0"),
                Some(true),
                vec!["10.0.1.1"],
            )],
        ),
        // Belongs to another release sharing the namespace — must be ignored.
        labeled_slice(
            "other-release-shard0-abc",
            "other-release-shard0",
            "brr",
            vec![make_endpoint(
                Some("other-release-shard0-0"),
                Some(true),
                vec!["10.9.9.9"],
            )],
        ),
    ];

    let discovery = discovery_from_slices(slices.iter(), &config).unwrap();

    assert_eq!(discovery.endpoints_by_service.len(), 2);
    assert_eq!(
        discovery.endpoints_by_service["brr-shard0"][0].dns_name,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(
        discovery.endpoints_by_service["brr-shard1"][0].dns_name,
        "brr-shard1-0.brr-shard1.brr.svc.cluster.local"
    );
}

#[test]
fn spec_discovery_merges_a_shards_slices_and_collapses_duplicate_pods() {
    // Spec: "The slices for a shard are merged before extraction and duplicate
    // pods are collapsed by hostname, preferring the ready copy."
    //
    // Grouping by shard alone would lose this: Kubernetes may split a shard's
    // endpoints across several slices, and the same pod can appear in two of
    // them while the controller reconciles.
    let config = test_view(vec!["brr-shard0"]);

    let slices = [
        labeled_slice(
            "brr-shard0-aaa",
            "brr-shard0",
            "brr",
            vec![
                make_endpoint(Some("brr-shard0-0"), Some(false), vec!["10.0.0.1"]),
                make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
            ],
        ),
        labeled_slice(
            "brr-shard0-bbb",
            "brr-shard0",
            "brr",
            vec![
                // Same pod as above, now ready — the ready copy must win.
                make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
                make_endpoint(Some("brr-shard0-2"), Some(true), vec!["10.0.0.3"]),
            ],
        ),
    ];

    let endpoints = &discovery_from_slices(slices.iter(), &config)
        .unwrap()
        .endpoints_by_service["brr-shard0"];

    assert_eq!(endpoints.len(), 3, "duplicate pod must be collapsed");
    assert_eq!(endpoints[0].hostname, "brr-shard0-0");
    assert!(endpoints[0].ready, "the ready copy must win");
    assert_eq!(endpoints[1].hostname, "brr-shard0-1");
    assert_eq!(endpoints[2].hostname, "brr-shard0-2");
}

#[test]
fn test_discovery_from_slices_omits_shards_with_no_slices() {
    // A shard absent from the map is the "not discovered" signal that keeps
    // build_topology on its previous-identity / placeholder paths.
    let config = test_view(vec!["brr-shard0", "brr-shard1"]);

    let slices = [labeled_slice(
        "brr-shard0-abc",
        "brr-shard0",
        "brr",
        vec![make_endpoint(
            Some("brr-shard0-0"),
            Some(true),
            vec!["10.0.0.1"],
        )],
    )];

    let discovery = discovery_from_slices(slices.iter(), &config).unwrap();

    assert!(discovery.endpoints_by_service.contains_key("brr-shard0"));
    assert!(!discovery.endpoints_by_service.contains_key("brr-shard1"));
}

// -- The update loop --

fn seeded_store(
    slices: Vec<EndpointSlice>,
) -> (
    reflector::Store<EndpointSlice>,
    reflector::store::Writer<EndpointSlice>,
) {
    let (store, mut writer) = reflector::store::<EndpointSlice>();
    writer.apply_watcher_event(&Event::Init);
    for slice in slices {
        writer.apply_watcher_event(&Event::InitApply(slice));
    }
    writer.apply_watcher_event(&Event::InitDone);
    (store, writer)
}

#[tokio::test]
async fn test_update_loop_rebuilds_from_the_store_on_apply() {
    // The pushed event is a signal that the store moved; the topology is
    // rebuilt from the store, with no API call.
    let config = test_k8s_topology_config(test_view(vec!["brr-shard0"]));
    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let one_pod = labeled_slice(
        "brr-shard0-abc",
        "brr-shard0",
        "brr",
        vec![make_endpoint(
            Some("brr-shard0-0"),
            Some(true),
            vec!["10.0.0.1"],
        )],
    );
    let (store, mut writer) = seeded_store(vec![one_pod]);

    let (_, initial) =
        rebuild_from_store(&store, &config, None, Arc::clone(&slot_map), None).unwrap();
    assert!(initial.shards[0].replicas.is_empty());

    let topology = Arc::new(ArcSwap::from_pointee(initial));
    let topology_check = Arc::clone(&topology);

    let (event_tx, event_rx) =
        futures::channel::mpsc::unbounded::<Result<Event<EndpointSlice>, watcher::Error>>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

    let loop_task = tokio::spawn(run_topology_updates(
        event_rx.boxed(),
        store,
        config,
        topology,
        slot_map,
        shutdown_rx,
        None,
    ));

    // A second pod joins: the reflector applies it to the store, then the event
    // reaches the loop.
    let two_pods = labeled_slice(
        "brr-shard0-abc",
        "brr-shard0",
        "brr",
        vec![
            make_endpoint(Some("brr-shard0-0"), Some(true), vec!["10.0.0.1"]),
            make_endpoint(Some("brr-shard0-1"), Some(true), vec!["10.0.0.2"]),
        ],
    );
    writer.apply_watcher_event(&Event::Apply(two_pods.clone()));
    event_tx.unbounded_send(Ok(Event::Apply(two_pods))).unwrap();

    let updated = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if topology_check.load().shards[0].replicas.len() == 1 {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(updated.is_ok(), "topology should pick up the new pod");

    assert_eq!(
        topology_check.load().shards[0].replicas[0].host,
        "brr-shard0-1.brr-shard0.brr.svc.cluster.local"
    );

    drop(shutdown_tx);
    tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("update loop should exit on shutdown")
        .unwrap();
}

#[tokio::test]
async fn test_update_loop_ignores_partial_init_events() {
    // Init events are buffered by the reflector, so the store still holds the
    // pre-resync world while they arrive. Rebuilding on them would publish a
    // partial topology.
    let config = test_k8s_topology_config(test_view(vec!["brr-shard0"]));
    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let (store, _writer) = seeded_store(vec![labeled_slice(
        "brr-shard0-abc",
        "brr-shard0",
        "brr",
        vec![make_endpoint(
            Some("brr-shard0-0"),
            Some(true),
            vec!["10.0.0.1"],
        )],
    )]);

    let (_, initial) =
        rebuild_from_store(&store, &config, None, Arc::clone(&slot_map), None).unwrap();
    let topology = Arc::new(ArcSwap::from_pointee(initial));
    let topology_check = Arc::clone(&topology);
    let initial_ptr = Arc::as_ptr(&topology_check.load()) as usize;

    let (event_tx, event_rx) =
        futures::channel::mpsc::unbounded::<Result<Event<EndpointSlice>, watcher::Error>>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

    let loop_task = tokio::spawn(run_topology_updates(
        event_rx.boxed(),
        store,
        config,
        topology,
        slot_map,
        shutdown_rx,
        None,
    ));

    event_tx.unbounded_send(Ok(Event::Init)).unwrap();
    event_tx
        .unbounded_send(Ok(Event::InitApply(labeled_slice(
            "brr-shard0-abc",
            "brr-shard0",
            "brr",
            vec![],
        ))))
        .unwrap();

    for _ in 0..16 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        initial_ptr,
        Arc::as_ptr(&topology_check.load()) as usize,
        "no topology should be published mid-resync"
    );

    drop(shutdown_tx);
    tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("update loop should exit on shutdown")
        .unwrap();
}

#[tokio::test]
async fn test_update_loop_survives_a_watch_error() {
    // A watch error is logged and the stream retries; the topology must be
    // left alone rather than emptied.
    let config = test_k8s_topology_config(test_view(vec!["brr-shard0"]));
    let slot_map = validate_and_build_slot_map(&config).unwrap();

    let (store, _writer) = seeded_store(vec![labeled_slice(
        "brr-shard0-abc",
        "brr-shard0",
        "brr",
        vec![make_endpoint(
            Some("brr-shard0-0"),
            Some(true),
            vec!["10.0.0.1"],
        )],
    )]);

    let (_, initial) =
        rebuild_from_store(&store, &config, None, Arc::clone(&slot_map), None).unwrap();
    let topology = Arc::new(ArcSwap::from_pointee(initial));
    let topology_check = Arc::clone(&topology);

    let (event_tx, event_rx) =
        futures::channel::mpsc::unbounded::<Result<Event<EndpointSlice>, watcher::Error>>();
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(());

    let loop_task = tokio::spawn(run_topology_updates(
        event_rx.boxed(),
        store,
        config,
        topology,
        slot_map,
        shutdown_rx,
        None,
    ));

    event_tx
        .unbounded_send(Err(watcher::Error::NoResourceVersion))
        .unwrap();

    for _ in 0..16 {
        tokio::task::yield_now().await;
    }

    assert_eq!(
        topology_check.load().shards[0].primary.health,
        NodeHealth::Online,
        "a watch error must not disturb the last known topology"
    );

    drop(shutdown_tx);
    tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("update loop should exit on shutdown")
        .unwrap();
}

fn one_shard_config(preferred: PreferredEndpointType, ip_family: IpFamily) -> KubernetesConfig {
    KubernetesConfig {
        namespace: "brr".to_string(),
        port: 6379,
        cluster_domain: TEST_CLUSTER_DOMAIN.to_string(),
        preferred_endpoint_type: preferred,
        ip_family,
        shards: vec![KubernetesShardConfig {
            service: "brr-shard0".to_string(),
            port: None,
        }],
    }
}

fn endpoint_with_addresses(hostname: &str, addresses: &[&str]) -> DiscoveredEndpoint {
    DiscoveredEndpoint {
        addresses: addresses.iter().map(|a| a.parse().unwrap()).collect(),
        ..discovered_endpoint(hostname, "brr-shard0", "brr", true)
    }
}

fn build_one_shard(
    config: KubernetesConfig,
    endpoints: Vec<DiscoveredEndpoint>,
    previous: Option<&Topology>,
    pin: Option<&SelfPin>,
) -> Topology {
    let slot_map = validate_and_build_slot_map(&config).unwrap();
    let config = test_k8s_topology_config(config);
    let discovered = HashMap::from([("brr-shard0".to_string(), endpoints)]);
    build_topology(&config, &discovered, previous, slot_map, pin).unwrap()
}

#[test]
fn spec_extract_endpoints_merges_addresses_across_dual_stack_slices() {
    let v4 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(true),
        vec!["10.0.0.1"],
    )]);
    let mut v6 = make_endpoint_slice(vec![make_endpoint(
        Some("brr-shard0-0"),
        Some(true),
        vec!["fd00::1"],
    )]);
    v6.address_type = "IPv6".to_string();

    let endpoints = extract_endpoints(&[v6, v4], "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
    assert_eq!(endpoints.len(), 1);
    assert_eq!(
        endpoints[0].addresses,
        [
            "fd00::1".parse::<IpAddr>().unwrap(),
            "10.0.0.1".parse().unwrap()
        ]
    );
}

/// The default endpoint type advertises the pod's IPv4 address, keeps the
/// DNS name as hostname metadata, and keeps the DNS-based node ID.
#[test]
fn spec_ip_mode_advertises_the_pod_ipv4_address() {
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::default(), IpFamily::default()),
        vec![endpoint_with_addresses(
            "brr-shard0-0",
            &["fd00::1", "10.0.0.1"],
        )],
        None,
        None,
    );
    let primary = &topology.shards[0].primary;
    let dns = "brr-shard0-0.brr-shard0.brr.svc.cluster.local";
    assert_eq!(primary.host, "10.0.0.1");
    assert_eq!(primary.ip, Some("10.0.0.1".parse().unwrap()));
    assert_eq!(primary.hostname.as_deref(), Some(dns));
    assert_eq!(primary.id, format!("{dns}:6379"));
    assert_eq!(primary.address(), "10.0.0.1:6379");
}

#[test]
fn spec_ip_mode_honors_ipv6_family() {
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv6),
        vec![endpoint_with_addresses(
            "brr-shard0-0",
            &["10.0.0.1", "fd00::1"],
        )],
        None,
        None,
    );
    assert_eq!(topology.shards[0].primary.host, "fd00::1");
}

/// A pod with no address of the configured family is advertised by DNS name
/// rather than dropped, and the address it does have is still reported.
#[test]
fn spec_ip_mode_falls_back_to_dns_name_without_a_matching_address() {
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv4),
        vec![endpoint_with_addresses("brr-shard0-0", &["fd00::1"])],
        None,
        None,
    );
    let primary = &topology.shards[0].primary;
    assert_eq!(
        primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(primary.ip, Some("fd00::1".parse().unwrap()));
}

/// Hostname mode advertises the DNS name but still records the IP, which
/// the CLUSTER replies report as `ip`.
#[test]
fn spec_hostname_mode_advertises_dns_name_and_keeps_the_ip() {
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::Hostname, IpFamily::Ipv4),
        vec![endpoint_with_addresses("brr-shard0-0", &["10.0.0.1"])],
        None,
        None,
    );
    let primary = &topology.shards[0].primary;
    assert_eq!(
        primary.host,
        "brr-shard0-0.brr-shard0.brr.svc.cluster.local"
    );
    assert_eq!(primary.ip, Some("10.0.0.1".parse().unwrap()));
}

/// When self drops out of the EndpointSlice (e.g. while draining), the pin
/// re-adds it with the IP it was last discovered with, not the startup
/// pin's endpoint.
#[test]
fn spec_self_pin_keeps_the_last_discovered_ip() {
    let config = || one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv4);
    let pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    let discovered = build_one_shard(
        config(),
        vec![
            endpoint_with_addresses("brr-shard0-0", &["10.0.0.1"]),
            endpoint_with_addresses("brr-shard0-1", &["10.0.0.2"]),
        ],
        None,
        Some(&pin),
    );
    let after_drop = build_one_shard(
        config(),
        vec![endpoint_with_addresses("brr-shard0-1", &["10.0.0.2"])],
        Some(&discovered),
        Some(&pin),
    );
    let self_node = after_drop.shards[0]
        .nodes()
        .find(|node| node.id == pin.node.id)
        .expect("self pinned");
    assert_eq!(self_node.host, "10.0.0.1");
    assert_eq!(self_node.health, NodeHealth::Online);
}

const SELF_DNS: &str = "brr-shard0-0.brr-shard0.brr.svc.cluster.local";

/// A pin for `brr-shard0-0` that knows its IP from the downward API.
fn self_pin_with_ip(host: &str, ip: &str) -> SelfPin {
    let mut pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    assert_eq!(pin.node.host, SELF_DNS);
    pin.node.host = host.to_string();
    pin.node.ip = Some(ip.parse().unwrap());
    pin.node.hostname = Some(SELF_DNS.to_string());
    pin
}

/// Before any endpoint is discovered, the ordinal-0 placeholder has the same
/// ID as ordinal 0's own pin. The pin's IP must win, or the pod advertises a
/// DNS name it could have avoided.
#[test]
fn spec_self_pin_ip_replaces_the_bootstrap_placeholder() {
    let config = one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv4);
    let pin = self_pin_with_ip("10.0.0.7", "10.0.0.7");
    let topology = build_one_shard(config, vec![], None, Some(&pin));
    let shard = &topology.shards[0];
    assert_eq!(shard.primary, pin.node);
    assert!(shard.replicas.is_empty(), "{shard:?}");
}

/// At startup the EndpointSlice can still list the previous pod of this
/// ordinal, unready and with its old IP. Self advertises its own IP.
#[test]
fn spec_self_pin_ip_replaces_the_previous_pods_address() {
    for (preferred, host) in [
        (PreferredEndpointType::Ip, "10.0.0.7"),
        (PreferredEndpointType::Hostname, SELF_DNS),
    ] {
        let pin = self_pin_with_ip(host, "10.0.0.7");
        let mut stale = endpoint_with_addresses("brr-shard0-0", &["10.0.0.1"]);
        stale.ready = false;
        let peer = endpoint_with_addresses("brr-shard0-1", &["10.0.0.2"]);
        let topology = build_one_shard(
            one_shard_config(preferred, IpFamily::Ipv4),
            vec![stale, peer],
            None,
            Some(&pin),
        );
        let nodes: Vec<&Node> = topology.shards[0].nodes().collect();
        assert_eq!(nodes.len(), 2, "{nodes:?}");
        assert!(nodes.contains(&&pin.node), "{nodes:?}");
        // The pin is only about self: the peer keeps its discovered address.
        assert!(
            nodes
                .iter()
                .any(|node| node.ip == Some("10.0.0.2".parse().unwrap())),
            "{nodes:?}"
        );
    }
}

/// A pin with no IP leaves the discovered address in place.
#[test]
fn spec_self_pin_without_an_ip_keeps_the_discovered_address() {
    let pin = test_self_pin(0, "brr-shard0-0", "brr-shard0", 6379);
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv4),
        vec![endpoint_with_addresses("brr-shard0-0", &["10.0.0.1"])],
        None,
        Some(&pin),
    );
    assert_eq!(topology.shards[0].primary.host, "10.0.0.1");
}

/// While a pod is being replaced, one slice can list the old pod (unready)
/// and another the new one (ready) under the same hostname. Only the ready
/// pod's address may be advertised, whichever slice comes first, and even
/// when the ready pod has no address of the family the old one had.
#[test]
fn spec_addresses_come_from_the_ready_copy() {
    let slice = |ready: bool, address: &str| {
        make_endpoint_slice(vec![make_endpoint(
            Some("brr-shard0-0"),
            Some(ready),
            vec![address],
        )])
    };
    for new in ["10.0.0.9", "fd00::9"] {
        let (old, new_slice) = (slice(false, "10.0.0.1"), slice(true, new));
        for slices in [[&old, &new_slice], [&new_slice, &old]] {
            let endpoints =
                extract_endpoints(slices, "brr-shard0", "brr", TEST_CLUSTER_DOMAIN).unwrap();
            assert_eq!(endpoints.len(), 1);
            assert!(endpoints[0].ready);
            assert_eq!(endpoints[0].addresses, [new.parse::<IpAddr>().unwrap()]);
        }
    }
}

/// The downward API lists every IP the pod has. When none is of the
/// configured family, an address of that family in the EndpointSlices is not
/// this pod's, so self stays advertised by DNS name.
#[test]
fn spec_self_pin_of_the_other_family_ignores_discovered_addresses() {
    let pin = self_pin_with_ip(SELF_DNS, "fd00::7");
    let topology = build_one_shard(
        one_shard_config(PreferredEndpointType::Ip, IpFamily::Ipv4),
        vec![endpoint_with_addresses("brr-shard0-0", &["10.0.0.1"])],
        None,
        Some(&pin),
    );
    assert_eq!(topology.shards[0].primary, pin.node);
}
