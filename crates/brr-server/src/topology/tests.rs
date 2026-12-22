use super::*;
use config::{KubernetesConfig, KubernetesShardConfig, ShardConfig, StaticTopologyConfig};

fn static_config(shards: Vec<ShardConfig>) -> TopologyConfig {
    let shard_count = shards.len();
    TopologyConfig {
        mode: TopologyMode::Static,
        shard_count,
        static_topology: Some(StaticTopologyConfig { shards }),
        kubernetes: None,
        num_slot_groups: crate::config::DEFAULT_NUM_SLOT_GROUPS,
    }
}

/// Assert every slot group routes to the shard the canonical Maglev assignment
/// picks for it — ownership is non-contiguous, so we check the mapping rather
/// than hard-coded ranges.
fn assert_topology_matches_assignment(topo: &Topology, num_slot_groups: u32) {
    let assignments =
        brr_storage::manifest::slot_group_assignments(topo.shards.len() as u32, num_slot_groups);
    let slots_per_group = u32::from(brr_protocol::HASH_SLOT_COUNT) / num_slot_groups;
    for group in 0..num_slot_groups {
        let slot = (group * slots_per_group) as u16;
        assert_eq!(
            topo.get_shard_for_slot(slot).id,
            assignments[group as usize],
            "slot group {group} routed to the wrong shard"
        );
    }
}

#[test]
fn test_single_shard_default() {
    let addr: SocketAddr = "127.0.0.1:6379".parse().unwrap();
    let manager = TopologyManager::new(None, addr).unwrap();
    let topo = manager.current();

    assert_eq!(topo.shards.len(), 1);
    assert_eq!(topo.shards[0].primary.host, "127.0.0.1");
    assert_eq!(topo.shards[0].primary.port, 6379);
    assert_eq!(
        topo.num_slot_groups(),
        crate::config::DEFAULT_NUM_SLOT_GROUPS
    );
}

#[test]
fn test_zero_shard_static_topology_rejected() {
    let config = static_config(vec![]);

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let err = TopologyManager::new(Some(&config), addr)
        .expect_err("empty static topology should be rejected");
    assert!(
        err.to_string()
            .contains("topology config must have at least one shard"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_static_multi_shard() {
    let config = static_config(vec![
        ShardConfig {
            nodes: vec![
                "brr-shard0-0.brr.svc:6379".to_string(),
                "brr-shard0-1.brr.svc:6379".to_string(),
            ],
        },
        ShardConfig {
            nodes: vec!["brr-shard1-0.brr.svc:6379".to_string()],
        },
        ShardConfig {
            nodes: vec!["brr-shard2-0.brr.svc:6379".to_string()],
        },
    ]);

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let manager = TopologyManager::new(Some(&config), addr).unwrap();
    let topo = manager.current();

    assert_eq!(topo.shards.len(), 3);
    assert_eq!(
        topo.num_slot_groups(),
        crate::config::DEFAULT_NUM_SLOT_GROUPS
    );

    // Shard 0 has a replica
    assert_eq!(topo.shards[0].replicas.len(), 1);
    assert_eq!(topo.shards[0].primary.host, "brr-shard0-0.brr.svc");
    assert_eq!(topo.shards[0].replicas[0].host, "brr-shard0-1.brr.svc");

    // Shard IDs match array indices
    assert_eq!(topo.shards[0].id, 0);
    assert_eq!(topo.shards[1].id, 1);
    assert_eq!(topo.shards[2].id, 2);

    // Slots are derived from 64 fixed slot groups assigned by Maglev hashing.
    assert_topology_matches_assignment(&topo, topo.num_slot_groups());
}

#[test]
fn test_static_config_from_toml() {
    let toml = r#"
[topology]
type = "static"
shard_count = 2
num_slot_groups = 64

[topology.static.shards]
0 = { nodes = ["brr-shard0-0.brr.svc:6379", "brr-shard0-1.brr.svc:6379"] }
1 = { nodes = ["brr-shard1-0.brr.svc:6379"] }
"#;

    #[derive(serde::Deserialize)]
    struct Root {
        topology: TopologyConfig,
    }

    let config: Root = toml::from_str(toml).unwrap();
    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let manager = TopologyManager::new(Some(&config.topology), addr).unwrap();
    let topo = manager.current();

    assert_eq!(topo.shards.len(), 2);
    // Slots derived from 64 slot groups assigned by Maglev hashing.
    assert_topology_matches_assignment(&topo, topo.num_slot_groups());
}

#[test]
fn test_no_static_uses_default() {
    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let manager = TopologyManager::new(None, addr).unwrap();
    let topo = manager.current();

    assert_eq!(topo.shards.len(), 1);
}

#[test]
fn test_no_nodes_rejected() {
    let config = static_config(vec![ShardConfig { nodes: vec![] }]);

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let result = TopologyManager::new(Some(&config), addr);
    assert!(result.is_err());
}

#[test]
fn test_parse_address() {
    let (host, port) = parse_address("my-host.svc:6379").unwrap();
    assert_eq!(host, "my-host.svc");
    assert_eq!(port, 6379);

    // No port
    assert!(parse_address("my-host.svc").is_err());
    // Empty host
    assert!(parse_address(":6379").is_err());
    // Invalid port
    assert!(parse_address("host:abc").is_err());
}

#[test]
fn test_node_id_is_address() {
    assert_eq!(node_id_from_address("host1", 6379), "host1:6379");
    assert_eq!(node_id_from_address("host2", 6380), "host2:6380");
    assert_ne!(
        node_id_from_address("host1", 6379),
        node_id_from_address("host2", 6379)
    );
}

#[test]
fn test_empty_shards_rejected() {
    let config = static_config(vec![]);

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let result = TopologyManager::new(Some(&config), addr);
    assert!(result.is_err());
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("at least one shard"),
        "expected error about empty shards"
    );
}

#[test]
fn test_invalid_replica_address_rejected() {
    let config = static_config(vec![ShardConfig {
        nodes: vec![
            "valid-primary:6379".to_string(),
            "invalid-replica-no-port".to_string(),
        ],
    }]);

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let result = TopologyManager::new(Some(&config), addr);
    let err = result.expect_err("should reject invalid replica address");
    let msg = err.to_string();
    assert!(
        msg.contains("replica"),
        "error should mention replica, got: {msg}"
    );
}

#[test]
fn test_kubernetes_mode_uses_default_topology_until_watcher_starts() {
    let config = TopologyConfig {
        mode: TopologyMode::Kubernetes,
        shard_count: 1,
        static_topology: None,
        kubernetes: Some(KubernetesConfig {
            namespace: "brr".to_string(),
            port: 6379,
            cluster_domain: "cluster.local".to_string(),
            preferred_endpoint_type: PreferredEndpointType::default(),
            ip_family: IpFamily::default(),
            shards: vec![KubernetesShardConfig {
                service: "brr-shard0".to_string(),
                port: None,
            }],
        }),
        num_slot_groups: crate::config::DEFAULT_NUM_SLOT_GROUPS,
    };

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let manager = TopologyManager::new(Some(&config), addr).unwrap();
    let topo = manager.current();
    assert_eq!(topo.shards.len(), 1);
    assert_eq!(topo.shards[0].primary.host, "0.0.0.0");
}

#[test]
fn test_invalid_num_slot_groups_rejected() {
    let config = TopologyConfig {
        mode: TopologyMode::Static,
        shard_count: 1,
        num_slot_groups: 3,
        static_topology: Some(StaticTopologyConfig {
            shards: vec![ShardConfig {
                nodes: vec!["node1:6379".to_string()],
            }],
        }),
        kubernetes: None,
    };

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let err = TopologyManager::new(Some(&config), addr)
        .expect_err("non-power-of-two num_slot_groups should be rejected");
    assert!(
        err.to_string().contains("power of two"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_too_many_shards_for_slot_groups_rejected() {
    let config = TopologyConfig {
        mode: TopologyMode::Static,
        shard_count: 3,
        num_slot_groups: 2,
        static_topology: Some(StaticTopologyConfig {
            shards: vec![
                ShardConfig {
                    nodes: vec!["node1:6379".to_string()],
                },
                ShardConfig {
                    nodes: vec!["node2:6379".to_string()],
                },
                ShardConfig {
                    nodes: vec!["node3:6379".to_string()],
                },
            ],
        }),
        kubernetes: None,
    };

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let err = TopologyManager::new(Some(&config), addr)
        .expect_err("shard count greater than num_slot_groups should be rejected");
    assert!(
        err.to_string().contains("must be <= num_slot_groups"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_too_many_slot_groups_per_shard_rejected() {
    let config = TopologyConfig {
        mode: TopologyMode::Static,
        shard_count: 1,
        num_slot_groups: 256,
        static_topology: Some(StaticTopologyConfig {
            shards: vec![ShardConfig {
                nodes: vec!["node1:6379".to_string()],
            }],
        }),
        kubernetes: None,
    };

    let addr: SocketAddr = "0.0.0.0:6379".parse().unwrap();
    let err = TopologyManager::new(Some(&config), addr)
        .expect_err("more than 128 slot groups per shard should be rejected");
    assert!(
        err.to_string()
            .contains("maximum supported is 128 per shard"),
        "unexpected error: {err}"
    );
}

#[test]
fn test_self_node_matches_k8s_hostname() {
    let topology = Topology::new(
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
        1,
    )
    .unwrap();

    let found = TopologyManager::self_node(
        &topology,
        0,
        Some("brr-shard0-1"),
        "0.0.0.0:6379".parse().unwrap(),
    )
    .unwrap();
    assert_eq!(found.host, "brr-shard0-1.brr-shard0.brr.svc.cluster.local");
}

#[test]
fn test_self_node_matches_bind_address_fallback() {
    let topology = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "127.0.0.1:6379".to_string(),
                host: "127.0.0.1".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap();

    let found =
        TopologyManager::self_node(&topology, 0, None, "127.0.0.1:6379".parse().unwrap()).unwrap();
    assert_eq!(found.id, "127.0.0.1:6379");
}

#[test]
fn test_self_node_returns_none_when_unresolved() {
    let topology = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "node-a:6379".to_string(),
                host: "node-a".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap();

    assert!(
        TopologyManager::self_node(&topology, 0, None, "0.0.0.0:6379".parse().unwrap(),).is_none()
    );
}

#[test]
fn test_self_node_short_hostname_remains_shard_scoped() {
    let topology = Topology::new(
        vec![
            Shard {
                id: 0,
                slots: vec![(0, 8191)],
                primary: Node {
                    id: "shared.ns-a:6379".to_string(),
                    host: "shared.ns-a".to_string(),
                    port: 6379,
                    health: NodeHealth::Online,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            },
            Shard {
                id: 1,
                slots: vec![(8192, 16383)],
                primary: Node {
                    id: "shared.ns-b:6379".to_string(),
                    host: "shared.ns-b".to_string(),
                    port: 6379,
                    health: NodeHealth::Online,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            },
        ],
        2,
    )
    .unwrap();

    let found = TopologyManager::self_node(
        &topology,
        1,
        Some("shared"),
        "0.0.0.0:6379".parse().unwrap(),
    )
    .unwrap();
    assert_eq!(found.host, "shared.ns-b");
}

#[test]
fn test_self_node_does_not_fallback_to_bind_when_hostname_present() {
    let topology = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "127.0.0.1:6379".to_string(),
                host: "127.0.0.1".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![],
        }],
        1,
    )
    .unwrap();

    assert!(TopologyManager::self_node(
        &topology,
        0,
        Some("wrong-hostname"),
        "127.0.0.1:6379".parse().unwrap(),
    )
    .is_none());
}

#[test]
fn test_self_node_rejects_ambiguous_short_hostname_within_shard() {
    let topology = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: "shared.ns-a:6379".to_string(),
                host: "shared.ns-a".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            },
            replicas: vec![Node {
                id: "shared.ns-b:6379".to_string(),
                host: "shared.ns-b".to_string(),
                port: 6379,
                health: NodeHealth::Online,
                ip: None,
                hostname: None,
            }],
        }],
        1,
    )
    .unwrap();

    assert!(TopologyManager::self_node(
        &topology,
        0,
        Some("shared"),
        "0.0.0.0:6379".parse().unwrap(),
    )
    .is_none());
}

/// With pod IPs advertised, a node's `host` says nothing about its name, so
/// self lookup must match the pod's hostname against the DNS-based node ID.
#[test]
fn spec_self_node_matches_the_hostname_of_a_node_advertised_by_ip() {
    let node = |ordinal: u8| Node {
        id: format!("brr-shard0-{ordinal}.brr-shard0.brr.svc.cluster.local:6379"),
        host: format!("10.0.0.{ordinal}"),
        port: 6379,
        health: NodeHealth::Online,
        ip: Some(format!("10.0.0.{ordinal}").parse().unwrap()),
        hostname: None,
    };
    let topology = Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: node(0),
            replicas: vec![node(1)],
        }],
        crate::config::DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap();
    let found = |hostname: &str| {
        TopologyManager::self_node(
            &topology,
            0,
            Some(hostname),
            "0.0.0.0:6379".parse().unwrap(),
        )
        .map(|node| node.host.as_str())
    };
    assert_eq!(found("brr-shard0-1"), Some("10.0.0.1"));
    assert_eq!(
        found("brr-shard0-1.brr-shard0.brr.svc.cluster.local"),
        Some("10.0.0.1")
    );
    assert_eq!(found("brr-shard0-2"), None);
}
