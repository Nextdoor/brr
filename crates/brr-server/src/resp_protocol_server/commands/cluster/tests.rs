use super::*;
use crate::config::DEFAULT_NUM_SLOT_GROUPS;
use crate::server_phase::ServerPhase;
use crate::topology::{Node, NodeHealth, Shard, Topology};

fn topology_for(shards: Vec<Shard>) -> Topology {
    Topology::new(shards, DEFAULT_NUM_SLOT_GROUPS).unwrap()
}

fn online_node(id: &str, host: &str, port: u16) -> Node {
    Node {
        id: id.to_string(),
        host: host.to_string(),
        port,
        health: NodeHealth::Online,
        ip: None,
        hostname: None,
    }
}

fn failed_node(id: &str, host: &str, port: u16) -> Node {
    Node {
        id: id.to_string(),
        host: host.to_string(),
        port,
        health: NodeHealth::Failed,
        ip: None,
        hostname: None,
    }
}

fn bulk_string(resp: &RespValue) -> String {
    match resp {
        RespValue::BulkString(Some(data)) => String::from_utf8(data.to_vec()).unwrap(),
        other => panic!("expected BulkString, got {other:?}"),
    }
}

fn as_array(resp: &RespValue) -> &[RespValue] {
    match resp {
        RespValue::Array(Some(items)) => items,
        other => panic!("expected Array, got {other:?}"),
    }
}

fn as_int(resp: &RespValue) -> i64 {
    match resp {
        RespValue::Integer(n) => *n,
        other => panic!("expected Integer, got {other:?}"),
    }
}

/// Pin the text fragments produced by the flags/link-state helpers
/// so a refactor doesn't silently break CLUSTER NODES wire format.
#[test]
fn nodes_text_helpers_online_and_failed() {
    let up_owned = online_node("n1", "host", 6379);
    let down_owned = failed_node("n2", "host", 6379);
    let up = AdvertisedNode {
        node: &up_owned,
        role: super::super::cluster_view::AdvertisedRole::Primary,
        state: AdvertisedNodeState::Online,
    };
    let down = AdvertisedNode {
        node: &down_owned,
        role: super::super::cluster_view::AdvertisedRole::Replica,
        state: AdvertisedNodeState::Failed,
    };

    assert_eq!(cluster_nodes_flags(up, false), "master");
    assert_eq!(cluster_nodes_flags(down, false), "slave,fail");
    assert_eq!(cluster_nodes_flags(up, true), "myself,master");
    assert_eq!(cluster_nodes_flags(down, true), "myself,slave,fail");

    assert_eq!(cluster_nodes_link_state(up), "connected");
    assert_eq!(cluster_nodes_link_state(down), "disconnected");
}

/// Pin the RESP array layout of the two node-array builders so
/// field ordering changes are caught immediately.
#[test]
fn node_array_builders_field_layout() {
    let owned = online_node("abc", "10.0.0.1", 6380);
    let node = AdvertisedNode {
        node: &owned,
        role: super::super::cluster_view::AdvertisedRole::Primary,
        state: AdvertisedNodeState::Online,
    };

    // cluster_node_array: [endpoint, port, id, metadata]; with no IP or
    // hostname beyond the endpoint, the metadata is empty but present.
    let slots_resp = cluster_node_array(node);
    let slots_arr = as_array(&slots_resp);
    assert_eq!(slots_arr.len(), 4);
    assert_eq!(bulk_string(&slots_arr[0]), "10.0.0.1");
    assert_eq!(as_int(&slots_arr[1]), 6380);
    assert_eq!(bulk_string(&slots_arr[2]), "abc");
    assert!(as_array(&slots_arr[3]).is_empty());

    // cluster_shards_node_array field order follows Valkey.
    let shards_resp = cluster_shards_node_array(node);
    let shards_arr = as_array(&shards_resp);
    let fields: Vec<String> = shards_arr.iter().step_by(2).map(bulk_string).collect();
    assert_eq!(
        fields,
        [
            "id",
            "port",
            "ip",
            "endpoint",
            "role",
            "replication-offset",
            "health"
        ]
    );
    assert_eq!(bulk_string(&shards_arr[1]), "abc");
    assert_eq!(as_int(&shards_arr[3]), 6380);
    assert_eq!(bulk_string(&shards_arr[5]), "10.0.0.1");
    assert_eq!(bulk_string(&shards_arr[7]), "10.0.0.1");
    assert_eq!(bulk_string(&shards_arr[9]), "master");
    assert_eq!(as_int(&shards_arr[11]), 0);
    assert_eq!(bulk_string(&shards_arr[13]), "online");
}

const POD_DNS: &str = "brr-shard-0-0.brr-shard-0.brr.svc.cluster.local";

/// A Kubernetes-discovered node advertising `host`, with both its IP and
/// DNS name known.
fn discovered_node(host: &str) -> Node {
    Node {
        id: format!("{POD_DNS}:6379"),
        host: host.to_string(),
        port: 6379,
        health: NodeHealth::Online,
        ip: Some("10.1.2.3".parse().unwrap()),
        hostname: Some(POD_DNS.to_string()),
    }
}

fn advertised(node: &Node) -> AdvertisedNode<'_> {
    AdvertisedNode {
        node,
        role: super::super::cluster_view::AdvertisedRole::Primary,
        state: AdvertisedNodeState::Online,
    }
}

fn flat_pairs(resp: &RespValue) -> Vec<(String, String)> {
    as_array(resp)
        .chunks(2)
        .map(|pair| (bulk_string(&pair[0]), bulk_string(&pair[1])))
        .collect()
}

/// Valkey reports whichever of the IP and the hostname is not the
/// advertised endpoint as CLUSTER SLOTS metadata.
#[test]
fn cluster_slots_metadata_carries_the_non_preferred_endpoint() {
    let ip_mode = discovered_node("10.1.2.3");
    let slots = cluster_node_array(advertised(&ip_mode));
    let slots = as_array(&slots);
    assert_eq!(bulk_string(&slots[0]), "10.1.2.3");
    assert_eq!(
        flat_pairs(&slots[3]),
        [("hostname".to_string(), POD_DNS.to_string())]
    );

    let hostname_mode = discovered_node(POD_DNS);
    let slots = cluster_node_array(advertised(&hostname_mode));
    let slots = as_array(&slots);
    assert_eq!(bulk_string(&slots[0]), POD_DNS);
    assert_eq!(
        flat_pairs(&slots[3]),
        [("ip".to_string(), "10.1.2.3".to_string())]
    );
}

/// CLUSTER SHARDS reports the real IP and the hostname whichever endpoint
/// is advertised.
#[test]
fn cluster_shards_reports_ip_endpoint_and_hostname() {
    for host in ["10.1.2.3", POD_DNS] {
        let node = discovered_node(host);
        let fields = flat_pairs_with_ints(&cluster_shards_node_array(advertised(&node)));
        assert_eq!(fields["ip"], "10.1.2.3", "host {host}");
        assert_eq!(fields["endpoint"], host);
        assert_eq!(fields["hostname"], POD_DNS);
    }
}

fn flat_pairs_with_ints(resp: &RespValue) -> std::collections::HashMap<String, String> {
    as_array(resp)
        .chunks(2)
        .map(|pair| {
            let value = match &pair[1] {
                RespValue::Integer(n) => n.to_string(),
                other => bulk_string(other),
            };
            (bulk_string(&pair[0]), value)
        })
        .collect()
}

/// CLUSTER NODES uses Valkey's `ip:port@cport[,hostname]` address field,
/// always with the IP, whichever endpoint is advertised.
#[test]
fn cluster_nodes_address_is_ip_with_hostname_suffix() {
    for host in ["10.1.2.3", POD_DNS] {
        let topology = topology_for(vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: discovered_node(host),
            replicas: vec![],
        }]);
        let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);
        let text = bulk_string(&execute_cluster_nodes(&view));
        let address = text.split(' ').nth(1).unwrap();
        assert_eq!(address, format!("10.1.2.3:6379@0,{POD_DNS}"), "host {host}");
    }

    // With no IP or hostname known (e.g. a static name), the endpoint stands
    // in for the IP and no hostname follows.
    let topology = topology_for(vec![Shard {
        id: 0,
        slots: vec![(0, 16383)],
        primary: online_node("p", "cache.example", 6379),
        replicas: vec![],
    }]);
    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);
    let text = bulk_string(&execute_cluster_nodes(&view));
    assert_eq!(text.split(' ').nth(1).unwrap(), "cache.example:6379@0");
}

#[test]
fn cluster_nodes_single_slot_range() {
    let topology = topology_for(vec![Shard {
        id: 0,
        slots: vec![(0, 0), (1, 16383)],
        primary: online_node("p", "host", 6379),
        replicas: vec![],
    }]);
    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);

    let resp = execute_cluster_nodes(&view);
    let s = bulk_string(&resp);
    assert!(s.contains("0 1-16383"), "unexpected slot ranges: {s}");
}

fn cluster_nodes_flags_by_id(view: &AdvertisedClusterView<'_>) -> Vec<(String, String)> {
    bulk_string(&execute_cluster_nodes(view))
        .lines()
        .map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            (fields[0].to_string(), fields[2].to_string())
        })
        .collect()
}

#[test]
fn cluster_nodes_marks_only_the_local_node_myself() {
    let topology = topology_for(vec![
        Shard {
            id: 0,
            slots: vec![(0, 8191)],
            primary: online_node("p0", "10.0.0.1", 6379),
            replicas: vec![online_node("r0", "10.0.0.2", 6379)],
        },
        Shard {
            id: 1,
            slots: vec![(8192, 16383)],
            primary: online_node("p1", "10.0.0.3", 6379),
            replicas: vec![online_node("r1", "10.0.0.4", 6379)],
        },
    ]);

    let as_replica = AdvertisedClusterView::new(&topology, ServerPhase::Serving, Some("r0"));
    assert_eq!(
        cluster_nodes_flags_by_id(&as_replica),
        [
            ("p0".to_string(), "master".to_string()),
            ("r0".to_string(), "myself,slave".to_string()),
            ("p1".to_string(), "master".to_string()),
            ("r1".to_string(), "slave".to_string()),
        ]
    );

    let as_primary = AdvertisedClusterView::new(&topology, ServerPhase::Serving, Some("p1"));
    let flags = cluster_nodes_flags_by_id(&as_primary);
    assert_eq!(
        flags
            .iter()
            .filter(|(_, f)| f.starts_with("myself,"))
            .count(),
        1
    );
    assert!(flags.contains(&("p1".to_string(), "myself,master".to_string())));
}

#[test]
fn cluster_slots_hides_unavailable_primary() {
    let topology = topology_for(vec![Shard {
        id: 0,
        slots: vec![(0, 16383)],
        primary: failed_node("p", "10.0.0.1", 6379),
        replicas: vec![online_node("r", "10.0.0.2", 6380)],
    }]);
    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);

    let resp = execute_cluster_slots(&view);
    assert!(
        as_array(&resp).is_empty(),
        "expected no slots, got {resp:?}"
    );
}

#[test]
fn cluster_slots_includes_online_replicas_after_primary() {
    let topology = topology_for(vec![Shard {
        id: 0,
        slots: vec![(0, 16383)],
        primary: online_node("p", "10.0.0.1", 6379),
        replicas: vec![
            online_node("r1", "10.0.0.2", 6380),
            failed_node("r2", "10.0.0.3", 6381),
        ],
    }]);
    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);

    let resp = execute_cluster_slots(&view);
    let slots = as_array(&resp);
    assert_eq!(slots.len(), 1);
    let entry = as_array(&slots[0]);
    assert_eq!(entry.len(), 4, "primary + one online replica");
    let replica = as_array(&entry[3]);
    assert_eq!(bulk_string(&replica[0]), "10.0.0.2");
    assert_eq!(as_int(&replica[1]), 6380);
    assert_eq!(bulk_string(&replica[2]), "r1");
}

#[test]
fn cluster_shards_reports_failed_replica() {
    let topology = topology_for(vec![Shard {
        id: 0,
        slots: vec![(0, 16383)],
        primary: online_node("p", "10.0.0.1", 6379),
        replicas: vec![failed_node("r", "10.0.0.2", 6380)],
    }]);
    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);

    let resp = execute_cluster_shards(&view);
    let shards = as_array(&resp);
    assert_eq!(shards.len(), 1);
    let shard = as_array(&shards[0]);
    let nodes = as_array(&shard[3]);
    assert_eq!(nodes.len(), 2);
    let replica = as_array(&nodes[1]);
    assert_eq!(bulk_string(&replica[13]), "failed");
}
