use super::*;
use crate::topology::{Node, NodeHealth, Shard, Topology, TopologyConfig, TopologyManager};
use brr_protocol::{Command, RespValue};
use brr_storage::test_support::no_poll_coordinator;
use brr_storage::Coordinator;
use compio::buf::BufResult;
// Imported as `_` so the compio extension-trait methods are in scope without
// colliding with the same-named `tokio::io` traits used by the tokio-based
// tests below; method calls resolve by receiver type.
use compio::io::{AsyncRead as _, AsyncWrite as _, AsyncWriteExt as _};
use socket2::SockRef;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use test_helpers::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod valkey_golden;

async fn connect_with_retry(addr: std::net::SocketAddr) -> tokio::net::TcpStream {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(stream) => return stream,
            Err(err) if err.kind() == std::io::ErrorKind::ConnectionRefused => {}
            Err(err) => panic!("unexpected connect error while waiting for server: {err}"),
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not start listening within 2s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn connect_until_accepted(addr: std::net::SocketAddr) -> tokio::net::TcpStream {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let mut stream = connect_with_retry(addr).await;
        stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();

        let mut buf = vec![0u8; 64];
        let n = stream.read(&mut buf).await.unwrap();
        let resp = std::str::from_utf8(&buf[..n]).unwrap();
        if resp == "+PONG\r\n" {
            return stream;
        }
        assert_eq!(
            resp, "-ERR max number of clients reached\r\n",
            "unexpected response while waiting for connection slot"
        );

        assert!(
            tokio::time::Instant::now() < deadline,
            "server did not free a connection slot within 2s"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---- Single-shard (backward compat) ----

#[tokio::test]
async fn test_cluster_slots_single_shard_default() {
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterSlots).await;

    let slots = as_array(&resp);
    assert_eq!(slots.len(), 1, "single shard should produce one slot entry");

    let entry = as_array(&slots[0]);
    assert_eq!(as_int(&entry[0]), 0);
    assert_eq!(as_int(&entry[1]), 16383);

    let node = as_array(&entry[2]);
    assert_eq!(bulk_string(&node[0]), "0.0.0.0");
    assert_eq!(as_int(&node[1]), 6379);
}

#[tokio::test]
async fn test_cluster_nodes_single_shard_default() {
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterNodes).await;

    let output = verbatim_text(&resp);
    let lines: Vec<&str> = output.trim().lines().collect();
    assert_eq!(lines.len(), 1);
    assert!(lines[0].contains("master"));
    assert!(lines[0].contains("0.0.0.0:6379"));
    assert!(lines[0].contains("0-16383"));
}

#[tokio::test]
async fn test_cluster_info_single_shard_default() {
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterInfo).await;

    let info = verbatim_text(&resp);
    assert!(info.contains("cluster_slots_assigned:16384"));
    assert!(info.contains("cluster_known_nodes:1"));
    assert!(info.contains("cluster_size:1"));
    assert_crlf_lines(&info);
}

/// Assert every line of an INFO-style text reply ends in `\r\n`, and that the
/// reply does not end with a blank line, as Valkey's `CLUSTER INFO` and `INFO`
/// replies do (INFO puts a blank line between sections, not after the last).
fn assert_crlf_lines(text: &str) {
    assert!(text.ends_with("\r\n"), "reply must end in CRLF: {text:?}");
    assert!(
        !text.ends_with("\r\n\r\n"),
        "reply must not end with a blank line: {text:?}"
    );
    for (i, _) in text.match_indices('\n') {
        assert_eq!(
            text.as_bytes().get(i.wrapping_sub(1)),
            Some(&b'\r'),
            "bare LF at byte {i}: {text:?}"
        );
    }
}

// ---- Multi-shard with replicas ----

fn multi_shard_config() -> TopologyConfig {
    // 3 shards over 64 fixed slot groups. Slot-group → shard ownership is
    // computed by Maglev hashing (non-contiguous), so tests built on this config
    // derive their expectations from the live topology rather than assuming
    // ranges. (The hand-built helpers below use simple contiguous fixtures where
    // the test only exercises failover/availability, not the assignment.)
    toml::from_str(
        r#"
type = "static"
shard_count = 3
num_slot_groups = 64

[static.shards]
0 = { nodes = ["shard0-primary:6379", "shard0-replica:6379"] }
1 = { nodes = ["shard1-primary:6379"] }
2 = { nodes = ["shard2-primary:6379", "shard2-replica-a:6379", "shard2-replica-b:6379"] }
"#,
    )
    .unwrap()
}

fn node(host: &str, port: u16) -> Node {
    Node {
        id: format!("{host}:{port}"),
        host: host.to_string(),
        port,
        health: NodeHealth::Online,
        ip: None,
        hostname: None,
    }
}

fn failed_node(host: &str, port: u16) -> Node {
    Node {
        id: format!("{host}:{port}"),
        host: host.to_string(),
        port,
        health: NodeHealth::Failed,
        ip: None,
        hostname: None,
    }
}

/// `(slot, owning shard id)` for `key` under the manager's current topology.
fn slot_and_owner(manager: &Arc<TopologyManager>, key: &[u8]) -> (u16, u32) {
    let slot = brr_protocol::compute_slot(key);
    (slot, manager.current().get_shard_for_slot(slot).id)
}

/// A shard id other than `owner` (next ordinal, wrapping) — used to serve a key
/// from a non-owner and force a MOVED, without hard-coding the shard count.
fn other_shard(manager: &Arc<TopologyManager>, owner: u32) -> u32 {
    (owner + 1) % manager.current().shards.len() as u32
}

fn manager_with_unavailable_shard(unavailable_shard: u32) -> Arc<TopologyManager> {
    let manager = TopologyManager::new(Some(&multi_shard_config()), default_addr()).unwrap();
    let topology = Topology::new(
        vec![
            Shard {
                id: 0,
                slots: vec![(0, 5631)],
                primary: if unavailable_shard == 0 {
                    failed_node("shard0-primary", 6379)
                } else {
                    node("shard0-primary", 6379)
                },
                replicas: vec![if unavailable_shard == 0 {
                    failed_node("shard0-replica", 6379)
                } else {
                    node("shard0-replica", 6379)
                }],
            },
            Shard {
                id: 1,
                slots: vec![(5632, 11007)],
                primary: if unavailable_shard == 1 {
                    failed_node("shard1-primary", 6379)
                } else {
                    node("shard1-primary", 6379)
                },
                replicas: vec![],
            },
            Shard {
                id: 2,
                slots: vec![(11008, 16383)],
                primary: if unavailable_shard == 2 {
                    failed_node("shard2-primary", 6379)
                } else {
                    node("shard2-primary", 6379)
                },
                replicas: if unavailable_shard == 2 {
                    vec![
                        failed_node("shard2-replica-a", 6379),
                        failed_node("shard2-replica-b", 6379),
                    ]
                } else {
                    vec![
                        node("shard2-replica-a", 6379),
                        node("shard2-replica-b", 6379),
                    ]
                },
            },
        ],
        64,
    )
    .unwrap();
    manager.topology_swap().store(Arc::new(topology));
    manager
}

fn manager_with_first_ready_replica_as_primary(shard_id: u32) -> Arc<TopologyManager> {
    let manager = TopologyManager::new(Some(&multi_shard_config()), default_addr()).unwrap();
    let topology = Topology::new(
        vec![
            Shard {
                id: 0,
                slots: vec![(0, 5631)],
                primary: if shard_id == 0 {
                    node("shard0-replica", 6379)
                } else {
                    node("shard0-primary", 6379)
                },
                replicas: vec![if shard_id == 0 {
                    failed_node("shard0-primary", 6379)
                } else {
                    node("shard0-replica", 6379)
                }],
            },
            Shard {
                id: 1,
                slots: vec![(5632, 11007)],
                primary: if shard_id == 1 {
                    failed_node("shard1-primary", 6379)
                } else {
                    node("shard1-primary", 6379)
                },
                replicas: vec![],
            },
            Shard {
                id: 2,
                slots: vec![(11008, 16383)],
                primary: if shard_id == 2 {
                    node("shard2-replica-a", 6379)
                } else {
                    node("shard2-primary", 6379)
                },
                replicas: vec![
                    if shard_id == 2 {
                        failed_node("shard2-primary", 6379)
                    } else {
                        node("shard2-replica-a", 6379)
                    },
                    node("shard2-replica-b", 6379),
                ],
            },
        ],
        64,
    )
    .unwrap();
    manager.topology_swap().store(Arc::new(topology));
    manager
}

#[tokio::test]
async fn test_cluster_slots_multi_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterSlots).await;

    let slots = as_array(&resp);
    // Ownership is non-contiguous under Maglev, so a shard can contribute
    // several entries. Group entries by primary and verify (a) the union tiles
    // all 16384 slots and (b) each shard reports its expected replica set.
    let mut covered: u32 = 0;
    let mut replicas_by_primary: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    for entry in slots {
        let e = as_array(entry);
        let start = as_int(&e[0]);
        let end = as_int(&e[1]);
        assert!(start <= end, "slot range {start}..{end} inverted");
        covered += (end - start + 1) as u32;
        let primary = as_array(&e[2]);
        assert_eq!(as_int(&primary[1]), 6379);
        let host = bulk_string(&primary[0]);
        let replica_count = e.len() - 3;
        if let Some(prev) = replicas_by_primary.insert(host.clone(), replica_count) {
            assert_eq!(
                prev, replica_count,
                "{host} reported inconsistent replica sets"
            );
        }
    }
    assert_eq!(covered, 16384, "CLUSTER SLOTS must cover every slot");
    assert_eq!(replicas_by_primary["shard0-primary"], 1);
    assert_eq!(replicas_by_primary["shard1-primary"], 0);
    assert_eq!(replicas_by_primary["shard2-primary"], 2);
}

#[tokio::test]
async fn test_cluster_nodes_multi_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterNodes).await;

    let output = verbatim_text(&resp);
    let lines: Vec<&str> = output.trim().lines().collect();
    assert_eq!(lines.len(), 6);

    let masters: Vec<&&str> = lines.iter().filter(|l| l.contains("master")).collect();
    let slaves: Vec<&&str> = lines.iter().filter(|l| l.contains("slave")).collect();
    assert_eq!(masters.len(), 3);
    assert_eq!(slaves.len(), 3);

    let shard0_master = lines.iter().find(|l| l.contains("shard0-primary")).unwrap();
    assert!(shard0_master.contains("master"));
    // Slot ranges are non-contiguous under Maglev; coverage is asserted by the
    // CLUSTER SLOTS test. Here we only check the master/replica wiring.

    let shard0_primary_id = shard0_master.split_whitespace().next().unwrap();
    let shard0_replica = lines.iter().find(|l| l.contains("shard0-replica")).unwrap();
    assert!(shard0_replica.contains("slave"));
    assert!(
        shard0_replica.contains(shard0_primary_id),
        "replica should reference primary's node ID"
    );

    let shard2_replicas: Vec<&&str> = lines
        .iter()
        .filter(|l| l.contains("shard2-replica"))
        .collect();
    assert_eq!(shard2_replicas.len(), 2);
}

#[tokio::test]
async fn test_cluster_info_multi_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterInfo).await;

    let info = verbatim_text(&resp);
    assert!(info.contains("cluster_state:ok"));
    assert!(info.contains("cluster_slots_assigned:16384"));
    assert!(info.contains("cluster_slots_ok:16384"));
    assert!(
        info.contains("cluster_known_nodes:6"),
        "expected 6 known nodes (3 primaries + 3 replicas), got: {info}"
    );
    assert!(info.contains("cluster_size:3"));
}

#[tokio::test]
async fn test_cluster_slots_omit_unavailable_shards() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterSlots).await;

    let slots = as_array(&resp);
    assert_eq!(
        slots.len(),
        2,
        "unavailable shard should not advertise a fake slot target"
    );
    let entry1 = as_array(&slots[1]);
    assert_eq!(as_int(&entry1[1]), 11007);
}

#[tokio::test]
async fn test_cluster_nodes_report_failed_shards() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterNodes).await;

    let output = verbatim_text(&resp);
    let lines: Vec<&str> = output.trim().lines().collect();
    assert_eq!(lines.len(), 6);
    let shard2_primary = lines
        .iter()
        .find(|line| line.contains("shard2-primary"))
        .unwrap();
    assert!(shard2_primary.contains("master,fail"));
    assert!(shard2_primary.contains("disconnected"));
    let shard2_replica = lines
        .iter()
        .find(|line| line.contains("shard2-replica-a"))
        .unwrap();
    assert!(shard2_replica.contains("slave,fail"));
    assert!(shard2_replica.contains("disconnected"));
}

#[tokio::test]
async fn test_cluster_info_reports_unavailable_shard() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterInfo).await;

    let info = verbatim_text(&resp);
    assert!(info.contains("cluster_state:fail"));
    assert!(info.contains("cluster_slots_assigned:16384"));
    assert!(info.contains("cluster_slots_ok:11008"));
    assert!(info.contains("cluster_slots_fail:5376"));
    assert!(info.contains("cluster_known_nodes:6"));
    assert!(info.contains("cluster_size:2"));
}

#[tokio::test]
async fn test_cluster_shards_reports_failed_node_health() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterShards).await;

    let shards = as_array(&resp);
    assert_eq!(shards.len(), 3);

    let nodes = as_array(map_get(&shards[2], "nodes"));
    let primary = &nodes[0];
    assert_eq!(bulk_string(map_get(primary, "id")), "shard2-primary:6379");
    assert_eq!(bulk_string(map_get(primary, "role")), "master");
    assert_eq!(bulk_string(map_get(primary, "health")), "fail");
}

#[tokio::test]
async fn test_cluster_slots_use_current_primary_when_lower_ordinal_failed() {
    let manager = manager_with_first_ready_replica_as_primary(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterSlots).await;

    let slots = as_array(&resp);
    let entry2 = as_array(&slots[2]);
    let routing_target = as_array(&entry2[2]);
    assert_eq!(bulk_string(&routing_target[0]), "shard2-replica-a");
}

#[tokio::test]
async fn test_cluster_info_stays_ok_when_ready_higher_ordinal_is_primary() {
    let manager = manager_with_first_ready_replica_as_primary(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterInfo).await;

    let info = verbatim_text(&resp);
    assert!(info.contains("cluster_state:ok"));
    assert!(info.contains("cluster_slots_ok:16384"));
    assert!(info.contains("cluster_slots_fail:0"));
    assert!(info.contains("cluster_size:3"));
}

#[tokio::test]
async fn test_cluster_nodes_report_promoted_ready_primary_consistently() {
    let manager = manager_with_first_ready_replica_as_primary(2);
    let state = make_state(manager, 0);
    let resp = run(&state, Command::ClusterNodes).await;

    let output = verbatim_text(&resp);
    let lines: Vec<&str> = output.trim().lines().collect();
    let shard2_primary = lines
        .iter()
        .find(|line| line.contains("shard2-replica-a"))
        .unwrap();
    assert!(shard2_primary.contains("master"));
    assert!(shard2_primary.contains("connected"));

    let shard2_failed_lower_ordinal = lines
        .iter()
        .find(|line| line.contains("shard2-primary"))
        .unwrap();
    assert!(shard2_failed_lower_ordinal.contains("slave,fail"));
    assert!(shard2_failed_lower_ordinal.contains("disconnected"));
}

// ---- Node ID consistency ----

#[tokio::test]
async fn test_node_ids_consistent_across_commands() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);

    let slots_resp = run(&state, Command::ClusterSlots).await;
    let entry0 = as_array(&as_array(&slots_resp)[0]);
    let slots_primary_id = bulk_string(&as_array(&entry0[2])[2]);

    let nodes_resp = run(&state, Command::ClusterNodes).await;
    let output = verbatim_text(&nodes_resp);
    let shard0_line = output
        .lines()
        .find(|l| l.contains("shard0-primary"))
        .unwrap();
    let nodes_primary_id = shard0_line.split_whitespace().next().unwrap();

    assert_eq!(
        slots_primary_id, nodes_primary_id,
        "node ID must be consistent between CLUSTER SLOTS and CLUSTER NODES"
    );
}

// ---- MOVED redirect tests ----

#[tokio::test]
async fn test_get_moved_to_correct_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    // Whichever shard owns {foo} under the Maglev assignment, serve from a
    // different shard so the request must redirect.
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:data");
    let server = other_shard(&manager, owner);
    let state = make_state(manager, server);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    let topo = state.topology_manager.current();
    assert_eq!(
        err,
        format!(
            "MOVED {slot} {}",
            topo.get_shard_for_slot(slot).primary.address()
        )
    );
}

#[tokio::test]
async fn test_get_moved_to_current_primary_when_lower_ordinal_failed() {
    let manager = manager_with_first_ready_replica_as_primary(2);
    let state = make_state(manager, 0);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    assert_eq!(err, "MOVED 12182 shard2-replica-a:6379");
}

#[tokio::test]
async fn test_get_clusterdown_when_remote_shard_unavailable() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 0);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    assert_eq!(err, "CLUSTERDOWN Hash slot not served");
}

#[tokio::test]
async fn test_get_clusterdown_when_local_shard_unavailable() {
    let manager = manager_with_unavailable_shard(2);
    let state = make_state(manager, 2);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    assert_eq!(err, "CLUSTERDOWN Hash slot not served");
}

#[tokio::test]
async fn test_get_no_moved_for_local_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    // Serve {bar} from the shard that actually owns it — a local key must not
    // produce a MOVED.
    let (_slot, owner) = slot_and_owner(&manager, b"ns:{bar}:data");
    let state = make_state(manager, owner);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{bar}:data",
        },
    )
    .await;
    if let RespValue::Error(s) = &resp {
        assert!(!s.starts_with("MOVED"), "local key should not MOVED: {s}");
    }
}

#[tokio::test]
async fn test_get_local_shard_moved_during_drain_to_current_primary() {
    let manager = manager_with_first_ready_replica_as_primary(2);
    let mut state = make_state(manager, 2);
    state.local_node_id = Some("shard2-primary:6379".to_string());
    state.server_phase.set(ServerPhase::Draining);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    assert_eq!(err, "MOVED 12182 shard2-replica-a:6379");
}

fn key_owned_by(manager: &Arc<TopologyManager>, shard_id: u32) -> (Vec<u8>, u16) {
    (0..)
        .map(|i| format!("ns:{{k{i}}}:data").into_bytes())
        .map(|key| {
            let (slot, owner) = slot_and_owner(manager, &key);
            (key, slot, owner)
        })
        .find(|(_, _, owner)| *owner == shard_id)
        .map(|(key, slot, _)| (key, slot))
        .unwrap()
}

#[tokio::test]
async fn test_get_local_primary_drain_moves_to_advertised_successor() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let (key, slot) = key_owned_by(&manager, 2);
    let mut state = make_state(manager, 2);
    state.local_node_id = Some("shard2-primary:6379".to_string());
    state.server_phase.set(ServerPhase::Draining);

    let resp = run(&state, Command::Get { key: &key }).await;
    assert_eq!(
        as_error(&resp),
        format!("MOVED {slot} shard2-replica-a:6379")
    );

    let resp = run(&state, Command::ClusterSlots).await;
    let shard2_masters: Vec<String> = as_array(&resp)
        .iter()
        .map(|entry| bulk_string(&as_array(&as_array(entry)[2])[0]))
        .filter(|host| host.starts_with("shard2"))
        .collect();
    assert!(!shard2_masters.is_empty());
    assert!(shard2_masters.iter().all(|host| host == "shard2-replica-a"));
}

#[tokio::test]
async fn test_get_last_online_copy_drain_does_not_redirect_to_self() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let (key, _slot) = key_owned_by(&manager, 1);
    let mut state = make_state(manager, 1);
    state.local_node_id = Some("shard1-primary:6379".to_string());
    state.server_phase.set(ServerPhase::Draining);

    let resp = run(&state, Command::Get { key: &key }).await;
    assert_eq!(as_error(&resp), "CLUSTERDOWN Hash slot not served");
}

#[tokio::test]
async fn test_get_local_shard_served_during_propagating() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:data");
    let owner_addr = manager.current().get_shard_for_slot(slot).primary.address();
    let mut state = make_state(manager, owner);
    state.local_node_id = Some(owner_addr);
    state.server_phase.set(ServerPhase::Propagating);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    if let RespValue::Error(s) = &resp {
        assert!(
            !s.starts_with("MOVED") && !s.starts_with("CLUSTERDOWN"),
            "local key should still be served while propagating: {s}"
        );
    }
}

#[tokio::test]
async fn test_cluster_slots_hand_off_local_primary_during_propagating() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let mut state = make_state(manager, 2);
    state.local_node_id = Some("shard2-primary:6379".to_string());
    state.server_phase.set(ServerPhase::Propagating);

    let resp = run(&state, Command::ClusterSlots).await;

    let mut covered = 0;
    let mut handed_off = 0;
    for entry in as_array(&resp) {
        let entry = as_array(entry);
        covered += as_int(&entry[1]) - as_int(&entry[0]) + 1;
        let hosts: Vec<String> = entry[2..]
            .iter()
            .map(|node| bulk_string(&as_array(node)[0]))
            .collect();
        assert!(
            !hosts.iter().any(|host| host == "shard2-primary"),
            "withdrawing node still advertised: {hosts:?}"
        );
        if hosts[0] == "shard2-replica-a" {
            assert_eq!(hosts, ["shard2-replica-a", "shard2-replica-b"]);
            handed_off += 1;
        }
    }
    assert_eq!(covered, 16384, "CLUSTER SLOTS must cover every slot");
    assert!(
        handed_off > 0,
        "shard 2 slots should route to its next copy"
    );
}

#[tokio::test]
async fn test_single_shard_never_sends_moved() {
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = make_state(manager, 0);

    // Any key on a single-shard cluster is local
    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    if let RespValue::Error(s) = &resp {
        assert!(
            !s.starts_with("MOVED"),
            "single shard should never MOVED: {s}"
        );
    }
}

#[tokio::test]
async fn test_mget_moved_when_key_on_wrong_shard() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    // Both keys share hash tag {foo} → one slot; serve from a non-owner.
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:a");
    let server = other_shard(&manager, owner);
    let state = make_state(manager, server);

    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"ns:{foo}:a"[..], &b"ns:{foo}:b"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(
        err.starts_with(&format!("MOVED {slot} ")),
        "expected MOVED, got: {err}"
    );
}

#[tokio::test]
async fn test_mget_crossslot_beats_moved() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);

    // First key local ({bar} → shard 0), second remote ({foo} → shard 2)
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"ns:{bar}:a"[..], &b"ns:{foo}:b"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(
        err.contains("CROSSSLOT"),
        "expected CROSSSLOT for mixed-slot request: {err}"
    );
}

#[tokio::test]
async fn test_exists_moved_redirect() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    // Serve from a non-owner so the lookup must redirect.
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:key");
    let server = other_shard(&manager, owner);
    let state = make_state(manager, server);

    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"ns:{foo}:key"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(
        err.starts_with(&format!("MOVED {slot} ")),
        "expected MOVED, got: {err}"
    );
}

#[tokio::test]
async fn test_moved_wire_format() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    // Serve from a non-owner so a MOVED is produced.
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:data");
    let server = other_shard(&manager, owner);
    let state = make_state(manager, server);

    let resp = run(
        &state,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;

    // Verify wire format: -MOVED <slot> <host>:<port>\r\n
    let owner_addr = state
        .topology_manager
        .current()
        .get_shard_for_slot(slot)
        .primary
        .address();
    let expected = format!("-MOVED {slot} {owner_addr}\r\n");
    let mut buf = bytes::BytesMut::new();
    resp.serialize_flat(&mut buf);
    assert_eq!(&buf[..], expected.as_bytes());
}

#[tokio::test]
async fn test_moved_varies_by_server_shard() {
    // The same key is local from its owning shard and redirected from another —
    // verify MOVED depends on which shard is serving, for whatever shard the
    // Maglev assignment makes the owner of {foo}.
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let (slot, owner) = slot_and_owner(&manager, b"ns:{foo}:data");
    let owner_addr = manager.current().get_shard_for_slot(slot).primary.address();
    let server = other_shard(&manager, owner);

    // From the owning shard: served locally, no MOVED.
    let local = make_state(manager.clone(), owner);
    let resp = run(
        &local,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    if let RespValue::Error(s) = &resp {
        assert!(!s.starts_with("MOVED"), "owner should serve locally: {s}");
    }

    // From a different shard: redirected to the owner.
    let remote = make_state(manager, server);
    let resp = run(
        &remote,
        Command::Get {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    let err = as_error(&resp);
    assert_eq!(err, format!("MOVED {slot} {owner_addr}"));
}

#[tokio::test]
async fn test_cluster_commands_unaffected_by_moved() {
    let config = multi_shard_config();
    let manager = TopologyManager::new(Some(&config), default_addr()).unwrap();
    let state = make_state(manager, 0);

    // CLUSTER SLOTS works regardless
    let resp = run(&state, Command::ClusterSlots).await;
    assert!(matches!(resp, RespValue::Array(Some(_))));

    // CLUSTER KEYSLOT works for any key
    let resp = run(
        &state,
        Command::ClusterKeyslot {
            key: b"ns:{foo}:data",
        },
    )
    .await;
    assert_eq!(as_int(&resp), 12182);

    // PING works
    let resp = run(&state, Command::Ping { message: None }).await;
    assert_eq!(resp, RespValue::pong());
}

// ---- Data path tests with populated storage ----

#[tokio::test]
async fn test_get_returns_value() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(&state, Command::Get { key: b"bench:key1" }).await;
    assert_eq!(bulk_string(&resp), "value1");
}

#[tokio::test]
async fn test_compat_get_marks_keyspace_as_queried() {
    let (state, _tmp) = make_state_with_data().await;
    let store = state.coordinator.get_store("bench").unwrap();
    assert!(!store.flush_query_flag());

    let resp = run(&state, Command::Get { key: b"bench:key1" }).await;

    assert_eq!(bulk_string(&resp), "value1");
    assert!(store.flush_query_flag());
}

#[tokio::test]
async fn test_get_returns_null_for_missing_key() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Get {
            key: b"bench:nonexistent",
        },
    )
    .await;
    assert_eq!(resp, RespValue::null());
}

#[tokio::test]
async fn test_get_missing_keyspace_prefix() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Get {
            key: b"no_colon_here",
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(
        err.contains("missing keyspace prefix"),
        "expected missing prefix error, got: {err}"
    );
}

#[tokio::test]
async fn test_get_empty_keyspace() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(&state, Command::Get { key: b":key1" }).await;
    let err = as_error(&resp);
    assert!(
        err.contains("empty keyspace"),
        "expected empty keyspace error, got: {err}"
    );
}

#[tokio::test]
async fn test_get_unknown_keyspace_is_miss() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Get {
            key: b"nosuch:key1",
        },
    )
    .await;
    assert_eq!(resp, RespValue::null());
}

#[tokio::test]
async fn test_mget_returns_values() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:key3"[..],
                &b"bench:{same}:key2"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 3);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(bulk_string(&items[1]), "value3");
    assert_eq!(bulk_string(&items[2]), "value2");
}

#[tokio::test]
async fn test_mget_with_missing_keys() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"bench:{same}:key1"[..], &b"bench:{same}:missing"[..]],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 2);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(items[1], RespValue::null());
}

#[tokio::test]
async fn test_mget_empty_keyspace() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b":key1"[..], &b"bench:key2"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(
        err.contains("empty keyspace"),
        "expected empty keyspace error for ':key1', got: {err}"
    );
}

#[tokio::test]
async fn test_mget_missing_prefix() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"bench:key1"[..], &b"no_prefix"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(err.contains("missing keyspace prefix"));
}

#[tokio::test]
async fn test_mget_unknown_keyspace_is_miss() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"nosuch:key1"[..]],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 1);
    assert_eq!(items[0], RespValue::null());
}

#[tokio::test]
async fn test_exists_found() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"bench:key1"[..]],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 1);
}

#[tokio::test]
async fn test_exists_not_found() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"bench:missing"[..]],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 0);
}

#[tokio::test]
async fn test_exists_multiple_keys() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:missing"[..],
                &b"bench:{same}:key2"[..],
            ],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 2);
}

#[tokio::test]
async fn test_exists_missing_prefix() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"no_prefix"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(err.contains("missing keyspace prefix"));
}

#[tokio::test]
async fn test_exists_empty_keyspace() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b":key1"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(err.contains("empty keyspace"));
}

#[tokio::test]
async fn test_exists_unknown_keyspace_is_miss() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"nosuch:key1"[..]],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 0);
}

// ---- Cross-keyspace MGET / EXISTS and chunking ----

#[tokio::test]
async fn test_mget_cross_keyspace_preserves_request_order() {
    let (state, _tmp) = make_multi_keyspace_state(64).await;
    // Interleave keys from two keyspaces that share the same hash tag.
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"users:{shared}:alice"[..],
                &b"bench:{shared}:key2"[..],
                &b"users:{shared}:bob"[..],
                &b"bench:{shared}:key1"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 4);
    assert_eq!(bulk_string(&items[0]), "alice_data");
    assert_eq!(bulk_string(&items[1]), "value2");
    assert_eq!(bulk_string(&items[2]), "bob_data");
    assert_eq!(bulk_string(&items[3]), "value1");
}

#[tokio::test]
async fn test_mget_cross_keyspace_with_missing_keys() {
    let (state, _tmp) = make_multi_keyspace_state(64).await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"bench:{shared}:key1"[..],
                &b"users:{shared}:nonexistent"[..],
                &b"bench:{shared}:missing"[..],
                &b"users:{shared}:alice"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 4);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(items[1], RespValue::null());
    assert_eq!(items[2], RespValue::null());
    assert_eq!(bulk_string(&items[3]), "alice_data");
}

#[tokio::test]
async fn test_mget_chunked_reassembles_in_order() {
    // 10 keys with max_pipeline_depth=3 → 4 chunks (3+3+3+1).
    let (state, _tmp) = make_bulk_state(10, 3).await;
    let keys: Vec<Vec<u8>> = (0..10)
        .map(|i| format!("bulk:{{bulk}}:k{i:03}").into_bytes())
        .collect();
    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();

    let resp = run(&state, Command::MGet { keys: key_refs }).await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 10);
    for (i, item) in items.iter().enumerate() {
        assert_eq!(
            bulk_string(item),
            format!("v{i:03}"),
            "mismatch at index {i}"
        );
    }
}

#[tokio::test]
async fn test_mget_at_exact_chunk_boundary() {
    // Exactly max_pipeline_depth keys → single chunk, no off-by-one.
    let (state, _tmp) = make_bulk_state(4, 4).await;
    let keys: Vec<Vec<u8>> = (0..4)
        .map(|i| format!("bulk:{{bulk}}:k{i:03}").into_bytes())
        .collect();
    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();

    let resp = run(&state, Command::MGet { keys: key_refs }).await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 4);
    for (i, item) in items.iter().enumerate() {
        assert_eq!(bulk_string(item), format!("v{i:03}"));
    }
}

#[tokio::test]
async fn test_mget_one_over_chunk_boundary() {
    // max_pipeline_depth + 1 keys → two chunks (4+1).
    let (state, _tmp) = make_bulk_state(5, 4).await;
    let keys: Vec<Vec<u8>> = (0..5)
        .map(|i| format!("bulk:{{bulk}}:k{i:03}").into_bytes())
        .collect();
    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();

    let resp = run(&state, Command::MGet { keys: key_refs }).await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 5);
    for (i, item) in items.iter().enumerate() {
        assert_eq!(bulk_string(item), format!("v{i:03}"));
    }
}

#[tokio::test]
async fn test_mget_cross_keyspace_chunked() {
    // Two keyspaces with max_pipeline_depth=2 — each keyspace group is
    // independently chunked, and the final result preserves the original
    // interleaved request order when all keys share the same slot.
    let (state, _tmp) = make_multi_keyspace_state(2).await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"bench:{shared}:key1"[..],
                &b"users:{shared}:alice"[..],
                &b"bench:{shared}:key2"[..],
                &b"users:{shared}:bob"[..],
                &b"bench:{shared}:key3"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 5);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(bulk_string(&items[1]), "alice_data");
    assert_eq!(bulk_string(&items[2]), "value2");
    assert_eq!(bulk_string(&items[3]), "bob_data");
    assert_eq!(bulk_string(&items[4]), "value3");
}

#[tokio::test]
async fn test_mget_duplicate_keys() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:key2"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 3);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(bulk_string(&items[1]), "value1");
    assert_eq!(bulk_string(&items[2]), "value2");
}

#[tokio::test]
async fn test_mget_same_slot_succeeds() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:key2"[..],
                &b"bench:{same}:key3"[..],
            ],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 3);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(bulk_string(&items[1]), "value2");
    assert_eq!(bulk_string(&items[2]), "value3");
}

#[tokio::test]
async fn test_mget_crossslot_error() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"bench:key1"[..], &b"bench:key2"[..], &b"bench:key3"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(err.contains("CROSSSLOT"), "expected CROSSSLOT, got: {err}");
}

#[tokio::test]
async fn test_mget_mixed_known_and_unknown_keyspace() {
    // A key in an unknown keyspace is treated as a miss, just like a key
    // that doesn't exist in a known keyspace.
    let (state, _tmp) = make_multi_keyspace_state(64).await;
    let resp = run(
        &state,
        Command::MGet {
            keys: vec![&b"bench:{shared}:key1"[..], &b"nosuch:{shared}:key1"[..]],
        },
    )
    .await;
    let items = as_array(&resp);
    assert_eq!(items.len(), 2);
    assert_eq!(bulk_string(&items[0]), "value1");
    assert_eq!(items[1], RespValue::null());
}

#[tokio::test]
async fn test_exists_cross_keyspace_counts_all() {
    let (state, _tmp) = make_multi_keyspace_state(64).await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![
                &b"bench:{shared}:key1"[..],
                &b"users:{shared}:alice"[..],
                &b"bench:{shared}:missing"[..],
                &b"users:{shared}:bob"[..],
            ],
        },
    )
    .await;
    // 3 exist (key1, alice, bob), 1 missing.
    assert_eq!(as_int(&resp), 3);
}

#[tokio::test]
async fn test_exists_cross_keyspace_all_missing() {
    let (state, _tmp) = make_multi_keyspace_state(64).await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"bench:{shared}:nope"[..], &b"users:{shared}:nope"[..]],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 0);
}

#[tokio::test]
async fn test_exists_same_slot_succeeds() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![
                &b"bench:{same}:key1"[..],
                &b"bench:{same}:key2"[..],
                &b"bench:{same}:key3"[..],
            ],
        },
    )
    .await;
    assert_eq!(as_int(&resp), 3);
}

#[tokio::test]
async fn test_exists_crossslot_error() {
    let (state, _tmp) = make_state_with_data().await;
    let resp = run(
        &state,
        Command::Exists {
            keys: vec![&b"bench:key1"[..], &b"bench:key2"[..], &b"bench:key3"[..]],
        },
    )
    .await;
    let err = as_error(&resp);
    assert!(err.contains("CROSSSLOT"), "expected CROSSSLOT, got: {err}");
}

// ---- Simple commands ----

#[tokio::test]
async fn test_simple_commands() {
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = make_state(manager, 0);

    // PING without message → PONG
    assert_eq!(
        run(&state, Command::Ping { message: None }).await,
        RespValue::pong()
    );

    // PING with message → bulk string echo
    let resp = run(
        &state,
        Command::Ping {
            message: Some(&b"hello"[..]),
        },
    )
    .await;
    assert_eq!(bulk_string(&resp), "hello");

    // ECHO
    let resp = run(&state, Command::Echo { message: b"test" }).await;
    assert_eq!(bulk_string(&resp), "test");

    // INFO (all sections)
    let resp = run(&state, Command::Info { section: None }).await;
    let info = verbatim_text(&resp);
    assert_crlf_lines(&info);
    assert!(
        info.contains("\r\n\r\n# Keyspace\r\n"),
        "sections must be separated by one blank line, got: {info:?}"
    );
    assert!(
        info.contains("brr_name:BRR"),
        "expected brr_name in INFO, got: {info}"
    );
    assert!(
        info.contains("# Server"),
        "expected Server section in INFO, got: {info}"
    );
    assert!(
        info.contains("# Keyspace"),
        "expected Keyspace section in INFO, got: {info}"
    );
    assert!(
        info.contains("# Reconciliation"),
        "expected Reconciliation section in INFO, got: {info}"
    );
    assert!(
        info.contains("uptime_in_seconds:"),
        "expected uptime in INFO, got: {info}"
    );
    assert!(
        info.contains("total_dataset_size_human:"),
        "expected human-readable dataset size in INFO, got: {info}"
    );
    // Reconciliation is brr's own section, so the Valkey golden test cannot
    // check it: pin its fields here.
    let reconciliation: Vec<&str> = info
        .split("# Reconciliation\r\n")
        .nth(1)
        .expect("Reconciliation section")
        .lines()
        .take_while(|line| !line.is_empty())
        .map(|line| line.split_once(':').expect("`field:value` line").0)
        .collect();
    assert_eq!(
        reconciliation,
        [
            "status",
            "keyspaces_ready",
            "keyspaces_updating",
            "keyspaces_degraded",
            "keyspaces_error",
            "keyspaces_initializing",
        ],
        "{info:?}"
    );

    // INFO with section filter
    let resp = run(
        &state,
        Command::Info {
            section: Some("server"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.contains("# Server"),
        "expected Server section, got: {info}"
    );
    assert!(
        !info.contains("# Keyspace"),
        "should not contain Keyspace section, got: {info}"
    );

    // INFO with unknown section returns empty
    let resp = run(
        &state,
        Command::Info {
            section: Some("nonexistent"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.is_empty(),
        "expected empty for unknown section, got: {info}"
    );

    // COMMAND → empty array
    let resp = run(&state, Command::Command).await;
    assert_eq!(as_array(&resp).len(), 0);

    // COMMAND DOCS → empty map, as Valkey's commandDocsCommand replies
    let resp = run(
        &state,
        Command::CommandDocs {
            commands: vec!["GET"],
        },
    )
    .await;
    assert_eq!(resp, RespValue::Map(vec![]));

    // READONLY / READWRITE / ASKING → OK
    assert_eq!(run(&state, Command::Readonly).await, RespValue::ok());
    assert_eq!(run(&state, Command::Readwrite).await, RespValue::ok());
    assert_eq!(run(&state, Command::Asking).await, RespValue::ok());
}

#[tokio::test]
async fn test_info_section_filters_are_case_insensitive() {
    let (state, _tmp) = make_state_with_data().await;

    let resp = run(
        &state,
        Command::Info {
            section: Some("SeRvEr"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.contains("# Server"),
        "expected Server section, got: {info}"
    );
    assert!(
        !info.contains("# Reconciliation"),
        "did not expect Reconciliation section, got: {info}"
    );
}

#[tokio::test]
async fn test_info_availability_zone_present_only_when_configured() {
    let (mut state, _tmp) = make_state_with_data().await;

    // Default state has no zone configured: the field is omitted entirely.
    let resp = run(
        &state,
        Command::Info {
            section: Some("server"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        !info.contains("availability_zone"),
        "did not expect availability_zone without TOPOLOGY_ZONE, got: {info}"
    );

    state.availability_zone = Some("us-west-2a".to_string());
    let resp = run(
        &state,
        Command::Info {
            section: Some("server"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.contains("availability_zone:us-west-2a"),
        "expected availability_zone in Server section, got: {info}"
    );
}

#[tokio::test]
async fn test_info_keyspace_filter_emits_aggregate_summary_only() {
    let (state, _tmp) = make_state_with_data().await;

    let resp = run(
        &state,
        Command::Info {
            section: Some("keyspace"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.contains("# Keyspace"),
        "expected Keyspace summary, got: {info}"
    );
    assert!(
        info.contains("keyspace_count:1"),
        "expected keyspace count, got: {info}"
    );
    // Per-keyspace subsections were collapsed into the aggregate summary; the
    // detail lives in BRR STATUS / the /status endpoint instead.
    assert!(
        !info.contains("# Keyspace_"),
        "did not expect per-keyspace subsection, got: {info}"
    );
    assert!(
        !info.contains("# Reconciliation"),
        "did not expect Reconciliation section, got: {info}"
    );
}

#[tokio::test]
async fn test_info_specific_keyspace_section_is_unsupported() {
    let (state, _tmp) = make_state_with_data().await;

    // `INFO keyspace_<name>` no longer exists now that per-keyspace subsections
    // are gone; it is treated as an unknown section and returns empty output.
    for section in ["KeYsPaCe_BeNcH", "keyspace_does_not_exist"] {
        let resp = run(
            &state,
            Command::Info {
                section: Some(section),
            },
        )
        .await;
        let info = verbatim_text(&resp);
        assert!(
            info.is_empty(),
            "expected empty output for `{section}`, got: {info}"
        );
    }
}

#[tokio::test]
async fn test_info_reconciliation_filter_emits_only_reconciliation() {
    let (state, _tmp) = make_state_with_data().await;

    let resp = run(
        &state,
        Command::Info {
            section: Some("reconciliation"),
        },
    )
    .await;
    let info = verbatim_text(&resp);
    assert!(
        info.contains("# Reconciliation"),
        "expected Reconciliation section, got: {info}"
    );
    assert!(
        info.contains("status:"),
        "expected status field, got: {info}"
    );
    assert!(
        !info.contains("# Server"),
        "did not expect Server section, got: {info}"
    );
}

#[test]
fn test_parse_error_returns_err() {
    // An unknown command returns a parse error from the zero-copy parser.
    let bad_resp = b"*1\r\n$11\r\nNOT_A_THING\r\n";
    let result = brr_protocol::parse_command(bad_resp);
    match result {
        Some((Err(e), _)) => {
            assert!(
                e.message.contains("unknown") || e.message.contains("unsupported"),
                "expected unknown/unsupported error, got: {}",
                e.message
            );
        }
        other => panic!("expected parse error, got: {other:?}"),
    }
}

// ---- Data command tests (via run()) ----
// Simple GET and missing key tests already exist above (test_get_returns_value,
// test_get_returns_null_for_missing_key). The connection-level pipeline tests
// below exercise the full uring path.

// ---- TCP keepalive ----

#[tokio::test]
async fn test_configure_keepalive_enables_so_keepalive() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let _client = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (server_sock, _peer) = listener.accept().await.unwrap();

    // Before: keepalive is off by default.
    let before = SockRef::from(&server_sock).keepalive().unwrap();
    assert!(!before, "SO_KEEPALIVE should be off before configure");

    // Apply our configuration.
    configure_keepalive(&server_sock, Duration::from_secs(42)).unwrap();

    // After: keepalive must be on.
    let after = SockRef::from(&server_sock).keepalive().unwrap();
    assert!(after, "SO_KEEPALIVE should be enabled after configure");
}

#[tokio::test]
async fn test_configure_keepalive_does_not_affect_other_sockets() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let client = tokio::net::TcpStream::connect(addr).await.unwrap();
    let (server_sock, _peer) = listener.accept().await.unwrap();

    configure_keepalive(&server_sock, Duration::from_secs(42)).unwrap();

    // The client socket should remain unaffected.
    let client_ka = SockRef::from(&client).keepalive().unwrap();
    assert!(!client_ka, "client socket should not have keepalive set");
}

// ---- Connection-level tests (uring) ----
//
// These tests exercise the production connection handler
// (handle_connection_uring) via TCP loopback inside a compio
// runtime. They validate pipeline batching, back-pressure, timeouts,
// buffer limits, and cancellation.

use std::rc::Rc;

static SOCKET_FD_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn socket_fd_test_guard() -> std::sync::MutexGuard<'static, ()> {
    SOCKET_FD_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Bind a loopback listener with a tiny `SO_SNDBUF` so the server's writes stall
/// quickly (used by the back-pressure tests). compio's `TcpListener::bind`
/// exposes no send-buffer knob, so the socket is built with `socket2` and then
/// attached to the current compio runtime via `from_std`. Must be called inside
/// the runtime (e.g. within `brr_testutil::uring::start`).
fn bind_listener_with_send_buf(send_buf: usize) -> compio::net::TcpListener {
    use socket2::{Domain, Protocol, Socket, Type};
    let sock = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    sock.set_reuse_address(true).unwrap();
    sock.set_send_buffer_size(send_buf).unwrap();
    sock.bind(
        &"127.0.0.1:0"
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .into(),
    )
    .unwrap();
    sock.listen(128).unwrap();
    compio::net::TcpListener::from_std(std::net::TcpListener::from(sock)).unwrap()
}

/// Awaitable handle to a spawned `handle_connection_uring` task.
///
/// Wraps the compio `JoinHandle` so that awaiting yields the handler's
/// `anyhow::Result<()>` directly (absorbing compio's `JoinError` layer), and
/// exposes [`is_finished`](ServerHandle::is_finished) — which compio's
/// `JoinHandle` does not provide — via a done-flag the task sets when the
/// handler returns.
struct ServerHandle {
    done: Rc<std::cell::Cell<bool>>,
    fut: Pin<Box<dyn Future<Output = anyhow::Result<()>>>>,
}

impl ServerHandle {
    fn is_finished(&self) -> bool {
        self.done.get()
    }
}

impl Future for ServerHandle {
    type Output = anyhow::Result<()>;
    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.fut.as_mut().poll(cx)
    }
}

/// Spawn handle_connection_uring on a TCP loopback and return the client
/// stream plus a [`ServerHandle`] for the server task.
async fn spawn_uring_handler(state: Arc<ServerState>) -> (compio::net::TcpStream, ServerHandle) {
    let registration = state.coordinator.register_access_worker(0);
    let thread_state = Rc::new(
        net::thread_state::create_thread_state(
            0,
            registration,
            state.max_concurrent_reads_per_thread,
        )
        .await
        .unwrap()
        .0,
    );
    let listener =
        compio::net::TcpListener::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .await
            .unwrap();
    let addr = listener.local_addr().unwrap();

    let done = Rc::new(std::cell::Cell::new(false));
    let handle = compio::runtime::spawn({
        let state = Arc::clone(&state);
        let done = Rc::clone(&done);
        async move {
            let (stream, _) = listener.accept().await.unwrap();
            let result =
                net::connection::handle_connection_uring(state, stream, thread_state).await;
            done.set(true);
            result
        }
    });

    let client = compio::net::TcpStream::connect(addr).await.unwrap();
    let fut = Box::pin(async move { handle.await.expect("server task panicked or cancelled") });
    (client, ServerHandle { done, fut })
}

/// Read from a uring TcpStream until we have at least `min_bytes` or EOF.
async fn uring_read_until(
    stream: &mut compio::net::TcpStream,
    min_bytes: usize,
    timeout_dur: Duration,
) -> Vec<u8> {
    let mut all = Vec::new();
    let start = std::time::Instant::now();
    loop {
        let remaining = timeout_dur.checked_sub(start.elapsed()).unwrap_or_default();
        let buf = vec![0u8; 4096];
        let read_fut = stream.read(buf);
        let BufResult(result, buf) = match compio::time::timeout(remaining, read_fut).await {
            Ok(pair) => pair,
            Err(_) => panic!("uring_read_until timed out after {timeout_dur:?}"),
        };
        let n = result.unwrap();
        if n == 0 {
            break;
        }
        all.extend_from_slice(&buf[..n]);
        if all.len() >= min_bytes {
            break;
        }
    }
    all
}

/// Read from a uring TcpStream until EOF (the peer closes), bounded by
/// `timeout_dur`.
///
/// Unlike [`uring_read_until`], this does not stop at a byte count — it drains
/// the whole stream. A caller that half-closes its write side after sending a
/// request can then assert the response has *exactly* the expected length (no
/// trailing bytes), catching an over-long flush rather than only truncation.
async fn uring_read_to_eof(stream: &mut compio::net::TcpStream, timeout_dur: Duration) -> Vec<u8> {
    let mut all = Vec::new();
    let start = std::time::Instant::now();
    loop {
        let remaining = timeout_dur.checked_sub(start.elapsed()).unwrap_or_default();
        let buf = vec![0u8; 4096];
        let read_fut = stream.read(buf);
        let BufResult(result, buf) = match compio::time::timeout(remaining, read_fut).await {
            Ok(pair) => pair,
            Err(_) => panic!("uring_read_to_eof timed out after {timeout_dur:?}"),
        };
        let n = result.unwrap();
        if n == 0 {
            break;
        }
        all.extend_from_slice(&buf[..n]);
    }
    all
}

/// Split a reply stream into its top-level RESP frames.
fn parse_replies(mut data: &[u8]) -> Vec<RespValue> {
    let mut replies = Vec::new();
    while !data.is_empty() {
        let (value, consumed) = brr_protocol::Parser::parse(data).expect("reply stream must parse");
        replies.push(value);
        data = &data[consumed..];
    }
    replies
}

async fn assert_uring_client_closed(stream: &mut compio::net::TcpStream, timeout_dur: Duration) {
    let BufResult(result, _) = compio::time::timeout(timeout_dur, stream.read(vec![0u8; 1]))
        .await
        .expect("client did not observe server close before timeout");

    match result {
        Ok(0) => {}
        Ok(n) => panic!("expected server close, read {n} byte(s)"),
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::NotConnected
            ) => {}
        Err(e) => panic!("expected server close, got read error: {e}"),
    }
}

/// Port of the second hex field in a /proc/net/tcp{,6} address column
/// ("0100007F:1F90" -> 0x1F90).
fn hex_addr_port(field: &str) -> Option<u16> {
    let (_, port) = field.rsplit_once(':')?;
    u16::from_str_radix(port, 16).ok()
}

/// Socket inodes from /proc/net/tcp{,6} whose local or peer port is
/// `port`. Returns None when neither table is readable.
fn tcp_socket_inodes_for_port(port: u16) -> Option<std::collections::HashSet<u64>> {
    let mut inodes = std::collections::HashSet::new();
    let mut any_table = false;
    for path in ["/proc/net/tcp", "/proc/net/tcp6"] {
        let Ok(table) = std::fs::read_to_string(path) else {
            continue;
        };
        any_table = true;
        for line in table.lines().skip(1) {
            let mut fields = line.split_whitespace();
            let (Some(local), Some(peer)) = (fields.nth(1), fields.next()) else {
                continue;
            };
            if hex_addr_port(local) != Some(port) && hex_addr_port(peer) != Some(port) {
                continue;
            }
            if let Some(inode) = fields.nth(6).and_then(|f| f.parse::<u64>().ok()) {
                inodes.insert(inode);
            }
        }
    }
    any_table.then_some(inodes)
}

/// Count open fds in this process backed by TCP sockets whose local or
/// peer port is `port`. Scoping the count to the test listener's
/// ephemeral port keeps it immune to sockets opened by other tests
/// running concurrently in the same process, which made a global
/// /proc/self/fd count flaky. Returns None when /proc is unavailable.
fn socket_fd_count_for_port(port: u16) -> Option<usize> {
    let inodes = tcp_socket_inodes_for_port(port)?;
    let entries = std::fs::read_dir("/proc/self/fd").ok()?;
    Some(
        entries
            .filter_map(Result::ok)
            .filter_map(|entry| {
                let target = std::fs::read_link(entry.path()).ok()?;
                let inode = target
                    .to_string_lossy()
                    .strip_prefix("socket:[")?
                    .strip_suffix(']')?
                    .parse::<u64>()
                    .ok()?;
                inodes.contains(&inode).then_some(())
            })
            .count(),
    )
}

async fn socket_fds_for_port_within(
    port: u16,
    max_fds: usize,
    timeout_dur: Duration,
) -> Result<(), String> {
    let Some(mut current) = socket_fd_count_for_port(port) else {
        return Ok(());
    };
    let start = std::time::Instant::now();

    while current > max_fds {
        if start.elapsed() >= timeout_dur {
            return Err(format!(
                "socket fd count for port {port} stayed above limit: \
                 limit={max_fds}, current={current}, waited={timeout_dur:?}"
            ));
        }
        compio::time::sleep(Duration::from_millis(10)).await;
        current = socket_fd_count_for_port(port).unwrap_or(current);
    }

    Ok(())
}

async fn assert_socket_fds_for_port_within(port: u16, max_fds: usize, timeout_dur: Duration) {
    if let Err(msg) = socket_fds_for_port_within(port, max_fds, timeout_dur).await {
        panic!("{msg}");
    }
}

async fn wait_for_signal(rx: &std::sync::mpsc::Receiver<()>, timeout_dur: Duration, context: &str) {
    let start = std::time::Instant::now();
    loop {
        match rx.try_recv() {
            Ok(()) => return,
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                panic!("{context} disconnected before signaling")
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {}
        }

        assert!(
            start.elapsed() < timeout_dur,
            "{context} did not signal within {timeout_dur:?}"
        );
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}

async fn spawn_uring_handler_group(
    state: Arc<ServerState>,
    count: usize,
) -> (
    Vec<compio::net::TcpStream>,
    Pin<Box<dyn Future<Output = Vec<anyhow::Result<()>>>>>,
    std::sync::mpsc::Receiver<()>,
) {
    let registration = state.coordinator.register_access_worker(0);
    let thread_state = Rc::new(
        net::thread_state::create_thread_state(
            0,
            registration,
            state.max_concurrent_reads_per_thread,
        )
        .await
        .unwrap()
        .0,
    );
    let listener =
        compio::net::TcpListener::bind("127.0.0.1:0".parse::<std::net::SocketAddr>().unwrap())
            .await
            .unwrap();
    let addr = listener.local_addr().unwrap();
    let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();

    let server = compio::runtime::spawn({
        let state = Arc::clone(&state);
        async move {
            let mut handles = Vec::with_capacity(count);
            for _ in 0..count {
                let (stream, _) = listener.accept().await.unwrap();
                let state = Arc::clone(&state);
                let thread_state = Rc::clone(&thread_state);
                handles.push(compio::runtime::spawn(async move {
                    net::connection::handle_connection_uring(state, stream, thread_state).await
                }));
            }
            let _ = accepted_tx.send(());

            let mut results = Vec::with_capacity(count);
            for handle in handles {
                results.push(handle.await.expect("connection task panicked or cancelled"));
            }
            results
        }
    });
    let server = Box::pin(async move {
        server
            .await
            .expect("server group task panicked or cancelled")
    });

    let mut clients = Vec::with_capacity(count);
    for _ in 0..count {
        clients.push(compio::net::TcpStream::connect(addr).await.unwrap());
    }

    (clients, server, accepted_rx)
}

fn assert_all_results_ok(results: Vec<anyhow::Result<()>>, context: &str) {
    for (idx, result) in results.into_iter().enumerate() {
        result.unwrap_or_else(|err| panic!("{context}: connection {idx} failed: {err}"));
    }
}

fn assert_all_results_contain_error(results: Vec<anyhow::Result<()>>, needle: &str, context: &str) {
    for (idx, result) in results.into_iter().enumerate() {
        match result {
            Ok(()) => panic!("{context}: connection {idx} unexpectedly succeeded"),
            Err(err) => {
                let msg = err.to_string();
                assert!(
                    msg.contains(needle),
                    "{context}: connection {idx} error did not contain {needle:?}: {msg}"
                );
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PingRaceOutcome {
    Pong,
    Closed,
}

async fn write_ping_after_delay(
    mut client: compio::net::TcpStream,
    delay: Duration,
) -> PingRaceOutcome {
    compio::time::sleep(delay).await;
    let BufResult(write_result, _) = client.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
    if write_result.is_err() {
        return PingRaceOutcome::Closed;
    }

    let BufResult(read_result, buf) =
        compio::time::timeout(Duration::from_millis(500), client.read(vec![0u8; 64]))
            .await
            .expect("client read hung after racing PING with timeout/drain");

    match read_result {
        Ok(0) => PingRaceOutcome::Closed,
        Ok(n) => {
            let response = std::str::from_utf8(&buf[..n]).unwrap();
            assert_eq!(
                response, "+PONG\r\n",
                "unexpected response after racing PING"
            );
            let _ = client.shutdown().await;
            PingRaceOutcome::Pong
        }
        Err(e)
            if matches!(
                e.kind(),
                std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::NotConnected
            ) =>
        {
            PingRaceOutcome::Closed
        }
        Err(e) => panic!("unexpected client read error after racing PING: {e}"),
    }
}

#[test]
fn test_uring_pipelined_gets() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send 3 pipelined GETs in one write
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "pipelined GETs must return correct values in order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_mixed_pipeline() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *1\r\n$4\r\nPING\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n+PONG\r\n$6\r\nvalue2\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "mixed pipeline must interleave non-GET responses correctly"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_pipeline_with_missing_key() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$13\r\nbench:missing\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$-1\r\n$6\r\nvalue2\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "missing key in pipeline must return null response"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

// ---- Back-pressure tests ----

#[test]
fn test_back_pressure_large_pipeline_batched() {
    // Use a pipeline depth of 2 so 6 pipelined GETs are split into 3
    // batches. The output buffer limit is large so no mid-pipeline
    // flush is triggered — we just verify batching doesn't lose data.
    brr_testutil::uring::start(async {
        let (state, _tmp) =
            make_state_with_data_and_limits(2, 128 * 1024, Duration::from_secs(5)).await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send 6 pipelined GETs (3 batches of 2)
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n\
                        $6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "all 6 pipelined GETs must return correct values in order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_back_pressure_stalled_client_disconnected() {
    // Tiny output buffer (1 byte) and 1-second stall timeout so the
    // server must flush after every batch. We never read responses,
    // so the server's write will eventually stall and hit the timeout.
    //
    // The client runs in a separate OS thread to avoid cooperative-
    // scheduling interactions. Both socket buffer sizes are minimised
    // so the kernel TCP pipe fills quickly.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data_and_limits(1, 1, Duration::from_secs(1)).await;
        let state = Arc::new(state);
        let registration = state.coordinator.register_access_worker(0);
        let thread_state = Rc::new(
            net::thread_state::create_thread_state(
                0,
                registration,
                state.max_concurrent_reads_per_thread,
            )
            .await
            .unwrap()
            .0,
        );

        let listener = bind_listener_with_send_buf(1);
        let addr = listener.local_addr().unwrap();

        // Client thread: connect with minimised recv buffer, flood
        // with large ECHO commands, never read responses.
        let client_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let client_done2 = Arc::clone(&client_done);
        let client_thread = std::thread::spawn(move || {
            use std::io::Write;
            let sock = socket2::Socket::new(
                socket2::Domain::IPV4,
                socket2::Type::STREAM,
                Some(socket2::Protocol::TCP),
            )
            .unwrap();
            // Minimise recv buffer so the server's writes stall.
            sock.set_recv_buffer_size(1).unwrap();
            sock.connect(&addr.into()).unwrap();
            let mut client: std::net::TcpStream = sock.into();
            let payload = vec![b'x'; 4096];
            let mut echo_cmd = b"*2\r\n$4\r\nECHO\r\n$4096\r\n".to_vec();
            echo_cmd.extend_from_slice(&payload);
            echo_cmd.extend_from_slice(b"\r\n");
            for _ in 0..500 {
                if client.write_all(&echo_cmd).is_err() {
                    break;
                }
            }
            // Hold connection open until test completes.
            while !client_done2.load(std::sync::atomic::Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(100));
            }
        });

        let server = compio::runtime::spawn({
            let state = Arc::clone(&state);
            async move {
                let (stream, _) = listener.accept().await.unwrap();
                net::connection::handle_connection_uring(state, stream, thread_state).await
            }
        });
        let server = async move { server.await.expect("server task panicked or cancelled") };

        // The server should disconnect due to the stall timeout.
        let result = compio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("server did not shut down within 10s");

        client_done.store(true, std::sync::atomic::Ordering::Relaxed);
        client_thread.join().unwrap();

        let conn_result = result;
        assert!(
            conn_result.is_err(),
            "expected stalled-client error, got Ok"
        );
        let err_msg = conn_result.unwrap_err().to_string();
        assert!(
            err_msg.contains("stalled client") || err_msg.contains("write timeout"),
            "expected stall/timeout error, got: {err_msg}"
        );
    });
}

#[test]
fn test_many_stalled_clients_time_out_without_socket_fd_leak() {
    const CLIENTS: usize = 16;
    let _guard = socket_fd_test_guard();

    brr_testutil::uring::start(async {
        let (mut state, _tmp) =
            make_state_with_data_and_limits(1, 1, Duration::from_millis(250)).await;
        state.write_timeout = Duration::from_millis(250);
        let state = Arc::new(state);
        let registration = state.coordinator.register_access_worker(0);
        let thread_state = Rc::new(
            net::thread_state::create_thread_state(
                0,
                registration,
                state.max_concurrent_reads_per_thread,
            )
            .await
            .unwrap()
            .0,
        );

        let listener = bind_listener_with_send_buf(1);
        let addr = listener.local_addr().unwrap();
        let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();

        let server = compio::runtime::spawn({
            let state = Arc::clone(&state);
            async move {
                let mut handles = Vec::with_capacity(CLIENTS);
                for _ in 0..CLIENTS {
                    let (stream, _) = listener.accept().await.unwrap();
                    let state = Arc::clone(&state);
                    let thread_state = Rc::clone(&thread_state);
                    handles.push(compio::runtime::spawn(async move {
                        net::connection::handle_connection_uring(state, stream, thread_state).await
                    }));
                }
                let _ = accepted_tx.send(());

                let mut results = Vec::with_capacity(CLIENTS);
                for handle in handles {
                    results.push(handle.await.expect("connection task panicked or cancelled"));
                }
                results
            }
        });
        let server = async move {
            server
                .await
                .expect("server group task panicked or cancelled")
        };

        let client_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut client_threads = Vec::with_capacity(CLIENTS);
        for _ in 0..CLIENTS {
            let client_done = Arc::clone(&client_done);
            client_threads.push(std::thread::spawn(move || {
                use std::io::Write;
                let sock = socket2::Socket::new(
                    socket2::Domain::IPV4,
                    socket2::Type::STREAM,
                    Some(socket2::Protocol::TCP),
                )
                .unwrap();
                sock.set_recv_buffer_size(1).unwrap();
                sock.connect(&addr.into()).unwrap();
                let mut client: std::net::TcpStream = sock.into();
                client
                    .set_write_timeout(Some(Duration::from_millis(50)))
                    .unwrap();

                let payload = vec![b'x'; 4096];
                let mut echo_cmd = b"*2\r\n$4\r\nECHO\r\n$4096\r\n".to_vec();
                echo_cmd.extend_from_slice(&payload);
                echo_cmd.extend_from_slice(b"\r\n");
                for _ in 0..200 {
                    if client.write_all(&echo_cmd).is_err() {
                        break;
                    }
                }

                while !client_done.load(std::sync::atomic::Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(10));
                }
            }));
        }

        wait_for_signal(
            &accepted_rx,
            Duration::from_secs(2),
            "stalled-client accepts",
        )
        .await;
        let results = compio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("stalled clients did not time out within 5s");

        let fd_check =
            socket_fds_for_port_within(addr.port(), CLIENTS + 8, Duration::from_millis(500)).await;

        client_done.store(true, std::sync::atomic::Ordering::Relaxed);
        for thread in client_threads {
            thread.join().unwrap();
        }

        if let Err(msg) = fd_check {
            panic!("{msg}");
        }
        assert_socket_fds_for_port_within(addr.port(), 8, Duration::from_secs(1)).await;

        for (idx, result) in results.into_iter().enumerate() {
            let err = result
                .expect_err("stalled client connection should time out")
                .to_string();
            assert!(
                err.contains("stalled client") || err.contains("write timeout"),
                "connection {idx} expected stall/timeout error, got: {err}"
            );
        }
    });
}

// ---- Pipeline bounding tests ----

#[test]
fn test_pipeline_bounded_mixed_commands_preserve_order() {
    // With max_pipeline_depth=2, a 5-command pipeline is split into
    // batches of [2, 2, 1]. Verify all responses arrive in order.
    brr_testutil::uring::start(async {
        let (state, _tmp) =
            make_state_with_data_and_limits(2, 128 * 1024, Duration::from_secs(5)).await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // GET + PING | GET + ECHO | GET  (batches of 2, 2, 1)
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *1\r\n$4\r\nPING\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n+PONG\r\n$6\r\nvalue2\r\n$5\r\nhello\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "mixed pipeline across batch boundaries must preserve order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_pipeline_at_exact_bound() {
    // Pipeline of exactly max_pipeline_depth commands fits in one batch.
    brr_testutil::uring::start(async {
        let (state, _tmp) =
            make_state_with_data_and_limits(3, 128 * 1024, Duration::from_secs(5)).await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "pipeline at exact bound must return all responses"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_pipeline_single_command_batch() {
    brr_testutil::uring::start(async {
        let (state, _tmp) =
            make_state_with_data_and_limits(1, 128 * 1024, Duration::from_secs(5)).await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n".to_vec())
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(std::str::from_utf8(&data).unwrap(), expected);

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

// ---- Command coverage tests (MGET, EXISTS, SCAN, HELLO) ----

#[test]
fn test_uring_mget() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Use {same} hash-tagged keys so all hash to the same slot
        let BufResult(result, _) = client
            .write_all(
                b"*4\r\n$4\r\nMGET\r\n\
                  $17\r\nbench:{same}:key1\r\n\
                  $17\r\nbench:{same}:key2\r\n\
                  $17\r\nbench:{same}:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "*3\r\n$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "MGET must return all values in order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_exists() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // EXISTS for a known key, then a missing key
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$6\r\nEXISTS\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$6\r\nEXISTS\r\n$13\r\nbench:missing\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = ":1\r\n:0\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "EXISTS must return 1 for present key and 0 for missing key"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_scan() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // SCAN 0 — should return cursor + array of keys
        let BufResult(result, _) = client
            .write_all(b"*2\r\n$4\r\nSCAN\r\n$1\r\n0\r\n".to_vec())
            .await;
        result.unwrap();

        // Response is *2\r\n$<cursor>\r\n<cursor>\r\n*<N>\r\n...<keys>...
        // We just need enough bytes to capture the full response.
        let data = uring_read_until(&mut client, 20, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        // SCAN returns a 2-element array: [cursor, [keys...]]
        assert!(
            response.starts_with("*2\r\n"),
            "SCAN must return a 2-element array, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_resp3() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send HELLO 3 to switch to RESP3
        let BufResult(result, _) = client
            .write_all(b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n".to_vec())
            .await;
        result.unwrap();

        // RESP3 map response starts with %<N>\r\n
        let data = uring_read_until(&mut client, 10, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with('%'),
            "HELLO 3 must return a RESP3 map, got: {response}"
        );
        assert!(
            response.contains("brr"),
            "HELLO response must contain server name 'brr', got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_resp2() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send HELLO 2 to explicitly request RESP2 (flat array response).
        let BufResult(result, _) = client
            .write_all(b"*2\r\n$5\r\nHELLO\r\n$1\r\n2\r\n".to_vec())
            .await;
        result.unwrap();

        // RESP2 flat array starts with *<N>\r\n (not % like RESP3 map)
        let data = uring_read_until(&mut client, 10, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with('*'),
            "HELLO 2 must return RESP2 array, got: {response}"
        );
        assert!(
            response.contains("brr"),
            "HELLO response must contain server name 'brr', got: {response}"
        );
        // Verify proto=2 in response
        assert!(
            response.contains(":2\r\n"),
            "HELLO 2 response must indicate proto 2, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_default_version() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // HELLO with no version keeps the current protocol: RESP2 on a fresh
        // connection (see test_uring_bare_hello_keeps_resp3 for RESP3).
        let BufResult(result, _) = client.write_all(b"*1\r\n$5\r\nHELLO\r\n".to_vec()).await;
        result.unwrap();

        // A fresh connection is on RESP2, so the reply is a flat array.
        let data = uring_read_until(&mut client, 10, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with('*'),
            "HELLO (no version) must return RESP2 array, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_bare_hello_keeps_resp3() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // HELLO 3, a bare HELLO, then a GET of a missing key: the bare HELLO
        // must leave the connection on RESP3, as Valkey does.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n\
                  *1\r\n$5\r\nHELLO\r\n\
                  *2\r\n$3\r\nGET\r\n$13\r\nbench:missing\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        client.shutdown().await.unwrap();
        let data = uring_read_to_eof(&mut client, Duration::from_secs(2)).await;
        let replies = parse_replies(&data);
        assert_eq!(replies.len(), 3, "expected three replies: {replies:?}");
        for hello in &replies[..2] {
            let RespValue::Map(entries) = hello else {
                panic!("HELLO must reply with a RESP3 map: {hello:?}");
            };
            assert!(
                entries.contains(&(RespValue::bulk(&b"proto"[..]), RespValue::Integer(3))),
                "HELLO must report proto 3: {hello:?}"
            );
        }
        assert_eq!(
            replies[2],
            RespValue::Null,
            "a missing GET after a bare HELLO must reply with the RESP3 null"
        );

        server.await.unwrap();
    });
}

#[test]
fn test_uring_map_replies_follow_protocol() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // CLUSTER SHARDS and COMMAND DOCS on RESP2, then again after HELLO 3.
        let pair = "*2\r\n$7\r\nCLUSTER\r\n$6\r\nSHARDS\r\n\
                    *2\r\n$7\r\nCOMMAND\r\n$4\r\nDOCS\r\n";
        let request = format!("{pair}*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n{pair}");
        let BufResult(result, _) = client.write_all(request.into_bytes()).await;
        result.unwrap();

        client.shutdown().await.unwrap();
        let data = uring_read_to_eof(&mut client, Duration::from_secs(2)).await;
        let replies = parse_replies(&data);
        assert_eq!(replies.len(), 5, "expected five replies: {replies:?}");

        // RESP2: flat arrays, as Valkey's addReplyMapLen sends RESP2 clients.
        let shard = &as_array(&replies[0])[0];
        assert_eq!(bulk_string(&as_array(shard)[0]), "slots");
        assert_eq!(replies[1], RespValue::array(vec![]));

        // RESP3: a map per shard and per node, and an empty map for DOCS.
        let shard = &as_array(&replies[3])[0];
        let node = &as_array(map_get(shard, "nodes"))[0];
        assert_eq!(bulk_string(map_get(node, "health")), "online");
        assert_eq!(replies[4], RespValue::Map(vec![]));

        server.await.unwrap();
    });
}

#[test]
fn test_uring_text_replies_follow_protocol() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // CLUSTER NODES, CLUSTER INFO and INFO on RESP2, then after HELLO 3.
        let three = "*2\r\n$7\r\nCLUSTER\r\n$5\r\nNODES\r\n\
                     *2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n\
                     *2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n";
        let request = format!("{three}*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n{three}");
        let BufResult(result, _) = client.write_all(request.into_bytes()).await;
        result.unwrap();

        client.shutdown().await.unwrap();
        let data = uring_read_to_eof(&mut client, Duration::from_secs(2)).await;
        let replies = parse_replies(&data);
        assert_eq!(replies.len(), 7, "expected seven replies: {replies:?}");

        // Valkey's addReplyVerbatim: a bulk string on RESP2, and a `txt`
        // verbatim string with the same text on RESP3.
        for (resp2, resp3) in replies[..3].iter().zip(&replies[4..]) {
            assert!(matches!(resp2, RespValue::BulkString(Some(_))), "{resp2:?}");
            let text = verbatim_text(resp3);
            assert!(!text.is_empty());
            if !text.contains("uptime_in_seconds") {
                assert_eq!(bulk_string(resp2), text);
            }
        }

        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_reports_a_stable_client_id_per_connection() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);

        // Two HELLOs on one connection, then one on a second connection.
        let mut ids = Vec::new();
        for hellos in [2, 1] {
            let (mut client, server) = spawn_uring_handler(Arc::clone(&state)).await;
            let request = "*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n".repeat(hellos);
            let BufResult(result, _) = client.write_all(request.into_bytes()).await;
            result.unwrap();
            client.shutdown().await.unwrap();
            let data = uring_read_to_eof(&mut client, Duration::from_secs(2)).await;
            let replies = parse_replies(&data);
            assert_eq!(replies.len(), hellos);
            ids.push(
                replies
                    .iter()
                    .map(|hello| as_int(map_get(hello, "id")))
                    .collect::<Vec<_>>(),
            );
            server.await.unwrap();
        }

        // Valkey's client ID is fixed for a connection and unique across them.
        assert_eq!(ids[0][0], ids[0][1], "one connection keeps its ID: {ids:?}");
        assert_ne!(
            ids[0][0], ids[1][0],
            "connections get distinct IDs: {ids:?}"
        );
        assert!(
            ids.iter().flatten().all(|&id| id > 0),
            "IDs start at 1: {ids:?}"
        );
    });
}

#[test]
fn test_uring_hello_unsupported_version_replies_noproto() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // HELLO 4, then a GET miss: the connection stays usable and on RESP2,
        // so the miss is `$-1` rather than RESP3's `_`.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$5\r\nHELLO\r\n$1\r\n4\r\n*2\r\n$3\r\nGET\r\n$13\r\nbench:missing\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        // Valkey replies with NOPROTO as the error code, not an ERR prefix,
        // so clients can match on it to fall back to RESP2.
        let expected = "-NOPROTO unsupported protocol version\r\n$-1\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(std::str::from_utf8(&data).unwrap(), expected);

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_unsupported_version_keeps_resp3() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // HELLO 3, HELLO 4, then a GET miss: the rejected HELLO must leave the
        // connection on RESP3, so the miss is `_` rather than RESP2's `$-1`.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n\
                  *2\r\n$5\r\nHELLO\r\n$1\r\n4\r\n\
                  *2\r\n$3\r\nGET\r\n$13\r\nbench:missing\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        client.shutdown().await.unwrap();
        let data = uring_read_to_eof(&mut client, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with('%'),
            "HELLO 3 must reply with a map: {response}"
        );
        assert!(
            response.ends_with("-NOPROTO unsupported protocol version\r\n_\r\n"),
            "HELLO 4 must be rejected without leaving RESP3: {response}"
        );

        server.await.unwrap();
    });
}

#[test]
fn test_uring_invalid_command() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // INVALID (unknown) followed by GET (valid)
        // The error is written inline during parsing, then commands execute.
        let BufResult(result, _) = client
            .write_all(
                b"*1\r\n$7\r\nINVALID\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        // Error appears first (written during parse), then GET result
        let data = uring_read_until(&mut client, 40, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with("-ERR"),
            "invalid command must return error first, got: {response}"
        );
        assert!(
            response.contains("value1"),
            "subsequent GET must succeed, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_valid_command_before_error_preserves_order() {
    // A valid command pipelined BEFORE an inline-handled error frame must have its reply emitted first: clients
    // correlate pipelined replies by position, so a GET followed by an
    // unknown command must produce [<GET value>, -ERR], not [-ERR, <GET value>].
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // GET (valid) followed by INVALID (unknown) in one pipeline batch.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *1\r\n$7\r\nINVALID\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let data = uring_read_until(&mut client, 20, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with("$6\r\nvalue1\r\n"),
            "GET reply must precede the later command's error, got: {response:?}"
        );
        assert!(
            response["$6\r\nvalue1\r\n".len()..].starts_with("-ERR"),
            "error for the second command must follow the GET reply, got: {response:?}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_command_before_hello_keeps_resp2_and_order() {
    // A command pipelined BEFORE `HELLO 3` was received under RESP2, so its
    // reply must be serialized as RESP2 (a GET miss is `$-1\r\n`, not RESP3
    // `_\r\n`) and emitted before the HELLO response.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // GET of a missing key (RESP2 null) followed by HELLO 3.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$12\r\nbench:absent\r\n\
                  *2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let data = uring_read_until(&mut client, 10, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with("$-1\r\n"),
            "GET miss received under RESP2 must be a RESP2 null emitted before \
             the HELLO reply, got: {response:?}"
        );
        assert!(
            response["$-1\r\n".len()..].starts_with('%'),
            "HELLO 3 map must follow the earlier GET reply, got: {response:?}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

// ---- Cancellation tests ----

#[test]
fn test_client_disconnect_mid_pipeline_no_panic() {
    // Drop the client after sending a large pipeline but before reading
    // all responses. The server should complete without panicking.
    brr_testutil::uring::start(async {
        let (state, _tmp) =
            make_state_with_data_and_limits(2, 128 * 1024, Duration::from_millis(100)).await;
        let mut state = state;
        state.write_timeout = Duration::from_millis(100);
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send several commands then immediately drop the client.
        for _ in 0..10 {
            let BufResult(result, _) = client
                .write_all(b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n".to_vec())
                .await;
            if result.is_err() {
                break;
            }
        }
        drop(client);

        // Server must finish within a reasonable time without panicking.
        let result = compio::time::timeout(Duration::from_secs(5), server)
            .await
            .expect("server did not shut down within 5s");

        // Connection may succeed (clean EOF) or fail (broken pipe) — both
        // are acceptable; the important thing is no panic.
        let _ = result;
    });
}

/// Drain contract for completed batches: once a pipeline batch has flushed
/// its responses, a subsequent `Draining` transition keeps the existing
/// connection usable. The connection exits only once `ForceClose` is reached
/// or the client closes.
///
/// Replaces the tokio-uring-era `test_server_cancellation_drops_in_flight_futures`,
/// which used `JoinHandle::abort()` to force-cancel an in-flight
/// command batch. compio has no equivalent abort surface, so the
/// migration moves cancellation to `state.server_phase` and checks it at
/// batch boundaries. `Draining` changes routing and stops new accepts, while
/// `ForceClose` wakes parked reads and closes leftovers.
///
/// The mid-batch case (drain raised *during* `join_all` polling)
/// is best-effort by design — see the `# Drain semantics` doc on
/// `handle_connection_uring` and the corresponding spec section. The
/// in-flight `execute_single` futures complete because the inner batch
/// loop does not `select!` on the phase; mid-batch races are covered
/// indirectly by `test_drain_races_with_client_activity_without_hanging`.
#[test]
fn test_drain_after_completed_batch_keeps_existing_connection_until_force_close() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(Arc::clone(&state)).await;

        // Send a pipeline of 3 GETs and wait for the full response so we
        // know the batch has flushed and the handler is parked in its
        // next `read_from_stream` call.
        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "completed batch must deliver all responses in order"
        );

        // Handler is now parked in the next read. Draining must not close the
        // existing connection; it should still process further commands.
        state.server_phase.set(ServerPhase::Draining);

        let BufResult(result, _) = client.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
        result.unwrap();
        let data = uring_read_until(&mut client, "+PONG\r\n".len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            "+PONG\r\n",
            "existing connection should keep serving during drain"
        );
        assert!(
            !server.is_finished(),
            "drain should not close existing connection"
        );

        state.server_phase.set(ServerPhase::ForceClose);
        // In production the data-plane thread's accept loop fires this once it
        // polls ForceClose; here there is no accept loop, so the test drives the
        // same-thread wakeup directly.
        net::signal_local_force_close();
        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not exit within 2s of force-close signal");
        result.expect("force-close after completed batch should close cleanly");

        assert_uring_client_closed(&mut client, Duration::from_secs(2)).await;
    });
}

// ---- Read timeout tests ----

#[test]
fn test_idle_connection_reaped_after_timeout() {
    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let mut state = make_state(manager, 0);
        state.read_timeout = Some(Duration::from_millis(100));
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not shut down within 2s");

        let conn_result = result;
        assert!(conn_result.is_err(), "expected timeout error, got Ok");
        let err_msg = conn_result.unwrap_err().to_string();
        assert!(
            err_msg.contains("read timeout"),
            "expected read timeout error, got: {err_msg}"
        );

        assert_uring_client_closed(&mut client, Duration::from_secs(2)).await;
    });
}

#[test]
fn test_many_idle_connections_time_out_without_socket_fd_leak() {
    const CONNECTIONS: usize = 32;
    let _guard = socket_fd_test_guard();

    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let mut state = make_state(manager, 0);
        state.read_timeout = Some(Duration::from_millis(50));
        let state = Arc::new(state);

        let (mut clients, server, accepted_rx) =
            spawn_uring_handler_group(Arc::clone(&state), CONNECTIONS).await;
        let server_port = clients[0].peer_addr().unwrap().port();
        wait_for_signal(&accepted_rx, Duration::from_secs(2), "idle timeout accepts").await;

        let results = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("idle timeout group did not finish within 2s");
        assert_all_results_contain_error(results, "read timeout", "idle timeout group");

        // The clients are still open here. Correct cleanup should leave
        // only the client-side sockets alive, not one server-side socket
        // per canceled read.
        assert_socket_fds_for_port_within(server_port, CONNECTIONS + 8, Duration::from_millis(500))
            .await;

        for client in &mut clients {
            assert_uring_client_closed(client, Duration::from_millis(250)).await;
        }
        drop(clients);

        assert_socket_fds_for_port_within(server_port, 8, Duration::from_secs(1)).await;
    });
}

#[test]
fn test_read_timeout_resets_on_activity() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let mut state = state;
        // 200ms timeout — we'll send commands at 150ms intervals.
        state.read_timeout = Some(Duration::from_millis(200));
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send 3 PINGs at 150ms intervals. Each resets the 200ms timer.
        for _ in 0..3 {
            compio::time::sleep(Duration::from_millis(150)).await;
            let BufResult(result, _) = client.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
            result.unwrap();
            let buf = vec![0u8; 64];
            let BufResult(result, buf) = client.read(buf).await;
            let n = result.unwrap();
            assert!(n > 0, "expected PONG response");
            let _ = buf;
        }

        // Connection should still be alive. Close cleanly.
        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_read_timeout_races_with_client_activity_without_hanging() {
    let _guard = socket_fd_test_guard();

    brr_testutil::uring::start(async {
        let cases = [
            (Duration::from_millis(10), Some(PingRaceOutcome::Pong)),
            (Duration::from_millis(45), None),
            (Duration::from_millis(60), None),
            (Duration::from_millis(90), Some(PingRaceOutcome::Closed)),
        ];

        for (delay, expected) in cases {
            let manager = TopologyManager::new(None, default_addr()).unwrap();
            let mut state = make_state(manager, 0);
            state.read_timeout = Some(Duration::from_millis(60));
            let state = Arc::new(state);
            let (client, server) = spawn_uring_handler(state).await;
            let server_port = client.peer_addr().unwrap().port();

            let outcome = compio::time::timeout(
                Duration::from_secs(1),
                write_ping_after_delay(client, delay),
            )
            .await
            .expect("client-side timeout race hung");

            let result = compio::time::timeout(Duration::from_secs(1), server)
                .await
                .expect("server-side timeout race hung");

            match expected {
                Some(PingRaceOutcome::Pong) => {
                    assert_eq!(outcome, PingRaceOutcome::Pong);
                    result.expect("early PING should keep connection alive until client closes");
                }
                Some(PingRaceOutcome::Closed) => {
                    assert_eq!(outcome, PingRaceOutcome::Closed);
                    let err = result
                        .expect_err("late PING should lose to read timeout")
                        .to_string();
                    assert!(
                        err.contains("read timeout"),
                        "expected read timeout after late PING, got: {err}"
                    );
                }
                None => match outcome {
                    PingRaceOutcome::Pong => {
                        result.expect("PING winner should close cleanly after client shutdown");
                    }
                    PingRaceOutcome::Closed => {
                        let _ = result;
                    }
                },
            }

            assert_socket_fds_for_port_within(server_port, 8, Duration::from_secs(1)).await;
        }
    });
}

#[test]
fn test_read_timeout_disabled_by_default() {
    // With default state (read_timeout=None), an idle connection stays
    // open. We verify the connection is NOT reaped within 200ms.
    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let state = Arc::new(make_state(manager, 0));
        assert!(state.read_timeout.is_none());

        let (client, server) = spawn_uring_handler(state).await;

        // Hold client open, send nothing, wait 200ms.
        let _client = client;
        compio::time::sleep(Duration::from_millis(200)).await;

        // Verify connection is still alive by checking server isn't finished.
        assert!(!server.is_finished(), "connection should still be alive");
        // Dropping the ServerHandle drops its JoinHandle, which cancels the
        // still-running connection task; the runtime exits at scope-end.
        drop(server);
    });
}

#[test]
fn test_idle_connection_stays_open_during_drain_and_closes_on_force_close() {
    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let state = Arc::new(make_state(manager, 0));
        let (mut client, server) = spawn_uring_handler(Arc::clone(&state)).await;

        state.server_phase.set(ServerPhase::Draining);
        compio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            !server.is_finished(),
            "existing idle connection should remain open during drain"
        );

        let BufResult(result, _) = client.write_all(b"*1\r\n$4\r\nPING\r\n".to_vec()).await;
        result.unwrap();
        let data = uring_read_until(&mut client, "+PONG\r\n".len(), Duration::from_secs(2)).await;
        assert_eq!(std::str::from_utf8(&data).unwrap(), "+PONG\r\n");

        state.server_phase.set(ServerPhase::ForceClose);
        net::signal_local_force_close();
        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not force-close idle connection within 2s");

        result.expect("idle force-close should close cleanly");
        assert_uring_client_closed(&mut client, Duration::from_secs(2)).await;
    });
}

#[test]
fn test_many_idle_connections_force_close_without_socket_fd_leak() {
    const CONNECTIONS: usize = 32;
    let _guard = socket_fd_test_guard();

    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let state = Arc::new(make_state(manager, 0));
        let (mut clients, server, accepted_rx) =
            spawn_uring_handler_group(Arc::clone(&state), CONNECTIONS).await;
        let server_port = clients[0].peer_addr().unwrap().port();
        wait_for_signal(&accepted_rx, Duration::from_secs(2), "idle drain accepts").await;

        compio::time::sleep(Duration::from_millis(10)).await;
        state.server_phase.set(ServerPhase::ForceClose);
        net::signal_local_force_close();

        let results = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("idle force-close group did not finish within 2s");
        assert_all_results_ok(results, "idle force-close group");

        // Keep clients open while checking: a dropped read future would
        // otherwise retain the server-side sockets until these peers close.
        assert_socket_fds_for_port_within(server_port, CONNECTIONS + 8, Duration::from_millis(500))
            .await;

        for client in &mut clients {
            assert_uring_client_closed(client, Duration::from_millis(250)).await;
        }
        drop(clients);

        assert_socket_fds_for_port_within(server_port, 8, Duration::from_secs(1)).await;
    });
}

#[test]
fn test_force_close_races_with_client_activity_without_hanging() {
    let _guard = socket_fd_test_guard();

    brr_testutil::uring::start(async {
        for _ in 0..24 {
            let manager = TopologyManager::new(None, default_addr()).unwrap();
            let state = Arc::new(make_state(manager, 0));
            let (client, server) = spawn_uring_handler(Arc::clone(&state)).await;
            let server_port = client.peer_addr().unwrap().port();

            let client_task =
                compio::runtime::spawn(write_ping_after_delay(client, Duration::from_millis(10)));
            let force_close_task = compio::runtime::spawn({
                let state = Arc::clone(&state);
                async move {
                    compio::time::sleep(Duration::from_millis(10)).await;
                    state.server_phase.set(ServerPhase::ForceClose);
                    net::signal_local_force_close();
                }
            });

            let _outcome = compio::time::timeout(Duration::from_secs(1), client_task)
                .await
                .expect("client-side drain race hung");
            let _ = compio::time::timeout(Duration::from_secs(1), force_close_task)
                .await
                .expect("force-close signal task hung");
            let result = compio::time::timeout(Duration::from_secs(1), server)
                .await
                .expect("server-side force-close race hung");

            result.expect("force-close race should close cleanly");
            assert_socket_fds_for_port_within(server_port, 8, Duration::from_secs(1)).await;
        }
    });
}

// ---- Max connections tests ----

#[tokio::test]
async fn test_max_connections_rejects_over_limit() {
    use crate::config::{ConnectionLimits, ServerConfig};

    let tmp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = tmp.local_addr().unwrap();
    drop(tmp);

    let mut config: Config =
        toml::from_str("[storage]\nmanifest_path = \"file:///dev/null\"").unwrap();
    config.server = ServerConfig {
        bind: addr,
        max_connections: 2,
        connection_limits: ConnectionLimits::default(),
        ..ServerConfig::default()
    };

    let manager = TopologyManager::new(None, addr).unwrap();
    let server = RespProtocolServer::new(
        Arc::new(Coordinator::new(config.storage().clone())),
        manager,
        config,
        crate::threading::ThreadingLayout::from_env(),
        Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    );

    let _net = server.start().await.expect("server should start");

    // Open 2 connections (within limit).
    let mut c1 = connect_with_retry(addr).await;
    let mut c2 = connect_with_retry(addr).await;

    // Verify they work.
    c1.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut buf = vec![0u8; 64];
    let n = c1.read(&mut buf).await.unwrap();
    assert_eq!(
        std::str::from_utf8(&buf[..n]).unwrap(),
        "+PONG\r\n",
        "first connection should work"
    );

    c2.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let n = c2.read(&mut buf).await.unwrap();
    assert_eq!(
        std::str::from_utf8(&buf[..n]).unwrap(),
        "+PONG\r\n",
        "second connection should work"
    );

    // Third connection should be rejected with RESP error.
    let mut c3 = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = vec![0u8; 128];
    let n = c3.read(&mut buf).await.unwrap();
    let resp = std::str::from_utf8(&buf[..n]).unwrap();
    assert_eq!(
        resp, "-ERR max number of clients reached\r\n",
        "over-limit connection should receive RESP error"
    );

    // After closing one connection, a new one should be accepted.
    drop(c1);
    let _c4 = connect_until_accepted(addr).await;
}

// ---- Read buffer limit tests ----

#[test]
fn test_read_buffer_limit_disconnects_oversized_frame() {
    brr_testutil::uring::start(async {
        let manager = TopologyManager::new(None, default_addr()).unwrap();
        let mut state = make_state(manager, 0);
        state.max_read_buffer_size = 128;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send a partial RESP frame: a bulk string header claiming 200
        // bytes followed by 200 bytes of data (but no \r\n terminator, so
        // it stays unparsed in the buffer).
        let mut payload = b"*1\r\n$200\r\n".to_vec();
        payload.extend_from_slice(&[b'x'; 200]);
        let BufResult(result, _) = client.write_all(payload).await;
        result.unwrap();

        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not shut down within 2s");

        let conn_result = result;
        assert!(conn_result.is_err(), "expected buffer limit error, got Ok");
        let err_msg = conn_result.unwrap_err().to_string();
        assert!(
            err_msg.contains("read buffer exceeded limit"),
            "expected buffer limit error, got: {err_msg}"
        );
    });
}

#[test]
fn test_read_buffer_limit_allows_normal_traffic() {
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let mut state = state;
        state.max_read_buffer_size = 256;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // Send several small commands sequentially. Each fits in 256 bytes
        // and is drained before the next arrives.
        for _ in 0..5 {
            let BufResult(result, _) = client
                .write_all(b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n".to_vec())
                .await;
            result.unwrap();
            let buf = vec![0u8; 64];
            let BufResult(result, buf) = client.read(buf).await;
            let n = result.unwrap();
            let resp = std::str::from_utf8(&buf[..n]).unwrap();
            assert!(
                resp.contains("value1"),
                "expected value1 in response, got: {resp}"
            );
        }

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

// ---- Additional black-box coverage for the connection handler ----
//
// These tests fill specific gaps that the tests above do not reach:
//
// - Fragmented RESP frames received across multiple `read()` calls.
//   Every existing pipeline/back-pressure test sends a complete
//   frame in a single `write_all`, which exercises the
//   parse-buffer accumulation path only incidentally.
// - Pipelines that arrive in chunks while the client drains
//   responses between writes — exercises the outer read loop
//   returning to the kernel between batches.
// - HELLO mid-pipeline, where the inline handler must apply
//   `set_protocol` between commands so that the next reply in the
//   same batch is serialized in the new protocol.
// - The mid-pipeline output-buffer flush path on the happy path
//   (an active reader) — the disconnect path is covered by
//   `test_back_pressure_stalled_client_disconnected`.
// - Read-loop exit edge cases: empty connection, partial frame
//   followed by EOF, and `*0\r\n` (a zero-element array — a parse
//   error that advances the buffer rather than blocking).

#[test]
fn test_uring_fragmented_single_command_across_writes() {
    // The same RESP frame, split into 2-byte chunks with a yield
    // between each. The handler must accumulate partial bytes
    // across multiple `read()` calls and respond exactly once.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let payload: &[u8] = b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n";
        for chunk in payload.chunks(2) {
            let BufResult(result, _) = client.write_all(chunk.to_vec()).await;
            result.unwrap();
            // Long enough that the server's outstanding read()
            // typically completes before the next chunk lands.
            compio::time::sleep(Duration::from_millis(5)).await;
        }

        let expected = "$6\r\nvalue1\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(2)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "fragmented frame must be accumulated and produce one reply"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_pipeline_chunked_writes_with_intermediate_reads() {
    // Three commands arrive in three writes, with the client
    // reading the response after each write. Each iteration of
    // the server's outer read loop sees exactly one new command
    // — exercising the read → parse → execute → flush path
    // repeatedly on the same connection.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let cmds: [&[u8]; 3] = [
            b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n",
            b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n",
            b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n",
        ];
        let expected = ["$6\r\nvalue1\r\n", "$6\r\nvalue2\r\n", "$6\r\nvalue3\r\n"];

        for (cmd, want) in cmds.iter().zip(expected.iter()) {
            let BufResult(result, _) = client.write_all(cmd.to_vec()).await;
            result.unwrap();
            let data = uring_read_until(&mut client, want.len(), Duration::from_secs(2)).await;
            assert_eq!(
                std::str::from_utf8(&data).unwrap(),
                *want,
                "each command must produce its response before the next is sent"
            );
        }

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_hello_protocol_switch_mid_pipeline() {
    // HELLO is handled inline; `response_buf.set_protocol` must
    // take effect between commands within a single batch. We
    // pipeline `HELLO 2` followed by `HELLO 3`. The first reply
    // is a flat RESP2 array (`*14\r\n...`), the second is a
    // RESP3 map (`%7\r\n...`). Their wire format differs, so
    // observing both shapes back-to-back proves the inline
    // handler ran and applied the protocol change between them.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$5\r\nHELLO\r\n$1\r\n2\r\n\
                  *2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let data = uring_read_until(&mut client, 200, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();

        assert!(
            response.starts_with("*14\r\n"),
            "HELLO 2 must return flat RESP2 array, got: {response}"
        );
        // RESP2 reply is exactly 14 flat entries; the next
        // top-level element after them must be the RESP3 map.
        assert!(
            response.contains("\r\n%7\r\n"),
            "HELLO 3 must return RESP3 map after HELLO 2's array, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_mid_pipeline_flush_with_active_reader() {
    // Tiny output-buffer threshold so the server flushes after
    // every batch, paired with a generous stall timeout and a
    // client that drains continuously. This exercises the happy
    // path of the back-pressure flush — the disconnect path is
    // covered by `test_back_pressure_stalled_client_disconnected`.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data_and_limits(2, 1, Duration::from_secs(5)).await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(
                b"*2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key1\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key2\r\n\
                  *2\r\n$3\r\nGET\r\n$10\r\nbench:key3\r\n"
                    .to_vec(),
            )
            .await;
        result.unwrap();

        let expected = "$6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n\
                        $6\r\nvalue1\r\n$6\r\nvalue2\r\n$6\r\nvalue3\r\n";
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(5)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "mid-pipeline flushes must deliver all responses in order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_zero_array_command_returns_error_and_continues() {
    // `*0\r\n` is a syntactically complete but semantically empty
    // RESP array. The fast-path parser advances past it and
    // returns an error result; the connection must keep serving
    // subsequent commands rather than disconnecting or wedging.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(b"*0\r\n*1\r\n$4\r\nPING\r\n".to_vec())
            .await;
        result.unwrap();

        let data = uring_read_until(&mut client, 16, Duration::from_secs(2)).await;
        let response = std::str::from_utf8(&data).unwrap();
        assert!(
            response.starts_with("-ERR"),
            "empty array must produce an error reply, got: {response}"
        );
        assert!(
            response.contains("+PONG\r\n"),
            "subsequent PING must still succeed, got: {response}"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_empty_arguments_are_answered_without_more_input() {
    // Complete frames made mostly of empty arguments, each sent with nothing
    // behind it. The reply must not wait for the next command's bytes.
    brr_testutil::uring::start(async {
        for (frame, want) in [
            (
                &b"*1\r\n$0\r\n\r\n"[..],
                &b"-ERR unknown command ''\r\n"[..],
            ),
            (
                b"*5\r\n$4\r\nMGET\r\n$0\r\n\r\n$0\r\n\r\n$0\r\n\r\n$0\r\n\r\n",
                b"-ERR invalid key format: missing keyspace prefix\r\n",
            ),
        ] {
            let (state, _tmp) = make_state_with_data().await;
            let (mut client, server) = spawn_uring_handler(Arc::new(state)).await;

            let BufResult(result, _) = client.write_all(frame.to_vec()).await;
            result.unwrap();

            let data = uring_read_until(&mut client, want.len(), Duration::from_secs(2)).await;
            assert_eq!(
                data,
                want,
                "reply to {:?}",
                frame.escape_ascii().to_string()
            );

            client.shutdown().await.unwrap();
            server.await.unwrap();
        }
    });
}

#[test]
fn test_uring_immediate_eof_no_data() {
    // Client connects and half-closes immediately. The handler's
    // first `read()` returns 0 and the task must exit cleanly
    // (Ok), not surface a parse or timeout error.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        client.shutdown().await.unwrap();

        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not finish within 2s");
        result.expect("immediate EOF must return Ok, not an error");
    });
}

#[test]
fn test_uring_partial_frame_then_eof_is_ok() {
    // A partial RESP frame followed by EOF is graceful: the next
    // `read()` returns 0 and the handler returns Ok without
    // surfacing a parser error or a buffer-limit error.
    // `max_read_buffer_size` is left at the default (well above
    // the partial frame size) so we do not accidentally exercise
    // the buffer-limit path.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        // First half of `*1\r\n$4\r\nPING\r\n`. There is no
        // terminating `\r\n`, so the parser returns None and the
        // handler loops back to the kernel for more data.
        let BufResult(result, _) = client.write_all(b"*1\r\n$4\r\nPI".to_vec()).await;
        result.unwrap();
        client.shutdown().await.unwrap();

        let result = compio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("server did not finish within 2s");
        result.expect("partial-frame + EOF must return Ok");
    });
}

#[test]
fn test_uring_pipeline_chunked_across_concurrency_bound() {
    // `MAX_CONCURRENT_OPS_PER_CONNECTION = 16` caps the size of
    // each `join_all` chunk inside a single batch. With
    // max_pipeline_depth = 64 (default), a 32-PING pipeline parses
    // to one batch of 32 commands and chunks into [16, 16] for
    // execution. Each chunk has its own `results` Vec; the outer
    // `for` loop preserves order across chunks. Verify all 32
    // `+PONG` responses arrive in pipeline order — the
    // per-chunk results merge must work both within and across
    // the chunk boundary.
    brr_testutil::uring::start(async {
        let (state, _tmp) = make_state_with_data().await;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        const N: usize = 32;
        let payload = b"*1\r\n$4\r\nPING\r\n".repeat(N);
        let expected = "+PONG\r\n".repeat(N);

        let BufResult(result, _) = client.write_all(payload).await;
        result.unwrap();
        let data = uring_read_until(&mut client, expected.len(), Duration::from_secs(5)).await;
        assert_eq!(
            std::str::from_utf8(&data).unwrap(),
            expected,
            "pipeline crossing the MAX_CONCURRENT_OPS_PER_CONNECTION=16 \
             chunk boundary must preserve per-chunk and cross-chunk order"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

#[test]
fn test_uring_flush_vectored_iov_max_consolidation() {
    // When a single flush would exceed `IOV_MAX = 1024` iovecs
    // the handler consolidates segments into a single buffer
    // before `write_all`, defending against `EINVAL` from the
    // kernel. No other test reaches this path: every other
    // response either coalesces small payloads (≤
    // INLINE_PAYLOAD_THRESHOLD = 512 bytes) into the framing
    // buffer or pipelines too few commands to cross 1024
    // segments. Trigger consolidation with one MGET whose values
    // are above the inline threshold, so each becomes its own
    // zero-copy segment (~2 segments per bulk string × 600 keys
    // ≈ 1200 segments).
    brr_testutil::uring::start(async {
        const N_KEYS: usize = 600;
        const VALUE_LEN: usize = 600; // > INLINE_PAYLOAD_THRESHOLD (512)

        // All keys share a `{iov}` hash tag so MGET stays within
        // one slot. Storage keys are `{iov}:k0000` … wire keys
        // are `iov:{iov}:k0000` (server strips the keyspace prefix).
        let tmp = tempfile::tempdir().unwrap();
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..N_KEYS)
            .map(|i| {
                (
                    format!("{{iov}}:k{i:04}").into_bytes(),
                    vec![b'x'; VALUE_LEN],
                )
            })
            .collect();
        let state = Arc::new(make_scan_state(&tmp, "iov", entries).await);
        let (mut client, server) = spawn_uring_handler(state).await;

        let mut cmd = format!("*{}\r\n$4\r\nMGET\r\n", N_KEYS + 1).into_bytes();
        for i in 0..N_KEYS {
            let key = format!("iov:{{iov}}:k{i:04}");
            cmd.extend_from_slice(format!("${}\r\n{key}\r\n", key.len()).as_bytes());
        }
        let BufResult(result, _) = client.write_all(cmd).await;
        result.unwrap();

        // Response: `*N\r\n` + N × (`$VALUE_LEN\r\n` + payload + `\r\n`).
        let expected_total = format!("*{N_KEYS}\r\n").len()
            + N_KEYS * (format!("${VALUE_LEN}\r\n").len() + VALUE_LEN + 2);
        let data = uring_read_until(&mut client, expected_total, Duration::from_secs(30)).await;

        assert_eq!(data.len(), expected_total);
        let s = std::str::from_utf8(&data).unwrap();
        assert!(s.starts_with(&format!("*{N_KEYS}\r\n")));
        assert_eq!(
            s.matches("x".repeat(VALUE_LEN).as_str()).count(),
            N_KEYS,
            "expected {N_KEYS} full-length 'x' payloads"
        );

        client.shutdown().await.unwrap();
        server.await.unwrap();
    });
}

/// A response at or above `zerocopy_flush_threshold` is flushed through the
/// io_uring zero-copy send (`SEND_ZC`) path and must round-trip byte-for-byte.
///
/// Drives a real client↔handler loopback with the threshold set low (4 KiB) so
/// a single large-value GET crosses it and takes `flush_vectored_zerocopy`. A
/// non-repeating payload pattern means any truncation, reordering, or
/// partial-send tail-reassembly bug corrupts the asserted bytes.
#[test]
fn test_uring_flush_vectored_zerocopy_roundtrip() {
    brr_testutil::uring::start(async {
        const VALUE_LEN: usize = 64 * 1024; // well above the 4 KiB threshold
        let payload: Vec<u8> = (0..VALUE_LEN).map(|i| (i % 251) as u8).collect();

        let tmp = tempfile::tempdir().unwrap();
        let mut state = make_scan_state(&tmp, "zc", vec![(b"big".to_vec(), payload.clone())]).await;
        // Low threshold so this GET response goes through zero-copy send.
        state.zerocopy_flush_threshold = Some(4 * 1024);
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(b"*2\r\n$3\r\nGET\r\n$6\r\nzc:big\r\n".to_vec())
            .await;
        result.unwrap();
        // Half-close the write side: the handler reads EOF after replying and
        // closes, so reading to EOF captures the whole response and lets us
        // assert its exact length (catching an over-long flush, not just
        // truncation).
        client.shutdown().await.unwrap();

        // `$65536\r\n` + payload + `\r\n`.
        let header = format!("${VALUE_LEN}\r\n");
        let expected_total = header.len() + VALUE_LEN + 2;
        let data = uring_read_to_eof(&mut client, Duration::from_secs(30)).await;

        assert_eq!(
            data.len(),
            expected_total,
            "zero-copy flush wrong length (truncated or over-long)"
        );
        assert!(data.starts_with(header.as_bytes()));
        assert_eq!(
            &data[header.len()..header.len() + VALUE_LEN],
            &payload[..],
            "zero-copy payload corrupted or reordered"
        );
        assert_eq!(&data[data.len() - 2..], b"\r\n");

        server.await.unwrap();
    });
}

/// With zero-copy disabled (`zerocopy_flush_threshold == None`), the same large
/// response is flushed through the ordinary `write_vectored_all` path and must
/// still round-trip byte-for-byte. Guards the disable toggle.
#[test]
fn test_uring_flush_vectored_zerocopy_disabled_roundtrip() {
    brr_testutil::uring::start(async {
        const VALUE_LEN: usize = 64 * 1024;
        let payload: Vec<u8> = (0..VALUE_LEN).map(|i| (i % 251) as u8).collect();

        let tmp = tempfile::tempdir().unwrap();
        let mut state = make_scan_state(&tmp, "zc", vec![(b"big".to_vec(), payload.clone())]).await;
        // Disabled: even this large response stays on the ordinary write path.
        state.zerocopy_flush_threshold = None;
        let state = Arc::new(state);
        let (mut client, server) = spawn_uring_handler(state).await;

        let BufResult(result, _) = client
            .write_all(b"*2\r\n$3\r\nGET\r\n$6\r\nzc:big\r\n".to_vec())
            .await;
        result.unwrap();
        // Half-close so reading to EOF asserts the exact response length.
        client.shutdown().await.unwrap();

        let header = format!("${VALUE_LEN}\r\n");
        let expected_total = header.len() + VALUE_LEN + 2;
        let data = uring_read_to_eof(&mut client, Duration::from_secs(30)).await;

        assert_eq!(
            data.len(),
            expected_total,
            "ordinary flush wrong length (truncated or over-long)"
        );
        assert!(data.starts_with(header.as_bytes()));
        assert_eq!(
            &data[header.len()..header.len() + VALUE_LEN],
            &payload[..],
            "ordinary-path payload corrupted with zero-copy disabled"
        );

        server.await.unwrap();
    });
}

// ---- SCAN tests ----

/// Helper: create SST file and return a VersionedFileSet pointing at it.
fn make_versioned_fileset_with_version(
    tmp: &tempfile::TempDir,
    keyspace: &str,
    version: &str,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> brr_storage::manifest::VersionedFileSet {
    use sha2::Digest;

    let sst_path = tmp.path().join(format!("{keyspace}-{version}.sst"));
    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();
    let content = std::fs::read(&sst).unwrap();
    let checksum = brr_storage::Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let abs = std::fs::canonicalize(&sst).unwrap();
    let url = format!("file://{}", abs.display());
    let fi = brr_storage::FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    brr_storage::manifest::VersionedFileSet::single_group(version.to_string(), vec![fi])
}

fn make_versioned_fileset(
    tmp: &tempfile::TempDir,
    keyspace: &str,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> brr_storage::manifest::VersionedFileSet {
    make_versioned_fileset_with_version(tmp, keyspace, "v1", entries)
}

/// Helper: create a ServerState with a keyspace populated with test keys.
async fn make_scan_state(
    tmp: &tempfile::TempDir,
    keyspace: &str,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> ServerState {
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    let fileset = make_versioned_fileset(tmp, keyspace, entries);
    let store = coordinator.create_ready_store(keyspace.to_string());
    store
        .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
        .await
        .unwrap();

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    }
}

#[tokio::test]
async fn test_scan_basic_all_keys() {
    let tmp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..5)
        .map(|i| (format!("key{i:03}").into_bytes(), b"val".to_vec()))
        .collect();
    let state = make_scan_state(&tmp, "myns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"myns:*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    assert_eq!(arr.len(), 2);
    let cursor = bulk_string(&arr[0]);
    assert_eq!(cursor, "0", "all keys should fit, cursor should be 0");

    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 5);
    // Keys should have keyspace prefix
    assert_eq!(bulk_string(&keys[0]), "myns:key000");
    assert_eq!(bulk_string(&keys[4]), "myns:key004");
}

#[tokio::test]
async fn test_scan_cursor_pagination() {
    let tmp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..10)
        .map(|i| (format!("key{i:03}").into_bytes(), b"val".to_vec()))
        .collect();
    let state = make_scan_state(&tmp, "ns", entries).await;

    // First page: get 3 keys
    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(3),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor1 = bulk_string(&arr[0]);
    let keys1 = as_array(&arr[1]);
    assert_eq!(keys1.len(), 3);
    assert_ne!(cursor1, "0", "should have more keys");
    assert_eq!(bulk_string(&keys1[0]), "ns:key000");

    // Second page: use returned cursor
    let resp = run(
        &state,
        Command::Scan {
            cursor: cursor1.as_bytes(),
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(3),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor2 = bulk_string(&arr[0]);
    let keys2 = as_array(&arr[1]);
    assert_eq!(keys2.len(), 3);

    // Continue until exhausted
    let mut all_keys: Vec<String> = keys1.iter().map(bulk_string).collect();
    all_keys.extend(keys2.iter().map(bulk_string));

    let mut cursor = cursor2;
    let mut pages = 0;
    while cursor != "0" {
        pages += 1;
        assert!(
            pages <= 16,
            "scan pagination should converge even with coarse resume cursors"
        );
        let resp = run(
            &state,
            Command::Scan {
                cursor: cursor.as_bytes(),
                match_pattern: Some(&b"ns:*"[..]),
                count: Some(3),
            },
        )
        .await;
        let arr = as_array(&resp);
        cursor = bulk_string(&arr[0]);
        let keys = as_array(&arr[1]);
        all_keys.extend(keys.iter().map(bulk_string));
    }

    assert!(
        all_keys.len() >= 10,
        "coarse cursors may duplicate entries but must not skip keys"
    );
    let mut sorted = all_keys.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 10, "all keys should be unique");
}

#[tokio::test]
async fn test_scan_with_glob_pattern() {
    let tmp = tempfile::tempdir().unwrap();
    let entries = vec![
        (b"admin_alice".to_vec(), b"v".to_vec()),
        (b"admin_bob".to_vec(), b"v".to_vec()),
        (b"user_charlie".to_vec(), b"v".to_vec()),
        (b"user_dave".to_vec(), b"v".to_vec()),
    ];
    let state = make_scan_state(&tmp, "myns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"myns:admin*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 2);
    assert_eq!(bulk_string(&keys[0]), "myns:admin_alice");
    assert_eq!(bulk_string(&keys[1]), "myns:admin_bob");
}

#[tokio::test]
async fn test_scan_large_keyspace_glob_pagination_converges() {
    let tmp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..50_000)
        .map(|i| (format!("key{i:05}").into_bytes(), b"v".to_vec()))
        .collect();
    let state = make_scan_state(&tmp, "myns", entries).await;

    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    let mut total = 0usize;
    let mut unique = std::collections::HashSet::new();
    loop {
        pages += 1;
        assert!(
            pages <= 32,
            "large matched SCAN should converge in a bounded number of pages"
        );

        let resp = run(
            &state,
            Command::Scan {
                cursor: cursor.as_bytes(),
                match_pattern: Some(&b"myns:*"[..]),
                count: Some(10_000),
            },
        )
        .await;

        let arr = as_array(&resp);
        cursor = bulk_string(&arr[0]);
        let keys = as_array(&arr[1]);
        total += keys.len();
        unique.extend(keys.iter().map(bulk_string));
        if cursor == "0" {
            break;
        }
    }

    assert_eq!(
        unique.len(),
        50_000,
        "matched SCAN must eventually visit every key"
    );
    assert!(
        total >= 50_000,
        "coarse cursors may duplicate keys but must not skip any"
    );
}

#[tokio::test]
async fn test_scan_unknown_keyspace_is_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_scan_state(&tmp, "myns", vec![(b"k".to_vec(), b"v".to_vec())]).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"unknown:*"[..]),
            count: None,
        },
    )
    .await;

    let arr = as_array(&resp);
    assert_eq!(bulk_string(&arr[0]), "0");
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 0);
}

#[tokio::test]
async fn test_scan_all_keyspaces() {
    let tmp = tempfile::tempdir().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    // Create two keyspaces with distinct keys
    for (ns, keys) in [("alpha", vec!["a1", "a2"]), ("beta", vec!["b1", "b2"])] {
        let entries: Vec<_> = keys
            .iter()
            .map(|k| (k.as_bytes().to_vec(), b"v".to_vec()))
            .collect();
        let fileset = make_versioned_fileset(&tmp, ns, entries);
        let store = coordinator.create_ready_store(ns.to_string());
        store
            .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .unwrap();
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    // SCAN 0 with no MATCH should return all keys from all keyspaces
    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: None,
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor = bulk_string(&arr[0]);
    assert_eq!(cursor, "0", "all keys should fit in one page");
    let keys: Vec<String> = as_array(&arr[1]).iter().map(bulk_string).collect();
    assert_eq!(keys.len(), 4);
    // Keyspaces are sorted alphabetically, so alpha keys come first
    assert_eq!(keys[0], "alpha:a1");
    assert_eq!(keys[1], "alpha:a2");
    assert_eq!(keys[2], "beta:b1");
    assert_eq!(keys[3], "beta:b2");
}

#[tokio::test]
async fn test_scan_all_keyspaces_pagination() {
    let tmp = tempfile::tempdir().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    // 3 keys in alpha, 3 keys in beta
    for (ns, keys) in [
        ("alpha", vec!["a1", "a2", "a3"]),
        ("beta", vec!["b1", "b2", "b3"]),
    ] {
        let entries: Vec<_> = keys
            .iter()
            .map(|k| (k.as_bytes().to_vec(), b"v".to_vec()))
            .collect();
        let fileset = make_versioned_fileset(&tmp, ns, entries);
        let store = coordinator.create_ready_store(ns.to_string());
        store
            .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .unwrap();
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    // Paginate with count=2, should span across keyspaces
    let mut all_keys: Vec<String> = Vec::new();
    let mut cursor = "0".to_string();
    loop {
        let resp = run(
            &state,
            Command::Scan {
                cursor: cursor.as_bytes(),
                match_pattern: None,
                count: Some(2),
            },
        )
        .await;
        let arr = as_array(&resp);
        cursor = bulk_string(&arr[0]);
        let keys = as_array(&arr[1]);
        all_keys.extend(keys.iter().map(bulk_string));
        if cursor == "0" {
            break;
        }
    }

    assert_eq!(all_keys.len(), 6, "should find all 6 keys across keyspaces");
    let mut sorted = all_keys.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(sorted.len(), 6, "all keys should be unique");
    // Verify both keyspaces are represented
    assert!(all_keys.iter().any(|k| k.starts_with("alpha:")));
    assert!(all_keys.iter().any(|k| k.starts_with("beta:")));
}

#[tokio::test]
async fn test_scan_no_keyspaces() {
    let tmp = tempfile::tempdir().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    // SCAN with no keyspaces should return empty
    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: None,
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor = bulk_string(&arr[0]);
    assert_eq!(cursor, "0");
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 0);
}

#[tokio::test]
async fn test_scan_invalid_cursor() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_scan_state(&tmp, "ns", vec![(b"k".to_vec(), b"v".to_vec())]).await;

    // "not-hex" is not valid hex
    let resp = run(
        &state,
        Command::Scan {
            cursor: b"not-hex",
            match_pattern: Some(&b"ns:*"[..]),
            count: None,
        },
    )
    .await;

    let err = as_error(&resp);
    assert!(err.contains("invalid cursor"));
}

#[tokio::test]
async fn test_scan_cursor_rejected_for_other_keyspace() {
    let tmp = tempfile::tempdir().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    for (ns, keys) in [("alpha", vec!["a1", "a2"]), ("beta", vec!["b1", "b2"])] {
        let entries: Vec<_> = keys
            .iter()
            .map(|k| (k.as_bytes().to_vec(), b"v".to_vec()))
            .collect();
        let fileset = make_versioned_fileset(&tmp, ns, entries);
        let store = coordinator.create_ready_store(ns.to_string());
        store
            .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .unwrap();
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    let first = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"alpha:*"[..]),
            count: Some(1),
        },
    )
    .await;
    let first_arr = as_array(&first);
    let alpha_cursor = bulk_string(&first_arr[0]);
    assert_ne!(alpha_cursor, "0");

    let resp = run(
        &state,
        Command::Scan {
            cursor: alpha_cursor.as_bytes(),
            match_pattern: Some(&b"beta:*"[..]),
            count: Some(1),
        },
    )
    .await;

    let err = as_error(&resp);
    assert!(err.contains("invalid cursor"));
}

#[tokio::test]
async fn test_scan_version_mismatch_restarts_keyspace() {
    let tmp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..3)
        .map(|i| (format!("key{i:03}").into_bytes(), b"v".to_vec()))
        .collect();
    let state = make_scan_state(&tmp, "ns", entries).await;

    let first = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(1),
        },
    )
    .await;
    let first_arr = as_array(&first);
    let stale_cursor = bulk_string(&first_arr[0]);
    assert_eq!(bulk_string(&as_array(&first_arr[1])[0]), "ns:key000");

    let store = state.coordinator.get_store("ns").unwrap();
    let fileset_v2 = make_versioned_fileset_with_version(
        &tmp,
        "ns",
        "v2",
        vec![
            (b"key100".to_vec(), b"v".to_vec()),
            (b"key101".to_vec(), b"v".to_vec()),
        ],
    );
    store
        .update(
            &fileset_v2,
            brr_storage::keyspace_store::DownloadMode::Startup,
        )
        .await
        .unwrap();

    let second = run(
        &state,
        Command::Scan {
            cursor: stale_cursor.as_bytes(),
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(2),
        },
    )
    .await;
    let second_arr = as_array(&second);
    let keys: Vec<String> = as_array(&second_arr[1]).iter().map(bulk_string).collect();
    assert_eq!(keys, vec!["ns:key100".to_string(), "ns:key101".to_string()]);
}

#[tokio::test]
async fn test_scan_all_keyspaces_cursor_advances_past_removed_keyspace() {
    struct RemovedKeyspaceStore;
    struct RemovedKeyspaceScanner;

    impl KeyspaceScanner for RemovedKeyspaceScanner {
        fn scan_state(&self) -> brr_storage::access::KeyspaceScanState {
            brr_storage::access::KeyspaceScanState {
                keyspace_identifier: brr_storage::KeyspaceIdentifier::new(2),
                snapshot_identifier: brr_storage::SnapshotIdentifier::initial(),
            }
        }

        async fn scan_positioned(
            &self,
            cursor: brr_storage::KeyspaceScanCursor,
            _limit: usize,
        ) -> Result<brr_storage::PositionedKeyspaceScanResult, brr_storage::access::AccessError>
        {
            assert_eq!(cursor, brr_storage::KeyspaceScanCursor::START);
            Ok(brr_storage::PositionedKeyspaceScanResult {
                keys: vec![b"b1".to_vec(), b"b2".to_vec()],
                next: None,
            })
        }
    }

    impl KeyspaceAccess for RemovedKeyspaceStore {
        type Scanner<'a> = RemovedKeyspaceScanner;

        async fn get(
            &self,
            _keyspace: &str,
            _slot: u16,
            _key: &[u8],
        ) -> Result<Option<bytes::Bytes>, brr_storage::access::AccessError> {
            Ok(None)
        }

        async fn multi_get(
            &self,
            _keyspace: &str,
            _slot: u16,
            keys: &[&[u8]],
            _max_batch_size: usize,
        ) -> Result<Vec<Option<bytes::Bytes>>, brr_storage::access::AccessError> {
            Ok(vec![None; keys.len()])
        }

        async fn exists(
            &self,
            _keyspace: &str,
            _slot: u16,
            _keys: &[&[u8]],
            _max_batch_size: usize,
        ) -> Result<i64, brr_storage::access::AccessError> {
            Ok(0)
        }

        fn scan(&self, keyspace: &str) -> Option<Self::Scanner<'_>> {
            assert_eq!(keyspace, "beta");
            Some(RemovedKeyspaceScanner)
        }

        fn scan_entries_by_id(
            &self,
        ) -> Vec<(
            brr_storage::KeyspaceIdentifier,
            String,
            brr_storage::access::KeyspaceScanState,
        )> {
            vec![(
                brr_storage::KeyspaceIdentifier::new(2),
                "beta".to_string(),
                brr_storage::access::KeyspaceScanState {
                    keyspace_identifier: brr_storage::KeyspaceIdentifier::new(2),
                    snapshot_identifier: brr_storage::SnapshotIdentifier::initial(),
                },
            )]
        }
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let coordinator_tmp = tempfile::tempdir().unwrap();
    let state = ServerState {
        coordinator: Arc::new(no_poll_coordinator(coordinator_tmp.path())),
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    let stale_cursor = scan::ScanCursor {
        keyspace_id: 1,
        version: 0,
        keyspace_cursor: brr_storage::KeyspaceScanCursor::START,
    }
    .encode();

    let topology = state.topology_manager.current();
    let second = commands::execute_single(
        &state,
        &topology,
        &Command::Scan {
            cursor: &stale_cursor,
            match_pattern: None,
            count: Some(10),
        },
        &RemovedKeyspaceStore,
    )
    .await;
    let second_arr = as_array(&second);
    let keys: Vec<String> = as_array(&second_arr[1]).iter().map(bulk_string).collect();
    assert_eq!(bulk_string(&second_arr[0]), "0");
    assert_eq!(keys, vec!["beta:b1".to_string(), "beta:b2".to_string()]);
}

/// An MGET over keys of several keyspaces looks the keyspaces up
/// concurrently. Each lookup in this store waits until every keyspace's
/// lookup has started, so a sequential MGET never finishes.
#[tokio::test]
async fn test_mget_looks_up_keyspaces_concurrently() {
    struct BarrierStore(tokio::sync::Barrier);
    struct NoScanner;

    impl KeyspaceScanner for NoScanner {
        fn scan_state(&self) -> brr_storage::access::KeyspaceScanState {
            unreachable!()
        }

        async fn scan_positioned(
            &self,
            _cursor: brr_storage::KeyspaceScanCursor,
            _limit: usize,
        ) -> Result<brr_storage::PositionedKeyspaceScanResult, brr_storage::access::AccessError>
        {
            unreachable!()
        }
    }

    impl KeyspaceAccess for BarrierStore {
        type Scanner<'a> = NoScanner;

        async fn get(
            &self,
            _keyspace: &str,
            _slot: u16,
            _key: &[u8],
        ) -> Result<Option<bytes::Bytes>, brr_storage::access::AccessError> {
            unreachable!()
        }

        async fn multi_get(
            &self,
            keyspace: &str,
            _slot: u16,
            keys: &[&[u8]],
            _max_batch_size: usize,
        ) -> Result<Vec<Option<bytes::Bytes>>, brr_storage::access::AccessError> {
            self.0.wait().await;
            Ok(keys
                .iter()
                .map(|key| {
                    let value = format!("{keyspace}={}", String::from_utf8_lossy(key));
                    Some(bytes::Bytes::from(value))
                })
                .collect())
        }

        async fn exists(
            &self,
            _keyspace: &str,
            _slot: u16,
            _keys: &[&[u8]],
            _max_batch_size: usize,
        ) -> Result<i64, brr_storage::access::AccessError> {
            unreachable!()
        }

        fn scan(&self, _keyspace: &str) -> Option<Self::Scanner<'_>> {
            None
        }

        fn scan_entries_by_id(
            &self,
        ) -> Vec<(
            brr_storage::KeyspaceIdentifier,
            String,
            brr_storage::access::KeyspaceScanState,
        )> {
            vec![]
        }
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let coordinator_tmp = tempfile::tempdir().unwrap();
    let state = ServerState {
        coordinator: Arc::new(no_poll_coordinator(coordinator_tmp.path())),
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };
    let topology = state.topology_manager.current();
    let store = BarrierStore(tokio::sync::Barrier::new(3));
    let keys: [&[u8]; 4] = [b"a:{u1}", b"b:{u1}", b"a:{u1}x", b"c:{u1}"];

    let reply = tokio::time::timeout(
        Duration::from_secs(5),
        commands::execute_single(
            &state,
            &topology,
            &Command::MGet {
                keys: keys.to_vec(),
            },
            &store,
        ),
    )
    .await
    .expect("MGET waited for one keyspace before it looked up the next");

    let values: Vec<String> = as_array(&reply).iter().map(bulk_string).collect();
    assert_eq!(values, vec!["a={u1}", "b={u1}", "a={u1}x", "c={u1}"]);
}

#[tokio::test]
async fn test_scan_empty_keyspace() {
    let tmp = tempfile::tempdir().unwrap();
    // Create keyspace with no data
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));
    coordinator.create_ready_store("empty".to_string());
    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    };

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"empty:*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor = bulk_string(&arr[0]);
    assert_eq!(cursor, "0", "empty keyspace should return cursor 0");
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 0);
}

/// Under Valkey semantics, a pattern with no glob chars and no `:` can only
/// match a key whose full byte string is exactly that pattern. Every brr
/// key is `keyspace:raw_key`, so a colon-less literal pattern can never
/// match — this used to be the "scan the whole `myns` keyspace" shortcut.
#[tokio::test]
async fn test_scan_no_colon_literal_matches_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let entries = vec![
        (b"a".to_vec(), b"v".to_vec()),
        (b"b".to_vec(), b"v".to_vec()),
    ];
    let state = make_scan_state(&tmp, "myns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"myns"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    assert_eq!(bulk_string(&arr[0]), "0");
    assert!(as_array(&arr[1]).is_empty());
}

#[tokio::test]
async fn test_scan_count_above_max_rejected() {
    let tmp = tempfile::tempdir().unwrap();
    let entries: Vec<_> = (0..16)
        .map(|i| (format!("key{i:05}").into_bytes(), b"v".to_vec()))
        .collect();
    let state = make_scan_state(&tmp, "ns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(100_001),
        },
    )
    .await;

    let err = as_error(&resp);
    assert!(err.contains("COUNT exceeds maximum 100000"));
}

#[tokio::test]
async fn test_scan_glob_question_mark() {
    let tmp = tempfile::tempdir().unwrap();
    let entries = vec![
        (b"a1".to_vec(), b"v".to_vec()),
        (b"a2".to_vec(), b"v".to_vec()),
        (b"a12".to_vec(), b"v".to_vec()),
        (b"b1".to_vec(), b"v".to_vec()),
    ];
    let state = make_scan_state(&tmp, "ns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:a?"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 2);
    assert_eq!(bulk_string(&keys[0]), "ns:a1");
    assert_eq!(bulk_string(&keys[1]), "ns:a2");
}

#[tokio::test]
async fn test_scan_glob_character_class() {
    let tmp = tempfile::tempdir().unwrap();
    let entries = vec![
        (b"cat".to_vec(), b"v".to_vec()),
        (b"cot".to_vec(), b"v".to_vec()),
        (b"cut".to_vec(), b"v".to_vec()),
        (b"cbt".to_vec(), b"v".to_vec()),
    ];
    let state = make_scan_state(&tmp, "ns", entries).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:c[ao]t"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let keys = as_array(&arr[1]);
    assert_eq!(keys.len(), 2);
    assert_eq!(bulk_string(&keys[0]), "ns:cat");
    assert_eq!(bulk_string(&keys[1]), "ns:cot");
}

/// Build a `ServerState` populated with several keyspaces, each sharing
/// the same prefix, so a SCAN MATCH on a keyspace-glob can be exercised.
async fn make_multi_keyspace_scan_state(
    tmp: &tempfile::TempDir,
    keyspaces: &[(&str, Vec<(&str, &str)>)],
) -> ServerState {
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    for (ns, kv) in keyspaces {
        let entries: Vec<_> = kv
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect();
        let fileset = make_versioned_fileset(tmp, ns, entries);
        let store = coordinator.create_ready_store((*ns).to_string());
        store
            .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .unwrap();
    }

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(crate::server_phase::PhaseCell::new(ServerPhase::Serving)),
    }
}

/// `MATCH user_stats*` (no colon, wildcard in the keyspace position)
/// must visit every keyspace whose name has that prefix — previously this
/// errored with "keyspace 'user_stats*' not found".
#[tokio::test]
async fn test_scan_keyspace_prefix_glob() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(
        &tmp,
        &[
            ("user_stats", vec![("a", "v"), ("b", "v")]),
            ("user_stats_by_region", vec![("c", "v"), ("d", "v")]),
            ("other", vec![("z", "v")]),
        ],
    )
    .await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"user_stats*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let cursor = bulk_string(&arr[0]);
    assert_eq!(cursor, "0", "all keys should fit in one page");
    let keys: Vec<String> = as_array(&arr[1]).iter().map(bulk_string).collect();
    assert_eq!(
        keys,
        vec![
            "user_stats:a".to_string(),
            "user_stats:b".to_string(),
            "user_stats_by_region:c".to_string(),
            "user_stats_by_region:d".to_string(),
        ],
        "keyspace glob should match every keyspace with the prefix and skip 'other'"
    );
}

/// `MATCH <keyspace_glob>:<key_glob>` filters first by keyspace name, then
/// by raw key.
#[tokio::test]
async fn test_scan_keyspace_glob_with_key_filter() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(
        &tmp,
        &[
            (
                "user_stats",
                vec![("foo1", "v"), ("foo2", "v"), ("bar", "v")],
            ),
            ("user_stats_by_region", vec![("foo3", "v"), ("baz", "v")]),
            ("unrelated", vec![("foo_other", "v")]),
        ],
    )
    .await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"user_*:foo*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let keys: Vec<String> = as_array(&arr[1]).iter().map(bulk_string).collect();
    assert_eq!(
        keys,
        vec![
            "user_stats:foo1".to_string(),
            "user_stats:foo2".to_string(),
            "user_stats_by_region:foo3".to_string(),
        ],
    );
}

/// A pattern that prunes to no candidate keyspace returns an empty page
/// with cursor `0`, the same shape unloaded literal keyspaces get.
#[tokio::test]
async fn test_scan_keyspace_glob_no_matches() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(&tmp, &[("user_stats", vec![("a", "v")])]).await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"missing*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    assert_eq!(bulk_string(&arr[0]), "0");
    assert!(as_array(&arr[1]).is_empty());
}

/// Paginating across a keyspace glob must hand back a cursor that resumes
/// in the right place across the matched keyspaces.
#[tokio::test]
async fn test_scan_keyspace_glob_pagination() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(
        &tmp,
        &[
            ("user_stats", vec![("a1", "v"), ("a2", "v"), ("a3", "v")]),
            (
                "user_stats_by_region",
                vec![("b1", "v"), ("b2", "v"), ("b3", "v")],
            ),
            ("skip_me", vec![("z1", "v"), ("z2", "v")]),
        ],
    )
    .await;

    let mut all_keys: Vec<String> = Vec::new();
    let mut cursor = "0".to_string();
    let mut pages = 0usize;
    loop {
        pages += 1;
        assert!(pages <= 16, "pagination should converge");

        let resp = run(
            &state,
            Command::Scan {
                cursor: cursor.as_bytes(),
                match_pattern: Some(&b"user_*"[..]),
                count: Some(2),
            },
        )
        .await;
        let arr = as_array(&resp);
        cursor = bulk_string(&arr[0]);
        let keys = as_array(&arr[1]);
        all_keys.extend(keys.iter().map(bulk_string));
        if cursor == "0" {
            break;
        }
    }

    let mut sorted = all_keys.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        sorted,
        vec![
            "user_stats:a1".to_string(),
            "user_stats:a2".to_string(),
            "user_stats:a3".to_string(),
            "user_stats_by_region:b1".to_string(),
            "user_stats_by_region:b2".to_string(),
            "user_stats_by_region:b3".to_string(),
        ],
        "pagination must visit every key in the matched keyspaces and none from skip_me"
    );
}

/// Pattern `*foo` matches any key whose full `keyspace:raw_key` byte string
/// ends in `foo`. In particular, it must find a key when only the raw key
/// ends in `foo` (the keyspace name does not), and it must NOT return keys
/// from a keyspace whose name ends in `foo` if the full key doesn't.
#[tokio::test]
async fn test_scan_pattern_matches_full_key_not_keyspace_only() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(
        &tmp,
        &[
            // raw key ends in "foo" — its full key "simple:hellofoo" ends
            // in "foo" too, so it should match `*foo`.
            ("simple", vec![("hellofoo", "v"), ("bar", "v")]),
            // keyspace name ends in "foo" but neither raw key does. None of
            // these full keys end in "foo", so none should match `*foo`.
            ("barfoo", vec![("baz", "v"), ("qux", "v")]),
        ],
    )
    .await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"*foo"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    assert_eq!(bulk_string(&arr[0]), "0");
    let keys: Vec<String> = as_array(&arr[1]).iter().map(bulk_string).collect();
    assert_eq!(
        keys,
        vec!["simple:hellofoo".to_string()],
        "MATCH *foo must verify against the full key, not just the keyspace name"
    );
}

/// Pattern `*foo*` matches keys whose full name contains `foo`. The raw key
/// can be the only thing in the full key with `foo` — the keyspace name
/// alone should not gate iteration.
#[tokio::test]
async fn test_scan_pattern_substring_across_keyspaces() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(
        &tmp,
        &[
            // raw keys have "foo" → match
            ("alpha", vec![("foo_bar", "v"), ("baz", "v")]),
            // keyspace name has "foo" → every key matches (the prefix
            // alone makes the full key contain `foo`).
            ("foo_users", vec![("a", "v"), ("b", "v")]),
            // neither keyspace nor raw key has "foo" → no matches
            ("beta", vec![("baz", "v")]),
        ],
    )
    .await;

    let resp = run(
        &state,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"*foo*"[..]),
            count: Some(100),
        },
    )
    .await;

    let arr = as_array(&resp);
    let mut keys: Vec<String> = as_array(&arr[1]).iter().map(bulk_string).collect();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "alpha:foo_bar".to_string(),
            "foo_users:a".to_string(),
            "foo_users:b".to_string(),
        ],
    );
}

/// A keyspace pattern containing non-UTF-8 bytes cannot match any active
/// keyspace (names are always UTF-8). It must surface as an empty page, not
/// a wire-level error — consistent with how unknown keyspaces are handled.
#[tokio::test]
async fn test_scan_keyspace_non_utf8_is_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let state = make_multi_keyspace_scan_state(&tmp, &[("user_stats", vec![("a", "v")])]).await;

    for pattern in [&[0xffu8, 0xfe][..], &[0xff, 0xfe, b':', b'*'][..]] {
        let resp = run(
            &state,
            Command::Scan {
                cursor: b"0",
                match_pattern: Some(pattern),
                count: Some(100),
            },
        )
        .await;
        let arr = as_array(&resp);
        assert_eq!(bulk_string(&arr[0]), "0", "pattern {pattern:?}");
        assert!(as_array(&arr[1]).is_empty(), "pattern {pattern:?}");
    }
}
