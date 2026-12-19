use super::{AdvertisedClusterView, AdvertisedNodeState};
use crate::config::DEFAULT_NUM_SLOT_GROUPS;
use crate::server_phase::ServerPhase;
use crate::topology::{Node, NodeHealth, Shard, Topology};

fn node(id: &str, health: NodeHealth) -> Node {
    Node {
        id: id.to_string(),
        host: id.to_string(),
        port: 6379,
        health,
        ip: None,
        hostname: None,
    }
}

#[test]
fn serving_view_matches_topology_routing() {
    let topology = Topology::new(
        vec![
            Shard {
                id: 0,
                slots: vec![(0, 8191)],
                primary: node("primary-0", NodeHealth::Online),
                replicas: vec![node("replica-0", NodeHealth::Online)],
            },
            Shard {
                id: 1,
                slots: vec![(8192, 16383)],
                primary: node("primary-1", NodeHealth::Failed),
                replicas: vec![node("replica-1", NodeHealth::Online)],
            },
        ],
        DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap();

    let view = AdvertisedClusterView::new(&topology, ServerPhase::Serving, None);
    let shards: Vec<_> = view.shards().collect();

    assert_eq!(shards[0].routing_target().unwrap().node.id, "primary-0");
    assert!(shards[1].routing_target().is_none());
    assert_eq!(shards[0].primary().state, AdvertisedNodeState::Online);
    assert_eq!(shards[1].primary().state, AdvertisedNodeState::Failed);

    let summary = view.cluster_info_summary();
    assert_eq!(summary.slots_ok, 8192);
    assert_eq!(summary.slots_fail, 8192);
    assert_eq!(summary.cluster_size, 1);
}

fn single_shard(primary: Node, replicas: Vec<Node>) -> Topology {
    Topology::new(
        vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary,
            replicas,
        }],
        DEFAULT_NUM_SLOT_GROUPS,
    )
    .unwrap()
}

#[test]
fn shutdown_view_withdraws_local_replica_from_propagating() {
    let topology = single_shard(
        node("replacement", NodeHealth::Online),
        vec![node("local", NodeHealth::Online)],
    );

    for (phase, local_state) in [
        (ServerPhase::Serving, AdvertisedNodeState::Online),
        (ServerPhase::Propagating, AdvertisedNodeState::Failed),
        (ServerPhase::Draining, AdvertisedNodeState::Failed),
    ] {
        let view = AdvertisedClusterView::new(&topology, phase, Some("local"));
        let shard = view.shards().next().unwrap();

        assert_eq!(shard.routing_target().unwrap().node.id, "replacement");
        assert_eq!(shard.primary().state, AdvertisedNodeState::Online);
        let replicas: Vec<_> = shard.replicas().collect();
        assert_eq!(replicas[0].node.id, "local");
        assert_eq!(replicas[0].state, local_state, "{phase:?}");
    }
}

#[test]
fn shutdown_view_hands_local_primary_to_first_online_peer() {
    let topology = single_shard(
        node("local", NodeHealth::Online),
        vec![
            node("failed", NodeHealth::Failed),
            node("successor", NodeHealth::Online),
            node("other", NodeHealth::Online),
        ],
    );

    for phase in [ServerPhase::Propagating, ServerPhase::Draining] {
        let view = AdvertisedClusterView::new(&topology, phase, Some("local"));
        let shard = view.shards().next().unwrap();

        assert_eq!(shard.routing_target().unwrap().node.id, "successor");
        assert_eq!(shard.primary().node.id, "successor");
        let replicas: Vec<_> = shard
            .replicas()
            .map(|replica| (replica.node.id.as_str(), replica.state))
            .collect();
        assert_eq!(
            replicas,
            [
                ("local", AdvertisedNodeState::Failed),
                ("failed", AdvertisedNodeState::Failed),
                ("other", AdvertisedNodeState::Online),
            ],
            "{phase:?}"
        );
        assert_eq!(view.cluster_info_summary().slots_ok, 16384);
    }
}

#[test]
fn last_online_copy_stays_advertised_until_draining() {
    let topology = single_shard(
        node("local", NodeHealth::Online),
        vec![node("failed", NodeHealth::Failed)],
    );

    let propagating =
        AdvertisedClusterView::new(&topology, ServerPhase::Propagating, Some("local"));
    let shard = propagating.shards().next().unwrap();
    assert_eq!(shard.routing_target().unwrap().node.id, "local");

    let draining = AdvertisedClusterView::new(&topology, ServerPhase::Draining, Some("local"));
    let shard = draining.shards().next().unwrap();
    assert!(shard.routing_target().is_none());
    assert_eq!(shard.primary().node.id, "local");
    assert_eq!(shard.primary().state, AdvertisedNodeState::Failed);
}
