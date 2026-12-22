//! CLUSTER command response builders.

use brr_protocol::RespValue;
use bytes::Bytes;

use super::cluster_view::{AdvertisedClusterView, AdvertisedNode, AdvertisedNodeState};

/// A bulk string backed by `&'static` bytes — no per-call heap allocation.
///
/// CLUSTER responses repeat the same constant field labels (`id`, `endpoint`,
/// `role`, …) for every node on every call. Building them from static data
/// avoids the `Vec` allocation that `b"..".to_vec()` would incur each time.
#[inline]
fn label(bytes: &'static [u8]) -> RespValue {
    RespValue::bulk(Bytes::from_static(bytes))
}

/// One node entry of a `CLUSTER SLOTS` slot range, in Valkey's shape:
/// `[endpoint, port, id, metadata]`. The metadata is always present, possibly
/// empty, and carries whichever of `ip` and `hostname` is not the advertised
/// endpoint. It is a map, as Valkey sends it (a flat array on RESP2).
fn cluster_node_array(node: AdvertisedNode<'_>) -> RespValue {
    let metadata = node
        .node
        .endpoint_metadata()
        .map(|(key, value)| (label(key.as_bytes()), RespValue::bulk(value.into_bytes())))
        .collect();
    RespValue::array(vec![
        RespValue::bulk(node.node.host.as_bytes().to_vec()),
        RespValue::Integer(i64::from(node.node.port)),
        RespValue::bulk(node.node.id.as_bytes().to_vec()),
        RespValue::Map(metadata),
    ])
}

/// CLUSTER NODES flag field for a node. Returns `&'static str` — the eight
/// possible values are constants, so no per-call allocation is needed.
///
/// `myself` marks the answering node's own line. Lettuce needs it to find its
/// own partition and refuses the topology without it.
fn cluster_nodes_flags(node: AdvertisedNode<'_>, myself: bool) -> &'static str {
    match (myself, node.role.cluster_nodes_role(), node.is_online()) {
        (false, "master", true) => "master",
        (false, "master", false) => "master,fail",
        (false, _, true) => "slave",
        (false, _, false) => "slave,fail",
        (true, "master", true) => "myself,master",
        (true, "master", false) => "myself,master,fail",
        (true, _, true) => "myself,slave",
        (true, _, false) => "myself,slave,fail",
    }
}

fn cluster_nodes_link_state(node: AdvertisedNode<'_>) -> &'static str {
    if node.is_online() {
        "connected"
    } else {
        "disconnected"
    }
}

/// One CLUSTER SHARDS node entry: a map, as Valkey's
/// `addNodeDetailsToShardReply` builds it (a flat array on RESP2), with its
/// keys in Valkey's order: `id`, `port`, `ip`, `endpoint`, `hostname` (only
/// when known), `role`, `replication-offset`, `health`.
fn cluster_shards_node_map(node: AdvertisedNode<'_>) -> RespValue {
    let health: &'static [u8] = if node.state == AdvertisedNodeState::Online {
        b"online"
    } else {
        b"fail"
    };
    let mut fields = vec![
        (
            label(b"id"),
            RespValue::bulk(node.node.id.as_bytes().to_vec()),
        ),
        (
            label(b"port"),
            RespValue::Integer(i64::from(node.node.port)),
        ),
        (
            label(b"ip"),
            RespValue::bulk(node.node.reported_ip().into_bytes()),
        ),
        (
            label(b"endpoint"),
            RespValue::bulk(node.node.host.as_bytes().to_vec()),
        ),
    ];
    if let Some(hostname) = &node.node.hostname {
        fields.push((
            label(b"hostname"),
            RespValue::bulk(hostname.as_bytes().to_vec()),
        ));
    }
    fields.extend([
        (
            label(b"role"),
            label(node.role.cluster_shards_role().as_bytes()),
        ),
        (label(b"replication-offset"), RespValue::Integer(0)),
        (label(b"health"), label(health)),
    ]);
    RespValue::Map(fields)
}

pub(super) fn execute_cluster_slots(view: &AdvertisedClusterView<'_>) -> RespValue {
    let mut slots_array = Vec::new();
    for shard in view.shards() {
        let Some(routing_target) = shard.routing_target() else {
            continue;
        };
        for (start, end) in shard.slots() {
            let mut slot_info = vec![
                RespValue::Integer(i64::from(*start)),
                RespValue::Integer(i64::from(*end)),
                cluster_node_array(routing_target),
            ];
            for node in shard.replicas() {
                if !node.is_online() || node.node.id == routing_target.node.id {
                    continue;
                }
                slot_info.push(cluster_node_array(node));
            }
            slots_array.push(RespValue::array(slot_info));
        }
    }
    RespValue::array(slots_array)
}

/// CLUSTER SHARDS: one map per shard with `slots` and `nodes`, as Valkey's
/// `clusterCommandShards` builds it (flat arrays on RESP2).
pub(super) fn execute_cluster_shards(view: &AdvertisedClusterView<'_>) -> RespValue {
    let mut shards_array = Vec::with_capacity(view.shards().count());
    for shard in view.shards() {
        let slot_ranges = shard
            .slots()
            .iter()
            .flat_map(|(start, end)| {
                [
                    RespValue::Integer(i64::from(*start)),
                    RespValue::Integer(i64::from(*end)),
                ]
            })
            .collect();

        let mut nodes = vec![cluster_shards_node_map(shard.primary())];
        nodes.extend(shard.replicas().map(cluster_shards_node_map));

        shards_array.push(RespValue::Map(vec![
            (label(b"slots"), RespValue::array(slot_ranges)),
            (label(b"nodes"), RespValue::array(nodes)),
        ]));
    }
    RespValue::array(shards_array)
}

/// Append one CLUSTER NODES line for `node` to `out`.
///
/// `master_field` is `-` for a primary or the primary's node ID for a replica;
/// `slots` is the slot-range list (primary lines only). Writes directly into
/// `out` with `itoa` for the integer fields — no per-line `format!` allocation.
fn push_node_line(
    out: &mut String,
    num: &mut itoa::Buffer,
    node: AdvertisedNode<'_>,
    myself: bool,
    master_field: &str,
    config_epoch: u32,
    slots: Option<&str>,
) {
    out.push_str(&node.node.id);
    out.push(' ');
    // Valkey's address field: `ip:port@cport[,hostname]`. It always carries
    // the IP, whatever endpoint type is advertised. brr runs no cluster bus,
    // so the bus port is reported as 0; clients only parse past the `@` to
    // find the hostname.
    match node.node.ip {
        Some(ip) => {
            use std::fmt::Write as _;
            // Writing to a String cannot fail.
            write!(out, "{ip}").expect("formatting into a String");
        }
        None => out.push_str(&node.node.host),
    }
    out.push(':');
    out.push_str(num.format(node.node.port));
    out.push_str("@0");
    if let Some(hostname) = &node.node.hostname {
        out.push(',');
        out.push_str(hostname);
    }
    out.push(' ');
    out.push_str(cluster_nodes_flags(node, myself));
    out.push(' ');
    out.push_str(master_field);
    out.push_str(" 0 0 ");
    out.push_str(num.format(config_epoch));
    out.push(' ');
    out.push_str(cluster_nodes_link_state(node));
    if let Some(slots) = slots {
        out.push(' ');
        out.push_str(slots);
    }
    out.push('\n');
}

/// CLUSTER NODES: one line per node, sent as Valkey sends it with
/// `addReplyVerbatim(..., "txt")` (a bulk string on RESP2).
pub(super) fn execute_cluster_nodes(view: &AdvertisedClusterView<'_>) -> RespValue {
    // ~96 bytes per node line is typical (40B id + host:port + flags + slots).
    let mut output = String::with_capacity(96 * view.known_node_count());
    let mut num = itoa::Buffer::new();
    let mut slots_buf = String::new();

    for shard in view.shards() {
        slots_buf.clear();
        for (i, (start, end)) in shard.slots().iter().enumerate() {
            if i > 0 {
                slots_buf.push(' ');
            }
            slots_buf.push_str(num.format(*start));
            if start != end {
                slots_buf.push('-');
                slots_buf.push_str(num.format(*end));
            }
        }

        let primary = shard.primary();
        let config_epoch = shard.shard_id() + 1;
        push_node_line(
            &mut output,
            &mut num,
            primary,
            view.is_local_node(primary.node),
            "-",
            config_epoch,
            Some(&slots_buf),
        );

        for replica in shard.replicas() {
            push_node_line(
                &mut output,
                &mut num,
                replica,
                view.is_local_node(replica.node),
                &primary.node.id,
                config_epoch,
                None,
            );
        }
    }
    RespValue::verbatim_txt(output.into_bytes())
}

#[cfg(test)]
mod tests;
