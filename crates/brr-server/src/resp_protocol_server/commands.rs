//! Unified command execution.
//!
//! All commands flow through [`execute_single`]:
//! - Data commands (GET, MGET, EXISTS, SCAN) are generic over
//!   [`KeyspaceAccess`], sharing one implementation across production access
//!   and test access.
//! - Non-data commands (PING, CLUSTER, INFO, etc.) are handled inline.
//!
//! The connection handler (`net/connection.rs`) runs pipelined commands
//! in chunks of [`MAX_CONCURRENT_OPS_PER_CONNECTION`] — a depth-1 chunk is
//! awaited directly, deeper chunks via `join_all`. Either way, commands
//! that need no I/O complete on the first poll with no task-spawn overhead,
//! while cache misses still batch their io_uring submissions into one SQ
//! flush. Chunking bounds per-connection read-permit usage.

mod cluster;
mod cluster_view;
mod data;
pub(crate) mod info;
mod scan;

use brr_metrics::CmdKind;
use brr_protocol::{compute_slot, Command, RespValue, HASH_SLOT_COUNT};
use brr_storage::access::{AccessError, KeyspaceAccess};
use cluster_view::AdvertisedClusterView;

use super::ServerState;
use crate::topology::{Node, Shard, Topology};

fn access_err_to_resp(e: &AccessError) -> RespValue {
    RespValue::error(format!("ERR {e}"))
}

// ---------------------------------------------------------------------------
// Command classification & routing
// ---------------------------------------------------------------------------

const CLUSTERDOWN_HASH_SLOT_NOT_SERVED: &str = "CLUSTERDOWN Hash slot not served";

/// Classify a parsed command into its metric kind.
///
/// Exhaustive match — adding a `Command` variant without updating this
/// function is a compile error.
pub(crate) fn cmd_kind(cmd: &Command<'_>) -> CmdKind {
    match cmd {
        Command::Get { .. } => CmdKind::Get,
        Command::MGet { .. } => CmdKind::MGet,
        Command::Exists { .. } => CmdKind::Exists,
        Command::Scan { .. } => CmdKind::Scan,
        Command::Ping { .. } => CmdKind::Ping,
        Command::Echo { .. } => CmdKind::Echo,
        Command::ClusterSlots
        | Command::ClusterShards
        | Command::ClusterNodes
        | Command::ClusterInfo
        | Command::ClusterKeyslot { .. } => CmdKind::Cluster,
        Command::Info { .. } => CmdKind::Info,
        Command::BrrStatus
        | Command::Readonly
        | Command::Readwrite
        | Command::Asking
        | Command::Hello { .. }
        | Command::Command
        | Command::CommandDocs { .. } => CmdKind::Other,
    }
}

/// Return a routing error when the key is remote or its owning shard is unavailable.
fn check_routing(state: &ServerState, topology: &Topology, slot: u16) -> Option<RespValue> {
    let owner = topology.get_shard_for_slot(slot);
    let routing_target = owner.routing_target();
    if owner.id == state.shard_id {
        if routing_target.is_none() {
            return Some(cluster_down_error());
        }
        if state.server_phase().withdraws_local_routing() {
            return Some(draining_local_route_error(state, owner, slot));
        }
        return None;
    }

    let routing_target = match routing_target {
        Some(node) => node,
        None => return Some(cluster_down_error()),
    };
    Some(moved_error(slot, routing_target))
}

fn draining_local_route_error(state: &ServerState, owner: &Shard, slot: u16) -> RespValue {
    let Some(local_node_id) = state.local_node_id() else {
        return cluster_down_error();
    };
    let target = match owner.routing_target() {
        Some(primary) if primary.id == local_node_id => owner.online_peer(local_node_id),
        primary => primary,
    };
    match target {
        Some(node) => moved_error(slot, node),
        None => cluster_down_error(),
    }
}

fn moved_error(slot: u16, primary: &Node) -> RespValue {
    RespValue::error(format!("MOVED {} {}", slot, primary.address()))
}

fn cluster_down_error() -> RespValue {
    RespValue::error(CLUSTERDOWN_HASH_SLOT_NOT_SERVED)
}

// ---------------------------------------------------------------------------
// Single command execution
// ---------------------------------------------------------------------------

/// Execute a single parsed command, generic over storage-manager access.
///
/// This is the single entry point for all command execution. Data commands
/// are resolved via the provided `stores`; non-data commands are handled
/// inline.
pub async fn execute_single<S: KeyspaceAccess>(
    state: &ServerState,
    topology: &Topology,
    cmd: &Command<'_>,
    stores: &S,
) -> RespValue {
    match cmd {
        // Data commands — generic over storage-manager KeyspaceAccess.
        Command::Get { key } => data::execute_get(state, topology, key, stores).await,
        Command::MGet { keys } => Box::pin(data::execute_mget(state, topology, keys, stores)).await,
        Command::Exists { keys } => data::execute_exists(state, topology, keys, stores).await,
        Command::Scan {
            cursor,
            match_pattern,
            count,
        } => {
            Box::pin(scan::execute_scan(
                state,
                cursor,
                *match_pattern,
                *count,
                stores,
            ))
            .await
        }

        // Non-data commands — handled inline, no storage access needed.
        Command::Ping { message } => match message {
            Some(msg) => RespValue::bulk(msg.to_vec()),
            None => RespValue::pong(),
        },

        Command::Echo { message } => RespValue::bulk(message.to_vec()),

        Command::ClusterSlots => {
            let view =
                AdvertisedClusterView::new(topology, state.server_phase(), state.local_node_id());
            cluster::execute_cluster_slots(&view)
        }
        Command::ClusterShards => {
            let view =
                AdvertisedClusterView::new(topology, state.server_phase(), state.local_node_id());
            cluster::execute_cluster_shards(&view)
        }
        Command::ClusterNodes => {
            let view =
                AdvertisedClusterView::new(topology, state.server_phase(), state.local_node_id());
            cluster::execute_cluster_nodes(&view)
        }

        Command::ClusterInfo => {
            let view =
                AdvertisedClusterView::new(topology, state.server_phase(), state.local_node_id());
            let summary = view.cluster_info_summary();
            let cluster_state = if summary.slots_fail > 0 { "fail" } else { "ok" };
            let info = format!(
                "cluster_state:{}\r\n\
                 cluster_slots_assigned:{}\r\n\
                 cluster_slots_ok:{}\r\n\
                 cluster_slots_pfail:0\r\n\
                 cluster_slots_fail:{}\r\n\
                 cluster_known_nodes:{}\r\n\
                 cluster_size:{}\r\n",
                cluster_state,
                HASH_SLOT_COUNT,
                summary.slots_ok,
                summary.slots_fail,
                view.known_node_count(),
                summary.cluster_size,
            );
            RespValue::verbatim_txt(info.into_bytes())
        }

        Command::ClusterKeyslot { key } => {
            let slot = compute_slot(key);
            RespValue::Integer(i64::from(slot))
        }

        Command::Readonly => RespValue::ok(),
        Command::Readwrite => RespValue::ok(),
        Command::Asking => RespValue::ok(),

        Command::Info { section } => {
            let info = info::build_info_response(state, *section);
            RespValue::verbatim_txt(info.into_bytes())
        }

        Command::Command => RespValue::array(vec![]),
        // Valkey replies to COMMAND DOCS with a map; brr has no docs to give.
        Command::CommandDocs { commands: _ } => RespValue::Map(vec![]),

        // HELLO is handled directly in the connection loop (it mutates
        // per-connection protocol state). This arm should not be reached.
        Command::Hello { .. } => RespValue::error("ERR HELLO must be handled by the connection"),

        Command::BrrStatus => {
            let status = state.coordinator.status();
            let json = serde_json::to_string_pretty(&status)
                .unwrap_or_else(|e| format!(r#"{{"error": "serialization failed: {e}"}}"#));
            RespValue::bulk(json.into_bytes())
        }
    }
}

/// Maximum commands a single connection may dispatch concurrently.
///
/// Bounds how many of the thread's read semaphore permits one connection
/// can hold at a time, ensuring fairness across connections.
pub(crate) const MAX_CONCURRENT_OPS_PER_CONNECTION: usize = 16;
