//! Derived local advertisement view for CLUSTER commands.
//!
//! This view is computed from the stable [`Topology`] plus local server phase.
//! The topology remains the routing source of truth; this layer controls only
//! what the current node advertises to clients.

use crate::server_phase::ServerPhase;
use crate::topology::{Node, Shard, Topology};

/// How the current node should advertise another node in derived CLUSTER
/// metadata.
///
/// This is an advertisement-layer state, not the routing/source-of-truth
/// topology health model. It answers "what should we tell clients right now?"
/// rather than "what does the stable topology say exists?"
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdvertisedNodeState {
    /// Advertise the node as available for normal client use.
    Online,
    /// Advertise the node as present but not currently usable.
    ///
    /// This covers both genuinely failed peers from topology and the local
    /// node while it is withdrawing during shutdown.
    Failed,
}

/// The shard role this node occupies in the derived advertised view.
///
/// This remains structural even when a node is failed or omitted: the role says
/// whether the node is the shard's designated primary or one of its replicas,
/// not whether clients should currently route to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdvertisedRole {
    /// The shard's designated primary node in the stable topology.
    Primary,
    /// A non-primary replica node for the shard.
    Replica,
}

impl AdvertisedRole {
    pub(super) fn cluster_nodes_role(self) -> &'static str {
        match self {
            Self::Primary => "master",
            Self::Replica => "slave",
        }
    }

    pub(super) fn cluster_shards_role(self) -> &'static str {
        match self {
            Self::Primary => "master",
            Self::Replica => "replica",
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct AdvertisedNode<'a> {
    pub node: &'a Node,
    pub role: AdvertisedRole,
    pub state: AdvertisedNodeState,
}

impl<'a> AdvertisedNode<'a> {
    pub(super) fn is_online(self) -> bool {
        self.state == AdvertisedNodeState::Online
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct AdvertisedShard<'a> {
    shard: &'a Shard,
    phase: ServerPhase,
    local_node_id: Option<&'a str>,
}

impl<'a> AdvertisedShard<'a> {
    pub(super) fn shard_id(self) -> u32 {
        self.shard.id
    }

    pub(super) fn slots(self) -> &'a [(u16, u16)] {
        &self.shard.slots
    }

    pub(super) fn routing_target(self) -> Option<AdvertisedNode<'a>> {
        Some(self.primary()).filter(|primary| primary.is_online())
    }

    pub(super) fn primary(self) -> AdvertisedNode<'a> {
        let node = self.successor().unwrap_or(&self.shard.primary);
        AdvertisedNode {
            node,
            role: AdvertisedRole::Primary,
            state: self.node_state(node),
        }
    }

    pub(super) fn replicas(self) -> impl Iterator<Item = AdvertisedNode<'a>> + 'a {
        let successor = self.successor();
        let demoted_primary = successor.map(|_| &self.shard.primary);
        let remaining = self
            .shard
            .replicas
            .iter()
            .filter(move |node| successor.is_none_or(|successor| successor.id != node.id));
        demoted_primary
            .into_iter()
            .chain(remaining)
            .map(move |node| AdvertisedNode {
                node,
                role: AdvertisedRole::Replica,
                state: self.node_state(node),
            })
    }

    fn successor(self) -> Option<&'a Node> {
        if self.withdraws_local_node(&self.shard.primary) {
            self.online_peer()
        } else {
            None
        }
    }

    fn online_peer(self) -> Option<&'a Node> {
        self.local_node_id
            .and_then(|local_node_id| self.shard.online_peer(local_node_id))
    }

    fn is_local(self, node: &Node) -> bool {
        self.local_node_id
            .is_some_and(|local_node_id| local_node_id == node.id)
    }

    fn withdraws_local_node(self, node: &Node) -> bool {
        self.is_local(node)
            && (self.phase.withdraws_local_routing()
                || (self.phase.withdraws_local_advertisement() && self.online_peer().is_some()))
    }

    fn node_state(self, node: &Node) -> AdvertisedNodeState {
        if self.withdraws_local_node(node) || !node.is_online() {
            AdvertisedNodeState::Failed
        } else {
            AdvertisedNodeState::Online
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClusterInfoSummary {
    pub slots_ok: u16,
    pub slots_fail: u16,
    pub cluster_size: usize,
}

pub(super) struct AdvertisedClusterView<'a> {
    topology: &'a Topology,
    /// Local lifecycle state used to make CLUSTER metadata withdrawal-aware.
    phase: ServerPhase,
    /// Current node ID when the local process needs shutdown-specific
    /// advertisement behavior.
    local_node_id: Option<&'a str>,
}

impl<'a> AdvertisedClusterView<'a> {
    pub(super) fn new(
        topology: &'a Topology,
        phase: ServerPhase,
        local_node_id: Option<&'a str>,
    ) -> Self {
        Self {
            topology,
            phase,
            local_node_id,
        }
    }

    pub(super) fn shards(&'a self) -> impl Iterator<Item = AdvertisedShard<'a>> + 'a {
        self.topology
            .shards
            .iter()
            .map(move |shard| AdvertisedShard {
                shard,
                phase: self.phase,
                local_node_id: self.local_node_id,
            })
    }

    pub(super) fn is_local_node(&self, node: &Node) -> bool {
        self.local_node_id == Some(node.id.as_str())
    }

    pub(super) fn known_node_count(&self) -> usize {
        self.topology.known_node_count()
    }

    pub(super) fn cluster_info_summary(&self) -> ClusterInfoSummary {
        self.shards().fold(
            ClusterInfoSummary {
                slots_ok: 0,
                slots_fail: 0,
                cluster_size: 0,
            },
            |mut summary, shard| {
                let slot_count = shard
                    .slots()
                    .iter()
                    .map(|(start, end)| end - start + 1)
                    .sum::<u16>();
                if shard.routing_target().is_some() {
                    summary.slots_ok += slot_count;
                    summary.cluster_size += 1;
                } else {
                    summary.slots_fail += slot_count;
                }
                summary
            },
        )
    }
}

#[cfg(test)]
mod tests;
