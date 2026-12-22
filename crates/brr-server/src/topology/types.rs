//! Cluster topology types: Node, Shard, SlotMap, Topology.

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;

use anyhow::{anyhow, bail, Result};
use brr_protocol::hash::{compute_slot, HASH_SLOT_COUNT};
use brr_storage::manifest::slot_group_assignments;
use serde::{Deserialize, Serialize};

/// Sentinel value used during slot map construction to detect unassigned slots.
const UNASSIGNED: u16 = u16::MAX;
const MAX_SLOT_GROUPS_PER_SHARD: usize = 128;

/// Reported health for a cluster node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum NodeHealth {
    #[default]
    Online,
    Failed,
}

/// A node in the cluster (primary or replica).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Node {
    /// Unique node ID.
    pub id: String,
    /// Advertised endpoint: the address clients connect to, as written into
    /// `MOVED` redirects and the endpoint fields of `CLUSTER SLOTS` and
    /// `CLUSTER SHARDS`. An IP address or a DNS name, depending on the
    /// topology's preferred endpoint type.
    pub host: String,
    /// Port number.
    pub port: u16,
    /// Current node health.
    #[serde(default)]
    pub health: NodeHealth,
    /// The node's IP address, when known. Reported as `ip` in the CLUSTER
    /// replies whichever endpoint type is advertised, as Valkey does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ip: Option<IpAddr>,
    /// The node's DNS name, when known. Reported as `hostname` metadata in
    /// the CLUSTER replies, as Valkey does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hostname: Option<String>,
}

impl Node {
    /// Returns the address as "host:port".
    pub fn address(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    /// IP to report in the `ip` fields of CLUSTER replies: the known IP, or
    /// the advertised endpoint when no IP is known (Valkey always has one).
    pub fn reported_ip(&self) -> String {
        self.ip
            .map_or_else(|| self.host.clone(), |ip| ip.to_string())
    }

    /// Networking metadata Valkey reports beside the preferred endpoint:
    /// whichever of the IP and the hostname is not the advertised `host`.
    pub fn endpoint_metadata(&self) -> impl Iterator<Item = (&'static str, String)> + '_ {
        let ip = self
            .ip
            .map(|ip| ip.to_string())
            .filter(|ip| *ip != self.host)
            .map(|ip| ("ip", ip));
        let hostname = self
            .hostname
            .as_ref()
            .filter(|hostname| **hostname != self.host)
            .map(|hostname| ("hostname", hostname.clone()));
        ip.into_iter().chain(hostname)
    }

    /// Returns true when the node can currently serve traffic.
    pub fn is_online(&self) -> bool {
        self.health == NodeHealth::Online
    }
}

/// A shard owns a range of hash slots.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Shard {
    /// Shard ID.
    pub id: u32,
    /// Slot ranges owned by this shard (inclusive).
    pub slots: Vec<(u16, u16)>,
    /// Primary node identity for this shard.
    pub primary: Node,
    /// Replica nodes.
    #[serde(default)]
    pub replicas: Vec<Node>,
}

#[allow(dead_code)]
impl Shard {
    /// Checks if this shard owns the given slot.
    pub fn owns_slot(&self, slot: u16) -> bool {
        self.slots
            .iter()
            .any(|(start, end)| slot >= *start && slot <= *end)
    }

    /// Returns true when the shard currently has at least one online node.
    pub fn is_available(&self) -> bool {
        self.routing_target().is_some()
    }

    /// Returns the number of real nodes currently reported for this shard.
    pub fn node_count(&self) -> usize {
        1 + self.replicas.len()
    }

    /// Returns the number of hash slots assigned to this shard.
    pub fn slot_count(&self) -> usize {
        self.slots
            .iter()
            .map(|(start, end)| usize::from(*end) - usize::from(*start) + 1)
            .sum()
    }

    /// Returns the shard's current routing target.
    ///
    /// brr only redirects to the node currently reported as the primary for
    /// the shard. In Kubernetes mode, topology election moves the primary role
    /// to the first ready ordinal so metadata and MOVED responses stay aligned.
    pub fn routing_target(&self) -> Option<&Node> {
        if self.primary.is_online() {
            Some(&self.primary)
        } else {
            None
        }
    }

    /// Returns the first online node other than `node_id`, in
    /// primary-then-replica order.
    ///
    /// CLUSTER metadata and draining `MOVED` replies both hand a withdrawing
    /// primary's shard to this node, so they must agree on it.
    pub fn online_peer(&self, node_id: &str) -> Option<&Node> {
        self.nodes()
            .find(|node| node.is_online() && node.id != node_id)
    }

    /// Returns all shard nodes in primary-then-replica order.
    pub fn nodes(&self) -> impl Iterator<Item = &Node> {
        std::iter::once(&self.primary).chain(self.replicas.iter())
    }

    /// Returns mutable references to all shard nodes in primary-then-replica order.
    pub fn nodes_mut(&mut self) -> impl Iterator<Item = &mut Node> {
        std::iter::once(&mut self.primary).chain(self.replicas.iter_mut())
    }
}

/// Validate a slot-group layout for `num_shards` shards.
///
/// Slot groups are assigned to shards by Maglev hashing, which fills a table
/// sized to `num_slot_groups`, so per-shard counts differ by at most one and no
/// shard is ever stranded while `num_shards <= num_slot_groups`. The hottest
/// shard therefore owns exactly `ceil(num_slot_groups / num_shards)` groups, and
/// we bound that by [`MAX_SLOT_GROUPS_PER_SHARD`].
pub(super) fn validate_slot_group_layout(num_shards: usize, num_slot_groups: u32) -> Result<()> {
    if num_shards == 0 {
        return Err(anyhow!("num_shards must be > 0"));
    }
    if num_slot_groups == 0 {
        return Err(anyhow!("num_slot_groups must be > 0"));
    }
    if !num_slot_groups.is_power_of_two() {
        return Err(anyhow!("num_slot_groups must be a power of two"));
    }
    if num_slot_groups > u32::from(HASH_SLOT_COUNT) {
        return Err(anyhow!("num_slot_groups must be <= {HASH_SLOT_COUNT}"));
    }
    if num_shards > num_slot_groups as usize {
        return Err(anyhow!(
            "num_shards ({num_shards}) must be <= num_slot_groups ({num_slot_groups})"
        ));
    }

    let max_slot_groups_per_shard = (num_slot_groups as usize).div_ceil(num_shards);
    if max_slot_groups_per_shard > MAX_SLOT_GROUPS_PER_SHARD {
        return Err(anyhow!(
            "slot-group layout would assign {max_slot_groups_per_shard} slot groups to a shard; \
             maximum supported is {MAX_SLOT_GROUPS_PER_SHARD} per shard"
        ));
    }
    Ok(())
}

/// Compute the hash-slot ranges owned by each of `num_shards` shards.
///
/// Each slot group is assigned to a shard by Maglev hashing, so a shard's
/// ownership is generally *not* contiguous. The returned `Vec` is indexed by
/// shard ordinal; each entry is that shard's owned hash-slot ranges with
/// adjacent slot groups merged into a single `(start, end)` so `CLUSTER`
/// metadata stays compact. Together the ranges tile `0..=16383` with no gaps or
/// overlaps.
pub(super) fn compute_slot_ranges(
    num_shards: usize,
    num_slot_groups: u32,
) -> Result<Vec<Vec<(u16, u16)>>> {
    validate_slot_group_layout(num_shards, num_slot_groups)?;

    let assignments = slot_group_assignments(num_shards as u32, num_slot_groups);
    let slots_per_group = u32::from(HASH_SLOT_COUNT) / num_slot_groups;
    let mut per_shard: Vec<Vec<(u16, u16)>> = vec![Vec::new(); num_shards];

    for group in 0..num_slot_groups {
        let start = (group * slots_per_group) as u16;
        let end = if group + 1 == num_slot_groups {
            HASH_SLOT_COUNT - 1
        } else {
            ((group + 1) * slots_per_group - 1) as u16
        };
        let shard = assignments[group as usize] as usize;
        // Groups are visited in ascending order, so a group adjacent to this
        // shard's last range extends it instead of opening a new one.
        match per_shard[shard].last_mut() {
            Some((_, prev_end)) if *prev_end + 1 == start => *prev_end = end,
            _ => per_shard[shard].push((start, end)),
        }
    }

    Ok(per_shard)
}

/// Pre-computed slot-to-shard lookup table.
///
/// A flat array of 16384 entries mapping each hash slot to its owning shard
/// index. Construction validates that every slot is assigned exactly once —
/// incomplete or overlapping coverage is a configuration error caught early.
///
/// Once built, lookups are infallible: every slot maps to a shard.
///
/// Shared via `Arc` across topology rebuilds so that only node assignments
/// need to change when endpoints update.
#[derive(Clone)]
pub struct SlotMap {
    /// slot index -> shard index. Every entry is a valid shard index after
    /// construction (no unassigned slots).
    table: Vec<u16>,
    /// Number of slot groups used to derive shard boundaries.
    num_slot_groups: u32,
}

impl SlotMap {
    /// Build a slot map from shard definitions.
    ///
    /// Fails if any slot is assigned to multiple shards or if the full 0..16383
    /// range is not covered.
    pub fn from_shards(shards: &[Shard]) -> Result<Self> {
        let ranges: Vec<Vec<(u16, u16)>> = shards.iter().map(|s| s.slots.clone()).collect();
        Self::from_slot_ranges(&ranges)
    }

    /// Build a slot map from raw slot ranges per shard.
    ///
    /// Fails if any slot is assigned to multiple shards or if the full 0..16383
    /// range is not covered.
    pub fn from_slot_ranges(ranges: &[Vec<(u16, u16)>]) -> Result<Self> {
        let mut table = vec![UNASSIGNED; HASH_SLOT_COUNT as usize];

        for (shard_idx, shard_ranges) in ranges.iter().enumerate() {
            for (start, end) in shard_ranges {
                for slot in *start..=*end {
                    if table[slot as usize] != UNASSIGNED {
                        bail!(
                            "slot {} assigned to both shard {} and shard {}",
                            slot,
                            table[slot as usize],
                            shard_idx
                        );
                    }
                    table[slot as usize] = shard_idx as u16;
                }
            }
        }

        // Every slot must be assigned
        if let Some(gap) = table.iter().position(|&s| s == UNASSIGNED) {
            let assigned = table.iter().filter(|&&s| s != UNASSIGNED).count();
            bail!(
                "incomplete slot coverage: {} of {} slots assigned (first gap at slot {})",
                assigned,
                HASH_SLOT_COUNT,
                gap
            );
        }

        // num_slot_groups defaults to 1 here; callers like `for_equal_shards`
        // override it after construction.  Do not use this value as authoritative.
        Ok(Self {
            table,
            num_slot_groups: 1,
        })
    }

    /// Build a slot map for `num_shards` shards from the Maglev slot-group
    /// assignment.
    ///
    /// This is the primary constructor — brr always computes slot ownership
    /// from the shard count rather than reading it from config.
    pub fn for_equal_shards(num_shards: usize, num_slot_groups: u32) -> Result<Self> {
        let ranges = compute_slot_ranges(num_shards, num_slot_groups)?;
        let mut slot_map = Self::from_slot_ranges(&ranges)?;
        slot_map.num_slot_groups = num_slot_groups;
        Ok(slot_map)
    }

    /// Returns the slot-group count used to derive shard ownership.
    pub fn num_slot_groups(&self) -> u32 {
        self.num_slot_groups
    }

    /// Look up the shard index for a given slot. Always succeeds — every slot
    /// is assigned after construction.
    pub fn get(&self, slot: u16) -> usize {
        self.table[slot as usize] as usize
    }
}

impl Default for SlotMap {
    /// Placeholder for `#[serde(skip)]` deserialization. Not valid for lookups.
    fn default() -> Self {
        Self {
            table: vec![UNASSIGNED; HASH_SLOT_COUNT as usize],
            num_slot_groups: 1,
        }
    }
}

impl fmt::Debug for SlotMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let assigned = self.table.iter().filter(|&&s| s != UNASSIGNED).count();
        f.debug_struct("SlotMap")
            .field("assigned", &assigned)
            .finish()
    }
}

/// Cluster topology: shard definitions plus a shared slot lookup table.
///
/// Every topology has complete slot coverage — all 16384 slots map to a shard.
/// The only thing that changes at runtime is the node assignments (primary and
/// replicas) for each shard.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Topology {
    /// All shards in the cluster.
    pub shards: Vec<Shard>,
    /// Slot-to-shard lookup table, shared across rebuilds.
    #[serde(skip)]
    slot_map: Arc<SlotMap>,
}

impl Topology {
    /// Creates a new topology, building and validating the slot map.
    ///
    /// Fails if slots overlap or don't cover the full 0..16383 range.
    pub(crate) fn new(shards: Vec<Shard>, num_slot_groups: u32) -> Result<Self> {
        let mut slot_map = SlotMap::from_shards(&shards)?;
        slot_map.num_slot_groups = num_slot_groups;
        Ok(Self {
            shards,
            slot_map: Arc::new(slot_map),
        })
    }

    /// Creates a topology reusing an existing (already validated) slot map.
    ///
    /// Use this when only node assignments change (e.g., K8s endpoint updates)
    /// and the slot-to-shard mapping remains the same.
    ///
    /// The provided slot map must match the shard slot ranges exactly.
    pub(crate) fn try_with_slot_map(shards: Vec<Shard>, slot_map: Arc<SlotMap>) -> Result<Self> {
        let derived = SlotMap::from_shards(&shards)?;
        if derived.table != slot_map.table {
            bail!("provided slot map does not match shard slot ranges");
        }
        Ok(Self { shards, slot_map })
    }

    /// Returns a reference to the shared slot map.
    #[allow(dead_code)]
    pub fn slot_map(&self) -> &Arc<SlotMap> {
        &self.slot_map
    }

    /// Returns the runtime slot-group count for this topology.
    pub fn num_slot_groups(&self) -> u32 {
        self.slot_map.num_slot_groups()
    }

    /// Gets the shard responsible for a given slot.
    pub fn get_shard_for_slot(&self, slot: u16) -> &Shard {
        &self.shards[self.slot_map.get(slot)]
    }

    /// Gets the shard responsible for a given key.
    #[allow(dead_code)]
    pub fn get_shard_for_key(&self, key: &[u8]) -> &Shard {
        self.get_shard_for_slot(compute_slot(key))
    }

    /// Generates a MOVED redirect response for a key when the owning shard is available.
    #[allow(dead_code)]
    pub fn moved_redirect(&self, key: &[u8]) -> Option<String> {
        let slot = compute_slot(key);
        let shard = self.get_shard_for_slot(slot);
        shard
            .routing_target()
            .map(|node| format!("MOVED {} {}", slot, node.address()))
    }

    /// Returns true when one or more logical shards have no available routing target.
    pub fn has_unavailable_shards(&self) -> bool {
        self.shards.iter().any(|shard| !shard.is_available())
    }

    /// Returns the number of slots currently served by an available shard.
    pub fn available_slot_count(&self) -> usize {
        self.shards
            .iter()
            .filter(|shard| shard.is_available())
            .map(Shard::slot_count)
            .sum()
    }

    /// Returns the number of slots whose owning shard currently has no routing target.
    pub fn unavailable_slot_count(&self) -> usize {
        usize::from(HASH_SLOT_COUNT) - self.available_slot_count()
    }

    /// Returns the number of real nodes currently exposed through cluster metadata.
    pub fn known_node_count(&self) -> usize {
        self.shards.iter().map(Shard::node_count).sum()
    }

    /// Returns the number of shards that currently have an available routing target.
    pub fn available_shard_count(&self) -> usize {
        self.shards
            .iter()
            .filter(|shard| shard.is_available())
            .count()
    }
}

impl Default for Topology {
    /// Creates a valid single-shard topology placeholder with failed health.
    fn default() -> Self {
        Self::new(
            vec![Shard {
                id: 0,
                slots: vec![(0, 16383)],
                primary: Node {
                    id: "unknown:0".to_string(),
                    host: "unknown".to_string(),
                    port: 0,
                    health: NodeHealth::Failed,
                    ip: None,
                    hostname: None,
                },
                replicas: vec![],
            }],
            1,
        )
        .expect("default topology covers all slots")
    }
}

#[cfg(test)]
mod tests;
