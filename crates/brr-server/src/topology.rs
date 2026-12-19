//! Cluster topology management.
//!
//! Provides [`TopologyManager`] for resolving cluster topology from static
//! configuration or Kubernetes EndpointSlice discovery. When no topology is
//! configured, defaults to a single-shard topology using the server's bind
//! address.

mod config;
pub mod k8s;
mod types;

pub use config::{
    IpFamily, KubernetesConfig, KubernetesShardConfig, KubernetesTopologyConfig,
    PreferredEndpointType, StaticTopologyConfig, TopologyConfig, TopologyMode,
};
pub use types::{Node, NodeHealth, Shard, Topology};

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use arc_swap::ArcSwap;

use types::compute_slot_ranges;

/// Manages the cluster topology, providing lock-free reads of the current
/// topology state.
#[derive(Debug)]
pub struct TopologyManager {
    topology: Arc<ArcSwap<Topology>>,
}

impl TopologyManager {
    /// Build a topology manager.
    ///
    /// If `config` is `None`, creates a single-shard topology covering all
    /// slots using `default_addr` as the node address.
    ///
    /// When the config uses Kubernetes mode, call
    /// [`k8s::start_k8s_watcher`] after construction to begin EndpointSlice
    /// discovery.
    pub fn new(config: Option<&TopologyConfig>, default_addr: SocketAddr) -> Result<Arc<Self>> {
        let num_slot_groups = config.map_or(crate::config::DEFAULT_NUM_SLOT_GROUPS, |cfg| {
            cfg.num_slot_groups
        });

        let topology = match config {
            Some(cfg) if matches!(cfg.mode, TopologyMode::Static) => {
                Self::resolve_static(cfg.static_config().unwrap(), num_slot_groups)?
            }
            _ => Self::single_shard_default(default_addr, num_slot_groups)?,
        };

        Ok(Arc::new(Self {
            topology: Arc::new(ArcSwap::from_pointee(topology)),
        }))
    }

    /// Returns the current topology. Lock-free read.
    pub fn current(&self) -> arc_swap::Guard<Arc<Topology>> {
        self.topology.load()
    }

    /// Look up this process's own [`Node`] in the given [`Topology`].
    ///
    /// The search is scoped to the shard identified by `shard_id`.
    ///
    /// When `self_hostname` is set, it is authoritative and must resolve to a
    /// single node in the shard, including short-host vs FQDN forms. Only when
    /// `self_hostname` is unset do we fall back to bind-address matching, and
    /// that bind address must also identify a single node.
    pub fn self_node<'a>(
        topology: &'a Topology,
        shard_id: u32,
        self_hostname: Option<&str>,
        bind_addr: SocketAddr,
    ) -> Option<&'a Node> {
        let shard = topology.shards.iter().find(|s| s.id == shard_id)?;
        if let Some(hostname) = self_hostname {
            return unique_node_match(
                shard
                    .nodes()
                    .filter(|node| hostname_matches(node, Some(hostname))),
            );
        }
        unique_node_match(
            shard
                .nodes()
                .filter(|node| bind_addr_matches(node, bind_addr)),
        )
    }

    /// Returns a reference to the inner `ArcSwap<Topology>` for use by the
    /// K8s watcher to swap in updated topologies.
    pub fn topology_swap(&self) -> Arc<ArcSwap<Topology>> {
        Arc::clone(&self.topology)
    }

    /// Build a single-shard default topology from the server's bind address.
    fn single_shard_default(addr: SocketAddr, num_slot_groups: u32) -> Result<Topology> {
        let shards = vec![Shard {
            id: 0,
            slots: vec![(0, 16383)],
            primary: Node {
                id: node_id_from_address(&addr.ip().to_string(), addr.port()),
                host: addr.ip().to_string(),
                port: addr.port(),
                health: NodeHealth::Online,
                ip: Some(addr.ip()),
                hostname: None,
            },
            replicas: vec![],
        }];
        Topology::try_with_slot_map(
            shards,
            Arc::new(types::SlotMap::for_equal_shards(1, num_slot_groups)?),
        )
    }

    /// Resolve a static topology configuration into a [`Topology`].
    ///
    /// Slot ranges are computed from the number of shards — they are never
    /// read from config.
    fn resolve_static(
        config: &config::StaticTopologyConfig,
        num_slot_groups: u32,
    ) -> Result<Topology> {
        if config.shards.is_empty() {
            bail!("topology config must have at least one shard");
        }

        let slot_ranges = compute_slot_ranges(config.shards.len(), num_slot_groups)?;
        let mut shards = Vec::with_capacity(config.shards.len());

        for (idx, shard_cfg) in config.shards.iter().enumerate() {
            if shard_cfg.nodes.is_empty() {
                bail!("shard {} must have at least one node", idx);
            }

            // Parse node addresses: first is primary, rest are replicas
            let mut nodes_iter = shard_cfg.nodes.iter();
            let primary_addr = nodes_iter.next().unwrap(); // safe: checked non-empty
            let (primary_host, primary_port) = parse_address(primary_addr)
                .with_context(|| format!("shard {}: invalid primary address", idx))?;

            let primary = Node {
                id: node_id_from_address(&primary_host, primary_port),
                ip: primary_host.parse().ok(),
                host: primary_host,
                port: primary_port,
                health: NodeHealth::Online,
                hostname: None,
            };

            let mut replicas = Vec::new();
            for (replica_idx, addr) in nodes_iter.enumerate() {
                let (host, port) = parse_address(addr).with_context(|| {
                    format!("shard {}: invalid replica {} address", idx, replica_idx)
                })?;
                replicas.push(Node {
                    id: node_id_from_address(&host, port),
                    ip: host.parse().ok(),
                    host,
                    port,
                    health: NodeHealth::Online,
                    hostname: None,
                });
            }

            shards.push(Shard {
                id: idx as u32,
                slots: slot_ranges[idx].clone(),
                primary,
                replicas,
            });
        }

        Topology::try_with_slot_map(
            shards,
            Arc::new(types::SlotMap::for_equal_shards(
                config.shards.len(),
                num_slot_groups,
            )?),
        )
    }
}

/// Parse a `"host:port"` address string.
///
/// Splits on the last `:` to handle IPv6 addresses or hostnames with colons.
fn parse_address(addr: &str) -> Result<(String, u16)> {
    let colon = addr
        .rfind(':')
        .with_context(|| format!("missing port in address '{addr}'"))?;
    let host = &addr[..colon];
    let port: u16 = addr[colon + 1..]
        .parse()
        .with_context(|| format!("invalid port in address '{addr}'"))?;
    if host.is_empty() {
        bail!("empty host in address '{addr}'");
    }
    Ok((host.to_string(), port))
}

fn hostname_matches(node: &Node, hostname: Option<&str>) -> bool {
    let Some(hostname) = hostname else {
        return false;
    };
    if node.host == hostname || node.id == hostname {
        return true;
    }
    if node
        .host
        .split('.')
        .next()
        .is_some_and(|prefix| prefix == hostname)
    {
        return true;
    }
    if let Some((id_host, _)) = node.id.rsplit_once(':') {
        if id_host == hostname {
            return true;
        }
        if id_host
            .split('.')
            .next()
            .is_some_and(|prefix| prefix == hostname)
        {
            return true;
        }
    }
    false
}

fn bind_addr_matches(node: &Node, bind_addr: SocketAddr) -> bool {
    if node.port != bind_addr.port() {
        return false;
    }
    let bind_ip = bind_addr.ip();
    let bind_ip_str = bind_ip.to_string();
    if node.host == bind_ip_str {
        return true;
    }
    if let Ok(node_ip) = node.host.parse::<std::net::IpAddr>() {
        return node_ip == bind_ip;
    }
    if let Some((id_host, id_port)) = node.id.rsplit_once(':') {
        if id_port.parse::<u16>().ok() == Some(bind_addr.port()) {
            if id_host == bind_ip_str {
                return true;
            }
            if let Ok(node_ip) = id_host.parse::<std::net::IpAddr>() {
                return node_ip == bind_ip;
            }
        }
    }
    false
}

fn unique_node_match<'a>(mut matches: impl Iterator<Item = &'a Node>) -> Option<&'a Node> {
    let node = matches.next()?;
    if matches.next().is_some() {
        return None;
    }
    Some(node)
}

/// Generate a node ID from an address.
///
/// Uses `host:port` directly as the ID. Valkey uses random 40-char hex IDs
/// because nodes can change addresses, but brr's topology is static — the
/// address *is* the identity. Clients treat node IDs as opaque strings.
fn node_id_from_address(host: &str, port: u16) -> String {
    format!("{host}:{port}")
}

#[cfg(test)]
mod tests;
