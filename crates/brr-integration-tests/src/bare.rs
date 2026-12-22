//! Bare-metal backend: `brr-server` subprocesses with a static topology.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::cluster::{BareProcess, Cluster, NodeHandle, Shard};
use crate::config::{
    BindConfig, BrrConfig, ReconcilerConfig, StaticShardConfig, StaticTopologyConfig,
    StorageConfig, TopologyConfig, TopologySpec,
};
use crate::ports::{lease_ports, PortLease};
use crate::Backend;

/// The ports one node binds.
pub(crate) struct NodePorts {
    resp: PortLease,
    status: PortLease,
}

/// Write a config per node, start every node, and return the cluster
/// (not yet waited on).
pub(crate) fn start_cluster(
    brr: &Path,
    work_dir: &Path,
    manifest_url: &str,
    topology: &TopologySpec,
    env: &[(String, String)],
) -> anyhow::Result<Cluster> {
    let nodes_per_shard: Vec<usize> = topology.shards.iter().map(|s| 1 + s.num_replicas).collect();
    let total: usize = nodes_per_shard.iter().sum();
    let mut leases = lease_ports(2 * total)?.into_iter();
    let mut lease = || leases.next().expect("leased two per node");
    let ports: Vec<Vec<NodePorts>> = nodes_per_shard
        .iter()
        .map(|&n| {
            (0..n)
                .map(|_| NodePorts {
                    resp: lease(),
                    status: lease(),
                })
                .collect()
        })
        .collect();

    // Always written, even for one shard, so num_slot_groups reaches the server.
    let shards_config: BTreeMap<String, StaticShardConfig> = ports
        .iter()
        .enumerate()
        .map(|(i, nodes)| {
            (
                i.to_string(),
                StaticShardConfig {
                    nodes: nodes
                        .iter()
                        .map(|p| format!("127.0.0.1:{}", p.resp.port()))
                        .collect(),
                },
            )
        })
        .collect();

    let cluster_dir = work_dir.join("cluster");
    let mut primaries = Vec::new();
    let mut replicas = Vec::new();
    for (shard_id, nodes) in ports.into_iter().enumerate() {
        let mut shard_replicas = Vec::new();
        for (node_idx, ports) in nodes.into_iter().enumerate() {
            let (port, status_port) = (ports.resp.port(), ports.status.port());
            let label = if node_idx == 0 {
                format!("shard-{shard_id}")
            } else {
                format!("shard-{shard_id}-replica-{}", node_idx - 1)
            };
            let node_dir = cluster_dir.join(&label);
            let data_dir = node_dir.join("data");
            std::fs::create_dir_all(&data_dir)?;
            let config_path = node_dir.join("config.toml");
            BrrConfig {
                server: BindConfig {
                    bind: format!("127.0.0.1:{port}"),
                },
                status: BindConfig {
                    bind: format!("127.0.0.1:{status_port}"),
                },
                storage: StorageConfig {
                    manifest_path: manifest_url.to_string(),
                    data_dir: data_dir.display().to_string(),
                    poll_interval_secs: 1,
                },
                reconciler: ReconcilerConfig {
                    removal_grace_secs: 2,
                    removal_bulk_max_percent: 100,
                },
                shard_id,
                topology: TopologyConfig {
                    kind: "static",
                    shard_count: topology.num_shards(),
                    num_slot_groups: topology.num_slot_groups,
                    static_topology: StaticTopologyConfig {
                        shards: shards_config.clone(),
                    },
                },
            }
            .write_toml(&config_path)?;

            let process = BareProcess {
                brr: brr.to_path_buf(),
                config_path,
                log_path: node_dir.join("brr.log"),
                env: env.to_vec(),
                child: Mutex::new(None),
                _ports: ports,
            };
            let child = process.spawn()?;
            *process.child.lock().expect("fresh mutex") = Some(child);
            let shard = Shard {
                shard_id,
                host: "127.0.0.1".to_string(),
                port,
                handle: NodeHandle::Bare(process),
            };
            if node_idx == 0 {
                primaries.push(shard);
            } else {
                shard_replicas.push(shard);
            }
        }
        replicas.push(shard_replicas);
    }
    Ok(Cluster::new(
        Backend::Bare,
        topology.clone(),
        primaries,
        replicas,
        None,
    ))
}

/// Locate the `brr` server binary: `$BRR_BINARY`, else the most recently
/// built of `<target>/{release,debug}/brr`.
pub(crate) fn find_brr_binary(project_root: &Path) -> anyhow::Result<PathBuf> {
    if let Some(path) = std::env::var_os("BRR_BINARY") {
        return Ok(PathBuf::from(path));
    }
    let target = std::env::var_os("CARGO_TARGET_DIR")
        .map_or_else(|| project_root.join("target"), PathBuf::from);
    ["release", "debug"]
        .iter()
        .map(|profile| target.join(profile).join("brr"))
        .filter_map(|p| {
            let modified = std::fs::metadata(&p).and_then(|m| m.modified()).ok()?;
            Some((modified, p))
        })
        .max()
        .map(|(_, p)| p)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "brr binary not found under {}; run `cargo build --release -p brr-server` \
                 or set BRR_BINARY",
                target.display()
            )
        })
}

#[cfg(test)]
mod tests;
