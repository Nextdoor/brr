//! Cluster topology specs and the `brr-server` TOML config written for
//! bare-metal shards.
//!
//! The config structs mirror the subset of `crates/brr-server/src/config.rs`
//! that the harness sets; everything else keeps its server-side default.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Serialize;

/// One shard: its replica count (nodes beyond the primary).
#[derive(Debug, Clone, Copy, Default)]
pub struct ShardSpec {
    pub num_replicas: usize,
}

/// Complete cluster topology for a test.
#[derive(Debug, Clone)]
pub struct TopologySpec {
    pub shards: Vec<ShardSpec>,
    pub num_slot_groups: u32,
}

impl TopologySpec {
    /// One shard covering all 16384 slots.
    pub fn single() -> Self {
        Self::balanced(1)
    }

    /// `n` shards with the server's default slot-group assignment.
    pub fn balanced(n: usize) -> Self {
        Self {
            shards: vec![ShardSpec::default(); n],
            num_slot_groups: 8,
        }
    }

    /// Give every shard `replicas` replica nodes.
    #[must_use]
    pub fn with_replicas(mut self, replicas: usize) -> Self {
        for shard in &mut self.shards {
            shard.num_replicas = replicas;
        }
        self
    }

    /// Override the slot-group count forwarded to the server.
    #[must_use]
    pub fn with_slot_groups(mut self, num_slot_groups: u32) -> Self {
        self.num_slot_groups = num_slot_groups;
        self
    }

    pub fn num_shards(&self) -> usize {
        self.shards.len()
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct BrrConfig {
    pub server: BindConfig,
    pub status: BindConfig,
    pub storage: StorageConfig,
    pub reconciler: ReconcilerConfig,
    pub shard_id: usize,
    pub topology: TopologyConfig,
}

#[derive(Debug, Serialize)]
pub(crate) struct BindConfig {
    pub bind: String,
}

#[derive(Debug, Serialize)]
pub(crate) struct StorageConfig {
    pub manifest_path: String,
    pub data_dir: String,
    pub poll_interval_secs: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct ReconcilerConfig {
    pub removal_grace_secs: u64,
    pub removal_bulk_max_percent: u32,
}

#[derive(Debug, Serialize)]
pub(crate) struct TopologyConfig {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub shard_count: usize,
    pub num_slot_groups: u32,
    #[serde(rename = "static")]
    pub static_topology: StaticTopologyConfig,
}

#[derive(Debug, Serialize)]
pub(crate) struct StaticTopologyConfig {
    /// TOML table keys must be strings, so shard ids are stringified.
    pub shards: BTreeMap<String, StaticShardConfig>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct StaticShardConfig {
    pub nodes: Vec<String>,
}

impl BrrConfig {
    pub fn write_toml(&self, path: &Path) -> anyhow::Result<()> {
        std::fs::write(path, toml::to_string(self)?)?;
        Ok(())
    }
}
