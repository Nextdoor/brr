//! Topology configuration types for static and Kubernetes-based discovery.
//!
//! Slot ranges are never specified in config — the server computes an even
//! split of 16384 slots from the configured shard count.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::config::DEFAULT_NUM_SLOT_GROUPS;

/// Topology discovery mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TopologyMode {
    Static,
    Kubernetes,
}

fn default_num_slot_groups() -> u32 {
    DEFAULT_NUM_SLOT_GROUPS
}

/// Topology configuration.
///
/// The top-level table carries only fields shared by every topology mode.
/// Mode-specific settings live under `[topology.static]` or
/// `[topology.kubernetes]`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "TopologyToml")]
pub struct TopologyConfig {
    /// Which topology mode to use.
    pub mode: TopologyMode,
    /// Total number of shards in the cluster.
    pub shard_count: usize,
    /// Static shard configuration when `mode = "static"`.
    pub static_topology: Option<StaticTopologyConfig>,
    /// Kubernetes-based topology discovery when `mode = "kubernetes"`.
    pub kubernetes: Option<KubernetesConfig>,

    /// Number of fixed slot groups used to partition the hash slot space.
    ///
    /// Must be a power of two in the inclusive range `[1, 16384]`.
    #[serde(default = "default_num_slot_groups")]
    pub num_slot_groups: u32,
}

impl TopologyConfig {
    /// Returns the static config when `mode = "static"`.
    pub fn static_config(&self) -> Option<&StaticTopologyConfig> {
        match self.mode {
            TopologyMode::Static => self.static_topology.as_ref(),
            TopologyMode::Kubernetes => None,
        }
    }

    /// Returns the Kubernetes config when `mode = "kubernetes"`.
    pub fn kubernetes_config(&self) -> Option<&KubernetesConfig> {
        match self.mode {
            TopologyMode::Kubernetes => self.kubernetes.as_ref(),
            TopologyMode::Static => None,
        }
    }

    /// Returns the fully resolved Kubernetes topology config when
    /// `mode = "kubernetes"`.
    pub fn kubernetes_topology(&self) -> Option<KubernetesTopologyConfig> {
        self.kubernetes_config().cloned().map(|kubernetes| {
            KubernetesTopologyConfig::from_parts(self.shard_count, self.num_slot_groups, kubernetes)
        })
    }
}

/// Static topology configuration.
#[derive(Debug, Clone, Serialize)]
pub struct StaticTopologyConfig {
    /// Per-shard configuration in shard-id order.
    pub shards: Vec<ShardConfig>,
}

/// Configuration for a single shard (static mode).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardConfig {
    /// Node addresses as `"host:port"`. First entry is primary, rest are replicas.
    pub nodes: Vec<String>,
}

fn default_k8s_port() -> u16 {
    6379
}

/// Default Kubernetes cluster DNS suffix.
///
/// Pods receive `*.svc.cluster.local` by convention; clusters that have been
/// configured with a non-default `clusterDomain` in the kubelet override this.
pub const DEFAULT_K8S_CLUSTER_DOMAIN: &str = "cluster.local";

fn default_k8s_cluster_domain() -> String {
    DEFAULT_K8S_CLUSTER_DOMAIN.to_string()
}

/// What brr advertises as a node's endpoint in `MOVED` redirects and the
/// `CLUSTER SLOTS`/`SHARDS` replies. Mirrors Valkey's
/// `cluster-preferred-endpoint-type`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PreferredEndpointType {
    /// The pod's IP address, taken from its EndpointSlice entry. The pod's
    /// DNS name is still reported as `hostname` metadata. This matches the
    /// Valkey default and spares clients a DNS lookup on every
    /// reconnect.
    #[default]
    Ip,
    /// The pod's DNS name (`<pod>.<svc>.<ns>.svc.<cluster_domain>`). Needed
    /// when something between client and server matches on names, such as
    /// TLS SAN checks or Istio sidecar egress allowlists.
    Hostname,
}

/// Which address family to advertise when the preferred endpoint type is
/// [`PreferredEndpointType::Ip`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IpFamily {
    #[default]
    Ipv4,
    Ipv6,
}

impl IpFamily {
    /// Returns true when `ip` belongs to this family.
    pub fn matches(self, ip: std::net::IpAddr) -> bool {
        match self {
            Self::Ipv4 => ip.is_ipv4(),
            Self::Ipv6 => ip.is_ipv6(),
        }
    }
}

/// Kubernetes topology discovery configuration.
#[derive(Debug, Clone, Serialize)]
pub struct KubernetesConfig {
    /// Kubernetes namespace where the shard Services live.
    pub namespace: String,
    /// Port that all shard pods listen on. Individual shards may override this
    /// with their own `port` field. Defaults to 6379.
    pub port: u16,
    /// Cluster DNS suffix used to build FQDNs for advertised pod hostnames
    /// (e.g. `cluster.local` produces `<pod>.<svc>.<ns>.svc.cluster.local`).
    /// Override when the cluster's kubelet is configured with a non-default
    /// `clusterDomain`.
    pub cluster_domain: String,
    /// What to advertise as each node's endpoint. Defaults to the pod IP.
    pub preferred_endpoint_type: PreferredEndpointType,
    /// Address family to advertise in IP mode. Defaults to IPv4.
    pub ip_family: IpFamily,
    /// Per-shard configuration in shard-id order.
    pub shards: Vec<KubernetesShardConfig>,
}

/// Fully resolved Kubernetes topology configuration.
///
/// This carries the topology-level shard count together with the Kubernetes
/// discovery settings so downstream consumers do not have to thread them as
/// separate arguments.
#[derive(Debug, Clone, Serialize)]
pub struct KubernetesTopologyConfig {
    /// Total number of shards in the cluster.
    pub shard_count: usize,
    /// Number of fixed slot groups used to partition the hash slot space.
    pub num_slot_groups: u32,
    /// Kubernetes namespace where the shard Services live.
    pub namespace: String,
    /// Port that shard pods listen on unless overridden per shard.
    pub port: u16,
    /// Cluster DNS suffix used to build FQDNs for advertised pod hostnames.
    pub cluster_domain: String,
    /// What to advertise as each node's endpoint.
    pub preferred_endpoint_type: PreferredEndpointType,
    /// Address family to advertise in IP mode.
    pub ip_family: IpFamily,
    /// Per-shard discovery configuration in shard-id order.
    pub shards: Vec<KubernetesShardConfig>,
}

impl KubernetesTopologyConfig {
    pub fn from_parts(
        shard_count: usize,
        num_slot_groups: u32,
        kubernetes: KubernetesConfig,
    ) -> Self {
        Self {
            shard_count,
            num_slot_groups,
            namespace: kubernetes.namespace,
            port: kubernetes.port,
            cluster_domain: kubernetes.cluster_domain,
            preferred_endpoint_type: kubernetes.preferred_endpoint_type,
            ip_family: kubernetes.ip_family,
            shards: kubernetes.shards,
        }
    }
}

/// Per-shard config for Kubernetes discovery.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KubernetesShardConfig {
    /// Name of the headless Service for this shard's StatefulSet.
    pub service: String,
    /// Port override for this shard. If absent, the parent `port` is used.
    #[serde(default)]
    pub port: Option<u16>,
}

#[derive(Debug, Clone, Deserialize)]
struct TopologyToml {
    #[serde(rename = "type")]
    mode: TopologyMode,
    shard_count: usize,
    #[serde(default = "default_num_slot_groups")]
    num_slot_groups: u32,
    #[serde(default, rename = "static")]
    static_topology: Option<StaticTopologyToml>,
    #[serde(default)]
    kubernetes: Option<KubernetesToml>,
}

#[derive(Debug, Clone, Deserialize)]
struct StaticTopologyToml {
    shards: BTreeMap<String, ShardConfig>,
}

#[derive(Debug, Clone, Deserialize)]
struct KubernetesToml {
    namespace: String,
    #[serde(default = "default_k8s_port", rename = "default_port")]
    default_port: u16,
    #[serde(default = "default_k8s_cluster_domain")]
    cluster_domain: String,
    #[serde(default)]
    preferred_endpoint_type: PreferredEndpointType,
    #[serde(default)]
    ip_family: IpFamily,
    shards: BTreeMap<String, KubernetesShardConfig>,
}

impl TryFrom<TopologyToml> for TopologyConfig {
    type Error = String;

    fn try_from(t: TopologyToml) -> Result<Self, Self::Error> {
        if t.shard_count == 0 {
            return Err("topology.shard_count must be > 0".to_string());
        }

        if matches!(t.mode, TopologyMode::Static) && t.kubernetes.is_some() {
            return Err(
                "topology.type = \"static\" must not include [topology.kubernetes]".to_string(),
            );
        }
        if matches!(t.mode, TopologyMode::Kubernetes) && t.static_topology.is_some() {
            return Err(
                "topology.type = \"kubernetes\" must not include [topology.static]".to_string(),
            );
        }

        let static_topology = match (t.mode, t.static_topology) {
            (TopologyMode::Static, Some(cfg)) => Some(StaticTopologyConfig {
                shards: ordered_shards(&cfg.shards, t.shard_count, "topology.static.shards")?,
            }),
            (TopologyMode::Static, None) => {
                return Err(
                    "topology.type = \"static\" requires a [topology.static] section".to_string(),
                )
            }
            (TopologyMode::Kubernetes, Some(_)) => unreachable!("checked above"),
            (TopologyMode::Kubernetes, None) => None,
        };

        let kubernetes = match (t.mode, t.kubernetes) {
            (TopologyMode::Kubernetes, Some(cfg)) => {
                let cluster_domain = cfg.cluster_domain.trim_matches('.').to_string();
                if cluster_domain.is_empty() {
                    return Err(
                        "topology.kubernetes.cluster_domain must not be empty; advertised \
                         FQDNs are appended with this suffix and an empty value produces \
                         malformed names"
                            .to_string(),
                    );
                }
                Some(KubernetesConfig {
                    namespace: cfg.namespace,
                    port: cfg.default_port,
                    cluster_domain,
                    preferred_endpoint_type: cfg.preferred_endpoint_type,
                    ip_family: cfg.ip_family,
                    shards: ordered_shards(
                        &cfg.shards,
                        t.shard_count,
                        "topology.kubernetes.shards",
                    )?,
                })
            }
            (TopologyMode::Kubernetes, None) => {
                return Err(
                    "topology.type = \"kubernetes\" requires a [topology.kubernetes] section"
                        .to_string(),
                )
            }
            (TopologyMode::Static, Some(_)) => unreachable!("checked above"),
            (TopologyMode::Static, None) => None,
        };

        Ok(Self {
            mode: t.mode,
            shard_count: t.shard_count,
            static_topology,
            kubernetes,
            num_slot_groups: t.num_slot_groups,
        })
    }
}

fn ordered_shards<T: Clone>(
    shards: &BTreeMap<String, T>,
    shard_count: usize,
    field_name: &str,
) -> Result<Vec<T>, String> {
    if shards.len() != shard_count {
        return Err(format!(
            "{field_name} must define exactly {shard_count} shard(s); found {}",
            shards.len()
        ));
    }

    let mut ordered = Vec::with_capacity(shard_count);
    for expected in 0..shard_count as u32 {
        let key = expected.to_string();
        let value = shards.get(&key).ok_or_else(|| {
            format!(
                "{field_name} must use contiguous shard IDs 0..{}; missing {}",
                shard_count - 1,
                expected
            )
        })?;
        ordered.push(value.clone());
    }

    for key in shards.keys() {
        let parsed = key
            .parse::<u32>()
            .map_err(|_| format!("{field_name} keys must be numeric shard IDs; got '{key}'"))?;
        if parsed as usize >= shard_count {
            return Err(format!(
                "{field_name} must use contiguous shard IDs 0..{}; found {}",
                shard_count - 1,
                parsed
            ));
        }
    }

    Ok(ordered)
}

#[cfg(test)]
mod tests;
