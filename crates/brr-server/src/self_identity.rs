//! Resolution of this process's identity within the cluster topology.
//!
//! `CLUSTER SHARDS`/`NODES`/`SLOTS` need to distinguish the self entry from
//! peer entries in the topology so the response-layer rewrite (during
//! graceful shutdown) only overwrites our own health.

use anyhow::Result;
use tracing::info;

use crate::config::NodeConfig;
use crate::topology::{TopologyConfig, TopologyMode};

/// Environment variable populated by the Helm chart via the K8s downward API.
pub const BRR_POD_NAME_ENV: &str = "BRR_POD_NAME";

/// How `SelfIdentity` was resolved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentitySource {
    /// `[node].hostname` override in the TOML config.
    ConfigOverride,
    /// `BRR_POD_NAME` environment variable (populated by K8s downward API).
    EnvVar,
    /// Not configured. Only permitted outside K8s topology mode.
    Unset,
}

impl IdentitySource {
    fn as_str(self) -> &'static str {
        match self {
            Self::ConfigOverride => "config.node.hostname",
            Self::EnvVar => BRR_POD_NAME_ENV,
            Self::Unset => "unset",
        }
    }
}

/// This server's identity, used to locate the self entry in the topology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfIdentity {
    /// Short hostname (pod name for K8s StatefulSets). `None` means identity
    /// is unset and topology lookups must fall back to bind-address matching.
    pub hostname: Option<String>,
    /// How `hostname` was resolved.
    pub source: IdentitySource,
}

impl SelfIdentity {
    /// Resolve self identity from `[node]` config and the environment.
    ///
    /// Precedence:
    /// 1. `node.hostname` in the TOML config.
    /// 2. `BRR_POD_NAME` env var from the K8s downward API.
    ///
    /// Kubernetes topology mode requires a hostname because bind-address
    /// matching is not identifying enough in that environment.
    pub fn resolve(node_cfg: &NodeConfig, topology: Option<&TopologyConfig>) -> Result<Self> {
        let in_k8s_mode = matches!(
            topology,
            Some(cfg) if matches!(cfg.mode, TopologyMode::Kubernetes)
        );

        let (hostname, source) = if let Some(hostname) = node_cfg.hostname.as_ref() {
            if hostname.trim().is_empty() {
                anyhow::bail!("config.node.hostname is blank or whitespace-only");
            }
            (Some(hostname.clone()), IdentitySource::ConfigOverride)
        } else if in_k8s_mode {
            match std::env::var(BRR_POD_NAME_ENV) {
                Ok(hostname) => {
                    if hostname.trim().is_empty() {
                        anyhow::bail!("{BRR_POD_NAME_ENV} is blank or whitespace-only");
                    }
                    (Some(hostname), IdentitySource::EnvVar)
                }
                Err(_) => (None, IdentitySource::Unset),
            }
        } else {
            (None, IdentitySource::Unset)
        };

        if hostname.is_none() && in_k8s_mode {
            anyhow::bail!(
                "Kubernetes topology mode requires a self-hostname. Set \
                 [node].hostname in the config or the {BRR_POD_NAME_ENV} env \
                 var (K8s downward API fieldRef: metadata.name)."
            );
        }

        let identity = Self { hostname, source };
        identity.log();
        Ok(identity)
    }

    fn log(&self) {
        match &self.hostname {
            Some(hostname) => info!(
                hostname = %hostname,
                source = self.source.as_str(),
                "Resolved self identity"
            ),
            None => info!(
                source = self.source.as_str(),
                "Self identity unset; cluster commands will rely on bind-address matching"
            ),
        }
    }
}

#[cfg(test)]
mod tests;
