//! End-to-end integration test harness for BRR.
//!
//! Tests start real `brr-server` clusters, ingest `brr-testgen` data from
//! S3 (MinIO), and assert over RESP. The same tests run against two
//! backends, chosen by `BRR_IT_BACKEND`:
//!
//! - `bare` (default): `brr-server` subprocesses plus a MinIO container
//!   per test.
//! - `k8s`: the Helm chart deployed into a kind cluster, using a locally
//!   built `brr:test` image.
//!
//! Every test is `#[ignore]`d so `cargo test --workspace` skips them; see
//! `docs/development/testing.md` for how to run the suite.

mod bare;
pub mod cluster;
pub mod config;
pub mod data;
mod k8s;
mod ports;
pub mod s3;

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context;

pub use cluster::{Cluster, Shard, SlotRange, TOTAL_SLOTS};
pub use config::TopologySpec;
pub use data::{Entry, GenOpts, TestData};
use s3::S3Store;

/// Where clusters run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    Bare,
    K8s,
}

impl Backend {
    /// From `BRR_IT_BACKEND` (`bare` when unset).
    ///
    /// # Panics
    /// On any value other than `bare` or `k8s`.
    pub fn from_env() -> Self {
        match std::env::var("BRR_IT_BACKEND").as_deref() {
            Err(_) | Ok("bare") => Self::Bare,
            Ok("k8s") => Self::K8s,
            Ok(other) => panic!("BRR_IT_BACKEND must be `bare` or `k8s`, got {other:?}"),
        }
    }
}

/// The RESP version the harness's connections negotiate, from
/// `BRR_IT_PROTOCOL` (`resp2` when unset). With `resp3`, every connection
/// opens with `HELLO 3`, so the whole suite runs as a RESP3 client would.
/// `tests/resp3.rs` makes its assertions on connections with an explicit
/// protocol, and only its setup follows this, so CI skips it in the RESP3
/// pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    Resp2,
    Resp3,
}

impl Protocol {
    /// From `BRR_IT_PROTOCOL` (`resp2` when unset).
    ///
    /// # Panics
    /// On any value other than `resp2` or `resp3`, including one that is
    /// not UTF-8.
    pub fn from_env() -> Self {
        match std::env::var("BRR_IT_PROTOCOL") {
            Err(std::env::VarError::NotPresent) => Self::Resp2,
            Ok(value) if value == "resp2" => Self::Resp2,
            Ok(value) if value == "resp3" => Self::Resp3,
            other => panic!("BRR_IT_PROTOCOL must be `resp2` or `resp3`, got {other:?}"),
        }
    }

    /// The `protocol` query parameter of a `redis://` URL.
    pub fn url_param(self) -> &'static str {
        match self {
            Self::Resp2 => "resp2",
            Self::Resp3 => "resp3",
        }
    }

    pub fn redis(self) -> redis::ProtocolVersion {
        match self {
            Self::Resp2 => redis::ProtocolVersion::RESP2,
            Self::Resp3 => redis::ProtocolVersion::RESP3,
        }
    }
}

/// For tests that need to reach the addresses brr advertises from the test
/// process (a cluster-aware client): true (after printing why) when the
/// backend is not bare. In k8s, nodes advertise pod addresses that only
/// resolve inside the kind cluster.
pub fn skip_unless_bare() -> bool {
    let skip = Backend::from_env() != Backend::Bare;
    if skip {
        eprintln!("SKIPPED: requires BRR_IT_BACKEND=bare");
    }
    skip
}

/// For tests that only make sense on Kubernetes: true (after printing why)
/// when the current backend is not k8s and the test should return early.
pub fn skip_unless_k8s() -> bool {
    let skip = Backend::from_env() != Backend::K8s;
    if skip {
        eprintln!("SKIPPED: requires BRR_IT_BACKEND=k8s");
    }
    skip
}

fn project_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root exists")
}

/// Per-test environment: backend, S3 bucket, working directory, and (k8s)
/// the kind cluster this test holds exclusively.
pub struct TestEnv {
    pub backend: Backend,
    pub s3: S3Store,
    work_dir: PathBuf,
    brr_binary: Option<PathBuf>,
    k8s: Option<k8s::K8sSlot>,
}

impl TestEnv {
    /// Prepare the environment for the test `name`.
    ///
    /// The working directory (`$BRR_IT_WORK_DIR`, default
    /// `$TMPDIR/brr-it`, then `<name>-<pid>`) holds generated data and each
    /// node's config and `brr.log`; it is kept after the run for debugging.
    pub async fn new(name: &str) -> anyhow::Result<Self> {
        let backend = Backend::from_env();
        let root = std::env::var_os("BRR_IT_WORK_DIR")
            .map_or_else(|| std::env::temp_dir().join("brr-it"), PathBuf::from);
        let work_dir = root.join(format!("{name}-{}", std::process::id()));
        std::fs::create_dir_all(&work_dir)
            .with_context(|| format!("create {}", work_dir.display()))?;

        match backend {
            Backend::Bare => Ok(Self {
                backend,
                s3: S3Store::start_minio("test-bucket").await?,
                work_dir,
                brr_binary: Some(bare::find_brr_binary(&project_root())?),
                k8s: None,
            }),
            Backend::K8s => {
                let slot = k8s::acquire_slot().await?;
                k8s::ensure_cluster(&project_root(), &slot.env).await?;
                let s3 = S3Store::connect(&slot.env.s3_endpoint(), k8s::BUCKET).await?;
                Ok(Self {
                    backend,
                    s3,
                    work_dir,
                    brr_binary: None,
                    k8s: Some(slot),
                })
            }
        }
    }

    /// `bare` on the bare backend, `k8s` on Kubernetes (for timeouts).
    pub fn by_backend<T>(&self, bare: T, k8s: T) -> T {
        match self.backend {
            Backend::Bare => bare,
            Backend::K8s => k8s,
        }
    }

    /// Directory whose contents mirror `s3://<bucket>/data/`.
    pub fn data_dir(&self) -> PathBuf {
        self.work_dir.join("data")
    }

    /// Generate a keyspace into [`Self::data_dir`].
    pub fn generate(&self, keyspace: &str, opts: &GenOpts) -> anyhow::Result<TestData> {
        data::generate(&self.data_dir(), keyspace, opts)
    }

    /// Sync [`Self::data_dir`] to S3.
    pub async fn upload(&self) -> anyhow::Result<()> {
        self.s3.upload(&self.data_dir()).await
    }

    /// Start a cluster and wait until it is healthy (30 s bare, 120 s k8s).
    pub async fn run_cluster(&self, topology: &TopologySpec) -> anyhow::Result<Cluster> {
        let timeout = self.by_backend(Duration::from_secs(30), Duration::from_secs(120));
        self.run_cluster_with_timeout(topology, timeout).await
    }

    pub async fn run_cluster_with_timeout(
        &self,
        topology: &TopologySpec,
        health_timeout: Duration,
    ) -> anyhow::Result<Cluster> {
        let cluster = match (&self.k8s, &self.brr_binary) {
            (Some(slot), _) => {
                k8s::start_cluster(&project_root(), &self.work_dir, topology, &slot.env)?
            }
            (None, Some(brr)) => bare::start_cluster(
                brr,
                &self.work_dir,
                &self.s3.manifest_url(),
                topology,
                &s3::brr_env(&self.s3.endpoint),
            )?,
            (None, None) => unreachable!("bare backend always resolves the brr binary"),
        };
        cluster.wait_for_healthy(health_timeout).await?;
        Ok(cluster)
    }
}

/// Shorthand for `Duration::from_secs`.
pub const fn secs(s: u64) -> Duration {
    Duration::from_secs(s)
}
