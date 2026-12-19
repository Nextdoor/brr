//! Server startup logic.
//!
//! Extracted from `main.rs` so the production startup path is testable
//! without running the binary.

use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::runtime::Handle;
use tracing::{info, warn};

use brr_storage::Coordinator;

use crate::config::Config;
use crate::http_status::{BoundHttpStatusServer, HttpStatusServer};
use crate::pid_lock::PidLockFile;
use crate::resp_protocol_server::RespProtocolServer;
use crate::self_identity::SelfIdentity;
use crate::server_phase::{record_server_phase, PhaseCell, ServerPhase};
use crate::threading::ThreadingLayout;
use crate::topology::TopologyManager;

/// Install the metrics recorder and register every metric description.
///
/// `brr-metrics` owns the recorder, exporters, handles, and — now — the full
/// metric definition catalog (names, labels, descriptions). [`brr_metrics::init`]
/// installs the recorder and registers every metric's `# HELP` itself, so the
/// server no longer maintains its own description list.
fn init_metrics(init: &brr_metrics::MetricsInit) -> brr_metrics::MetricsHandles {
    brr_metrics::init(init)
}

type HttpStatusTask = tokio::task::JoinHandle<Result<()>>;

struct AbortOnDrop(Option<tokio::task::JoinHandle<()>>);

impl AbortOnDrop {
    async fn abort_and_wait(mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
            let _ = handle.await;
        }
    }
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Apply `BRR_BLOCK_CACHE=1` / `BRR_BLOCK_CACHE_SIZE` environment overrides.
///
/// This is intentionally env-var-only while the block cache is experimental
/// and not yet exposed in the TOML config.
fn apply_block_cache_env(config: &mut Config) {
    if std::env::var("BRR_BLOCK_CACHE").is_ok_and(|v| v == "1") {
        let storage = config.storage_mut();
        storage.experimental_block_cache = true;
        if let Ok(size) = std::env::var("BRR_BLOCK_CACHE_SIZE") {
            if let Ok(bytes) = size.parse::<u64>() {
                storage.block_cache_size = Some(bytes);
            }
        }
        info!(
            block_cache_size = ?config.storage().block_cache_size,
            "Block cache enabled via BRR_BLOCK_CACHE=1"
        );
    }
}

/// Apply the `BRR_ENABLE_MMAP` environment override (`1` on, `0` off).
///
/// `enable_mmap` is normally set via `[storage].enable_mmap` in the TOML
/// config, which `serve-in-place` doesn't read. This env var gives benchmarks
/// a way to toggle the mmap read path without constructing a full config.
fn apply_enable_mmap_env(config: &mut Config) {
    match std::env::var("BRR_ENABLE_MMAP").as_deref() {
        Ok("1") => {
            config.storage_mut().enable_mmap = true;
            info!("Mmap read path enabled via BRR_ENABLE_MMAP=1");
        }
        Ok("0") => {
            config.storage_mut().enable_mmap = false;
            info!("Mmap read path disabled via BRR_ENABLE_MMAP=0");
        }
        _ => {}
    }
}

/// Apply `BRR_DIRECT_IO=1` environment override.
///
/// `direct_io` is normally set via `[storage].direct_io` in the TOML config,
/// which `serve-in-place` doesn't read. This env var gives benchmarks a way
/// to toggle `O_DIRECT` without constructing a full config.
fn apply_direct_io_env(config: &mut Config) {
    if std::env::var("BRR_DIRECT_IO").is_ok_and(|v| v == "1") {
        config.storage_mut().direct_io = true;
        info!("Direct I/O enabled via BRR_DIRECT_IO=1");
    }
}

/// Apply `BRR_SKIP_CHECKSUMS=1` environment override.
///
/// SST checksum verification is normally controlled by
/// `[storage].verify_checksums` in the TOML config, which `serve-in-place`
/// doesn't read. This env var lets benchmarks skip the verification cost
/// without constructing a full config.
fn apply_skip_checksums_env(config: &mut Config) {
    if std::env::var("BRR_SKIP_CHECKSUMS").is_ok_and(|v| v == "1") {
        config.storage_mut().verify_checksums = false;
        info!("SST checksum verification disabled via BRR_SKIP_CHECKSUMS=1");
    }
}

/// Apply `BRR_NO_BLOOM=1` environment override.
///
/// Bloom filter use is normally controlled by `[storage].use_bloom_filters`
/// in the TOML config, which `serve-in-place` doesn't read. This env var
/// lets benchmarks take the filter loading and per-lookup probes out of the
/// read path without constructing a full config.
fn apply_no_bloom_env(config: &mut Config) {
    if std::env::var("BRR_NO_BLOOM").is_ok_and(|v| v == "1") {
        config.storage_mut().use_bloom_filters = false;
        info!("SST bloom filters disabled via BRR_NO_BLOOM=1");
    }
}

/// Apply `BRR_BLOOM_FIRST=1` environment override.
///
/// Bloom-first ordering is normally controlled by
/// `[storage].bloom_filters_first` in the TOML config, which
/// `serve-in-place` doesn't read. This env var lets benchmarks A/B the
/// probe ordering without constructing a full config. Inert when bloom
/// filters are disabled (`use_bloom_filters = false` / `BRR_NO_BLOOM=1`).
fn apply_bloom_first_env(config: &mut Config) {
    if std::env::var("BRR_BLOOM_FIRST").is_ok_and(|v| v == "1") {
        config.storage_mut().bloom_filters_first = true;
        info!("Bloom-first probe ordering enabled via BRR_BLOOM_FIRST=1");
    }
}

/// Apply zero-copy send environment overrides.
///
/// Zero-copy flush is normally controlled by `[server].zerocopy_enabled` and
/// `[server].zerocopy_flush_threshold` in the TOML config. These env vars let
/// the migration benchmark A/B zero-copy on/off and sweep the threshold
/// without constructing a full config (e.g. `serve-in-place`).
/// `BRR_ZEROCOPY=1` enables and `BRR_ZEROCOPY=0` disables, overriding the
/// TOML value either way; any other value leaves the config untouched.
fn apply_zerocopy_env(config: &mut Config) {
    let limits = &mut config.server.connection_limits;
    match std::env::var("BRR_ZEROCOPY").as_deref() {
        Ok("1") => {
            limits.zerocopy_enabled = true;
            info!("io_uring zero-copy send enabled via BRR_ZEROCOPY=1");
        }
        Ok("0") => {
            limits.zerocopy_enabled = false;
            info!("io_uring zero-copy send disabled via BRR_ZEROCOPY=0");
        }
        _ => {}
    }
    if let Some(bytes) = std::env::var("BRR_ZEROCOPY_FLUSH_THRESHOLD")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    {
        limits.zerocopy_flush_threshold = bytes;
        info!("io_uring zero-copy flush threshold set to {bytes} bytes via BRR_ZEROCOPY_FLUSH_THRESHOLD");
    }
}

/// Apply the data-plane scheduling experiment overrides.
///
/// Chunk yielding and the executor event interval are normally controlled by
/// `[server].chunk_yield`, `chunk_yield_budget` and `uring_event_interval` in
/// the TOML config. These env vars let a deployment or benchmark flip them
/// without a config change (e.g. `serve-in-place` or a pod env override):
/// `BRR_CHUNK_YIELD=1`/`0` enables/disables yielding, `BRR_CHUNK_YIELD_BUDGET`
/// sets the command budget, and `BRR_URING_EVENT_INTERVAL` sets the interval.
///
/// Unlike the boolean toggles above, a set-but-invalid value here is an error
/// rather than ignored: a typo in an A/B arm that silently ran the baseline
/// would corrupt the comparison, so startup fails with the offending variable
/// named before any data-plane thread is spawned.
fn apply_scheduling_env(config: &mut Config) -> Result<()> {
    let server = &mut config.server;
    if let Some(mode) = read_env("BRR_CHUNK_YIELD")? {
        server.chunk_yield = match mode.as_str() {
            "0" => false,
            "1" => true,
            _ => anyhow::bail!(
                "BRR_CHUNK_YIELD must be 0 or 1; poll-driver modes 2/3 were removed. \
                 Use BRR_URING_EVENT_INTERVAL to control runtime I/O polling"
            ),
        };
        info!(
            "chunk yield {} via BRR_CHUNK_YIELD={mode}",
            if server.chunk_yield {
                "enabled"
            } else {
                "disabled"
            }
        );
    }
    if let Some(budget) = read_env("BRR_CHUNK_YIELD_BUDGET")? {
        server.chunk_yield_budget = budget
            .parse()
            .context("BRR_CHUNK_YIELD_BUDGET must be a positive integer")?;
        info!(
            "chunk yield budget set to {} via BRR_CHUNK_YIELD_BUDGET",
            server.chunk_yield_budget
        );
    }
    if let Some(interval) = read_env("BRR_URING_EVENT_INTERVAL")? {
        server.uring_event_interval = Some(
            interval
                .parse()
                .context("BRR_URING_EVENT_INTERVAL must be a positive integer that fits in u32")?,
        );
        info!("io_uring executor event interval set to {interval} via BRR_URING_EVENT_INTERVAL");
    }
    Ok(())
}

/// Read an env var, distinguishing unset from set-but-unreadable (non-UTF-8).
fn read_env(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(anyhow::anyhow!("{name}: {error}")),
    }
}

/// Apply the accept-time connection balancing kill switch.
///
/// Least-connections placement is normally controlled by
/// `[server].accept_balancing`; `BRR_ACCEPT_BALANCING=0` disables it at startup
/// so kernel `SO_REUSEPORT` placement can be A/B'd without a config change.
fn apply_accept_balancing_env(config: &mut Config) {
    if std::env::var("BRR_ACCEPT_BALANCING").is_ok_and(|v| v == "0") {
        config.server.accept_balancing = false;
        info!("accept-time connection balancing disabled via BRR_ACCEPT_BALANCING=0");
    }
}

/// Environment variable populated by the Helm chart via the K8s downward API
/// (pod label `topology.kubernetes.io/zone`).
pub const TOPOLOGY_ZONE_ENV: &str = "TOPOLOGY_ZONE";

/// Apply the `TOPOLOGY_ZONE` environment override.
///
/// Captures the availability zone for the `INFO` Server section. Env-only by
/// design: the zone is pod placement, not deployment configuration, so it has
/// no TOML counterpart. Blank or whitespace-only values are treated as unset.
fn apply_topology_zone_env(config: &mut Config) {
    if let Ok(zone) = std::env::var(TOPOLOGY_ZONE_ENV) {
        let zone = zone.trim();
        if !zone.is_empty() {
            config.node.availability_zone = Some(zone.to_owned());
            info!(zone, "Availability zone set via {TOPOLOGY_ZONE_ENV}");
        }
    }
}

/// Environment variable carrying this pod's IPs, comma-separated, populated by
/// the Helm chart from the Kubernetes downward API (`status.podIPs`). Dual-stack
/// pods list one address per family.
const BRR_POD_IPS_ENV: &str = "BRR_POD_IPS";

/// Read this pod's IPs from [`BRR_POD_IPS_ENV`]. Unset yields none;
/// unparseable entries are skipped and logged.
fn pod_ips_from_env() -> Vec<IpAddr> {
    std::env::var(BRR_POD_IPS_ENV)
        .map(|raw| parse_pod_ips(&raw))
        .unwrap_or_default()
}

fn parse_pod_ips(raw: &str) -> Vec<IpAddr> {
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .filter_map(|entry| match entry.parse() {
            Ok(ip) => Some(ip),
            Err(e) => {
                warn!(value = %entry, error = %e, "ignoring unparseable {BRR_POD_IPS_ENV} entry");
                None
            }
        })
        .collect()
}

/// Build a [`crate::topology::k8s::SelfPin`] for the K8s topology watcher,
/// matching the same `host:port` identity the watcher would derive from the
/// EndpointSlice.
///
/// Returns `None` when self has no resolved hostname (the watcher requires
/// hostname-based identity, so without one we wouldn't be able to recognize
/// our own entry in the discovered set anyway). The pin is given `Online`
/// health; the watcher's `ensure_self_in_shard` is the only thing that
/// will write self while the pin is active.
///
/// `pod_ips` are this pod's IPs; the one of the configured family is
/// advertised the same way the watcher advertises a discovered pod. Once the watcher has discovered self, it
/// keeps self's last-known entry, so the pin's endpoint only shows when self
/// has never been discovered.
fn build_k8s_self_pin(
    k8s_cfg: &crate::topology::KubernetesTopologyConfig,
    shard_id: u32,
    self_identity: &SelfIdentity,
    pod_ips: &[IpAddr],
) -> Option<crate::topology::k8s::SelfPin> {
    let hostname = self_identity.hostname.as_deref()?;
    let shard_cfg = k8s_cfg.shards.get(shard_id as usize)?;
    let port = shard_cfg.port.unwrap_or(k8s_cfg.port);
    let dns_name = format!(
        "{hostname}.{}.{}.svc.{}",
        shard_cfg.service, k8s_cfg.namespace, k8s_cfg.cluster_domain
    );
    let ip = pod_ips
        .iter()
        .copied()
        .find(|ip| k8s_cfg.ip_family.matches(*ip));
    let host = crate::topology::k8s::advertised_host(
        k8s_cfg.preferred_endpoint_type,
        k8s_cfg.ip_family,
        &dns_name,
        ip,
    );
    Some(crate::topology::k8s::SelfPin {
        shard_id,
        node: crate::topology::Node {
            id: format!("{dns_name}:{port}"),
            host,
            port,
            health: crate::topology::NodeHealth::Online,
            ip,
            hostname: Some(dns_name),
        },
    })
}

fn validate_local_shard_id(shard_id: u32, shard_count: usize) -> Result<()> {
    let shard_count = u32::try_from(shard_count)
        .context("topology shard count exceeds supported range (u32::MAX)")?;
    if shard_id >= shard_count {
        anyhow::bail!(
            "invalid local shard_id {} for topology with {} shard(s)",
            shard_id,
            shard_count
        );
    }
    Ok(())
}

fn validate_self_identity_in_topology(
    topology_manager: &TopologyManager,
    shard_id: u32,
    self_identity: &SelfIdentity,
    bind_addr: SocketAddr,
) -> Result<String> {
    let topology = topology_manager.current();
    if let Some(node) = TopologyManager::self_node(
        &topology,
        shard_id,
        self_identity.hostname.as_deref(),
        bind_addr,
    ) {
        Ok(node.id.clone())
    } else {
        anyhow::bail!(
            "self identity must resolve this node within shard {}. \
             Set [node].hostname (or BRR_POD_NAME in Kubernetes), or leave hostname unset and use a specific bind address instead of {}",
            shard_id,
            bind_addr
        );
    }
}

fn spawn_http_status_task(http_server: BoundHttpStatusServer) -> HttpStatusTask {
    tokio::spawn(async move { http_server.run().await.context("HTTP status server failed") })
}

fn http_status_task_error(
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
) -> anyhow::Error {
    match result {
        Ok(Ok(())) => anyhow::anyhow!("HTTP status server exited unexpectedly"),
        Ok(Err(err)) => err.context("HTTP status server exited unexpectedly"),
        Err(join_err) => anyhow::anyhow!("HTTP status server task failed: {join_err}"),
    }
}

async fn abort_http_status_task(handle: HttpStatusTask) {
    handle.abort();
    match handle.await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => warn!("HTTP status server exited during shutdown: {err:#}"),
        Err(join_err) if join_err.is_cancelled() => {}
        Err(join_err) => warn!("HTTP status server task failed during shutdown: {join_err}"),
    }
}

async fn wait_for_shutdown_after_serving<F, Fut>(
    http_handle: &mut HttpStatusTask,
    mut shutdown_signal: F,
) where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let http_error = tokio::select! {
        () = shutdown_signal() => None,
        http_result = http_handle => Some(http_status_task_error(http_result)),
    };

    if let Some(err) = http_error {
        warn!(
            "HTTP status server exited after BRR entered serving; keeping RESP data plane up: {err:#}"
        );
        shutdown_signal().await;
    }
}

/// All configured components needed to enter the serving path.
///
/// Returned by [`setup_normal`] and [`setup_in_place`]. Pass to [`serve`] to
/// start the HTTP control plane, metrics housekeeping, and RESP data plane.
pub struct ServerSetup {
    pub coordinator: Arc<Coordinator>,
    pub topology_manager: Arc<TopologyManager>,
    pub config: Config,
    pub metrics_handles: brr_metrics::MetricsHandles,
    pub threading: ThreadingLayout,
    /// Shared local server lifecycle phase.
    pub server_phase: Arc<PhaseCell>,
    /// Resolved self identity for shutdown-time cluster rewrites.
    pub self_identity: SelfIdentity,
    /// Resolved node ID for this process within its local shard.
    pub local_node_id: String,
    /// Keeps the K8s topology watcher alive; dropping cancels it.
    _k8s_watcher: Option<crate::topology::k8s::K8sWatcherHandle>,
    /// Keeps the data-directory PID lock alive; dropping releases the flock.
    _pid_lock: PidLockFile,
    /// In-place block-cache maintenance task, when in-place mode enables the
    /// experimental block cache without `Coordinator::start_on`.
    _cache_background_task: Option<AbortOnDrop>,
}

/// Normal mode: load config, build topology, and start the coordinator.
///
/// Initial reconciliation remains the RESP data-plane startup gate, but it is
/// awaited in [`serve`] after the HTTP control plane and metrics housekeeping
/// loop have started so startup stalls remain observable.
pub async fn setup_normal(config_path: &Path) -> Result<ServerSetup> {
    let threading = ThreadingLayout::from_env();
    let handle = Handle::current();
    setup_normal_on_runtime(config_path, threading, &handle).await
}

/// Normal mode using the already-built process control-plane runtime.
pub async fn setup_normal_on_runtime(
    config_path: &Path,
    threading: ThreadingLayout,
    control_handle: &Handle,
) -> Result<ServerSetup> {
    info!("Starting BRR server");

    let config = Config::load(config_path)?;
    info!("Loaded configuration from {:?}", config_path);

    setup_normal_with_config(config, threading, control_handle).await
}

/// Normal mode starting from a fully-loaded [`Config`].
///
/// Used by `main` so the TOML file can be parsed once, before the Tokio
/// runtime is built, with the resulting `Config` driving both the runtime
/// (e.g. `[threading].pin_cpus`) and the rest of startup.
pub async fn setup_normal_with_config(
    mut config: Config,
    threading: ThreadingLayout,
    control_handle: &Handle,
) -> Result<ServerSetup> {
    apply_block_cache_env(&mut config);
    apply_enable_mmap_env(&mut config);
    apply_direct_io_env(&mut config);
    apply_skip_checksums_env(&mut config);
    apply_no_bloom_env(&mut config);
    apply_bloom_first_env(&mut config);
    apply_zerocopy_env(&mut config);
    apply_scheduling_env(&mut config)?;
    apply_accept_balancing_env(&mut config);
    apply_topology_zone_env(&mut config);

    // Acquire exclusive ownership of the data directory before any storage
    // initialization. See docs/specs/pid-lock-file.md.
    let pid_lock = PidLockFile::acquire(&config.storage().data_dir, crate::pid_lock::LOCK_TIMEOUT)
        .context("Failed to acquire PID lock on data directory")?;

    let metrics_handles = init_metrics(&config.metrics.to_init());
    record_server_phase(ServerPhase::Starting);

    let topology_manager = TopologyManager::new(config.topology.as_ref(), config.server.bind)
        .context("Failed to initialize topology")?;

    // Resolve self identity before starting the K8s watcher so we can pin
    // this node into its own shard. Without the pin, our `/startup` flip to
    // 503 during graceful shutdown propagates back through the watcher and
    // removes us from the local TopologyManager view, surfacing as
    // CLUSTERDOWN to in-flight clients we're trying to drain cleanly.
    let self_identity = SelfIdentity::resolve(&config.node, config.topology.as_ref())?;

    let k8s_watcher = if let Some(ref topo_cfg) = config.topology {
        if let Some(k8s_cfg) = topo_cfg.kubernetes_topology() {
            let self_pin = build_k8s_self_pin(
                &k8s_cfg,
                config.shard_id,
                &self_identity,
                &pod_ips_from_env(),
            );
            Some(
                crate::topology::k8s::start_k8s_watcher(
                    k8s_cfg,
                    topology_manager.topology_swap(),
                    self_pin,
                )
                .await
                .context("Failed to start Kubernetes topology watcher")?,
            )
        } else {
            None
        }
    } else {
        None
    };

    let mut reconciler_config = config.reconciler().clone();
    let known_shard_count = topology_manager.current().shards.len();
    reconciler_config.expected_slot_group_count = Some(config.num_slot_groups() as usize);

    validate_local_shard_id(config.shard_id, known_shard_count)?;

    let local_node_id = validate_self_identity_in_topology(
        &topology_manager,
        config.shard_id,
        &self_identity,
        config.server.bind,
    )?;

    if known_shard_count > 1 {
        reconciler_config.local_shard_id = Some(config.shard_id);
        reconciler_config.shard_count = Some(known_shard_count);
    }

    info!(
        known_shard_count,
        local_shard_id = ?reconciler_config.local_shard_id,
        "Configured reconciler shard settings"
    );

    let storage_config = config.storage().clone();
    let coordinator = Arc::new(Coordinator::with_reconciler_config(
        storage_config,
        reconciler_config,
    ));
    let server_phase = Arc::new(PhaseCell::new(ServerPhase::Starting));

    info!("Starting storage coordinator");
    coordinator
        .start_on(control_handle)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to start storage: {}", e))?;

    Ok(ServerSetup {
        coordinator,
        topology_manager,
        config,
        metrics_handles,
        threading,
        server_phase,
        self_identity,
        local_node_id,
        _k8s_watcher: k8s_watcher,
        _pid_lock: pid_lock,
        _cache_background_task: None,
    })
}

/// In-place mode: load SST files directly from a manifest path.
pub async fn setup_in_place(args: &[String]) -> Result<ServerSetup> {
    let threading = ThreadingLayout::from_env();
    let handle = Handle::current();
    setup_in_place_on_runtime(args, threading, &handle).await
}

/// In-place mode using the already-built process control-plane runtime.
pub async fn setup_in_place_on_runtime(
    args: &[String],
    threading: ThreadingLayout,
    control_handle: &Handle,
) -> Result<ServerSetup> {
    let in_place_args = crate::in_place::parse_args(args).context("failed to parse arguments")?;

    info!(
        manifest = %in_place_args.manifest.display(),
        bind = %in_place_args.bind,
        "Starting BRR server in in-place mode"
    );

    let data_dir = in_place_args
        .manifest
        .parent()
        .unwrap_or(std::env::temp_dir().as_path())
        .join("brr-inplace");

    let mut config = Config::for_in_place(in_place_args.bind, data_dir);

    apply_block_cache_env(&mut config);
    apply_enable_mmap_env(&mut config);
    apply_direct_io_env(&mut config);
    apply_skip_checksums_env(&mut config);
    apply_no_bloom_env(&mut config);
    apply_bloom_first_env(&mut config);
    apply_zerocopy_env(&mut config);
    apply_scheduling_env(&mut config)?;
    apply_accept_balancing_env(&mut config);
    apply_topology_zone_env(&mut config);

    let pid_lock = PidLockFile::acquire(&config.storage().data_dir, crate::pid_lock::LOCK_TIMEOUT)
        .context("Failed to acquire PID lock on data directory")?;

    let metrics_handles = init_metrics(&config.metrics.to_init());
    record_server_phase(ServerPhase::Starting);

    let topology_manager = TopologyManager::new(config.topology.as_ref(), config.server.bind)
        .context("Failed to initialize topology")?;

    // Create coordinator (no background polling — stores are registered
    // directly in in-place mode).
    let coordinator = Arc::new(Coordinator::new(config.storage().clone()));

    // Spawn the block cache background core on the control-plane runtime so it
    // does not compete with data-plane threads. The normal path does this
    // inside start_on(); in-place mode must do it explicitly.
    let cache_background_task = if config.storage().experimental_block_cache {
        coordinator
            .spawn_cache_background(control_handle)
            .map(|handle| AbortOnDrop(Some(handle)))
    } else {
        None
    };

    crate::in_place::init(&coordinator, &in_place_args.manifest).await?;
    let server_phase = Arc::new(PhaseCell::new(ServerPhase::Starting));

    info!(
        keyspaces = coordinator.keyspace_count(),
        "All keyspaces loaded, starting server"
    );

    let self_identity = SelfIdentity::resolve(&config.node, config.topology.as_ref())?;
    let local_node_id = validate_self_identity_in_topology(
        &topology_manager,
        config.shard_id,
        &self_identity,
        config.server.bind,
    )?;

    Ok(ServerSetup {
        coordinator,
        topology_manager,
        config,
        metrics_handles,
        threading,
        server_phase,
        self_identity,
        local_node_id,
        _k8s_watcher: None,
        _pid_lock: pid_lock,
        _cache_background_task: cache_background_task,
    })
}

/// Start HTTP status server, stats collection, and RESP protocol server.
///
/// Runs until SIGINT/SIGTERM, then drives the documented graceful shutdown
/// sequence (see `docs/specs/shard-server.md`):
///
/// 1. Phase → `Propagating`: `/startup` returns 503 so Kubernetes removes
///    the pod from Service endpoints. BRR continues accepting and serving
///    normally during this propagation window.
/// 2. Phase → `Draining`: stop accepting new client connections; existing
///    connections remain usable under draining routing rules until they close
///    or `drain_timeout` expires.
/// 3. Phase → `ForceClose` if drain timed out (best-effort logging).
/// 4. Stop the storage [`Coordinator`] (cancels and joins background tasks).
/// 5. Drop the [`UringNetServer`] and remaining `Arc`s — storage is unmapped
///    when its last reference goes away.
/// 6. PID lock releases when this function returns and `_pid_lock` is
///    dropped. Process exits with status 0.
pub async fn serve(setup: ServerSetup) -> Result<()> {
    let ServerSetup {
        coordinator,
        topology_manager,
        config,
        metrics_handles,
        threading,
        server_phase,
        self_identity,
        local_node_id,
        _k8s_watcher,
        _pid_lock,
        _cache_background_task: cache_background_task,
    } = setup;

    let prom_handle = metrics_handles.prometheus.clone();
    // This branch carries self identity through startup so both startup modes
    // validate it consistently.
    let _self_identity = self_identity;

    let propagation_delay = Duration::from_secs(config.server.propagation_delay_secs);
    let drain_timeout = Duration::from_secs(config.server.drain_timeout_secs);

    let http_server = HttpStatusServer::new(
        config.status.clone(),
        Arc::clone(&coordinator),
        metrics_handles.prometheus,
        Arc::clone(&server_phase),
    );
    let http_server = match http_server.bind().await {
        Ok(http_server) => http_server,
        Err(err) => {
            coordinator.stop_async().await;
            return Err(err.context("HTTP status server failed"));
        }
    };

    let mut http_handle = spawn_http_status_task(http_server);

    {
        // Metrics housekeeping: publish the per-worker metric aggregation
        // (drained on each worker) and run Prometheus upkeep on a fixed cadence.
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(5));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                brr_metrics::data_plane::publish();
                if let Some(ref prom) = prom_handle {
                    prom.run_upkeep();
                }
            }
        });
    }

    info!("Waiting for initial reconciliation before starting RESP data plane");
    tokio::select! {
        () = coordinator.wait_for_initial_reconcile() => {
            // Initial reconcile is the only window where we want the control
            // plane to use every available CPU. Now that it's done, collapse
            // workers + blocking threads onto the background CPU so the data
            // plane gets the rest uncontended.
            if let Some(cpu) = threading.background_cpu {
                crate::threading::transition_to_pinned(cpu);
            }
        }
        http_result = &mut http_handle => {
            coordinator.stop_async().await;
            return Err(http_status_task_error(http_result));
        }
        () = shutdown_signal() => {
            info!("Shutting down before RESP data plane startup completed");
            abort_http_status_task(http_handle).await;
            coordinator.stop_async().await;
            return Ok(());
        }
    }

    let resp_server = RespProtocolServer::with_local_node_id(
        Arc::clone(&coordinator),
        topology_manager,
        config,
        threading,
        Arc::clone(&server_phase),
        Some(local_node_id),
    );
    let active_connections = resp_server.active_connections();

    let net_server = tokio::select! {
        result = resp_server.start() => match result {
            Ok(net_server) => net_server,
            Err(err) => {
                abort_http_status_task(http_handle).await;
                coordinator.stop_async().await;
                return Err(err.context("RESP protocol server failed to start"));
            }
        },
        http_result = &mut http_handle => {
            coordinator.stop_async().await;
            return Err(http_status_task_error(http_result));
        }
        () = shutdown_signal() => {
            info!("Shutting down before RESP data plane startup completed");
            abort_http_status_task(http_handle).await;
            coordinator.stop_async().await;
            return Ok(());
        }
    };

    wait_for_shutdown_after_serving(&mut http_handle, shutdown_signal).await;

    info!("Shutdown signal received, beginning graceful shutdown");

    graceful_shutdown(
        &server_phase,
        &active_connections,
        &coordinator,
        propagation_delay,
        drain_timeout,
    )
    .await;

    // Release our handle to the uring server. The OS threads run their own
    // compio runtimes and aren't tied to this drop — by this point
    // their accept loops have observed phase ≥ Draining and returned, and
    // the connection tasks have decremented via their RAII guards. Any
    // residual sockets are torn down by process exit.
    drop(net_server);

    server_phase.set(ServerPhase::Done);
    if !http_handle.is_finished() {
        abort_http_status_task(http_handle).await;
    }
    if let Some(cache_task) = cache_background_task {
        cache_task.abort_and_wait().await;
    }
    info!("Shutdown complete");

    // _pid_lock and remaining Arcs (Coordinator, etc.) drop here, releasing
    // the flock and unmapping storage.
    Ok(())
}

/// Drive phase transitions and wait for in-flight work to drain.
///
/// Exposed at module scope so integration tests can exercise the full
/// shutdown sequence without raising real signals.
pub async fn graceful_shutdown(
    server_phase: &PhaseCell,
    active_connections: &AtomicUsize,
    coordinator: &Coordinator,
    propagation_delay: Duration,
    drain_timeout: Duration,
) {
    // Phase 1: stop advertising readiness so k8s drains us from Service
    // endpoints before we stop accepting connections.
    server_phase.set(ServerPhase::Propagating);
    info!(
        ?propagation_delay,
        "Phase: Propagating; /startup will return 503"
    );
    tokio::time::sleep(propagation_delay).await;

    // Phase 2: stop accepting and wait for in-flight work to finish.
    server_phase.set(ServerPhase::Draining);
    info!(
        active = active_connections.load(Ordering::SeqCst),
        ?drain_timeout,
        "Phase: Draining; waiting for connections"
    );

    let drain_deadline = tokio::time::Instant::now() + drain_timeout;
    let poll_interval = Duration::from_millis(100);
    while tokio::time::Instant::now() < drain_deadline {
        if active_connections.load(Ordering::SeqCst) == 0 {
            break;
        }
        tokio::time::sleep(poll_interval).await;
    }

    let remaining = active_connections.load(Ordering::SeqCst);
    if remaining == 0 {
        info!("Drain complete, no active connections");
    } else {
        warn!(
            remaining,
            "Drain timeout expired with active connections; force-closing"
        );
        server_phase.set(ServerPhase::ForceClose);
    }

    // Phase 3: stop background reconciliation. Coordinator::stop_async is
    // idempotent and waits briefly for background tasks to exit.
    info!("Stopping coordinator");
    coordinator.stop_async().await;
}

async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};

    let mut sigterm = signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received SIGINT");
        }
        _ = sigterm.recv() => {
            info!("Received SIGTERM");
        }
    }
}

#[cfg(test)]
mod tests;
