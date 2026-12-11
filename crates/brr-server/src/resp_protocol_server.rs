//! RESP protocol server implementation.
//!
//! Handles TCP connections and RESP protocol handling.
//!
//! # Connection safety
//!
//! A misbehaving or adversarial client must not be able to degrade service for
//! other connections. The server must defend against the following threats:
//!
//! ## Slow readers
//!
//! A client that reads responses slowly (or stops reading entirely) causes the
//! TCP send buffer to fill. Once full, [`AsyncWriteExt::write_all`] will yield
//! indefinitely, pinning the connection's tokio task and holding its response
//! buffer in memory.
//!
//! **Required mitigation:** every `write_all` must be wrapped in a timeout. If
//! the write does not complete within [`ConnectionLimits::write_timeout`],
//! the connection is dropped.
//!
//! ## Idle connections
//!
//! A client that connects but never sends data (or sends a partial command and
//! goes silent) holds a task and a socket open forever.
//!
//! **Mitigation:** when [`ConnectionLimits::read_timeout_secs`] is non-zero,
//! every `read_buf` is wrapped in a timeout. If no data arrives within the
//! configured duration the connection is dropped. Defaults to 0 (disabled),
//! matching Valkey/DragonflyDB, since long-lived idle connections from
//! connection pools are expected and cheap (a 16 KiB read buffer + one fd
//! each).
//!
//! ## Connection floods
//!
//! Without a cap, an attacker can open enough connections to exhaust file
//! descriptors or memory, starving legitimate clients.
//!
//! **Required mitigation:** the accept loop enforces
//! [`ServerConfig::max_connections`] using a [`tokio::sync::Semaphore`].
//! When the limit is reached, new connections are accepted (so the client
//! gets a protocol-level error instead of a TCP timeout), sent
//! `-ERR max number of clients reached\r\n`, and closed. This matches
//! the accept-then-reject pattern used by Valkey and DragonflyDB.
//!
//! ## Read buffer overflow
//!
//! A client sending a huge incomplete RESP frame (or garbage data) can
//! grow the per-connection read buffer without bound.
//!
//! **Required mitigation:** after each `read_buf` call, if the buffer
//! exceeds [`ConnectionLimits::max_read_buffer_size`] the connection is
//! dropped. Well-behaved clients are unaffected because completed commands
//! are drained from the buffer each iteration.
//!
//! ## Pipeline bombs
//!
//! A single TCP segment can carry thousands of pipelined commands.  Without a
//! cap, parsing and executing all of them before writing anything causes
//! unbounded memory growth.
//!
//! **Required mitigation:** parse at most
//! [`ConnectionLimits::max_pipeline_depth`] commands per batch.  MGET keys
//! are also chunked to the same limit so a single command cannot issue an
//! unbounded DB lookup.  After each batch the response buffer is checked
//! against [`ConnectionLimits::client_output_buffer_limit`]; if it exceeds
//! the limit, responses are flushed before more commands are processed.
//!
//! ## Slow consumers (back-pressure)
//!
//! A client that pipelines commands faster than it reads responses can force
//! the server to buffer an arbitrary amount of response data.
//!
//! **Required mitigation:** when the per-connection response buffer exceeds
//! [`ConnectionLimits::client_output_buffer_limit`] (default 128 KiB),
//! flush with the short [`ConnectionLimits::client_stall_timeout_secs`]
//! (default 5 s).  No new commands are fetched until the flush completes.
//! If the client still isn't reading, the connection is dropped.
//!
//! ## Dead peers
//!
//! A remote host that crashes without closing the TCP connection leaves a
//! half-open socket that the server cannot detect through normal reads/writes.
//!
//! **Required mitigation:** enable `TCP_KEEPALIVE` on every accepted socket so
//! the OS probes idle connections and reaps dead ones.

pub(crate) mod commands;
mod keyspace;
mod net;
mod scan;
#[cfg(test)]
mod test_helpers;

pub use brr_storage::access::{AccessError, KeyspaceAccess, KeyspaceScanState, KeyspaceScanner};
pub use commands::execute_single;
pub use net::scheduling::SchedulingConfig;
pub use net::UringNetServer;

/// Re-exports for the connection-level fuzz harness (`crates/brr-server/fuzz`).
///
/// The connection handler and its per-thread state are otherwise crate-internal
/// (`net` is a private module). The fuzz target drives the real handler over a
/// loopback socket, so it needs to construct a [`ThreadState`] and call
/// [`handle_connection_uring`] directly. Gated behind the `fuzz` feature so this
/// surface only exists for fuzz builds.
#[cfg(feature = "fuzz")]
pub mod fuzz_support {
    use std::rc::Rc;

    use brr_storage::{Coordinator, EngineError};

    pub use super::net::connection::handle_connection_uring;
    pub use super::net::thread_state::ThreadState;

    /// Build a ready-to-use per-thread state backed by `coordinator`.
    ///
    /// Registers a single access worker and opens its initial keyspace handles,
    /// mirroring what a real data-plane thread does at startup. The coordinator's
    /// refresh-channel receiver is dropped — the fuzz harness never reconciles —
    /// so only the steady-state read path is exercised.
    ///
    /// Must be called inside a `compio` runtime: the engine handles it opens are
    /// runtime-bound.
    pub async fn make_thread_state(
        coordinator: &Coordinator,
        max_concurrent_reads: usize,
    ) -> Result<Rc<ThreadState>, EngineError> {
        let registration = coordinator.register_access_worker(0);
        let (state, _refresh_rx) =
            super::net::thread_state::create_thread_state(0, registration, max_concurrent_reads)
                .await?;
        Ok(Rc::new(state))
    }
}

use std::sync::atomic::AtomicUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_metrics::Metrics;
use brr_storage::Coordinator;
use tracing::info;

use crate::config::Config;
use crate::server_phase::{PhaseCell, ServerPhase};
use crate::topology::TopologyManager;

/// Configure TCP keepalive on an accepted socket.
///
/// Sets `SO_KEEPALIVE` with the given interval so the OS probes idle
/// connections and detects dead peers.
#[cfg(test)]
pub fn configure_keepalive(
    socket: &tokio::net::TcpStream,
    keepalive: Duration,
) -> std::io::Result<()> {
    use socket2::SockRef;
    let sock_ref = SockRef::from(socket);
    let ka = socket2::TcpKeepalive::new().with_time(keepalive);
    sock_ref.set_tcp_keepalive(&ka)
}

/// Server state shared across connections.
pub struct ServerState {
    /// Storage coordinator for keyspace lookups.
    pub coordinator: Arc<Coordinator>,
    /// Topology manager for cluster commands.
    pub topology_manager: Arc<TopologyManager>,
    /// Pre-resolved metric handles.
    pub metrics: &'static Metrics,
    /// Shard ID for MOVED redirect detection.
    pub shard_id: u32,
    /// Current process node ID within its local shard.
    ///
    /// Used during graceful shutdown to avoid redirecting local-shard traffic
    /// back to the withdrawing process.
    pub local_node_id: Option<String>,
    /// Availability zone from `[node]` config (populated at startup from the
    /// `TOPOLOGY_ZONE` env var). `None` when unset (non-K8s deployments);
    /// exposed via `INFO` only when present.
    pub availability_zone: Option<String>,
    /// Maximum time to wait for a response write to complete.
    ///
    /// Defends against slow readers: if a client's TCP receive window stays
    /// full for longer than this, the connection is dropped.
    pub write_timeout: Duration,
    /// Maximum time to wait for a client to send data.
    ///
    /// When `Some`, idle connections that send no data within this duration
    /// are dropped. `None` means disabled (the default), matching
    /// Valkey/DragonflyDB where long-lived idle connections are expected.
    pub read_timeout: Option<Duration>,
    /// Maximum pipelined commands parsed and executed per batch.
    ///
    /// Caps CPU and memory per batch cycle. Remaining unparsed data stays in
    /// the read buffer for the next iteration.
    pub max_pipeline_depth: usize,
    /// Maximum response buffer size (bytes) before forcing a flush.
    ///
    /// When serialized responses exceed this threshold the server writes them
    /// to the client before processing more commands, bounding per-connection
    /// memory and applying back-pressure to fast producers.
    pub client_output_buffer_limit: usize,
    /// Timeout for flushing when the output buffer hits its limit.
    ///
    /// Shorter than `write_timeout` so unresponsive clients are reaped
    /// quickly when they are blocking forward progress.
    pub client_stall_timeout: Duration,
    /// Maximum per-client read buffer size in bytes.
    ///
    /// If unparsed data in the read buffer exceeds this, the connection is
    /// dropped. Prevents unbounded memory growth from partial RESP frames.
    pub max_read_buffer_size: usize,
    /// Maximum concurrent block reads per uring thread.
    ///
    /// Bounds aggregate in-flight read buffer memory across all connections
    /// on a single thread. Passed to each uring thread to create a
    /// thread-local semaphore.
    pub max_concurrent_reads_per_thread: usize,
    /// Response size (bytes) at or above which a flush uses io_uring zero-copy
    /// send (`SEND_ZC`); `None` disables zero-copy and routes every flush
    /// through the ordinary vectored write.
    ///
    /// Derived from `[server].zerocopy_enabled` / `zerocopy_flush_threshold`:
    /// `Some(threshold)` when enabled, `None` when disabled — the same
    /// enabled-flag-folded-into-an-`Option` shape as `read_timeout`.
    pub zerocopy_flush_threshold: Option<usize>,
    /// Chunk-yield budget and executor event interval for the data-plane
    /// threads, resolved from `[server].chunk_yield*` / `uring_event_interval`.
    pub scheduling: SchedulingConfig,
    /// Instant when the server state was created, for uptime calculation.
    pub started_at: Instant,
    /// Current local server lifecycle phase.
    pub server_phase: Arc<PhaseCell>,
}

impl ServerState {
    #[inline]
    pub fn server_phase(&self) -> ServerPhase {
        self.server_phase.get()
    }

    #[inline]
    pub fn local_node_id(&self) -> Option<&str> {
        self.local_node_id.as_deref()
    }
}

/// RESP protocol server.
pub struct RespProtocolServer {
    coordinator: Arc<Coordinator>,
    topology_manager: Arc<TopologyManager>,
    config: Arc<Config>,
    /// CPU threading layout (thread counts, pinning, background CPU).
    threading: crate::threading::ThreadingLayout,
    /// Shared local server lifecycle phase.
    server_phase: Arc<PhaseCell>,
    /// Current process node ID within its local shard, when resolved.
    local_node_id: Option<String>,
    /// Aggregate active connection count across all uring threads.
    ///
    /// Created here so the shutdown orchestrator can poll it to decide when
    /// drain is complete, without the orchestrator owning the
    /// [`net::UringNetServer`] internals.
    active_connections: Arc<AtomicUsize>,
    /// Live connection count per uring thread, indexed by thread id.
    ///
    /// Maintained by the data plane's accept-time placement (see
    /// `net::balancer`); exposed so tests and diagnostics can read the
    /// per-thread spread directly.
    thread_connections: Arc<[AtomicUsize]>,
}

impl RespProtocolServer {
    /// Creates a new RESP protocol server.
    pub fn new(
        coordinator: Arc<Coordinator>,
        topology_manager: Arc<TopologyManager>,
        config: Config,
        threading: crate::threading::ThreadingLayout,
        server_phase: Arc<PhaseCell>,
    ) -> Self {
        Self::with_local_node_id(
            coordinator,
            topology_manager,
            config,
            threading,
            server_phase,
            None,
        )
    }

    /// Creates a new RESP protocol server with a resolved local node ID.
    pub fn with_local_node_id(
        coordinator: Arc<Coordinator>,
        topology_manager: Arc<TopologyManager>,
        config: Config,
        threading: crate::threading::ThreadingLayout,
        server_phase: Arc<PhaseCell>,
        local_node_id: Option<String>,
    ) -> Self {
        let thread_connections: Arc<[AtomicUsize]> = (0..threading.num_data_plane_threads)
            .map(|_| AtomicUsize::new(0))
            .collect();
        Self {
            coordinator,
            topology_manager,
            config: Arc::new(config),
            threading,
            server_phase,
            local_node_id,
            active_connections: Arc::new(AtomicUsize::new(0)),
            thread_connections,
        }
    }

    /// Returns a clone of the active-connection counter.
    ///
    /// The shutdown orchestrator polls this during `Draining` to decide when
    /// in-flight work has finished and the process can exit.
    pub fn active_connections(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.active_connections)
    }

    /// Returns the per-thread live connection counters, indexed by uring
    /// thread id. Their sum tracks [`Self::active_connections`].
    pub fn connections_by_thread(&self) -> Arc<[AtomicUsize]> {
        Arc::clone(&self.thread_connections)
    }

    /// Start the TCP data plane and return once the server is accepting.
    ///
    /// Spawns N OS threads with `SO_REUSEPORT` listeners. Each thread runs
    /// its own `compio` runtime and opens per-thread engine handles for
    /// all loaded keyspaces, enabling zero-dispatch reads.
    ///
    /// A background task on each thread awaits commands from the
    /// coordinator's SPSC channel and refreshes handles when reconciliation
    /// pushes a new engine snapshot.
    ///
    /// After spawning all threads, waits for every data-plane access worker to
    /// report readiness (all initial handles opened) and transitions the lifecycle
    /// phase to [`ServerPhase::Serving`]. Only then is the accept gate
    /// opened.
    ///
    /// The returned [`net::UringNetServer`] keeps the threads alive; the
    /// shutdown orchestrator drops it after drain completes (or at process
    /// exit on `ForceClose`).
    pub async fn start(&self) -> anyhow::Result<net::UringNetServer> {
        let limits = &self.config.server.connection_limits;
        let read_timeout = match limits.read_timeout_secs {
            0 => None,
            secs => Some(Duration::from_secs(secs)),
        };
        let zerocopy_flush_threshold = limits
            .zerocopy_enabled
            .then_some(limits.zerocopy_flush_threshold);
        let state = Arc::new(ServerState {
            coordinator: Arc::clone(&self.coordinator),
            topology_manager: Arc::clone(&self.topology_manager),
            metrics: brr_metrics::get(),
            shard_id: self.config.shard_id,
            local_node_id: self.local_node_id.clone(),
            availability_zone: self.config.node.availability_zone.clone(),
            write_timeout: Duration::from_secs(limits.write_timeout_secs),
            read_timeout,
            max_pipeline_depth: limits.max_pipeline_depth,
            client_output_buffer_limit: limits.client_output_buffer_limit,
            client_stall_timeout: Duration::from_secs(limits.client_stall_timeout_secs),
            max_read_buffer_size: limits.max_read_buffer_size,
            max_concurrent_reads_per_thread: limits.max_concurrent_reads_per_thread,
            zerocopy_flush_threshold,
            scheduling: SchedulingConfig::from_server_config(&self.config.server),
            started_at: Instant::now(),
            server_phase: Arc::clone(&self.server_phase),
        });

        let coordinator = Arc::clone(&state.coordinator);
        let num_threads = self.threading.num_data_plane_threads;

        // Tell the coordinator how many data-plane access workers to expect.
        // If any thread exits before registering (e.g. listener bind failure),
        // await_access_workers_ready will detect the mismatch.
        coordinator.set_expected_access_workers(num_threads);

        let server = net::UringNetServer::start(
            self.config.server.bind,
            state,
            net::AcceptSettings {
                max_connections: self.config.server.max_connections,
                keepalive_secs: limits.keepalive_secs,
                accept_balancing: self.config.server.accept_balancing,
            },
            &self.threading,
            Arc::clone(&self.active_connections),
            Arc::clone(&self.thread_connections),
            (self.config.server.stall_watch_threshold_ms > 0).then(|| {
                net::stall_watch::StallWatch::new(
                    num_threads,
                    Duration::from_millis(self.config.server.stall_watch_threshold_ms),
                )
            }),
        );

        // Wait for all N access workers to prove readiness. Fails if any
        // worker didn't register (bind failure) or didn't open handles.
        coordinator
            .await_access_workers_ready()
            .await
            .map_err(|e| anyhow::anyhow!("data-plane access initialization failed: {e}"))?;

        self.server_phase.set(ServerPhase::Serving);

        // All threads are ready — open the gate so they start accepting.
        server.open_serve_gate();

        info!("uring-net: data plane running");
        Ok(server)
    }
}

#[cfg(test)]
mod tests;
