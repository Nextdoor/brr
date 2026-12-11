//! compio-based network data plane.
//!
//! Spawns N OS threads, each running its own `compio` io_uring runtime
//! with a `TcpListener` bound to the same address via `SO_REUSEPORT`.  The
//! kernel hashes each new connection to one listener; the accepting thread
//! then places it on the least-loaded thread (see [`balancer`]), handing the
//! socket over when that is not itself, so long-lived connections end up
//! evenly spread instead of frozen wherever the hash dealt them.
//!
//! Each accepted connection runs [`handle_connection_uring`] as a detached
//! `compio::runtime::spawn` local task (no Send bound, no cross-thread work
//! stealing). The handle is detached explicitly because compio cancels a
//! spawned task when its `JoinHandle` is dropped.
//!
//! ## Per-thread access
//!
//! Each thread materializes its own storage-owned `KeyspaceAccess` facade,
//! with runtime-local engine handles underneath. GET/MGET/EXISTS commands are
//! served directly without channel dispatch, achieving zero cross-thread
//! contention on the data path.
//!
//! ## Self-refreshing access
//!
//! The coordinator sends `Refresh` commands to each uring thread through
//! dedicated SPSC channels after each reconciliation. A background task on
//! each thread awaits commands, diffs by snapshot identity to detect which
//! keyspaces actually changed, and opens new engine handles only for those.
//! Each command carries a `oneshot::Sender` for the thread to report
//! completion or failure. Connection tasks see the new access facade on their next
//! batch cycle — zero overhead on the hot path.
//!
//! Control plane (topology, coordinator, metrics) is shared via `Arc` — only
//! the network IO and storage reads run on uring threads.

mod balancer;
pub(crate) mod connection;
pub(super) mod scheduling;
pub mod stall_watch;
pub mod thread_state;

use std::io;
use std::net::SocketAddr;
use std::os::fd::AsFd;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use brr_metrics::{ConnectionErrorKind, GaugeGuard, Metrics};
use brr_storage::cpu::pin_to_cpu;
use compio::driver::ProactorBuilder;
use compio::io::AsyncWriteExt;
use compio::runtime::{Runtime, RuntimeBuilder};
use tokio::sync::{mpsc, watch, Notify};
use tracing::{debug, error, info, warn};

use self::balancer::{AcceptBalancer, Handoff, ThreadSlot};
use self::connection::handle_connection_uring;
use self::scheduling::SchedulingConfig;
use self::stall_watch::StallWatch;
use self::thread_state::{command_loop, create_thread_state, ThreadState};
use super::ServerState;
use crate::threading::ThreadingLayout;

thread_local! {
    /// Per-data-plane-thread force-close signal.
    ///
    /// Connections enroll on their own thread's signal; the thread's accept
    /// loop fires it once it polls [`ServerPhase::ForceClose`](crate::server_phase::ServerPhase::ForceClose).
    /// Because the signal is fired from the same compio thread that the
    /// connections run on, the wakeup is a same-thread task-schedule — it never
    /// crosses the runtime boundary, so it is immune to the dropped-wakeup race
    /// a control-plane-fired (cross-runtime) `Notify` would hit under load.
    static FORCE_CLOSE: Rc<Notify> = Rc::new(Notify::new());
}

/// Handle to the calling thread's force-close signal, for a connection to
/// enroll on. Must be called from the data-plane thread the connection runs on.
pub(crate) fn local_force_close_signal() -> Rc<Notify> {
    FORCE_CLOSE.with(Rc::clone)
}

/// Wake every connection parked on the calling thread's force-close signal.
///
/// Called by a data-plane thread once it observes `ForceClose`, so the
/// connections it hosts tear down promptly instead of waiting for runtime
/// teardown. Same-thread, so the wakeup cannot be dropped.
pub(crate) fn signal_local_force_close() {
    FORCE_CLOSE.with(|n| n.notify_waiters());
}

/// How often an idle accept loop wakes to re-check the lifecycle phase.
///
/// The phase is published from the control-plane thread; this data-plane thread
/// observes it by polling, so the accept wait must be bounded — otherwise an
/// idle listener could sleep through the `Draining` transition indefinitely.
/// The interval only fires while a thread is parked with no incoming
/// connection, so the steady-state cost is a handful of wakeups per second per
/// idle thread; a busy thread accepts long before the backstop elapses.
const ACCEPT_PHASE_RECHECK_INTERVAL: Duration = Duration::from_millis(100);

/// Polling cadence and budget for the post-force-close grace: after waking its
/// connections, a draining thread waits up to `TICKS * TICK` for the active
/// counter to settle to zero before returning. Sized to cover a clean
/// connection teardown (which takes single-digit milliseconds) with generous
/// headroom for a loaded host, while still bounding how long a straggler can
/// delay the thread's exit.
const FORCE_CLOSE_GRACE_TICK: Duration = Duration::from_millis(5);
const FORCE_CLOSE_GRACE_TICKS: u32 = 100;

/// Accept-loop settings lifted from the `[server]` config section.
#[derive(Debug, Clone, Copy)]
pub struct AcceptSettings {
    /// Pod-wide cap on live connections; excess connections are told
    /// `-ERR max number of clients reached` and closed.
    pub max_connections: usize,
    /// TCP keepalive applied to every accepted socket, in seconds.
    pub keepalive_secs: u64,
    /// Place each accepted connection on the least-loaded data-plane thread
    /// instead of leaving it where the kernel's reuseport hash put it.
    pub accept_balancing: bool,
}

/// Uring-based network server.
///
/// Manages N OS threads, each with its own `compio` runtime and
/// `TcpListener`. Call [`UringNetServer::start`] to spawn the threads,
/// then [`UringNetServer::join`] or hold the handle until shutdown.
#[allow(dead_code)]
pub struct UringNetServer {
    threads: Vec<JoinHandle<()>>,
    /// Send `true` to ungate the accept loops once all threads are ready.
    /// Dropping without sending closes the channel, causing threads to exit.
    serve_gate_tx: watch::Sender<bool>,
}

impl UringNetServer {
    /// Start the uring network data plane.
    ///
    /// Thread count and CPU pinning are determined by the `threading` layout
    /// computed at startup. Each thread binds a `TcpListener` with
    /// `SO_REUSEPORT` on `bind_addr` and enters an accept loop.
    ///
    /// `thread_connections` holds one live-connection counter per thread
    /// (indexed by thread id); it is shared with the owner so the per-thread
    /// spread is observable. With `settings.accept_balancing` each accepted
    /// connection is placed on the least-loaded thread via a handoff channel; without it
    /// connections stay where the kernel's reuseport hash put them.
    ///
    /// Each thread receives commands from the coordinator through a dedicated
    /// SPSC channel and spawns a background task that processes refresh
    /// commands, opening fresh engine handles only for keyspaces whose
    /// snapshot changed.
    #[allow(clippy::needless_pass_by_value)]
    pub fn start(
        bind_addr: SocketAddr,
        state: Arc<ServerState>,
        settings: AcceptSettings,
        threading: &ThreadingLayout,
        active_connections: Arc<AtomicUsize>,
        thread_connections: Arc<[AtomicUsize]>,
        stall_watch: Option<Arc<StallWatch>>,
    ) -> Self {
        let n = threading.num_data_plane_threads;
        let cpus = &threading.data_plane_cpus;
        debug_assert_eq!(thread_connections.len(), n);
        let (balancer, handoff_receivers) =
            AcceptBalancer::new(thread_connections, settings.accept_balancing);
        let balancer = Arc::new(balancer);

        // Gate that prevents threads from accepting connections until the
        // server signals that all data-plane access workers are ready. Threads wait on
        // their receiver; the server sends `true` after await_access_workers_ready.
        let (serve_gate_tx, _) = watch::channel(false);

        info!(
            "Starting uring network data plane: {n} threads on {bind_addr} (pin={}, accept_balancing={})",
            if cpus.is_empty() {
                "off".to_string()
            } else {
                format!("cpus {cpus:?}")
            },
            settings.accept_balancing
        );

        if let Some(watch) = &stall_watch {
            if let Err(e) = stall_watch::spawn_watchdog(Arc::clone(watch), threading.background_cpu)
            {
                error!("failed to start the data-plane stall watch: {e}");
            }
        }

        let mut threads = Vec::with_capacity(n);
        for (thread_id, handoff_rx) in handoff_receivers.into_iter().enumerate() {
            let state = Arc::clone(&state);
            let stall_watch = stall_watch.clone();
            let active = Arc::clone(&active_connections);
            let balancer = Arc::clone(&balancer);
            let mut serve_gate_rx = serve_gate_tx.subscribe();
            let pin_cpu = if cpus.is_empty() {
                None
            } else {
                Some(cpus[thread_id % cpus.len()])
            };

            let handle = crate::threading::spawn_data_plane_thread(
                format!("brr-uring-net-{thread_id}"),
                move || {
                    // Pin this thread to a dedicated CPU core.
                    if let Some(cpu) = pin_cpu {
                        if pin_to_cpu(cpu) {
                            info!("uring thread {thread_id}: pinned to CPU {cpu}");
                        } else {
                            warn!("uring thread {thread_id}: failed to pin to CPU {cpu}");
                        }
                    }

                    let rt = match build_uring_runtime(&state.scheduling) {
                        Ok(rt) => rt,
                        Err(e) => {
                            error!(
                                "uring thread {thread_id}: failed to create io_uring runtime: {e}"
                            );
                            return;
                        }
                    };
                    rt.block_on(async move {
                        // Bind the listener BEFORE signaling readiness. If
                        // bind fails, the thread exits without ever being
                        // promoted into the coordinator's active worker list.
                        let listener = match bind_reuseport_listener(bind_addr, SNDBUF_SIZE) {
                            Ok(l) => l,
                            Err(e) => {
                                error!("uring thread {thread_id}: failed to bind {bind_addr}: {e}");
                                return;
                            }
                        };
                        info!("uring thread {thread_id}: listening on {bind_addr}");

                        let registration = state.coordinator.register_access_worker(thread_id);
                        let (thread_state, cmd_rx) = match create_thread_state(
                            thread_id,
                            registration,
                            state.max_concurrent_reads_per_thread,
                        )
                        .await
                        {
                            Ok(s) => s,
                            Err(e) => {
                                error!("uring thread {thread_id}: failed to init thread-local handles: {e}");
                                return;
                            }
                        };
                        let thread_state = Rc::new(thread_state);

                        // Background task: await commands from the coordinator's
                        // SPSC channel after reconciliation. Panics are not
                        // caught here: production builds abort the process on
                        // panic so the pod restarts instead of continuing with
                        // a dead refresh path.
                        let state_for_cmd = Rc::clone(&thread_state);
                        compio::runtime::spawn(async move {
                            command_loop(state_for_cmd, cmd_rx, thread_id).await;
                        })
                        .detach();

                        // Register this worker for the per-worker metric fold and
                        // drain its thread-local accumulator into the shared
                        // mirror on a fixed cadence. The drain runs on this same
                        // worker thread (compio tasks are thread-local), so the
                        // non-atomic local is never touched cross-thread. The
                        // flush task publishes the mirror (see startup.rs).
                        //
                        // The ticker exits once the lifecycle phase stops
                        // accepting connections: the accept loop performs the
                        // authoritative final fold synchronously on its way out
                        // (see `uring_accept_loop`), so there is no point spinning
                        // a second drainer through teardown, and the tail recorded
                        // since the last tick is never lost.
                        brr_metrics::data_plane::install();
                        let state_for_drain = Arc::clone(&state);
                        compio::runtime::spawn(async move {
                            loop {
                                compio::time::sleep(brr_metrics::data_plane::DRAIN_INTERVAL).await;
                                if state_for_drain.server_phase.get().stops_accepting_connections() {
                                    break;
                                }
                                brr_metrics::data_plane::drain_current_thread();
                            }
                        })
                        .detach();

                        // Wait for the server to signal that all threads are
                        // ready before accepting connections. This prevents a
                        // fast thread from serving while others are still
                        // bootstrapping or while startup ultimately fails.
                        loop {
                            if *serve_gate_rx.borrow() {
                                break;
                            }
                            if serve_gate_rx.changed().await.is_err() {
                                // Sender dropped — startup failed.
                                info!("uring thread {thread_id}: serve gate closed, exiting");
                                return;
                            }
                        }

                        if let Some(watch) = &stall_watch {
                            let heartbeat = watch.register(thread_id, pin_cpu);
                            let state_for_beat = Arc::clone(&state);
                            compio::runtime::spawn(async move {
                                while !state_for_beat.server_phase.get().stops_accepting_connections() {
                                    heartbeat.beat();
                                    compio::time::sleep(stall_watch::HEARTBEAT_INTERVAL).await;
                                }
                            })
                            .detach();
                        }

                        // Adoption loop for connections other acceptors hand to
                        // this thread. Runs beside the accept loop and exits on
                        // the same lifecycle phase.
                        let handoff_state = Arc::clone(&state);
                        let handoff_thread_state = Rc::clone(&thread_state);
                        compio::runtime::spawn(async move {
                            handoff_loop(thread_id, handoff_rx, handoff_state, handoff_thread_state)
                                .await;
                        })
                        .detach();

                        uring_accept_loop(
                            thread_id,
                            listener,
                            state,
                            settings,
                            active,
                            thread_state,
                            balancer,
                        )
                        .await;
                    });
                },
            )
            .expect("failed to spawn uring network thread");

            threads.push(handle);
        }

        Self {
            threads,
            serve_gate_tx,
        }
    }

    /// Signal all threads to begin accepting connections.
    ///
    /// Call this after `await_access_workers_ready` succeeds to ungate the accept loops.
    pub fn open_serve_gate(&self) {
        self.serve_gate_tx.send_replace(true);
        info!("uring-net: serve gate opened, all threads may accept connections");
    }

    /// Block until all uring network threads exit (e.g. on shutdown).
    #[allow(dead_code)]
    pub fn join(self) {
        for t in self.threads {
            let _ = t.join();
        }
    }
}

/// Accept loop for a single uring network thread.
///
/// The listener must already be bound — binding happens during thread
/// bootstrap before readiness is signaled, so a bind failure prevents
/// the thread from being promoted into the coordinator's active worker list.
///
/// The loop exits when the lifecycle phase starts stopping accepts. At that
/// point we want no new connections, even if some already-routed handshakes
/// briefly race the transition. `Propagating` does not stop accepts, since
/// k8s still needs a few seconds to remove the pod from Service endpoints;
/// refusing connections during that window would surface as user-visible
/// connection-refused errors.
async fn uring_accept_loop(
    thread_id: usize,
    listener: compio::net::TcpListener,
    state: Arc<ServerState>,
    settings: AcceptSettings,
    active_connections: Arc<AtomicUsize>,
    thread_state: Rc<ThreadState>,
    balancer: Arc<AcceptBalancer>,
) {
    let metrics: &'static Metrics = brr_metrics::get();
    let max_connections = settings.max_connections;
    let keepalive = Duration::from_secs(settings.keepalive_secs);
    let mut listener = Some(listener);

    // Run a connection on this thread with a slot already charged here. Used
    // for the local placement decision and for every fallback where a handoff
    // could not go ahead.
    let adopt_locally = |stream: compio::net::TcpStream,
                         peer_addr: SocketAddr,
                         pod_slot: ActiveConnectionGuard,
                         thread_slot: ThreadSlot| {
        spawn_connection(
            thread_id,
            Arc::clone(&state),
            Rc::clone(&thread_state),
            stream,
            peer_addr,
            pod_slot,
            thread_slot,
        );
    };

    loop {
        if state.server_phase.get().stops_accepting_connections() {
            info!(
                "uring thread {thread_id}: phase {:?}, accept loop exiting",
                state.server_phase.get()
            );
            drop(listener.take());
            wait_for_active_connections_to_drain(thread_id, &state, &active_connections).await;
            break;
        }

        let (stream, peer_addr) = match accept_with_phase_recheck(
            listener.as_ref().expect("listener should be present"),
            ACCEPT_PHASE_RECHECK_INTERVAL,
            thread_id,
        )
        .await
        {
            Ok(AcceptLoopEvent::Accepted(stream, peer_addr)) => (stream, peer_addr),
            Ok(AcceptLoopEvent::Recheck) => {
                // Backstop tick: loop back to re-read the phase. This is how an
                // idle listener learns it should stop accepting.
                continue;
            }
            Err(e) => {
                warn!("uring thread {thread_id}: accept error: {e}");
                continue;
            }
        };

        if state.server_phase.get().stops_accepting_connections() {
            debug!("uring thread {thread_id}: closing raced accepted connection from {peer_addr}");
            drop(stream);
            drop(listener.take());
            wait_for_active_connections_to_drain(thread_id, &state, &active_connections).await;
            break;
        }

        // Connection limit check (atomic counter, no semaphore needed since
        // compio tasks are single-threaded). We decide on the
        // pre-increment slot we just claimed via fetch_add — using a fresh
        // load here would observe other accept threads' increments and
        // reject extra connections at the boundary. The guard owns the
        // decrement: an early `continue` drops it here; the happy path
        // moves it into the spawned task so the decrement fires whenever
        // that task ends, including runtime teardown after force-close.
        let prev = active_connections.fetch_add(1, Ordering::SeqCst);
        let guard = ActiveConnectionGuard(Arc::clone(&active_connections));
        if prev >= max_connections {
            drop(guard);
            warn!("uring thread {thread_id}: connection limit reached, rejecting {peer_addr}");
            metrics.connections_rejected.increment(1);
            let mut stream = stream;
            let _ = stream
                .write_all(b"-ERR max number of clients reached\r\n".to_vec())
                .await;
            continue;
        }

        configure_accepted_socket(&stream, keepalive);
        metrics.connections_total.increment(1);

        // Placement: atomically reserve the least-loaded thread, ties staying
        // local. A compare-exchange retry prevents concurrent acceptors from
        // stampeding the same stale minimum.
        let thread_slot = balancer.claim_target(thread_id);
        let target = thread_slot.thread();
        if target == thread_id {
            adopt_locally(stream, peer_addr, guard, thread_slot);
            continue;
        }

        let std_stream = match dup_for_handoff(&stream) {
            Ok(s) => s,
            Err(e) => {
                warn!(
                    "uring thread {thread_id}: could not dup {peer_addr} for handoff to thread {target}: {e}; keeping it local"
                );
                drop(thread_slot);
                let local_slot = balancer.claim(thread_id);
                adopt_locally(stream, peer_addr, guard, local_slot);
                continue;
            }
        };
        // The dup carries the connection from here; release this thread's
        // descriptor so the socket has exactly one owner again.
        drop(stream);

        let handoff = Handoff {
            stream: std_stream,
            peer_addr,
            pod_slot: guard,
            thread_slot,
        };
        match balancer.hand_off(target, handoff) {
            Ok(()) => {
                metrics.connection_handoffs.increment(1);
                debug!("uring thread {thread_id}: handed {peer_addr} to thread {target}");
            }
            Err(handoff) => {
                // The target's adoption loop is gone (that thread is exiting).
                // Adopt the connection here instead of dropping it.
                let Handoff {
                    stream,
                    peer_addr,
                    pod_slot,
                    thread_slot,
                } = handoff;
                drop(thread_slot);
                match compio::net::TcpStream::from_std(stream) {
                    Ok(stream) => {
                        let local_slot = balancer.claim(thread_id);
                        adopt_locally(stream, peer_addr, pod_slot, local_slot);
                    }
                    Err(e) => warn!(
                        "uring thread {thread_id}: could not adopt {peer_addr} after a failed handoff to thread {target}: {e}"
                    ),
                }
            }
        }
    }

    // Authoritative final fold: the accept loop has exited (the phase stopped
    // accepting and connections have drained), so this worker will record no
    // more metrics. Fold the tail accumulated since the last periodic tick into
    // the shared mirror before the runtime tears down — this runs on the owning
    // thread, so the non-atomic local is safe to read, and the flush task's next
    // publish emits it. Without this, up to one drain interval of metrics would
    // be lost on every shutdown.
    brr_metrics::data_plane::drain_current_thread();
}

/// Run a connection on the calling data-plane thread as a detached task.
///
/// Shared by the accept loop (connections that stay local) and the handoff
/// loop (connections adopted from another acceptor). The pod-wide and
/// per-thread slots ride inside the task so both counts release whenever it
/// ends: clean close, error, or runtime teardown after force-close.
fn spawn_connection(
    thread_id: usize,
    state: Arc<ServerState>,
    thread_state: Rc<ThreadState>,
    stream: compio::net::TcpStream,
    peer_addr: SocketAddr,
    pod_slot: ActiveConnectionGuard,
    thread_slot: ThreadSlot,
) {
    debug_assert_eq!(
        thread_slot.thread(),
        thread_id,
        "connection slot charged to a different thread than the one running it"
    );
    let metrics: &'static Metrics = brr_metrics::get();
    // Per-thread `connection.active` series. Connections never migrate once
    // running, so the thread's gauge is exactly the connections it hosts.
    let connections_active = brr_metrics::connection_active_gauge(thread_id);

    compio::runtime::spawn(async move {
        let _pod_slot = pod_slot;
        let _thread_slot = thread_slot;
        let _conn_guard = GaugeGuard::new(connections_active);
        debug!("uring: connection from {peer_addr}");

        match handle_connection_uring(state, stream, thread_state).await {
            Ok(()) => {}
            Err(e) => {
                let kind = classify_connection_error(metrics, &e);
                match kind {
                    ConnectionErrorKind::Timeout | ConnectionErrorKind::BufferOverflow => {
                        warn!("uring: connection error from {peer_addr}: {e}");
                    }
                    ConnectionErrorKind::Io | ConnectionErrorKind::Panic => {
                        debug!("uring: connection error from {peer_addr}: {e}");
                    }
                }
            }
        }

        debug!("uring: connection closed: {peer_addr}");
    })
    .detach();
}

/// Duplicate an accepted socket into a plain `std` stream that can cross to
/// another thread.
///
/// compio's `TcpStream` cannot release its descriptor without closing it, so
/// the handoff carries a `dup`: the new descriptor refers to the same open
/// socket (options set by [`configure_accepted_socket`] included), and the
/// acceptor closes its own copy right after.
fn dup_for_handoff(stream: &compio::net::TcpStream) -> io::Result<std::net::TcpStream> {
    let fd = stream.as_fd().try_clone_to_owned()?;
    Ok(std::net::TcpStream::from(fd))
}

/// Adoption loop for connections other acceptors hand to this thread.
///
/// Delivery is the channel itself: the sender's `Waker::wake` crosses into
/// this thread's compio executor (a bounded foreign-wake queue that kicks the
/// parked driver), so a handed-off connection is adopted as soon as this
/// thread next runs, not after the timeout below. The timeout exists only so
/// an idle thread re-reads the lifecycle phase, exactly like the accept loop's
/// backstop; the `PhaseCell` / `FORCE_CLOSE` caveats about cross-runtime
/// wakeups concern those lifecycle signals and do not apply to the channel.
///
/// Mirrors the accept loop's lifecycle: it polls the phase on the same
/// backstop interval and stops adopting once the phase stops accepting.
/// A handoff that arrives after that point is dropped, which closes the socket
/// and releases both slots — the same fate as a connection that raced the
/// listener shutdown. Dropping the receiver makes any later `hand_off` to this
/// thread fail, and the acceptor then adopts that connection itself.
async fn handoff_loop(
    thread_id: usize,
    mut rx: mpsc::UnboundedReceiver<Handoff>,
    state: Arc<ServerState>,
    thread_state: Rc<ThreadState>,
) {
    loop {
        if state.server_phase.get().stops_accepting_connections() {
            info!(
                "uring thread {thread_id}: phase {:?}, handoff loop exiting",
                state.server_phase.get()
            );
            break;
        }

        let handoff = match compio::time::timeout(ACCEPT_PHASE_RECHECK_INTERVAL, rx.recv()).await {
            Ok(Some(handoff)) => handoff,
            // Every acceptor dropped its sender: the data plane is gone.
            Ok(None) => break,
            // Backstop tick: loop back to re-read the phase.
            Err(_elapsed) => continue,
        };

        if state.server_phase.get().stops_accepting_connections() {
            debug!(
                "uring thread {thread_id}: closing handed-off connection from {} that raced the phase change",
                handoff.peer_addr
            );
            drop(handoff);
            break;
        }

        let Handoff {
            stream,
            peer_addr,
            pod_slot,
            thread_slot,
        } = handoff;
        match compio::net::TcpStream::from_std(stream) {
            Ok(stream) => spawn_connection(
                thread_id,
                Arc::clone(&state),
                Rc::clone(&thread_state),
                stream,
                peer_addr,
                pod_slot,
                thread_slot,
            ),
            Err(e) => warn!(
                "uring thread {thread_id}: could not adopt handed-off connection from {peer_addr}: {e}"
            ),
        }
    }
}

enum AcceptLoopEvent {
    Accepted(compio::net::TcpStream, SocketAddr),
    /// The backstop timer fired with no connection ready; the caller should
    /// loop back and re-read the lifecycle phase.
    Recheck,
}

/// Wait for the next accepted connection, or wake after `recheck` so the caller
/// can re-read the lifecycle phase.
///
/// The phase is published from the control-plane thread; this data-plane thread
/// has no reliable cross-runtime wakeup, so it polls. Bounding the accept wait
/// guarantees an idle listener observes `Draining` within `recheck` instead of
/// sleeping on `accept` indefinitely.
///
/// compio submits `accept` to io_uring before the future completes. When the
/// backstop elapses we drop the accept future; compio's cancel-on-drop submits
/// an `ASYNC_CANCEL` for that SQE and owns the in-flight op until its
/// completion, so a connection that races the timeout is accepted and then
/// promptly closed by the runtime rather than leaked (the client reconnects).
/// This is the rare boundary case during the `Draining` transition only.
async fn accept_with_phase_recheck(
    listener: &compio::net::TcpListener,
    recheck: Duration,
    thread_id: usize,
) -> io::Result<AcceptLoopEvent> {
    match compio::time::timeout(recheck, listener.accept()).await {
        Ok(Ok((stream, peer_addr))) => Ok(AcceptLoopEvent::Accepted(stream, peer_addr)),
        Ok(Err(e)) => Err(e),
        Err(_elapsed) => {
            debug!("uring thread {thread_id}: accept backstop fired, re-checking phase");
            Ok(AcceptLoopEvent::Recheck)
        }
    }
}

async fn wait_for_active_connections_to_drain(
    thread_id: usize,
    state: &Arc<ServerState>,
    active_connections: &Arc<AtomicUsize>,
) {
    loop {
        let active = active_connections.load(Ordering::SeqCst);
        if active == 0 {
            info!("uring thread {thread_id}: all connections drained, exiting");
            return;
        }

        if state.server_phase.get().force_closes_connections() {
            info!(
                "uring thread {thread_id}: force-close reached with {active} active connection(s), exiting"
            );
            // Wake this thread's connections so they observe the force-close and
            // tear down their sockets. Same-thread, so the wakeup cannot be
            // dropped.
            signal_local_force_close();
            // Give the woken connections a bounded window to flush their
            // shutdown and decrement the active counter before we return —
            // returning ends the accept loop, which on the production path
            // lets the runtime drop. Without this grace the connections would
            // be abandoned mid-teardown. Connections still active past the
            // grace are stragglers the force-close contract abandons to
            // runtime/process teardown, so we never block shutdown on them.
            for _ in 0..FORCE_CLOSE_GRACE_TICKS {
                if active_connections.load(Ordering::SeqCst) == 0 {
                    break;
                }
                compio::time::sleep(FORCE_CLOSE_GRACE_TICK).await;
            }
            return;
        }

        compio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// RAII decrement of the active-connection counter.
///
/// Ensures the counter decrements when the spawned connection task ends —
/// whether the connection closed cleanly, errored, or was aborted because
/// the uring runtime was torn down after force-close. The shutdown
/// orchestrator polls this counter while waiting for "drain done."
struct ActiveConnectionGuard(Arc<AtomicUsize>);

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Classify a connection error, bump the matching metric, and return the kind
/// so callers can decide how loudly to log it.
fn classify_connection_error(metrics: &Metrics, error: &anyhow::Error) -> ConnectionErrorKind {
    let msg = error.to_string();
    let kind = if msg.contains("timeout") || msg.contains("TimedOut") {
        ConnectionErrorKind::Timeout
    } else if msg.contains("buffer exceeded") || msg.contains("buffer full") {
        ConnectionErrorKind::BufferOverflow
    } else {
        ConnectionErrorKind::Io
    };
    metrics.connection_error(kind).increment(1);
    kind
}

/// Build a tuned io_uring runtime for the network data plane.
///
/// - **1024 SQ entries** (up from default 256): more headroom for concurrent
///   connections submitting reads, writes, and accepts simultaneously.
/// - **`SINGLE_ISSUER`** (6.0+): tells the kernel this ring is used by one
///   thread only, removing internal locking on the SQ path.
/// - **`DEFER_TASKRUN`** (6.1+): process completions inline at the thread's own
///   `io_uring_enter()` instead of via per-completion task_work. See the body.
fn build_uring_runtime(scheduling: &SchedulingConfig) -> std::io::Result<Runtime> {
    if scheduling.is_enabled() {
        info!(?scheduling, "Data-plane scheduling experiment enabled");
    }
    // By default, io_uring delivers each completion to the waiting thread through
    // the kernel's task_work mechanism: the completion is queued onto the thread
    // and run at a kernel boundary, frequently after an inter-processor interrupt
    // to make the thread notice it. That is bookkeeping paid once per completion,
    // on the reap hot path.
    //
    // DEFER_TASKRUN changes the contract: completions are not processed until the
    // owning thread itself next calls `io_uring_enter()` with GETEVENTS, where the
    // kernel drains them from a lock-free list inline. A thread-per-core data plane
    // is the exact shape this is built for — each worker owns its ring, is the sole
    // submitter and the sole reaper, and already blocks in `io_uring_enter(GETEVENTS)`
    // every time it parks. So completions are handled at the wait the thread was
    // going to perform anyway, with no task_work queueing and no IPI. On the read
    // hot path this measured ~14% less CPU per completion.
    //
    // DEFER_TASKRUN requires SINGLE_ISSUER and that the submitting thread is also
    // the waiting thread; both hold here. It needs kernel 6.1+; if that is
    // unavailable we retry with SINGLE_ISSUER alone (6.0+) and finally a default
    // ring, so every kernel keeps at least the behavior it had before. compio
    // applies these as io_uring setup flags, so `build()` surfaces a kernel
    // rejection as an error we can fall back on.
    let build = |configure: fn(&mut ProactorBuilder)| {
        let mut pb = ProactorBuilder::new();
        pb.capacity(1024);
        configure(&mut pb);
        let mut builder = RuntimeBuilder::new();
        builder.with_proactor(pb);
        scheduling.configure_runtime(&mut builder);
        builder.build()
    };

    build(|b| {
        b.single_issuer(true).defer_taskrun(true);
    })
    .or_else(|e| {
        info!(
            "io_uring SINGLE_ISSUER+DEFER_TASKRUN unavailable ({e}); retrying with SINGLE_ISSUER"
        );
        build(|b| {
            b.single_issuer(true);
        })
    })
    .or_else(|e| {
        info!("io_uring SINGLE_ISSUER unavailable ({e}); using default ring");
        build(|_| {})
    })
}

/// Backlog passed to `listen(2)` for each data-plane listener. The kernel
/// clamps this to `net.core.somaxconn`; 1024 matches the SQ depth so a burst of
/// pending handshakes is not the bottleneck.
const LISTEN_BACKLOG: i32 = 1024;

/// Build a `SO_REUSEPORT` TCP listener with a tuned send buffer, then hand it to
/// compio.
///
/// compio's `TcpListener::bind` sets `SO_REUSEADDR` but not `SO_REUSEPORT`, and
/// exposes no send-buffer knob, so we construct the socket with `socket2`,
/// set the options before `bind`, and attach the resulting listener to the
/// current compio runtime via `from_std`. Accepted Linux TCP sockets inherit
/// the listener's `SO_SNDBUF`.
fn bind_reuseport_listener(
    addr: SocketAddr,
    send_buf_size: usize,
) -> io::Result<compio::net::TcpListener> {
    use socket2::{Domain, Protocol, Socket, Type};

    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_send_buffer_size(send_buf_size)?;
    socket.bind(&addr.into())?;
    socket.listen(LISTEN_BACKLOG)?;
    compio::net::TcpListener::from_std(std::net::TcpListener::from(socket))
}

// ---------------------------------------------------------------------------
// Per-connection socket tuning
// ---------------------------------------------------------------------------

/// Send buffer size configured on data-plane listeners.
///
/// Linux defaults to ~16 KB (effective ~32 KB with sk_wmem_alloc overhead).
/// Our `client_output_buffer_limit` is 128 KB, so a single `writev` can
/// exceed the default and trigger a partial write (expensive copy + retry).
/// 256 KB gives comfortable headroom.
///
/// This is applied to the listening socket via `socket2` instead of raw socket
/// mutation. Accepted Linux TCP sockets inherit the listener's buffer sizing.
const SNDBUF_SIZE: usize = 256 * 1024;

/// Configure per-connection socket options on a freshly accepted stream.
///
/// `set_nodelay` is exposed directly by compio; keepalive is not, so it is set
/// through a borrowed `socket2::SockRef` over the accepted fd (the `TcpStream`
/// retains ownership and closing).
fn configure_accepted_socket(stream: &compio::net::TcpStream, keepalive: Duration) {
    if let Err(e) = stream.set_nodelay(true) {
        warn!("failed to set TCP_NODELAY: {e}");
    }
    let keepalive_cfg = socket2::TcpKeepalive::new().with_time(keepalive);
    if let Err(e) = socket2::SockRef::from(stream).set_tcp_keepalive(&keepalive_cfg) {
        warn!("failed to set TCP keepalive: {e}");
    }
}

#[cfg(test)]
mod tests;
