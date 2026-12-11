//! CPU threading layout for the server process.
//!
//! Computes a single, consistent thread-to-CPU assignment at startup so
//! that the data-plane (uring) and background (reconciliation) tiers never
//! duplicate decisions or read the environment independently.
//!
//! When pinning is enabled, the control-plane runtime is built with all
//! CPUs available so the initial-reconcile burst can use them. After
//! [`Coordinator::wait_for_initial_reconcile`] returns, [`transition_to_pinned`]
//! collapses every control-plane thread onto the background CPU. New
//! blocking-pool threads spawned after the transition self-pin via the
//! `on_thread_start` hook.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use brr_storage::cpu::{available_cpus, current_process_tids, pin_tid_to_cpu, pin_to_cpu};
use tracing::{info, warn};

/// Control-plane Tokio worker-thread override.
pub const CONTROL_PLANE_WORKER_THREADS_ENV: &str = "BRR_CONTROL_PLANE_WORKER_THREADS";

/// Control-plane Tokio blocking-pool override.
pub const CONTROL_PLANE_MAX_BLOCKING_THREADS_ENV: &str = "BRR_CONTROL_PLANE_MAX_BLOCKING_THREADS";

/// Default cap for Tokio's blocking pool on the control-plane runtime.
pub const DEFAULT_CONTROL_PLANE_MAX_BLOCKING_THREADS: usize = 32;

/// Sentinel meaning "no pinning yet" inside [`PIN_CPU`]. CPU IDs are small
/// non-negative integers, so `usize::MAX` is reserved.
const NO_PIN: usize = usize::MAX;

/// Background CPU the control plane should pin to, or [`NO_PIN`] before the
/// transition. Set by [`transition_to_pinned`] after initial reconcile; read by
/// every control-plane thread's `on_thread_start` hook.
static PIN_CPU: AtomicUsize = AtomicUsize::new(NO_PIN);

/// Thread-to-CPU assignment for the entire server process.
#[derive(Debug, Clone)]
pub struct ThreadingLayout {
    /// CPUs assigned to data-plane uring threads. Empty when pinning is off.
    pub data_plane_cpus: Vec<usize>,

    /// Number of data-plane uring threads.
    pub num_data_plane_threads: usize,

    /// CPU reserved for background work. `None` when pinning is off.
    pub background_cpu: Option<usize>,
}

/// Configuration for the single process-wide Tokio control-plane runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ControlPlaneRuntimeConfig {
    /// Number of Tokio scheduler worker threads.
    pub worker_threads: usize,
    /// Maximum number of Tokio blocking-pool threads.
    pub max_blocking_threads: usize,
    /// CPU reserved for control-plane work. `None` when pinning is off.
    pub background_cpu: Option<usize>,
}

type ThreadMain = Box<dyn FnOnce() + Send + 'static>;
type ThreadJoinResult = std::io::Result<std::thread::JoinHandle<()>>;
type SpawnResultSender = std::sync::mpsc::Sender<ThreadJoinResult>;

struct SpawnRequest {
    name: String,
    main: ThreadMain,
    result_tx: SpawnResultSender,
}

struct DataPlaneThreadLauncher {
    tx: std::sync::mpsc::Sender<SpawnRequest>,
}

static DATA_PLANE_THREAD_LAUNCHER: OnceLock<DataPlaneThreadLauncher> = OnceLock::new();

impl ThreadingLayout {
    /// Compute the threading layout from environment variables.
    ///
    /// Priority:
    /// 1. `BRR_NUM_THREADS` — explicit thread count, no pinning.
    /// 2. `BRR_PIN_CPUS=1` — one thread per CPU, last CPU reserved for
    ///    background work.
    /// 3. Default — one thread per available CPU.
    pub fn from_env() -> Self {
        Self::from_config_and_env(false)
    }

    /// Like [`from_env`], but treats `pin_from_config` as if `BRR_PIN_CPUS=1`
    /// had also been set. Either source can enable pinning; `BRR_NUM_THREADS`
    /// continues to win when present. Called from `main` after the TOML
    /// `[threading]` section is loaded so the runtime is built once with
    /// the right layout.
    pub fn from_config_and_env(pin_from_config: bool) -> Self {
        Self::from_params(
            parse_env_usize("BRR_NUM_THREADS"),
            pin_from_config || std::env::var("BRR_PIN_CPUS").as_deref() == Ok("1"),
            available_cpus(),
        )
    }

    /// Total CPUs visible to the process.
    ///
    /// When pinning is on, this is `data_plane_cpus.len() + 1` (the background
    /// CPU). When pinning is off, `num_data_plane_threads` was already set to
    /// the full CPU count. The control-plane runtime sizes its worker pool to
    /// this number so the initial-reconcile burst can spread across every
    /// available core.
    pub fn total_cpus(&self) -> usize {
        self.num_data_plane_threads + usize::from(self.background_cpu.is_some())
    }

    /// Compute layout from resolved parameters.
    ///
    /// Separated from [`from_env`] so the logic can be unit-tested without
    /// touching environment variables or reading the CPU topology.
    fn from_params(explicit_threads: Option<usize>, pin: bool, all_cpus: Vec<usize>) -> Self {
        // Explicit override wins.
        if let Some(n) = explicit_threads {
            info!("ThreadingLayout: BRR_NUM_THREADS={n}");
            return Self {
                data_plane_cpus: Vec::new(),
                num_data_plane_threads: n,
                background_cpu: None,
            };
        }

        let total = if all_cpus.is_empty() {
            std::thread::available_parallelism().map_or(4, std::num::NonZero::get)
        } else {
            all_cpus.len()
        };

        if pin && all_cpus.len() >= 2 {
            let background_cpu = *all_cpus.last().unwrap();
            let data_plane_cpus: Vec<usize> = all_cpus
                .into_iter()
                .filter(|&c| c != background_cpu)
                .collect();
            let n = data_plane_cpus.len();
            info!(
                "ThreadingLayout: pinned, {n} data-plane CPUs {:?}, background CPU {background_cpu}",
                data_plane_cpus,
            );
            Self {
                data_plane_cpus,
                num_data_plane_threads: n,
                background_cpu: Some(background_cpu),
            }
        } else {
            info!("ThreadingLayout: unpinned, {total} threads");
            Self {
                data_plane_cpus: Vec::new(),
                num_data_plane_threads: total,
                background_cpu: None,
            }
        }
    }
}

impl DataPlaneThreadLauncher {
    fn start() -> std::io::Result<Self> {
        let (tx, rx) = std::sync::mpsc::channel::<SpawnRequest>();
        std::thread::Builder::new()
            .name("brr-data-plane-launcher".to_string())
            .spawn(move || {
                while let Ok(request) = rx.recv() {
                    let result = std::thread::Builder::new()
                        .name(request.name)
                        .spawn(request.main);
                    let _ = request.result_tx.send(result);
                }
            })?;
        Ok(Self { tx })
    }

    fn spawn(
        &self,
        name: String,
        main: ThreadMain,
    ) -> std::io::Result<std::thread::JoinHandle<()>> {
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        self.tx
            .send(SpawnRequest {
                name,
                main,
                result_tx,
            })
            .map_err(|_| {
                std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "data-plane thread launcher stopped",
                )
            })?;
        result_rx.recv().map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "data-plane thread launcher stopped before returning a handle",
            )
        })?
    }
}

/// Start the normal-priority launcher used to create data-plane OS threads.
///
/// Production calls this before the control-plane runtime is built and
/// deprioritized. That keeps uring threads at the process baseline priority
/// even though the request to create them comes from a nice-10 Tokio worker.
pub fn install_data_plane_thread_launcher() -> std::io::Result<()> {
    if DATA_PLANE_THREAD_LAUNCHER.get().is_some() {
        return Ok(());
    }

    let launcher = DataPlaneThreadLauncher::start()?;
    let _ = DATA_PLANE_THREAD_LAUNCHER.set(launcher);
    Ok(())
}

/// Spawn a data-plane OS thread without inheriting control-plane priority.
pub fn spawn_data_plane_thread<F>(
    name: String,
    main: F,
) -> std::io::Result<std::thread::JoinHandle<()>>
where
    F: FnOnce() + Send + 'static,
{
    let main = Box::new(main);
    if let Some(launcher) = DATA_PLANE_THREAD_LAUNCHER.get() {
        launcher.spawn(name, main)
    } else {
        std::thread::Builder::new().name(name).spawn(main)
    }
}

impl ControlPlaneRuntimeConfig {
    /// Resolve control-plane runtime sizing from environment variables and the
    /// already-computed process threading layout.
    ///
    /// The worker count defaults to the total CPU count visible to the process
    /// so the unpinned initial-reconcile phase can use every core. After
    /// [`transition_to_pinned`] runs, the same workers collapse onto the
    /// background CPU; the extra ones park there at zero cost.
    pub fn from_env(threading: &ThreadingLayout) -> Self {
        let worker_threads = parse_env_positive_or_default(
            CONTROL_PLANE_WORKER_THREADS_ENV,
            threading.total_cpus().max(1),
        );
        let max_blocking_threads = parse_env_positive_or_default(
            CONTROL_PLANE_MAX_BLOCKING_THREADS_ENV,
            DEFAULT_CONTROL_PLANE_MAX_BLOCKING_THREADS,
        );

        Self {
            worker_threads,
            max_blocking_threads,
            background_cpu: threading.background_cpu,
        }
    }

    /// Build the process-wide Tokio runtime for all non-uring tasks.
    ///
    /// Workers and blocking-pool threads are deprioritized and registered for
    /// later pinning. They do NOT pin to `background_cpu` here — pinning is
    /// deferred until [`transition_to_pinned`] is called after initial
    /// reconcile, so the burst can use every core.
    pub fn build_runtime(&self) -> std::io::Result<tokio::runtime::Runtime> {
        if let Some(cpu) = self.background_cpu {
            info!(
                worker_threads = self.worker_threads,
                max_blocking_threads = self.max_blocking_threads,
                background_cpu = cpu,
                "Control-plane runtime: unpinned during initial reconcile; will pin to background CPU after"
            );
        } else {
            info!(
                worker_threads = self.worker_threads,
                max_blocking_threads = self.max_blocking_threads,
                "Control-plane runtime: unpinned"
            );
        }

        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(self.worker_threads)
            .max_blocking_threads(self.max_blocking_threads)
            .thread_name("brr-control")
            .on_thread_start(control_thread_start)
            .enable_all()
            .build()
    }

    /// Apply the same control-plane CPU and priority policy to the current
    /// non-worker thread. Pinning is deferred until [`transition_to_pinned`]
    /// runs.
    pub fn apply_to_current_thread(&self) {
        control_thread_start();
    }
}

/// Record `cpu` as the new pinning target, then pin every thread that
/// currently exists in this process to it.
///
/// Called after [`Coordinator::wait_for_initial_reconcile`] returns. The
/// invariant is closed by `/proc/self/task` enumeration: at this point in
/// startup the RESP data plane has not been spawned (that happens later in
/// `resp_server.start()`), so the only threads alive are control-plane —
/// Tokio workers, the blocking pool, `main`, and the data-plane launcher.
///
/// The `brr-data-plane-launcher` thread *is* pinned to `cpu` here. That is
/// intentional and harmless: it is an otherwise-idle thread whose only job is
/// to spawn uring threads. Those uring threads inherit its (now pinned)
/// affinity at clone time but immediately re-pin themselves to their own
/// data-plane CPU in `resp_protocol_server::net`, so the inherited affinity
/// never affects steady-state placement.
///
/// This function must only be called before the data plane starts. It is
/// `pub` for the crate's startup path; do not call it once uring threads
/// exist, or they will be swept onto the background CPU and only recover on
/// their next explicit re-pin.
///
/// Threads created *after* the atomic store self-pin via
/// [`control_thread_start`], closing the window for late blocking-pool growth.
pub fn transition_to_pinned(cpu: usize) {
    PIN_CPU.store(cpu, Ordering::Release);

    let tids = current_process_tids();
    let mut failed = 0_usize;
    for tid in &tids {
        if !pin_tid_to_cpu(*tid, cpu) {
            failed += 1;
        }
    }
    info!(
        cpu,
        threads = tids.len(),
        pin_failures = failed,
        "Control-plane runtime: transitioned to pinned"
    );
}

/// Tokio `on_thread_start` (and `apply_to_current_thread`) hook: deprioritize
/// the current thread, then self-pin if [`transition_to_pinned`] has already
/// run.
///
/// New threads that start *after* the atomic store observe the pinned CPU
/// here and self-pin. New threads that start *before* the store get pinned by
/// the `/proc/self/task` walk in [`transition_to_pinned`]. The two cases
/// together cover every thread without a registry.
fn control_thread_start() {
    brr_storage::runtime::deprioritize_current_thread();

    let cpu = PIN_CPU.load(Ordering::Acquire);
    if cpu != NO_PIN && !pin_to_cpu(cpu) {
        warn!("brr-control: failed to pin to CPU {cpu}");
    }
}

/// Test-only: reset the pinning state so a subsequent test starts unpinned.
///
/// Required because Rust integration test binaries share global state across
/// `#[test]` functions running in the same process.
#[cfg(test)]
pub(crate) fn reset_control_plane_state_for_tests() {
    PIN_CPU.store(NO_PIN, Ordering::Release);
}

fn parse_env_usize(name: &str) -> Option<usize> {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n: &usize| n > 0)
}

fn parse_env_positive_or_default(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(raw) => match raw.parse::<usize>() {
            Ok(value) if value > 0 => value,
            _ => {
                warn!(
                    env = name,
                    value = %raw,
                    default,
                    "Ignoring invalid control-plane runtime setting"
                );
                default
            }
        },
        Err(_) => default,
    }
}

#[cfg(test)]
mod tests;
