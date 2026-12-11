use super::*;

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn with_control_plane_env<T>(
    worker_threads: Option<&str>,
    max_blocking_threads: Option<&str>,
    f: impl FnOnce() -> T,
) -> T {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let old_workers = std::env::var_os(CONTROL_PLANE_WORKER_THREADS_ENV);
    let old_blocking = std::env::var_os(CONTROL_PLANE_MAX_BLOCKING_THREADS_ENV);

    set_or_remove(CONTROL_PLANE_WORKER_THREADS_ENV, worker_threads);
    set_or_remove(CONTROL_PLANE_MAX_BLOCKING_THREADS_ENV, max_blocking_threads);
    let result = f();
    restore(CONTROL_PLANE_WORKER_THREADS_ENV, old_workers);
    restore(CONTROL_PLANE_MAX_BLOCKING_THREADS_ENV, old_blocking);
    result
}

fn set_or_remove(name: &str, value: Option<&str>) {
    match value {
        Some(value) => std::env::set_var(name, value),
        None => std::env::remove_var(name),
    }
}

fn restore(name: &str, value: Option<std::ffi::OsString>) {
    match value {
        Some(value) => std::env::set_var(name, value),
        None => std::env::remove_var(name),
    }
}

#[test]
fn explicit_thread_count() {
    let layout = ThreadingLayout::from_params(Some(4), false, vec![]);
    assert_eq!(layout.num_data_plane_threads, 4);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn explicit_overrides_pin() {
    let layout = ThreadingLayout::from_params(Some(2), true, vec![0, 1, 2, 3]);
    assert_eq!(layout.num_data_plane_threads, 2);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn unpinned_uses_cpu_count() {
    let layout = ThreadingLayout::from_params(None, false, vec![0, 1, 2, 3]);
    assert_eq!(layout.num_data_plane_threads, 4);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn pinned_reserves_last_cpu() {
    let layout = ThreadingLayout::from_params(None, true, vec![0, 1, 2, 3]);
    assert_eq!(layout.num_data_plane_threads, 3);
    assert_eq!(layout.data_plane_cpus, vec![0, 1, 2]);
    assert_eq!(layout.background_cpu, Some(3));
}

#[test]
fn pinned_needs_at_least_2_cpus() {
    let layout = ThreadingLayout::from_params(None, true, vec![0]);
    // Falls back to unpinned — single CPU can't be split.
    assert_eq!(layout.num_data_plane_threads, 1);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn pinned_with_exactly_2_cpus() {
    let layout = ThreadingLayout::from_params(None, true, vec![0, 1]);
    assert_eq!(layout.num_data_plane_threads, 1);
    assert_eq!(layout.data_plane_cpus, vec![0]);
    assert_eq!(layout.background_cpu, Some(1));
}

#[test]
fn empty_cpus_uses_parallelism_fallback() {
    let layout = ThreadingLayout::from_params(None, false, vec![]);
    // Falls back to available_parallelism or 4.
    assert!(layout.num_data_plane_threads >= 1);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn pinned_noncontiguous_cpus() {
    // Non-contiguous cpusets (e.g. 0,2,5,7) should pin correctly.
    let layout = ThreadingLayout::from_params(None, true, vec![0, 2, 5, 7]);
    assert_eq!(layout.num_data_plane_threads, 3);
    assert_eq!(layout.data_plane_cpus, vec![0, 2, 5]);
    assert_eq!(layout.background_cpu, Some(7));
}

// ---- from_config_and_env: config OR env triggers pinning ----------------

fn with_pin_env<T>(
    pin_env: Option<&str>,
    num_threads_env: Option<&str>,
    f: impl FnOnce() -> T,
) -> T {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let old_pin = std::env::var_os("BRR_PIN_CPUS");
    let old_threads = std::env::var_os("BRR_NUM_THREADS");

    set_or_remove("BRR_PIN_CPUS", pin_env);
    set_or_remove("BRR_NUM_THREADS", num_threads_env);
    let result = f();
    restore("BRR_PIN_CPUS", old_pin);
    restore("BRR_NUM_THREADS", old_threads);
    result
}

#[test]
fn from_config_and_env_no_pin_when_both_off() {
    let layout = with_pin_env(None, None, || ThreadingLayout::from_config_and_env(false));
    // With neither config nor env asking for pinning, the data_plane_cpus
    // set must be empty regardless of how many CPUs the host has.
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn from_config_and_env_pin_from_config_alone() {
    let layout = with_pin_env(None, None, || ThreadingLayout::from_config_and_env(true));
    // Pinning only kicks in when at least 2 CPUs are visible to the
    // process. Most CI runners have ≥ 2; gate the strong assertion on
    // that and otherwise just check we didn't crash.
    if available_cpus().len() >= 2 {
        assert!(!layout.data_plane_cpus.is_empty());
        assert!(layout.background_cpu.is_some());
    }
}

#[test]
fn from_config_and_env_pin_from_env_alone() {
    let layout = with_pin_env(Some("1"), None, || {
        ThreadingLayout::from_config_and_env(false)
    });
    if available_cpus().len() >= 2 {
        assert!(!layout.data_plane_cpus.is_empty());
        assert!(layout.background_cpu.is_some());
    }
}

#[test]
fn from_config_and_env_explicit_threads_disables_pin() {
    // `BRR_NUM_THREADS` wins over pinning from either source, matching the
    // documented priority in `ThreadingLayout::from_env`.
    let layout = with_pin_env(Some("1"), Some("4"), || {
        ThreadingLayout::from_config_and_env(true)
    });
    assert_eq!(layout.num_data_plane_threads, 4);
    assert!(layout.data_plane_cpus.is_empty());
    assert!(layout.background_cpu.is_none());
}

#[test]
fn control_plane_runtime_defaults_to_total_cpus() {
    // Pinned layout with 3 CPUs: 2 data-plane + 1 background = 3 total.
    // worker_threads should default to the full count so the initial-reconcile
    // burst can use every core; pinning collapses them later.
    let layout = ThreadingLayout::from_params(None, true, vec![0, 1, 2]);
    with_control_plane_env(None, None, || {
        let config = ControlPlaneRuntimeConfig::from_env(&layout);

        assert_eq!(config.worker_threads, 3);
        assert_eq!(config.max_blocking_threads, 32);
        assert_eq!(config.background_cpu, Some(2));
    });
}

#[test]
fn control_plane_runtime_defaults_when_unpinned() {
    let layout = ThreadingLayout::from_params(None, false, vec![0, 1, 2, 3]);
    with_control_plane_env(None, None, || {
        let config = ControlPlaneRuntimeConfig::from_env(&layout);

        assert_eq!(config.worker_threads, 4);
        assert_eq!(config.background_cpu, None);
    });
}

#[test]
fn control_plane_runtime_uses_env_overrides() {
    let layout = ThreadingLayout::from_params(None, false, vec![0, 1, 2]);
    with_control_plane_env(Some("4"), Some("12"), || {
        let config = ControlPlaneRuntimeConfig::from_env(&layout);

        assert_eq!(config.worker_threads, 4);
        assert_eq!(config.max_blocking_threads, 12);
        assert_eq!(config.background_cpu, None);
    });
}

#[test]
fn control_plane_runtime_ignores_invalid_env_overrides() {
    // Invalid env values fall back to the layout-derived default
    // (`total_cpus()`) for workers, and the constant default for blocking.
    let layout = ThreadingLayout::from_params(None, false, vec![0, 1, 2]);
    with_control_plane_env(Some("0"), Some("nope"), || {
        let config = ControlPlaneRuntimeConfig::from_env(&layout);

        assert_eq!(config.worker_threads, layout.total_cpus());
        assert_eq!(
            config.max_blocking_threads,
            DEFAULT_CONTROL_PLANE_MAX_BLOCKING_THREADS
        );
    });
}

#[test]
fn total_cpus_pinned() {
    let layout = ThreadingLayout::from_params(None, true, vec![0, 1, 2, 3]);
    assert_eq!(layout.total_cpus(), 4);
}

#[test]
fn total_cpus_unpinned() {
    let layout = ThreadingLayout::from_params(None, false, vec![0, 1, 2, 3]);
    assert_eq!(layout.total_cpus(), 4);
}

/// Read the kernel affinity mask of a specific TID and return the set of CPUs
/// it's allowed to run on. Used by the transition tests to verify that
/// `sched_setaffinity` actually landed.
#[cfg(target_os = "linux")]
fn cpus_allowed_for_tid(tid: libc::pid_t) -> std::collections::BTreeSet<usize> {
    #[allow(unsafe_code)]
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        let ret = libc::sched_getaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &mut set);
        if ret != 0 {
            return std::collections::BTreeSet::new();
        }
        (0..libc::CPU_SETSIZE as usize)
            .filter(|&cpu| libc::CPU_ISSET(cpu, &set))
            .collect()
    }
}

/// Set a thread's affinity to an arbitrary CPU set. Used by the test's restore
/// guard to undo the process-wide pinning that `transition_to_pinned` performs.
#[cfg(target_os = "linux")]
fn set_tid_affinity(tid: libc::pid_t, cpus: &[usize]) {
    #[allow(unsafe_code)]
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for &cpu in cpus {
            libc::CPU_SET(cpu, &mut set);
        }
        libc::sched_setaffinity(tid, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

/// RAII guard that restores every process thread's affinity to `cpus` on drop
/// — including on panic. `transition_to_pinned` walks `/proc/self/task` and
/// pins *every* thread in the test binary (cargo harness, peer-test runtimes,
/// etc.), so without this restore the pinning would leak past the test and
/// could serialize co-resident tests that cargo runs in parallel.
#[cfg(target_os = "linux")]
struct RestoreProcessAffinity {
    cpus: Vec<usize>,
}

#[cfg(target_os = "linux")]
impl Drop for RestoreProcessAffinity {
    fn drop(&mut self) {
        if self.cpus.is_empty() {
            return;
        }
        for tid in brr_storage::cpu::current_process_tids() {
            set_tid_affinity(tid, &self.cpus);
        }
    }
}

/// Build a control-plane runtime, run a representative mix of async and
/// blocking tasks to force workers + blocking-pool threads to actually run,
/// then call `transition_to_pinned` and confirm every thread in the process
/// now has the target CPU as its affinity.
///
/// Also verifies the late-arrival path: a blocking task spawned AFTER the
/// transition must come up already pinned via the `on_thread_start` hook.
///
/// `transition_to_pinned` pins *every* thread in this binary, so a
/// [`RestoreProcessAffinity`] guard puts affinities back to the full CPU set
/// when the test ends (or panics), keeping the test hermetic with respect to
/// other tests in the same binary.
#[cfg(target_os = "linux")]
#[test]
fn transition_to_pinned_pins_all_control_plane_threads() {
    let _guard = ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    reset_control_plane_state_for_tests();

    // Capture the process's full CPU set BEFORE any pinning, and arm a guard
    // that restores every thread to it on the way out (normal or panic).
    let restore = RestoreProcessAffinity {
        cpus: brr_storage::cpu::available_cpus(),
    };
    // Containers may exclude CPU 0 even when it exists on the host.
    let target_cpu = *restore.cpus.first().expect("at least one allowed CPU");

    // Build a small but real multi-thread runtime with the same on_thread_start
    // hook the production config installs.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(8)
        .thread_name("brr-control-test")
        .on_thread_start(control_thread_start)
        .enable_all()
        .build()
        .expect("build runtime");

    // SST metadata opens the reclaimer on the control plane before workers
    // start. Keep it alive and fence startup before checking its OS thread.
    let reclaimer = runtime.block_on(async {
        tokio::spawn(async { brr_sstfile::MmapReclaimer::shared().unwrap() })
            .await
            .unwrap()
    });
    runtime.block_on(reclaimer.drain()).unwrap();
    let reclaimer_tids: Vec<_> = brr_storage::cpu::current_process_tids()
        .into_iter()
        .filter(|tid| {
            std::fs::read_to_string(format!("/proc/self/task/{tid}/comm"))
                // Linux truncates thread names to 15 bytes.
                .is_ok_and(|name| name.trim() == "brr-mmap-reclai")
        })
        .collect();
    assert!(!reclaimer_tids.is_empty(), "expected a live mmap reclaimer");

    // Force every worker thread to actually run (so its on_thread_start fires)
    // and spawn a few blocking tasks so the blocking pool has live threads.
    // Collect each task's TID so we can verify it later.
    let (worker_tids, blocking_tids) = runtime.block_on(async {
        let mut blocking_handles = Vec::new();
        for _ in 0..4 {
            blocking_handles.push(tokio::task::spawn_blocking(|| {
                std::thread::sleep(std::time::Duration::from_millis(20));
                #[allow(unsafe_code)]
                unsafe {
                    libc::syscall(libc::SYS_gettid) as libc::pid_t
                }
            }));
        }
        // Async tasks bounce across worker threads; collect each worker's TID.
        let mut worker_handles = Vec::new();
        for _ in 0..16 {
            worker_handles.push(tokio::spawn(async {
                tokio::task::yield_now().await;
                #[allow(unsafe_code)]
                unsafe {
                    libc::syscall(libc::SYS_gettid) as libc::pid_t
                }
            }));
        }
        let mut workers = std::collections::BTreeSet::new();
        for h in worker_handles {
            workers.insert(h.await.unwrap());
        }
        let mut blockings = std::collections::BTreeSet::new();
        for h in blocking_handles {
            blockings.insert(h.await.unwrap());
        }
        (workers, blockings)
    });

    assert!(
        !worker_tids.is_empty() && !blocking_tids.is_empty(),
        "expected the runtime to have run async + blocking tasks"
    );

    // Pin every thread currently in this process.
    transition_to_pinned(target_cpu);

    // Every Tokio worker, blocking-pool thread, and mmap reclaimer must now
    // be on the target CPU.
    let expected: std::collections::BTreeSet<usize> = std::iter::once(target_cpu).collect();
    for tid in worker_tids
        .iter()
        .chain(blocking_tids.iter())
        .chain(reclaimer_tids.iter())
    {
        let allowed = cpus_allowed_for_tid(*tid);
        assert_eq!(
            allowed, expected,
            "TID {tid} should be pinned to CPU {target_cpu} but is on {allowed:?}"
        );
    }

    // Late-arrival: a blocking task scheduled *after* the transition forces a
    // fresh blocking-pool thread (the old ones idled out during the test). It
    // must come up already pinned because `control_thread_start` reads the
    // post-transition `PIN_CPU` atomic.
    let late_tid = runtime.block_on(async {
        tokio::task::spawn_blocking(|| {
            // Stay alive briefly to avoid being reused before sched_getaffinity
            // is called below.
            std::thread::sleep(std::time::Duration::from_millis(10));
            #[allow(unsafe_code)]
            unsafe {
                libc::syscall(libc::SYS_gettid) as libc::pid_t
            }
        })
        .await
        .unwrap()
    });
    let late_allowed = cpus_allowed_for_tid(late_tid);
    assert_eq!(
        late_allowed, expected,
        "late blocking thread TID {late_tid} should self-pin to CPU {target_cpu} but is on {late_allowed:?}"
    );

    // Tear the runtime down so its threads don't outlive the test.
    runtime.shutdown_timeout(std::time::Duration::from_secs(2));
    reset_control_plane_state_for_tests();
}

#[cfg(target_os = "linux")]
#[test]
fn data_plane_launcher_preserves_baseline_priority() {
    install_data_plane_thread_launcher().unwrap();

    let nice_value = std::thread::spawn(|| {
        brr_storage::runtime::deprioritize_current_thread();
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = spawn_data_plane_thread("brr-test-data-plane".to_string(), move || {
            tx.send(current_nice()).unwrap();
        })
        .unwrap();

        handle.join().unwrap();
        rx.recv().unwrap()
    })
    .join()
    .unwrap();

    assert_eq!(nice_value, 0);
}

#[cfg(target_os = "linux")]
fn current_nice() -> i32 {
    #[allow(unsafe_code)]
    unsafe {
        *libc::__errno_location() = 0;
        libc::getpriority(libc::PRIO_PROCESS, 0)
    }
}
