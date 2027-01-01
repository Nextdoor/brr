use super::*;

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "calls setpriority, which Miri does not support")]
fn test_deprioritize_sets_nice_value() {
    let nice_value = std::thread::spawn(|| {
        deprioritize_current_thread();
        // `None` reads the calling thread's nice value. rustix returns a
        // Result, so the libc errno-disambiguation dance isn't needed.
        rustix::process::getpriority_process(None).expect("getpriority_process should succeed")
    })
    .join()
    .expect("priority test thread should not panic");

    assert_eq!(
        nice_value, 10,
        "control-plane thread should have nice value 10"
    );
}

#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "calls ioprio_set, which Miri does not support")]
fn test_deprioritize_sets_idle_io_class() {
    const BEST_EFFORT: i64 = 2;
    const IDLE: i64 = 3;

    // IOPRIO_WHO_PROCESS = 1 with id 0 is the calling thread. rustix has no
    // ioprio wrappers.
    #[allow(unsafe_code)]
    let io_class = || unsafe { libc::syscall(libc::SYS_ioprio_get, 1, 0) } >> 13;
    #[allow(unsafe_code)]
    let set_io_class =
        |class: i64| unsafe { libc::syscall(libc::SYS_ioprio_set, 1, 0, class << 13) };

    std::thread::spawn(move || {
        // The thread inherits its class, which may already be idle.
        assert_eq!(set_io_class(BEST_EFFORT), 0);
        assert_eq!(io_class(), BEST_EFFORT);

        deprioritize_current_thread();
        assert_eq!(io_class(), IDLE);
    })
    .join()
    .unwrap();
}

/// A thread already nicer than 10 may not raise its priority back without
/// privileges. The call then changes nothing and must not panic.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "calls setpriority, which Miri does not support")]
fn test_a_refused_nice_value_leaves_the_thread_running() {
    std::thread::spawn(|| {
        rustix::process::setpriority_process(None, 19).unwrap();
        // Whether this thread may raise its priority depends on the host.
        let allowed = rustix::process::setpriority_process(None, 18).is_ok();
        rustix::process::setpriority_process(None, 19).unwrap();
        deprioritize_current_thread();
        assert_eq!(
            rustix::process::getpriority_process(None).unwrap(),
            if allowed { 10 } else { 19 },
        );
    })
    .join()
    .unwrap();
}
