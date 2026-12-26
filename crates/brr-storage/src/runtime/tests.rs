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
    // IOPRIO_WHO_PROCESS = 1 with id 0 is the calling thread.
    #[allow(unsafe_code)] // rustix has no ioprio_get wrapper.
    let io_class = || unsafe { libc::syscall(libc::SYS_ioprio_get, 1, 0) } >> 13;
    let (before, after) = std::thread::spawn(move || {
        let before = io_class();
        deprioritize_current_thread();
        (before, io_class())
    })
    .join()
    .unwrap();

    assert_ne!(before, 3, "the thread must not start out idle");
    assert_eq!(after, 3, "IOPRIO_CLASS_IDLE");
}
