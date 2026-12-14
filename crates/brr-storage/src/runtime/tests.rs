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
