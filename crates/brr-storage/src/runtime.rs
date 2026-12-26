//! Control-plane thread priority helpers.
//!
//! The server process owns the Tokio runtime. This module only exposes the
//! OS-level deprioritization applied to every control-plane runtime thread so
//! background work does not compete with the serving tier for CPU or I/O.

/// Lower the current thread's CPU and I/O priority.
///
/// Called once per control-plane runtime worker and blocking-pool thread at
/// startup.
#[cfg(target_os = "linux")]
pub fn deprioritize_current_thread() {
    // Use setpriority rather than nice(2): nice increments the inherited
    // value, which would compound when Tokio creates blocking-pool threads
    // from already-deprioritized workers.
    // `None` targets the calling thread (pid 0).
    if rustix::process::setpriority_process(None, 10).is_err() {
        tracing::warn!("failed to set control-plane thread nice value to 10");
    }

    // Set I/O scheduling class to IDLE (class 3).
    // IOPRIO_WHO_PROCESS = 1 with id 0 is the calling thread.
    // Priority value = class << 13.  IDLE class ignores the data bits.
    // rustix has no ioprio_set wrapper, so this stays a raw syscall.
    let ioprio = 3_i32 << 13;
    #[allow(unsafe_code)]
    unsafe {
        libc::syscall(libc::SYS_ioprio_set, 1, 0, ioprio);
    }
}

#[cfg(not(target_os = "linux"))]
pub fn deprioritize_current_thread() {
    // No-op on non-Linux (macOS dev machines, etc.)
}

#[cfg(test)]
mod tests;
