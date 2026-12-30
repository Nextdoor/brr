//! Whether tests that need a Docker daemon can run.

use std::ffi::OsString;
use std::path::PathBuf;

/// Whether to run a test that needs Docker.
///
/// This looks where testcontainers looks: `DOCKER_HOST`, then the default,
/// rootless and Docker Desktop sockets. It does not read
/// `~/.testcontainers.properties`. A daemon that is configured but broken then
/// fails the test instead of skipping it. Without Docker the caller should
/// return early: this prints a message, because the test still reports `ok`.
///
/// # Panics
///
/// Panics when `CI` is set and there is no Docker, so CI cannot lose this
/// coverage unnoticed.
pub fn available() -> bool {
    let present = is_present(|name| std::env::var_os(name), |socket| socket.exists());
    if !present {
        let reason = "no Docker: DOCKER_HOST is not set and no Docker socket was found";
        assert!(std::env::var_os("CI").is_none(), "{reason}");
        eprintln!("SKIPPED: {reason}");
    }
    present
}

fn is_present(env: impl Fn(&str) -> Option<OsString>, exists: impl Fn(&PathBuf) -> bool) -> bool {
    let under = |var: &str, socket: &str| env(var).map(|dir| PathBuf::from(dir).join(socket));
    env("DOCKER_HOST").is_some()
        || [
            Some(PathBuf::from("/var/run/docker.sock")),
            under("XDG_RUNTIME_DIR", ".docker/run/docker.sock"),
            under("HOME", ".docker/run/docker.sock"),
            under("HOME", ".docker/desktop/docker.sock"),
        ]
        .iter()
        .flatten()
        .any(exists)
}

#[cfg(test)]
mod tests;
