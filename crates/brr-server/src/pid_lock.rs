//! Server-level PID lock file.
//!
//! Prevents multiple brr server instances from operating on the same data
//! directory simultaneously. Uses `flock(2)` for kernel-mediated mutual
//! exclusion — the lock is released automatically when the process exits
//! for any reason (clean shutdown, SIGKILL, crash, OOM-kill).
//!
//! The lock file is never deleted. Deletion introduces a race where two
//! processes can each `flock` different inodes at the same path. The
//! `flock` — not the file's existence — is what provides exclusion.
//!
//! See `docs/specs/pid-lock-file.md` for the full specification.

use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use tracing::info;

/// How long to wait for an existing lock holder to release the lock.
pub const LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// How frequently to retry acquiring the lock while waiting.
const POLL_INTERVAL: Duration = Duration::from_secs(1);

/// A held PID lock file.
///
/// The lock is held via `flock(2)` on the open file descriptor. Dropping
/// this struct closes the fd, which releases the lock. The file itself is
/// never deleted (see spec for rationale).
#[derive(Debug)]
pub struct PidLockFile {
    /// Kept open to hold the flock. Never read after acquisition.
    _file: File,
    _path: PathBuf,
}

impl PidLockFile {
    /// Acquire the PID lock file at `{data_dir}/brr.pid`.
    ///
    /// If another process holds the lock, waits up to `timeout` for it to
    /// be released. If the timeout expires, returns an error identifying
    /// the holding PID (if readable).
    pub fn acquire(data_dir: &Path, timeout: Duration) -> Result<Self> {
        let path = data_dir.join("brr.pid");

        // Ensure the data directory exists.
        std::fs::create_dir_all(data_dir)
            .with_context(|| format!("failed to create data directory: {}", data_dir.display()))?;

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .with_context(|| format!("failed to open PID lock file: {}", path.display()))?;

        let start = Instant::now();

        loop {
            // Try non-blocking exclusive lock. `EWOULDBLOCK` (== `EAGAIN`) means
            // another process holds the lock — wait or give up below. Any other
            // errno is a real failure. rustix returns the errno in the `Result`,
            // so there is no separate `last_os_error()` read that could be raced.
            match rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive) {
                Ok(()) => break,
                Err(rustix::io::Errno::WOULDBLOCK) => {}
                Err(err) => {
                    return Err(err).with_context(|| {
                        format!("flock failed on PID lock file: {}", path.display())
                    });
                }
            }

            // Lock is held by another process — wait or give up.
            if start.elapsed() >= timeout {
                let holder_pid = read_pid_from_file(&file).unwrap_or_else(|| "unknown".into());
                bail!(
                    "data directory is locked by another process (PID {holder_pid}): {}\n\
                     Waited {timeout:?} for the lock to be released.",
                    path.display()
                );
            }

            std::thread::sleep(POLL_INTERVAL);
        }

        // Lock acquired — write our PID.
        file.set_len(0)?;
        (&file).seek(SeekFrom::Start(0))?;
        writeln!(&file, "{}", std::process::id())?;

        info!(path = %path.display(), pid = std::process::id(), "Acquired PID lock");

        Ok(PidLockFile {
            _file: file,
            _path: path,
        })
    }
}

/// Read the PID string from a lock file for diagnostic messages.
fn read_pid_from_file(file: &File) -> Option<String> {
    let mut buf = String::new();
    let mut f: &File = file;
    f.seek(SeekFrom::Start(0)).ok()?;
    f.read_to_string(&mut buf).ok()?;
    let trimmed = buf.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

#[cfg(test)]
mod tests;
