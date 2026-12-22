//! Loopback ports leased exclusively to one node, across test processes.
//!
//! `brr` binds its RESP port with `SO_REUSEPORT`, so two nodes given the same
//! port both start, and the kernel splits connections between them. Picking a
//! port that is free right now is therefore not enough: it has to stay ours
//! until the node has stopped.

use std::fs::File;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, TcpListener};
use std::ops::Range;
use std::path::PathBuf;

use anyhow::{bail, Context};
use rustix::fs::{flock, FlockOperation};
use rustix::io::Errno;

/// Below the default ephemeral ranges of Linux (32768+) and macOS (49152+), so
/// the kernel never gives a leased port to an outgoing connection, a
/// `bind(0)`, or a container's published port; and below Kubernetes NodePorts
/// (30000+), which kind maps to the host.
const PORT_RANGE: Range<u16> = 20_000..30_000;

/// A port no other lease holder on this host uses until this is dropped.
#[derive(Debug)]
pub(crate) struct PortLease {
    port: u16,
    /// Holds the `flock`; the OS releases it if the process dies.
    _lock: File,
}

impl PortLease {
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// Lease `n` distinct loopback ports.
pub(crate) fn lease_ports(n: usize) -> anyhow::Result<Vec<PortLease>> {
    lease_from(PORT_RANGE, n)
}

fn lease_from(range: Range<u16>, n: usize) -> anyhow::Result<Vec<PortLease>> {
    let dir = lock_dir();
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let mut leases = Vec::with_capacity(n);
    for port in range.clone() {
        if leases.len() == n {
            break;
        }
        leases.extend(try_lease(port)?);
    }
    if leases.len() < n {
        bail!("only {} of {n} ports are free in {range:?}", leases.len());
    }
    Ok(leases)
}

/// Lease `port`, or `None` if it is leased or in use.
pub(crate) fn try_lease(port: u16) -> anyhow::Result<Option<PortLease>> {
    // Lock files are never deleted: a process could otherwise lock an unlinked
    // file while another locks its replacement.
    let path = lock_path(port);
    let lock = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    match flock(&lock, FlockOperation::NonBlockingLockExclusive) {
        Ok(()) => {}
        Err(Errno::WOULDBLOCK) => return Ok(None),
        Err(err) => return Err(err).with_context(|| format!("lock {}", path.display())),
    }
    // Something that takes no leases may be listening, such as a `brr` that
    // outlived a killed test. This bind does not set SO_REUSEPORT, so it fails
    // even if that listener did.
    match TcpListener::bind((Ipv4Addr::LOCALHOST, port)) {
        Ok(_) => Ok(Some(PortLease { port, _lock: lock })),
        Err(err) if err.kind() == ErrorKind::AddrInUse => Ok(None),
        Err(err) => Err(err).with_context(|| format!("probe port {port}")),
    }
}

/// Fixed rather than under `$TMPDIR`, which differs between shells and would
/// split the locks. Per user, because another user could not open the files
/// (and the kernel does not let two users share a port).
fn lock_dir() -> PathBuf {
    PathBuf::from(format!(
        "/tmp/brr-it-ports-{}",
        rustix::process::getuid().as_raw()
    ))
}

fn lock_path(port: u16) -> PathBuf {
    lock_dir().join(format!("{port}.lock"))
}

#[cfg(test)]
mod tests;
