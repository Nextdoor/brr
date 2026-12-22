//! Unless noted, these lease from the real range and lock directory, so they cannot take a
//! port from an integration test running at the same time.

use std::collections::BTreeSet;
use std::time::{Duration, Instant};

use socket2::{Domain, Socket, Type};

use super::*;

#[test]
fn held_leases_are_never_handed_out_again() {
    // Nothing listens on the first batch, so only the locks keep the second
    // from getting the same ports.
    let first = lease_ports(8).unwrap();
    let second = lease_ports(8).unwrap();
    let ports: BTreeSet<u16> = first.iter().chain(&second).map(PortLease::port).collect();
    assert_eq!(ports.len(), 16, "{first:?} {second:?}");
    assert!(ports.iter().all(|p| PORT_RANGE.contains(p)), "{ports:?}");
}

/// Set in the child process of the test below, to the port it should lease.
const CHILD_PORT: &str = "BRR_IT_TEST_LEASE_PORT";

/// Whether a separate process can lease `port` right now.
fn another_process_can_lease(port: u16) -> bool {
    let out = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "ports::tests::a_lease_excludes_other_processes_until_dropped",
            "--nocapture",
        ])
        .env(CHILD_PORT, port.to_string())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(out.status.success(), "{out:?}");
    match (
        stdout.contains("child: leased"),
        stdout.contains("child: taken"),
    ) {
        (true, false) => true,
        (false, true) => false,
        _ => panic!("the child did not report one result: {out:?}"),
    }
}

/// Runs itself in a child process, since each integration test is a separate
/// process: a lock that only works within one would be useless.
#[test]
fn a_lease_excludes_other_processes_until_dropped() {
    if let Ok(port) = std::env::var(CHILD_PORT) {
        let lease = try_lease(port.parse().unwrap()).unwrap();
        println!(
            "child: {}",
            if lease.is_some() { "leased" } else { "taken" }
        );
        return;
    }
    // Below the real range, so no cluster can take the port once released.
    let lease = lease_from(PORT_RANGE.start - 100..PORT_RANGE.start, 1)
        .unwrap()
        .remove(0);
    let port = lease.port();
    // Nothing listens on the port, so only the lock can exclude the child.
    assert!(!another_process_can_lease(port));
    drop(lease);
    // Another run of this test may hold the port, but only briefly.
    let deadline = Instant::now() + Duration::from_secs(5);
    while !another_process_can_lease(port) {
        assert!(Instant::now() < deadline, "port {port} stayed leased");
    }
}

#[test]
fn a_port_with_a_reuseport_listener_is_skipped() {
    let lease = lease_ports(1).unwrap().remove(0);
    let port = lease.port();
    // Bound the way brr binds its RESP port.
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
    socket.set_reuse_address(true).unwrap();
    socket.set_reuse_port(true).unwrap();
    socket
        .bind(&std::net::SocketAddr::from((Ipv4Addr::LOCALHOST, port)).into())
        .unwrap();
    socket.listen(1).unwrap();
    drop(lease);

    assert!(try_lease(port).unwrap().is_none());
}

#[test]
fn too_few_free_ports_is_an_error() {
    let lease = lease_ports(1).unwrap().remove(0);
    let port = lease.port();
    let err = lease_from(port..port + 1, 1).unwrap_err();
    assert!(err.to_string().contains("only 0 of 1"), "{err}");
}
