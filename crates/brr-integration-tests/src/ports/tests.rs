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

#[test]
fn dropping_a_lease_releases_its_lock() {
    // Outside the real range, so no cluster can take the port once it is
    // released; only another run of this test can hold it, and only briefly.
    let port = PORT_RANGE.start - 1;
    let lease_soon = || {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(lease) = try_lease(port).unwrap() {
                return lease;
            }
            assert!(Instant::now() < deadline, "port {port} stayed leased");
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    let lease = lease_soon();
    assert!(try_lease(port).unwrap().is_none());
    drop(lease);
    lease_soon();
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
