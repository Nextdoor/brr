//! Integration tests for accept-time connection placement.
//!
//! Starts a real `RespProtocolServer` with several uring data-plane threads on
//! an ephemeral port, opens many client connections one at a time, and checks
//! how they are spread across threads through the per-thread live-connection
//! counters. With balancing on, no thread may hold more than one connection
//! above another; with balancing off, the kernel's `SO_REUSEPORT` hash decides
//! and only the total is asserted. Both variants must release every count when
//! the clients disconnect — the handed-off path carries its accounting slots
//! across threads, and this is where a leak would show.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use brr_server::config::Config;
use brr_server::resp_protocol_server::RespProtocolServer;
use brr_server::server_phase::{PhaseCell, ServerPhase};
use brr_server::topology::TopologyManager;
use brr_storage::{Coordinator, StorageConfig};
use brr_testgen::{generate_test_data, TestDataConfig};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

const THREADS: usize = 4;
const CLIENTS: usize = 40;

struct TestServer {
    bind_addr: std::net::SocketAddr,
    /// Owns the per-thread counters the assertions read.
    resp_server: RespProtocolServer,
    // Held so the uring data-plane threads stay alive for the test's lifetime.
    _net_server: brr_server::resp_protocol_server::UringNetServer,
    _coordinator: Arc<Coordinator>,
    _tmp: TempDir,
}

async fn spawn_server(accept_balancing: bool) -> TestServer {
    let tmp = TempDir::new().unwrap();
    let test_data_dir = tmp.path().join("testdata");
    let td_config = TestDataConfig {
        keyspace: "ab".to_string(),
        num_keys: 4,
        num_slot_groups: 1,
        seed: 11,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let bind_addr = probe.local_addr().unwrap();
    drop(probe);

    let storage_config = StorageConfig::for_in_place(tmp.path().join("data"));
    let coordinator = Arc::new(Coordinator::new(storage_config));
    brr_server::in_place::init(&coordinator, &manifests_dir)
        .await
        .unwrap();

    let mut config = Config::for_in_place(bind_addr, tmp.path().join("data"));
    config.server.bind = bind_addr;
    config.server.accept_balancing = accept_balancing;

    let topology_manager = TopologyManager::new(None, bind_addr).unwrap();
    let server_phase = Arc::new(PhaseCell::new(ServerPhase::Starting));
    let threading = brr_server::threading::ThreadingLayout {
        data_plane_cpus: Vec::new(),
        num_data_plane_threads: THREADS,
        background_cpu: None,
    };

    let resp_server = RespProtocolServer::new(
        Arc::clone(&coordinator),
        topology_manager,
        config,
        threading,
        Arc::clone(&server_phase),
    );
    let net_server = resp_server.start().await.expect("server should start");
    server_phase.set(ServerPhase::Serving);

    TestServer {
        bind_addr,
        resp_server,
        _net_server: net_server,
        _coordinator: coordinator,
        _tmp: tmp,
    }
}

async fn connect_with_retry(addr: std::net::SocketAddr) -> TcpStream {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        match TcpStream::connect(addr).await {
            Ok(s) => return s,
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(e) => panic!("connect to {addr} failed: {e}"),
        }
    }
}

/// Open a connection and complete one PING/PONG on it.
///
/// The round trip is what makes the placement observable: `connect` returns
/// when the kernel finishes the handshake, before the server's accept loop has
/// run, whereas a PONG proves the connection task is up and its slots claimed.
/// Serializing connections on this round trip is also what makes the
/// within-one-of-each-other bound exact.
async fn connect_and_ping(addr: std::net::SocketAddr) -> TcpStream {
    let mut stream = connect_with_retry(addr).await;
    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut reply = [0u8; 7];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut reply))
        .await
        .expect("PONG within 5s")
        .unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
    stream
}

fn snapshot(counts: &[AtomicUsize]) -> Vec<usize> {
    counts.iter().map(|c| c.load(Ordering::SeqCst)).collect()
}

async fn wait_until_all_released(counts: &[AtomicUsize]) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = snapshot(counts);
        if snap.iter().all(|&n| n == 0) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "per-thread counts did not release after clients disconnected: {snap:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn balancing_keeps_per_thread_counts_within_one() {
    let server = spawn_server(true).await;
    let counts = server.resp_server.connections_by_thread();
    assert_eq!(counts.len(), THREADS);

    let mut clients = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        clients.push(connect_and_ping(server.bind_addr).await);
    }

    let snap = snapshot(&counts);
    let total: usize = snap.iter().sum();
    let (min, max) = (*snap.iter().min().unwrap(), *snap.iter().max().unwrap());
    assert_eq!(
        total, CLIENTS,
        "every client is counted exactly once: {snap:?}"
    );
    assert!(
        max - min <= 1,
        "least-connections placement must keep threads within one of each other: {snap:?}"
    );
    assert_eq!(
        server
            .resp_server
            .active_connections()
            .load(Ordering::SeqCst),
        CLIENTS,
        "pod-wide count matches the per-thread sum"
    );

    drop(clients);
    wait_until_all_released(&counts).await;
    assert_eq!(
        server
            .resp_server
            .active_connections()
            .load(Ordering::SeqCst),
        0
    );
}

#[tokio::test]
async fn balancing_disabled_still_accounts_every_connection() {
    let server = spawn_server(false).await;
    let counts = server.resp_server.connections_by_thread();

    let mut clients = Vec::with_capacity(CLIENTS);
    for _ in 0..CLIENTS {
        clients.push(connect_and_ping(server.bind_addr).await);
    }

    let snap = snapshot(&counts);
    assert_eq!(snap.iter().sum::<usize>(), CLIENTS, "{snap:?}");
    assert_eq!(
        server
            .resp_server
            .active_connections()
            .load(Ordering::SeqCst),
        CLIENTS
    );

    drop(clients);
    wait_until_all_released(&counts).await;
}
