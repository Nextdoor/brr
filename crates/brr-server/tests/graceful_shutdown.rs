//! Integration tests for graceful shutdown.
//!
//! Drives the same `RespProtocolServer::start` + `graceful_shutdown` path
//! that `serve()` uses on SIGTERM, but triggers the transition
//! programmatically so the test process stays in control.

use std::sync::Arc;
use std::time::Duration;

use brr_server::config::Config;
use brr_server::resp_protocol_server::RespProtocolServer;
use brr_server::server_phase::{PhaseCell, ServerPhase};
use brr_server::startup::graceful_shutdown;
use brr_server::topology::TopologyManager;
use brr_storage::{Coordinator, StorageConfig};
use brr_testgen::{generate_test_data, TestDataConfig};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Build a minimal server backed by a real keyspace, listening on an
/// ephemeral port. Returns the components a test needs to drive shutdown.
async fn spawn_test_server(propagation_delay: Duration, drain_timeout: Duration) -> TestServer {
    let tmp = TempDir::new().unwrap();
    let test_data_dir = tmp.path().join("testdata");
    let td_config = TestDataConfig {
        keyspace: "drain".to_string(),
        num_keys: 16,
        seed: 7,
        ..Default::default()
    };
    let _ = generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    // Pick an ephemeral port up front so the test can connect to it.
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
    config.server.propagation_delay_secs = propagation_delay.as_secs();
    config.server.drain_timeout_secs = drain_timeout.as_secs();

    let topology_manager = TopologyManager::new(None, bind_addr).unwrap();
    let server_phase = Arc::new(PhaseCell::new(ServerPhase::Starting));
    let threading = brr_server::threading::ThreadingLayout {
        data_plane_cpus: Vec::new(),
        num_data_plane_threads: 1,
        background_cpu: None,
    };

    let resp_server = RespProtocolServer::new(
        Arc::clone(&coordinator),
        topology_manager,
        config,
        threading,
        Arc::clone(&server_phase),
    );
    let active_connections = resp_server.active_connections();
    let net_server = resp_server.start().await.expect("server should start");

    TestServer {
        bind_addr,
        coordinator,
        server_phase,
        active_connections,
        _net_server: net_server,
        _tmp: tmp,
    }
}

struct TestServer {
    bind_addr: std::net::SocketAddr,
    coordinator: Arc<Coordinator>,
    server_phase: Arc<PhaseCell>,
    active_connections: Arc<std::sync::atomic::AtomicUsize>,
    // Held so the uring threads stay alive for the lifetime of the test.
    _net_server: brr_server::resp_protocol_server::UringNetServer,
    _tmp: TempDir,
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

async fn read_until_eof(stream: &mut TcpStream, deadline: Duration) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let read = async {
        loop {
            match stream.read(&mut tmp).await {
                Ok(0) => return buf.clone(),
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(e) => panic!("unexpected read error: {e}"),
            }
        }
    };
    tokio::time::timeout(deadline, read)
        .await
        .expect("connection did not reach EOF before deadline")
}

/// Read until at least `want` bytes have arrived (or EOF), bounded by `deadline`.
async fn read_exact_len(stream: &mut TcpStream, want: usize, deadline: Duration) -> Vec<u8> {
    let mut buf = Vec::with_capacity(want);
    let mut tmp = [0u8; 4096];
    let read = async {
        while buf.len() < want {
            match stream.read(&mut tmp).await {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(e) => panic!("unexpected read error: {e}"),
            }
        }
        buf.clone()
    };
    tokio::time::timeout(deadline, read)
        .await
        .expect("did not receive expected bytes before deadline")
}

async fn wait_for_phase(server: &TestServer, target: ServerPhase, deadline: Duration) {
    let deadline = tokio::time::Instant::now() + deadline;
    while tokio::time::Instant::now() < deadline {
        if server.server_phase.get().has_reached(target) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("server did not reach phase {target:?} before deadline");
}

/// Idle existing connections remain usable during `Draining` and are closed
/// only when the drain budget expires and the server reaches `ForceClose`.
#[tokio::test(flavor = "multi_thread")]
async fn idle_connection_stays_usable_until_force_close() {
    let server = spawn_test_server(Duration::from_millis(0), Duration::from_secs(1)).await;

    let mut stream = connect_with_retry(server.bind_addr).await;

    // Sanity: PING returns PONG before drain.
    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut buf = [0u8; 16];
    let n = stream.read(&mut buf).await.unwrap();
    assert_eq!(&buf[..n], b"+PONG\r\n");
    assert_eq!(
        server
            .active_connections
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "sanity: accepted connection should be counted before shutdown"
    );

    // Drive the documented shutdown sequence. The connection is idle
    // (parked in read), but Draining should not close it.
    let phase = Arc::clone(&server.server_phase);
    let active = Arc::clone(&server.active_connections);
    let coord = Arc::clone(&server.coordinator);
    let shutdown = tokio::spawn(async move {
        graceful_shutdown(
            &phase,
            &active,
            &coord,
            Duration::from_millis(0),
            Duration::from_secs(1),
        )
        .await;
    });

    wait_for_phase(&server, ServerPhase::Draining, Duration::from_secs(2)).await;
    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let n = stream.read(&mut buf).await.unwrap();
    assert_eq!(
        &buf[..n],
        b"+PONG\r\n",
        "existing connection should still serve commands during drain"
    );
    assert!(
        !shutdown.is_finished(),
        "shutdown should wait for open connections during drain"
    );
    assert_eq!(
        server
            .active_connections
            .load(std::sync::atomic::Ordering::SeqCst),
        1,
        "connection should remain counted while draining"
    );

    // Once the drain timeout expires, ForceClose wakes the idle read and the
    // client observes EOF.
    wait_for_phase(&server, ServerPhase::ForceClose, Duration::from_secs(3)).await;
    let trailing = read_until_eof(&mut stream, Duration::from_secs(2)).await;
    assert!(
        trailing.is_empty(),
        "force-closed idle connection should EOF without trailing bytes, got {trailing:?}"
    );

    shutdown.await.unwrap();
    assert!(server.server_phase.get().has_reached(ServerPhase::Draining));

    // The counter is decremented in the spawn wrapper *after* the stream is
    // dropped, so the FIN can reach the client a hair before the decrement
    // lands. Poll briefly for the counter to settle to 0.
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while tokio::time::Instant::now() < deadline
        && server
            .active_connections
            .load(std::sync::atomic::Ordering::SeqCst)
            != 0
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        server
            .active_connections
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "connection counter did not reach 0 after drain"
    );
}

/// An in-flight pipeline is delivered intact across a drain, then the idle
/// connection is force-closed cleanly.
///
/// Spec requirement: a connection serving a pipeline when drain begins must
/// finish and flush every response — no truncation, no half-byte stream — and
/// force-close of the now-idle connection must surface as a clean EOF.
///
/// The sequence is driven deterministically rather than racing a timer against
/// the server's scheduling: `Draining` is entered while the pipeline is in
/// flight (the connection keeps serving), the full response is read back, and
/// only then is `ForceClose` raised. This keeps the test meaningful under
/// arbitrary contention — force-close cannot truncate a response we have
/// already required to arrive in full.
#[tokio::test(flavor = "multi_thread")]
async fn in_flight_pipeline_completes_during_drain() {
    let server = spawn_test_server(Duration::from_millis(0), Duration::from_secs(1)).await;

    let mut stream = connect_with_retry(server.bind_addr).await;

    // Sanity round-trip first: this proves the connection has been accepted
    // and is being served before we drain. Without it, setting Draining could
    // race the accept loop and drop the listener while our connection is still
    // in the kernel backlog, which the kernel would reset rather than serve.
    stream.write_all(b"*1\r\n$4\r\nPING\r\n").await.unwrap();
    let mut sanity = [0u8; 16];
    let n = stream.read(&mut sanity).await.unwrap();
    assert_eq!(&sanity[..n], b"+PONG\r\n");

    // Pipeline a batch of PINGs. Each produces "+PONG\r\n" (7 bytes).
    const BATCH: usize = 100;
    let mut req = Vec::with_capacity(BATCH * 14);
    for _ in 0..BATCH {
        req.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    }
    stream.write_all(&req).await.unwrap();

    // Enter Draining while the pipeline is still in flight. Draining stops new
    // accepts, but existing connections keep serving, so the batch must still
    // run to completion and flush every response.
    server.server_phase.set(ServerPhase::Draining);

    // The whole pipeline response must arrive intact. We wait for exactly BATCH
    // PONGs with a generous deadline that absorbs scheduling jitter without
    // making correctness depend on it.
    let bytes = read_exact_len(&mut stream, BATCH * 7, Duration::from_secs(5)).await;
    let expected: Vec<u8> = b"+PONG\r\n"
        .iter()
        .copied()
        .cycle()
        .take(BATCH * 7)
        .collect();
    assert_eq!(
        bytes.len(),
        expected.len(),
        "expected {} bytes, got {}",
        expected.len(),
        bytes.len()
    );
    assert_eq!(bytes, expected, "pipeline response was truncated by drain");

    // The pipeline is fully delivered and the connection is now idle. Force
    // close: the data-plane thread observes the phase by polling and wakes its
    // connections same-thread, so the parked read unblocks and the client sees
    // a clean EOF with no trailing bytes.
    server.server_phase.set(ServerPhase::ForceClose);
    let trailing = read_until_eof(&mut stream, Duration::from_secs(3)).await;
    assert!(
        trailing.is_empty(),
        "force-closed connection should EOF without trailing bytes, got {trailing:?}"
    );
}

/// Drain timeout expiring with active connections advances phase to
/// `ForceClose`.
///
/// Existing connections remain usable in the
/// `Serving → Propagating → Draining` window. This test simulates the
/// operator-tunable failure case: a stuck connection
/// (one that never moves between commands) keeps the counter non-zero past
/// `drain_timeout`. We don't actually have a way to make a brr connection
/// "stuck" from the test side, so instead we directly bump the counter to
/// hold drain open and assert the orchestrator's behavior.
#[tokio::test(flavor = "multi_thread")]
async fn drain_timeout_advances_to_force_close() {
    let server = spawn_test_server(Duration::from_millis(0), Duration::from_millis(200)).await;

    // Pin the counter at 1 so drain can never observe completion. This is a
    // synthetic stand-in for an in-flight connection that exceeds the
    // budget — we can't write a brr command that takes 200 ms to run, but
    // the orchestrator's behavior is the same either way.
    server
        .active_connections
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);

    let phase = Arc::clone(&server.server_phase);
    let active = Arc::clone(&server.active_connections);
    let coord = Arc::clone(&server.coordinator);
    graceful_shutdown(
        &phase,
        &active,
        &coord,
        Duration::from_millis(0),
        Duration::from_millis(200),
    )
    .await;

    // Drain timed out → phase must be ForceClose.
    assert_eq!(server.server_phase.get(), ServerPhase::ForceClose);
    // Restore the counter so the test's _net_server drop doesn't trip
    // sanity checks elsewhere.
    server
        .active_connections
        .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
}

/// New connection attempts are refused once phase ≥ Draining.
#[tokio::test(flavor = "multi_thread")]
async fn new_connections_refused_during_drain() {
    let server = spawn_test_server(Duration::from_millis(0), Duration::from_secs(2)).await;

    // Verify accept works pre-drain.
    let _initial = connect_with_retry(server.bind_addr).await;

    // Move directly to Draining — propagation_delay was 0 so this matches
    // what the orchestrator does in a tight test.
    server.server_phase.set(ServerPhase::Draining);

    // Give the accept loop a beat to observe the phase change. With a watch
    // channel wakeup this should be nearly instantaneous, but compio's
    // `accept` future must round-trip through the kernel before the select
    // arm fires.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // New connection attempts should fail (TCP RST or refused) within a
    // reasonable window — the listener has been dropped on each thread.
    //
    // Some platforms still SYN-ACK briefly while the kernel buffers the
    // backlog, so allow the connect to succeed but the immediate subsequent
    // read to see EOF — that's the same observable for a drained pod.
    let outcome = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match TcpStream::connect(server.bind_addr).await {
                Err(_) => return "refused",
                Ok(mut s) => {
                    let mut buf = [0u8; 1];
                    match tokio::time::timeout(Duration::from_millis(200), s.read(&mut buf)).await {
                        Ok(Ok(0)) => return "eof",
                        Ok(Ok(_)) => {
                            // Got bytes — the connection wasn't refused.
                            // Try again briefly; the listener may not have
                            // closed yet.
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        Ok(Err(_)) => return "io_error",
                        Err(_) => return "stalled",
                    }
                }
            }
        }
    })
    .await;

    let observed = outcome.expect("did not observe a drained accept within 2s");
    assert!(
        matches!(observed, "refused" | "eof"),
        "expected new connections to be refused or EOF after drain, got {observed:?}"
    );
}
