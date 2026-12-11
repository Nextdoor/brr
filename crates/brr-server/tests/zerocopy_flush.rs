//! Integration tests for io_uring zero-copy response flushes.
//!
//! Starts a real `RespProtocolServer` on an ephemeral port, backed by a
//! keyspace holding a value larger than the zero-copy flush threshold, and
//! GETs it over a TCP client. A response at or above the threshold is flushed
//! through the `SEND_ZC` path; with zero-copy disabled the same response goes
//! through the ordinary vectored write. Both must return the value intact.

use std::sync::Arc;
use std::time::Duration;

use brr_server::config::Config;
use brr_server::resp_protocol_server::RespProtocolServer;
use brr_server::server_phase::{PhaseCell, ServerPhase};
use brr_server::topology::TopologyManager;
use brr_storage::{Coordinator, StorageConfig};
use brr_testgen::{generate_test_data, TestDataConfig, ValueFormat};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// 32 KiB values — comfortably above the 16 KiB default zero-copy threshold, so
/// a single-key GET response crosses it.
const VALUE_SIZE: u32 = 32 * 1024;

struct TestServer {
    bind_addr: std::net::SocketAddr,
    // Held so the uring data-plane threads stay alive for the test's lifetime.
    _net_server: brr_server::resp_protocol_server::UringNetServer,
    _coordinator: Arc<Coordinator>,
    _tmp: TempDir,
}

/// Start a server holding one keyspace of 32 KiB values, with zero-copy flush
/// either enabled or disabled. Returns the server plus a sample (wire key,
/// value) to GET and verify.
async fn spawn_server(zerocopy_enabled: bool) -> (TestServer, String, Vec<u8>) {
    let tmp = TempDir::new().unwrap();
    let test_data_dir = tmp.path().join("testdata");
    let td_config = TestDataConfig {
        keyspace: "zc".to_string(),
        num_keys: 4,
        num_slot_groups: 1,
        seed: 7,
        // Exact-size random values so the response deterministically exceeds
        // the threshold and the assertion is byte-exact.
        value_format: ValueFormat::RandomBytes,
        value_size: Some(VALUE_SIZE),
        ..Default::default()
    };
    let generated = generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    // `expected_data` keys are fully namespaced wire keys (`zc:<storage key>`),
    // which is exactly what a client sends in GET.
    let (wire_key, value) = generated
        .expected_data
        .iter()
        .next()
        .map(|(k, v)| (k.clone(), v.clone()))
        .expect("test data should contain at least one key");
    assert!(
        value.len() >= 16 * 1024,
        "value must exceed the zero-copy threshold to exercise SEND_ZC"
    );

    // Reserve an ephemeral port for the listener.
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
    config.server.connection_limits.zerocopy_enabled = zerocopy_enabled;
    // Leave zerocopy_flush_threshold at its 16 KiB default; the 32 KiB value
    // crosses it when enabled.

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
    let net_server = resp_server.start().await.expect("server should start");
    server_phase.set(ServerPhase::Serving);

    (
        TestServer {
            bind_addr,
            _net_server: net_server,
            _coordinator: coordinator,
            _tmp: tmp,
        },
        wire_key,
        value,
    )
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

/// Read the whole stream until EOF (the server closes), bounded by `deadline`.
///
/// Draining to EOF — rather than stopping at an expected byte count — lets the
/// caller assert the response is *exactly* the expected length, catching an
/// over-long flush as well as a truncated one.
async fn read_to_eof(stream: &mut TcpStream, deadline: Duration) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let read = async {
        loop {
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
        .expect("did not reach EOF before deadline")
}

/// GET `wire_key` and assert the response is the RESP bulk string for `value`,
/// byte-for-byte.
async fn assert_get_roundtrip(server: &TestServer, wire_key: &str, value: &[u8]) {
    let mut stream = connect_with_retry(server.bind_addr).await;

    let cmd = format!("*2\r\n$3\r\nGET\r\n${}\r\n{wire_key}\r\n", wire_key.len());
    stream.write_all(cmd.as_bytes()).await.unwrap();
    // Half-close the write side: once the server has flushed the reply it reads
    // EOF and closes, so reading to EOF captures the entire response and we can
    // assert its exact length — an over-long flush (e.g. a duplicated tail) is
    // caught, not just a truncated one.
    stream.shutdown().await.unwrap();

    // `$<len>\r\n<value>\r\n`
    let header = format!("${}\r\n", value.len());
    let expected_total = header.len() + value.len() + 2;
    let data = read_to_eof(&mut stream, Duration::from_secs(30)).await;

    assert_eq!(
        data.len(),
        expected_total,
        "response wrong length (truncated or over-long)"
    );
    assert!(
        data.starts_with(header.as_bytes()),
        "unexpected bulk-string header"
    );
    assert_eq!(
        &data[header.len()..header.len() + value.len()],
        value,
        "value corrupted or reordered on the wire"
    );
    assert_eq!(&data[data.len() - 2..], b"\r\n");
}

/// A large response is flushed through io_uring zero-copy send and arrives
/// intact.
#[tokio::test]
async fn large_response_roundtrips_via_zerocopy() {
    let (server, wire_key, value) = spawn_server(/* zerocopy_enabled */ true).await;
    assert_get_roundtrip(&server, &wire_key, &value).await;
}

/// With zero-copy disabled, the same large response is flushed through the
/// ordinary vectored write and still arrives intact.
#[tokio::test]
async fn large_response_roundtrips_with_zerocopy_disabled() {
    let (server, wire_key, value) = spawn_server(/* zerocopy_enabled */ false).await;
    assert_get_roundtrip(&server, &wire_key, &value).await;
}
