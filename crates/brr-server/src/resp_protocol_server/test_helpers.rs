use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_protocol::{Command, RespValue};
use brr_storage::test_support::{no_poll_coordinator, TokioKeyspaceAccess};
use sha2::Digest;
use tempfile::TempDir;

use super::commands;
use super::{SchedulingConfig, ServerState};
use crate::server_phase::{PhaseCell, ServerPhase};
use crate::topology::TopologyManager;

/// The keyspace [`make_state_with_data`] loads [`TEST_ENTRIES`] into.
pub(super) const TEST_KEYSPACE: &str = "bench";

/// The keys (within [`TEST_KEYSPACE`]) and values [`make_state_with_data`]
/// serves. Clients see each key as `bench:<key>`.
pub(super) const TEST_ENTRIES: &[(&[u8], &[u8])] = &[
    (b"key1", b"value1"),
    (b"key2", b"value2"),
    (b"key3", b"value3"),
    (b"{same}:key1", b"value1"),
    (b"{same}:key2", b"value2"),
    (b"{same}:key3", b"value3"),
    // An empty value, which must stay distinct from a missing key.
    (b"{same}:empty", b""),
];

/// Create a VersionedFileSet from key-value entries for testing.
fn make_test_fileset(
    tmp: &TempDir,
    keyspace: &str,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> brr_storage::manifest::VersionedFileSet {
    let sst_path = tmp.path().join(format!("{keyspace}.sst"));
    let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();
    let content = std::fs::read(&sst).unwrap();
    let checksum = brr_storage::Sha256Digest::from_hash(sha2::Sha256::digest(&content));
    let abs = std::fs::canonicalize(&sst).unwrap();
    let url = format!("file://{}", abs.display());
    let fi = brr_storage::FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();

    brr_storage::manifest::VersionedFileSet::single_group("v1".to_string(), vec![fi])
}

pub(super) fn make_state(manager: Arc<TopologyManager>, shard_id: u32) -> ServerState {
    ServerState {
        coordinator: Arc::new(no_poll_coordinator("/tmp/brr-test")),
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    }
}

/// Run a command against a state, loading topology from the manager.
///
/// Uses [`data_commands::execute_single`] with [`TokioKeyspaceAccess`], sharing
/// the same command logic as production without requiring uring worker
/// threads in unit tests.
pub(super) async fn run(state: &ServerState, cmd: Command<'_>) -> RespValue {
    let topology = state.topology_manager.current();
    let stores = TokioKeyspaceAccess::from_coordinator(&state.coordinator)
        .await
        .unwrap();
    commands::execute_single(state, &topology, &cmd, &stores).await
}

pub(super) fn default_addr() -> SocketAddr {
    "0.0.0.0:6379".parse().unwrap()
}

pub(super) fn bulk_string(resp: &RespValue) -> String {
    match resp {
        RespValue::BulkString(Some(data)) => String::from_utf8(data.to_vec()).unwrap(),
        other => panic!("expected BulkString, got {other:?}"),
    }
}

/// The text of a `txt` verbatim string reply (INFO, CLUSTER INFO, CLUSTER NODES).
pub(super) fn verbatim_text(resp: &RespValue) -> String {
    match resp {
        RespValue::Verbatim {
            format: [b't', b'x', b't'],
            data,
        } => String::from_utf8(data.to_vec()).unwrap(),
        other => panic!("expected txt Verbatim, got {other:?}"),
    }
}

pub(super) fn as_array(resp: &RespValue) -> &[RespValue] {
    match resp {
        RespValue::Array(Some(items)) => items,
        other => panic!("expected Array, got {other:?}"),
    }
}

/// The value stored under `key` in a RESP3 map reply.
pub(super) fn map_get<'a>(resp: &'a RespValue, key: &str) -> &'a RespValue {
    let RespValue::Map(entries) = resp else {
        panic!("expected Map, got {resp:?}");
    };
    entries
        .iter()
        .find_map(|(k, v)| {
            (matches!(k, RespValue::BulkString(Some(b)) if b.as_ref() == key.as_bytes()))
                .then_some(v)
        })
        .unwrap_or_else(|| panic!("no {key:?} in {resp:?}"))
}

pub(super) fn as_int(resp: &RespValue) -> i64 {
    match resp {
        RespValue::Integer(n) => *n,
        other => panic!("expected Integer, got {other:?}"),
    }
}

pub(super) fn as_error(resp: &RespValue) -> &str {
    match resp {
        RespValue::Error(s) => s,
        other => panic!("expected Error, got {other:?}"),
    }
}

/// Create a state with a keyspace "bench" loaded with test data.
///
/// The store contains key1=value1, key2=value2, key3=value3.
pub(super) async fn make_state_with_data() -> (ServerState, TempDir) {
    let tmp = TempDir::new().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    let entries = TEST_ENTRIES
        .iter()
        .map(|(key, value)| (key.to_vec(), value.to_vec()))
        .collect();
    let fileset = make_test_fileset(&tmp, TEST_KEYSPACE, entries);
    let store = coordinator.create_ready_store(TEST_KEYSPACE.to_string());
    store
        .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
        .await
        .unwrap();

    // INFO serves its `# Keyspace`/`# Reconciliation` summary from the
    // coordinator's sampled snapshot. Sample once here so the summary reflects
    // the keyspace we just loaded, the way the stats loop would in production.
    coordinator.record_stats();

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth: 64,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    };
    (state, tmp)
}

/// Create a state with a single keyspace containing N sequentially-named keys.
///
/// Keyspace "bulk" has keys k000..k{N-1} with values v000..v{N-1}.
pub(super) async fn make_bulk_state(
    num_keys: usize,
    max_pipeline_depth: usize,
) -> (ServerState, TempDir) {
    let tmp = TempDir::new().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..num_keys)
        .map(|i| {
            (
                format!("{{bulk}}:k{i:03}").into_bytes(),
                format!("v{i:03}").into_bytes(),
            )
        })
        .collect();
    let fileset = make_test_fileset(&tmp, "bulk", entries);
    let store = coordinator.create_ready_store("bulk".to_string());
    store
        .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
        .await
        .unwrap();

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    };
    (state, tmp)
}

/// Create a state with two keyspaces loaded:
///
/// - "bench": key1=value1, key2=value2, key3=value3
/// - "users": alice=alice_data, bob=bob_data
///
/// Optionally overrides `max_pipeline_depth` for chunking tests.
pub(super) async fn make_multi_keyspace_state(max_pipeline_depth: usize) -> (ServerState, TempDir) {
    let tmp = TempDir::new().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    // Keyspace "bench"
    let bench_entries = vec![
        (b"key1".to_vec(), b"value1".to_vec()),
        (b"key2".to_vec(), b"value2".to_vec()),
        (b"key3".to_vec(), b"value3".to_vec()),
        (b"{shared}:key1".to_vec(), b"value1".to_vec()),
        (b"{shared}:key2".to_vec(), b"value2".to_vec()),
        (b"{shared}:key3".to_vec(), b"value3".to_vec()),
    ];
    let bench_fileset = make_test_fileset(&tmp, "bench", bench_entries);
    let bench_store = coordinator.create_ready_store("bench".to_string());
    bench_store
        .update(
            &bench_fileset,
            brr_storage::keyspace_store::DownloadMode::Startup,
        )
        .await
        .unwrap();

    // Keyspace "users"
    let users_entries = vec![
        (b"alice".to_vec(), b"alice_data".to_vec()),
        (b"bob".to_vec(), b"bob_data".to_vec()),
        (b"{shared}:alice".to_vec(), b"alice_data".to_vec()),
        (b"{shared}:bob".to_vec(), b"bob_data".to_vec()),
    ];
    let users_fileset = make_test_fileset(&tmp, "users", users_entries);
    let users_store = coordinator.create_ready_store("users".to_string());
    users_store
        .update(
            &users_fileset,
            brr_storage::keyspace_store::DownloadMode::Startup,
        )
        .await
        .unwrap();

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth,
        client_output_buffer_limit: 128 * 1024,
        client_stall_timeout: Duration::from_secs(5),
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    };
    (state, tmp)
}

/// Build a state where the output buffer limit and stall timeout are tiny
/// so we can trigger back-pressure behaviour without generating megabytes
/// of traffic.
pub(super) async fn make_state_with_data_and_limits(
    max_pipeline_depth: usize,
    client_output_buffer_limit: usize,
    client_stall_timeout: Duration,
) -> (ServerState, TempDir) {
    let tmp = TempDir::new().unwrap();
    let coordinator = Arc::new(no_poll_coordinator(tmp.path()));

    let entries = vec![
        (b"key1".to_vec(), b"value1".to_vec()),
        (b"key2".to_vec(), b"value2".to_vec()),
        (b"key3".to_vec(), b"value3".to_vec()),
    ];
    let fileset = make_test_fileset(&tmp, "bench", entries);
    let store = coordinator.create_ready_store("bench".to_string());
    store
        .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
        .await
        .unwrap();

    let manager = TopologyManager::new(None, default_addr()).unwrap();
    let state = ServerState {
        coordinator,
        topology_manager: manager,
        metrics: brr_metrics::get(),
        shard_id: 0,
        local_node_id: None,
        availability_zone: None,
        write_timeout: Duration::from_secs(30),
        read_timeout: None,
        max_pipeline_depth,
        client_output_buffer_limit,
        client_stall_timeout,
        max_read_buffer_size: 65_536,
        max_concurrent_reads_per_thread: 128,
        zerocopy_flush_threshold: Some(16 * 1024),
        scheduling: SchedulingConfig::default(),
        started_at: Instant::now(),
        server_phase: Arc::new(PhaseCell::new(ServerPhase::Serving)),
    };
    (state, tmp)
}
