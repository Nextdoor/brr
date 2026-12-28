//! End-to-end tests for manifest format.
//!
//! Tests the full flow: generate data -> fetch manifests -> reconcile -> start server -> query via RESP.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use brr_protocol::{parse_commands, RespValue};
use brr_testgen::{
    generate_snapshot_update, generate_test_data, SnapshotUpdateConfig, TestDataConfig,
};
use bytes::BytesMut;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::config::StorageConfig;
use crate::coordinator::{Coordinator, ManifestSource, Reconciler, ReconciliationResult};
use crate::keyspace_store::KeyspaceStore;
use crate::testutil::tokio_get;

/// Format a RESP array command.
fn format_command(args: &[&[u8]]) -> Vec<u8> {
    let mut buf = BytesMut::new();
    RespValue::array(args.iter().map(|a| RespValue::bulk(a.to_vec())).collect())
        .serialize_flat(&mut buf);
    buf.to_vec()
}

/// Send a command and receive a response.
async fn send_command(stream: &mut TcpStream, cmd: &[u8]) -> anyhow::Result<RespValue> {
    stream.write_all(cmd).await?;

    let mut buf = BytesMut::with_capacity(4096);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let n = stream.read_buf(&mut buf).await?;
            if n == 0 {
                anyhow::bail!("Connection closed");
            }

            let commands = parse_commands(&mut buf);
            if let Some(resp) = commands.into_iter().next() {
                return Ok(resp);
            }
        }
    })
    .await?
}

/// Full end-to-end test: generate data -> reconcile -> start server -> query via TCP.
#[tokio::test]
async fn test_full_e2e_with_tcp_server() {
    // Setup temp directories
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");

    std::fs::create_dir_all(&data_dir).unwrap();

    // Step 1: Generate test data using brr-testgen
    let config = TestDataConfig {
        keyspace: "users".to_string(),
        num_keys: 100,

        version: "v1".to_string(),
        seed: 42,
        ..Default::default()
    };

    let generated = generate_test_data(&test_data_dir, &config).unwrap();
    println!(
        "Generated {} keys for keyspace '{}'",
        generated.expected_data.len(),
        config.keyspace
    );

    // Step 2: Discover and fetch manifests using ManifestSource
    let manifests_dir = test_data_dir.join("manifests");
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    println!("Discovered {} keyspace manifests", ns_manifests.len());

    // Step 3: Reconcile directly with keyspace manifests
    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let mut reconciler = Reconciler::new();
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));

    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);

    match result {
        ReconciliationResult::Accepted(plan) => {
            println!("Reconciliation plan has {} actions", plan.action_count());

            for action in &plan.actions {
                let result = coordinator.execute_single_action(action, 8).await;
                assert!(result.success, "action failed: {:?}", result.error);
            }
        }
        ReconciliationResult::Rejected(rejection) => {
            panic!("Reconciliation rejected: {}", rejection);
        }
    }

    // Step 4: Start TCP server
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    println!("Server listening on port {}", port);

    // Spawn server task
    let server_coordinator = Arc::clone(&coordinator);
    let server_handle = tokio::spawn(async move {
        loop {
            if let Ok((mut socket, _)) = listener.accept().await {
                let nm = Arc::clone(&server_coordinator);
                tokio::spawn(async move {
                    let mut buf = BytesMut::with_capacity(4096);
                    let mut response_buf = BytesMut::with_capacity(4096);

                    loop {
                        match socket.read_buf(&mut buf).await {
                            Ok(0) => break,
                            Ok(_) => {}
                            Err(_) => break,
                        }

                        let commands = parse_commands(&mut buf);
                        for resp_value in commands {
                            let response = handle_command(&nm, &resp_value).await;
                            response.serialize_flat(&mut response_buf);
                        }

                        if !response_buf.is_empty() {
                            if socket.write_all(&response_buf).await.is_err() {
                                break;
                            }
                            response_buf.clear();
                        }
                    }
                });
            }
        }
    });

    // Give server a moment to start
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Step 5: Connect and query via RESP protocol
    let mut stream = TcpStream::connect(format!("127.0.0.1:{}", port))
        .await
        .unwrap();
    println!("Connected to server");

    // Test PING
    let ping_cmd = format_command(&[b"PING"]);
    let response = send_command(&mut stream, &ping_cmd).await.unwrap();
    assert_eq!(response, RespValue::SimpleString("PONG".to_string()));
    println!("PING -> PONG OK");

    // Step 6: Query actual data and verify
    let mut verified = 0;
    let mut not_found = 0;

    for (key, expected_value) in generated.expected_data.iter().take(20) {
        let get_cmd = format_command(&[b"GET", key.as_bytes()]);
        let response = send_command(&mut stream, &get_cmd).await.unwrap();

        match response {
            RespValue::BulkString(Some(actual_value)) => {
                assert_eq!(
                    &actual_value, expected_value,
                    "Value mismatch for key '{}'",
                    key
                );
                verified += 1;
            }
            RespValue::BulkString(None) => {
                not_found += 1;
            }
            other => {
                panic!("Unexpected response for key '{}': {:?}", key, other);
            }
        }
    }

    println!(
        "Verified {} keys via TCP, {} not found",
        verified, not_found
    );
    assert!(verified > 0, "Expected to verify at least some keys");

    // Test non-existent key
    let get_cmd = format_command(&[b"GET", b"users:nonexistent:key"]);
    let response = send_command(&mut stream, &get_cmd).await.unwrap();
    assert_eq!(response, RespValue::BulkString(None));
    println!("Non-existent key returns null OK");

    // Cleanup
    server_handle.abort();
    println!("\nFull E2E test passed!");
}

/// Verify that a single-shard store can read keys across many slot groups.
#[tokio::test]
async fn test_single_shard_reads_all_slot_groups() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let config = TestDataConfig {
        keyspace: "users".to_string(),
        num_keys: 20,

        num_slot_groups: 64,
        version: "v1".to_string(),
        seed: 42,
        ..Default::default()
    };

    let generated = generate_test_data(&test_data_dir, &config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let mut reconciler = Reconciler::new();
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));

    let plan = match reconciler.reconcile(&ns_manifests, &[], &stores, None) {
        ReconciliationResult::Accepted(plan) => plan,
        ReconciliationResult::Rejected(rejection) => {
            panic!("reconciliation rejected: {}", rejection);
        }
    };
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    let store = coordinator.get_store("users").unwrap();
    for (key, expected_value) in generated.expected_data.iter().take(100) {
        let storage_key = key.split_once(':').unwrap().1.as_bytes();
        let actual = tokio_get(&store, storage_key).await.unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(expected_value.as_slice()),
            "key={key}"
        );
    }
}

/// Simple command handler for the test server.
async fn handle_command(coordinator: &Arc<Coordinator>, resp: &RespValue) -> RespValue {
    let args = match resp {
        RespValue::Array(Some(items)) => items,
        _ => return RespValue::error("ERR invalid command format"),
    };

    if args.is_empty() {
        return RespValue::error("ERR empty command");
    }

    let cmd = match &args[0] {
        RespValue::BulkString(Some(data)) => data,
        _ => return RespValue::error("ERR invalid command"),
    };

    let cmd_upper = cmd.to_ascii_uppercase();

    match cmd_upper.as_slice() {
        b"PING" => RespValue::SimpleString("PONG".to_string()),
        b"GET" => {
            if args.len() != 2 {
                return RespValue::error("ERR wrong number of arguments for 'get' command");
            }
            let key = match &args[1] {
                RespValue::BulkString(Some(data)) => data,
                _ => return RespValue::error("ERR invalid key"),
            };

            // Extract keyspace from key (format: keyspace:rest)
            let (keyspace, storage_key) = match key.iter().position(|&b| b == b':') {
                Some(pos) if pos > 0 => match std::str::from_utf8(&key[..pos]) {
                    Ok(ns) => (ns, &key[pos + 1..]), // storage_key is key without keyspace prefix
                    Err(_) => return RespValue::error("ERR invalid keyspace encoding"),
                },
                _ => return RespValue::error("ERR key must have keyspace prefix"),
            };

            match coordinator.get_store(keyspace) {
                // Look up with storage_key (without keyspace prefix)
                Some(store) => match tokio_get(&store, storage_key).await {
                    Ok(Some(value)) => RespValue::bulk(value),
                    Ok(None) => RespValue::null(),
                    Err(e) => RespValue::error(format!("ERR storage error: {}", e)),
                },
                None => RespValue::error(format!("ERR keyspace '{}' not found", keyspace)),
            }
        }
        _ => RespValue::error("ERR unknown command"),
    }
}

/// Test that coordinator.start() processes manifests without waiting for poll interval.
///
/// This tests the watch channel architecture - manifests should be processed
/// immediately on startup, not after waiting 30 seconds for the first poll.
#[tokio::test]
async fn test_coordinator_start_processes_manifests_immediately() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");

    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate test data
    let config = TestDataConfig {
        keyspace: "startup_test".to_string(),
        num_keys: 50,

        seed: 123,
        ..Default::default()
    };
    let generated = generate_test_data(&test_data_dir, &config).unwrap();

    // Create coordinator with long poll interval (30s) to prove we don't wait for it
    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };

    let coordinator = Arc::new(Coordinator::new(storage_config));
    coordinator.start().await.unwrap();

    // Wait for keyspace to become ready - should happen within 5 seconds, not 30
    let start = std::time::Instant::now();
    let timeout = Duration::from_secs(5);

    loop {
        let counts = coordinator.state_counts();
        if counts.ready > 0 {
            break;
        }

        if start.elapsed() > timeout {
            panic!(
                "Keyspace did not become ready within {:?}. State counts: {:?}",
                timeout,
                coordinator.state_counts()
            );
        }

        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let elapsed = start.elapsed();
    println!("Keyspace became ready in {:?}", elapsed);

    // Verify we can access the data
    let storage = coordinator
        .get_store("startup_test")
        .expect("Keyspace should exist");

    // Verify a few keys
    let mut verified = 0;
    for (key, expected) in generated.expected_data.iter().take(5) {
        let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
        let actual = tokio_get(&storage, storage_key.as_bytes()).await.unwrap();
        assert_eq!(actual.as_deref(), Some(expected.as_slice()));
        verified += 1;
    }

    println!("Verified {} keys after coordinator.start()", verified);

    // Stop the coordinator
    coordinator.stop();
}

// Keep the simpler tests for basic functionality
#[tokio::test]
async fn test_manifest_discovery() {
    let temp_dir = TempDir::new().unwrap();
    let test_data_dir = temp_dir.path();

    for (i, ns) in ["alpha", "beta"].iter().enumerate() {
        let config = TestDataConfig {
            keyspace: ns.to_string(),
            num_keys: 10,

            seed: 100 + i as u64,
            ..Default::default()
        };
        generate_test_data(test_data_dir, &config).unwrap();
    }

    let manifests_dir = test_data_dir.join("manifests");
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;

    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0].keyspace, "alpha");
    assert_eq!(manifests[1].keyspace, "beta");
}

#[tokio::test]
async fn test_manifest_reconciliation() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");

    std::fs::create_dir_all(&data_dir).unwrap();

    let config = TestDataConfig {
        keyspace: "test".to_string(),
        num_keys: 50,

        ..Default::default()
    };

    let generated = generate_test_data(&test_data_dir, &config).unwrap();

    // Discover manifests using ManifestSource
    let manifests_dir = test_data_dir.join("manifests");
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    // Reconcile directly with keyspace manifests
    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let mut reconciler = Reconciler::new();
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));

    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);

    if let ReconciliationResult::Accepted(plan) = result {
        for action in &plan.actions {
            let result = coordinator.execute_single_action(action, 8).await;
            assert!(result.success, "action failed: {:?}", result.error);
        }

        // Verify via direct storage access
        // Note: expected_data keys have keyspace prefix, but storage keys don't
        let storage = coordinator.get_store("test").unwrap();
        for (key, expected) in generated.expected_data.iter().take(5) {
            // Strip keyspace prefix (format: keyspace:rest)
            let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
            let actual = tokio_get(&storage, storage_key.as_bytes()).await.unwrap();
            assert_eq!(actual.as_deref(), Some(expected.as_slice()));
        }
    } else {
        panic!("Reconciliation rejected");
    }
}

// ---------------------------------------------------------------------------
// Snapshot-update e2e tests: full pipeline through coordinator
// ---------------------------------------------------------------------------

/// Extract key index numbers from expected data for a given keyspace.
fn pick_key_indices(
    expected_data: &std::collections::BTreeMap<String, Vec<u8>>,
    keyspace: &str,
    count: usize,
) -> Vec<u64> {
    let prefix = format!("{}:", keyspace);
    expected_data
        .keys()
        .filter_map(|k| k.strip_prefix(&prefix))
        .filter_map(|s| s.parse::<u64>().ok())
        .take(count)
        .collect()
}

/// Count `.sst` files in the store directory for a keyspace.
fn store_file_count(data_dir: &std::path::Path, keyspace: &str) -> usize {
    let store_dir = data_dir.join("store").join(keyspace);
    if !store_dir.exists() {
        return 0;
    }
    std::fs::read_dir(&store_dir)
        .unwrap()
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|ext| ext == "sst"))
        .count()
}

/// Strip keyspace prefix from a full key (e.g., "ns:42" -> "42").
fn storage_key(full_key: &str) -> &str {
    full_key
        .find(':')
        .map_or(full_key, |pos| &full_key[pos + 1..])
}

/// Full pipeline starting at an updated snapshot: v2 manifest -> Add -> query.
#[tokio::test]
async fn test_e2e_snapshot_update_pipeline() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate base data
    let config = TestDataConfig {
        keyspace: "update_e2e".to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };
    let base = generate_test_data(&test_data_dir, &config).unwrap();

    // Pick keys for overrides, new, and deletes
    let all_indices = pick_key_indices(&base.expected_data, "update_e2e", 50);
    let override_indices = all_indices[..5].to_vec();
    let delete_indices = all_indices[5..8].to_vec();

    let update_config = SnapshotUpdateConfig {
        override_key_indices: override_indices.clone(),
        new_key_indices: vec![99990, 99991, 99992],
        delete_key_indices: delete_indices.clone(),
        seed: 777,
    };

    let update = generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    // Discover manifests (now v2)
    let manifests_dir = test_data_dir.join("manifests");
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    // Reconcile with empty stores -> Add action
    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let mut reconciler = Reconciler::new();
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));

    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("Reconciliation rejected");
    };
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    // Verify via direct storage
    let store = coordinator.get_store("update_e2e").unwrap();

    // Overridden keys have updated values
    for idx in &override_indices {
        let full_key = format!("update_e2e:{}", idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(update.expected_data[&full_key].as_slice()),
            "override mismatch for key {}",
            full_key
        );
        // Value should differ from base
        assert_ne!(
            actual.as_deref().unwrap(),
            base.expected_data[&full_key].as_slice(),
            "override value should differ from base for key {}",
            full_key
        );
    }

    // New keys present
    for idx in &[99990u64, 99991, 99992] {
        let full_key = format!("update_e2e:{}", idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert!(actual.is_some(), "new key {} should exist", full_key);
        assert_eq!(
            actual.as_deref(),
            Some(update.expected_data[&full_key].as_slice())
        );
    }

    // Deleted keys return None
    for idx in &delete_indices {
        let full_key = format!("update_e2e:{}", idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert!(
            actual.is_none(),
            "deleted key {} should not exist",
            full_key
        );
    }

    // Unmodified base keys unchanged
    let unmodified_indices = &all_indices[8..13];
    for idx in unmodified_indices {
        let full_key = format!("update_e2e:{}", idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(base.expected_data[&full_key].as_slice()),
            "unmodified key {} should match base",
            full_key
        );
    }
}

/// Two reconciliation rounds: v1 -> Add, then a v2 snapshot update -> Update.
#[tokio::test]
async fn test_e2e_version_progression_snapshot_update() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let ns = "progression";
    let config = TestDataConfig {
        keyspace: ns.to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));
    let mut reconciler = Reconciler::new();

    // --- Round 1: v1 base only ---
    let base = generate_test_data(&test_data_dir, &config).unwrap();

    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("Round 1 reconciliation rejected");
    };
    assert_eq!(plan.action_count(), 1);
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    // Verify base data
    let store = coordinator.get_store(ns).unwrap();
    for (key, expected) in base.expected_data.iter().take(5) {
        let actual = tokio_get(&store, storage_key(key).as_bytes())
            .await
            .unwrap();
        assert_eq!(actual.as_deref(), Some(expected.as_slice()));
    }

    // --- Round 2: v2 snapshot update ---
    let all_indices = pick_key_indices(&base.expected_data, ns, 50);
    let override_indices = all_indices[..5].to_vec();

    let update_config = SnapshotUpdateConfig {
        override_key_indices: override_indices.clone(),
        new_key_indices: vec![88880, 88881],
        delete_key_indices: vec![],
        seed: 555,
    };
    let update = generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    // Re-discover manifests (now v2)
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;
    assert_eq!(ns_manifests[0].version, "v2");

    // Reconcile with existing stores -> should produce Update
    let stores = coordinator.stores_snapshot();
    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("Round 2 reconciliation rejected");
    };
    assert_eq!(plan.action_count(), 1);
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    // Verify updated values after Update
    let store = coordinator.get_store(ns).unwrap();
    for idx in &override_indices {
        let full_key = format!("{}:{}", ns, idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(update.expected_data[&full_key].as_slice()),
            "after Update, key {} should have the updated value",
            full_key
        );
    }

    // New keys from the update present
    for idx in &[88880u64, 88881] {
        let full_key = format!("{}:{}", ns, idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert!(actual.is_some(), "new key {} should exist", full_key);
    }
}

/// Verify store deduplication: updating from v1 to v2 only downloads files
/// that changed — unchanged slot groups carry their v1 files forward.
#[tokio::test]
async fn test_e2e_update_only_downloads_changed_files() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let ns = "store_dedup";
    let config = TestDataConfig {
        keyspace: ns.to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));
    let mut reconciler = Reconciler::new();

    // Round 1: v1 base only
    let base = generate_test_data(&test_data_dir, &config).unwrap();
    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;

    let stores: HashMap<String, Arc<KeyspaceStore>> = HashMap::new();
    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("Round 1 rejected");
    };
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    let store_count_after_v1 = store_file_count(&data_dir, ns);
    assert!(store_count_after_v1 > 0, "v1 should have store files");

    // Round 2: v2 snapshot update (untouched groups keep their v1 files)
    let all_indices = pick_key_indices(&base.expected_data, ns, 10);
    let update_config = SnapshotUpdateConfig {
        override_key_indices: all_indices[..3].to_vec(),
        new_key_indices: vec![77770],
        delete_key_indices: vec![],
        seed: 333,
    };
    let update = generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    // Split v2's files into carried-forward (same checksum as v1) and changed.
    let v1_checksums: std::collections::HashSet<String> = base
        .manifest
        .all_files()
        .into_iter()
        .map(|f| f.checksum_hex().to_string())
        .collect();
    let (carried, changed): (Vec<_>, Vec<_>) = update
        .manifest
        .all_files()
        .into_iter()
        .partition(|f| v1_checksums.contains(f.checksum_hex()));
    assert!(!changed.is_empty(), "update should introduce new files");
    assert!(!carried.is_empty(), "update should carry files forward");

    // Record the inode of a carried-forward file: if the update re-downloads
    // it, the temp-write + rename gives the store entry a fresh inode.
    let store_dir = data_dir.join("store").join(ns);
    let carried_path = store_dir.join(carried[0].store_filename());
    assert!(
        carried_path.exists(),
        "carried-forward file must exist after v1"
    );
    let ino_before = super::get_inode(&carried_path);

    let mut source = ManifestSource::new(manifests_dir.to_string_lossy().to_string());
    let ns_manifests = source.fetch_all().await.unwrap().manifests;
    let stores = coordinator.stores_snapshot();
    let result = reconciler.reconcile(&ns_manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("Round 2 rejected: {result:?}");
    };
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }

    // Every v2 file (carried and changed) is present in the store.
    for file in update.manifest.all_files() {
        assert!(
            store_dir.join(file.store_filename()).exists(),
            "v2 file {} missing from store",
            file.store_filename()
        );
    }

    // The carried-forward file was deduplicated, not re-downloaded.
    let ino_after = super::get_inode(&carried_path);
    assert_eq!(
        ino_before, ino_after,
        "carried-forward file must not be re-downloaded on update"
    );
}

/// Snapshot update that only removes keys (no overrides or additions), applied
/// to a store that is already serving them.
#[tokio::test]
async fn test_e2e_snapshot_update_removes_keys() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let ns = "delete_only";
    let config = TestDataConfig {
        keyspace: ns.to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };

    let base = generate_test_data(&test_data_dir, &config).unwrap();

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        ..Default::default()
    };
    let coordinator = Arc::new(Coordinator::new(storage_config));
    let mut reconciler = Reconciler::new();
    apply_manifests(&coordinator, &mut reconciler, &manifests_dir).await;

    let store = coordinator.get_store(ns).unwrap();
    let read = |idx: u64| {
        let store = Arc::clone(&store);
        async move {
            tokio_get(&store, storage_key(&format!("{ns}:{idx}")).as_bytes())
                .await
                .unwrap()
        }
    };

    // Delete 10 keys, no overrides or new keys
    let all_indices = pick_key_indices(&base.expected_data, ns, 50);
    let delete_indices = all_indices[..10].to_vec();
    let surviving_indices = all_indices[10..15].to_vec();

    for idx in &delete_indices {
        assert_eq!(
            read(*idx).await.as_deref(),
            Some(base.expected_data[&format!("{ns}:{idx}")].as_slice()),
            "v1 must serve key {idx} before it is deleted"
        );
    }

    let update_config = SnapshotUpdateConfig {
        override_key_indices: vec![],
        new_key_indices: vec![],
        delete_key_indices: delete_indices.clone(),
        seed: 444,
    };
    let update = generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    assert_eq!(update.deleted_keys.len(), delete_indices.len());
    assert_eq!(
        update.expected_data.len(),
        base.expected_data.len() - delete_indices.len()
    );

    apply_manifests(&coordinator, &mut reconciler, &manifests_dir).await;
    assert_eq!(store.current_version().as_deref(), Some("v2"));

    for idx in &delete_indices {
        assert_eq!(read(*idx).await, None, "key {idx} was deleted in v2");
    }
    for idx in &surviving_indices {
        assert_eq!(
            read(*idx).await.as_deref(),
            Some(base.expected_data[&format!("{ns}:{idx}")].as_slice()),
            "key {idx} was not changed in v2"
        );
    }
}

/// Fetch the manifests in `dir` and carry out the resulting plan.
async fn apply_manifests(
    coordinator: &Coordinator,
    reconciler: &mut Reconciler,
    dir: &std::path::Path,
) {
    let mut source = ManifestSource::new(dir.to_string_lossy().to_string());
    let manifests = source.fetch_all().await.unwrap().manifests;
    let stores = coordinator.stores_snapshot();
    let result = reconciler.reconcile(&manifests, &[], &stores, None);
    let ReconciliationResult::Accepted(plan) = result else {
        panic!("manifests rejected: {result:?}");
    };
    assert!(!plan.actions.is_empty());
    for action in &plan.actions {
        let result = coordinator.execute_single_action(action, 8).await;
        assert!(result.success, "action failed: {:?}", result.error);
    }
}

// ---------------------------------------------------------------------------
// Group 2: Manifest change picked up by execution loop
// ---------------------------------------------------------------------------

/// Helper: wait for a keyspace to reach a specific version, polling with timeout.
async fn wait_for_version(
    coordinator: &Coordinator,
    keyspace: &str,
    version: &str,
    timeout: Duration,
) {
    let start = std::time::Instant::now();
    loop {
        if let Some(store) = coordinator.get_store(keyspace) {
            if store.current_version().as_deref() == Some(version) {
                return;
            }
        }
        if start.elapsed() > timeout {
            let current = coordinator
                .get_store(keyspace)
                .and_then(|s| s.current_version());
            panic!(
                "Timed out waiting for keyspace '{}' to reach version '{}'. Current: {:?}",
                keyspace, version, current
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Helper: wait for a keyspace to become ready (has storage), polling with timeout.
async fn wait_for_ready(coordinator: &Coordinator, keyspace: &str, timeout: Duration) {
    let start = std::time::Instant::now();
    loop {
        if let Some(store) = coordinator.get_store(keyspace) {
            if store.has_storage() {
                return;
            }
        }
        if start.elapsed() > timeout {
            panic!(
                "Timed out waiting for keyspace '{}' to become ready",
                keyspace
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Verify the execution loop picks up a new manifest version and updates the keyspace.
#[tokio::test]
async fn test_manifest_update_picked_up_by_poller() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let ns = "poller_test";
    let config = TestDataConfig {
        keyspace: ns.to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };

    // Generate v1 data
    let base = generate_test_data(&test_data_dir, &config).unwrap();

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        poll_interval_secs: 1,
        ..Default::default()
    };

    let coordinator = Arc::new(Coordinator::new(storage_config));
    coordinator.start().await.unwrap();

    // Wait for v1 to be ready
    wait_for_version(&coordinator, ns, "v1", Duration::from_secs(10)).await;

    // Verify v1 data
    let store = coordinator.get_store(ns).unwrap();
    for (key, expected) in base.expected_data.iter().take(5) {
        let actual = tokio_get(&store, storage_key(key).as_bytes())
            .await
            .unwrap();
        assert_eq!(actual.as_deref(), Some(expected.as_slice()));
    }

    // Generate a v2 snapshot update (overwrites the manifest file)
    let all_indices = pick_key_indices(&base.expected_data, ns, 50);
    let override_indices = all_indices[..5].to_vec();
    let update_config = SnapshotUpdateConfig {
        override_key_indices: override_indices.clone(),
        new_key_indices: vec![99990, 99991],
        delete_key_indices: vec![],
        seed: 777,
    };
    let update = generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    // Wait for poller to pick up v2
    wait_for_version(&coordinator, ns, "v2", Duration::from_secs(10)).await;

    // Verify v2 data
    let store = coordinator.get_store(ns).unwrap();
    for idx in &override_indices {
        let full_key = format!("{}:{}", ns, idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(update.expected_data[&full_key].as_slice()),
            "override key {} should have the updated value",
            full_key
        );
    }
    // New keys present
    for idx in &[99990u64, 99991] {
        let full_key = format!("{}:{}", ns, idx);
        let actual = tokio_get(&store, storage_key(&full_key).as_bytes())
            .await
            .unwrap();
        assert!(actual.is_some(), "new key {} should exist", full_key);
    }

    coordinator.stop();
}

/// Verify the system recovers when a broken manifest is later replaced with a valid one.
#[tokio::test]
async fn test_coordinator_recovers_from_failed_then_fixed_manifest() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let ns = "recovery_test";
    let config = TestDataConfig {
        keyspace: ns.to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };

    // Generate v1 data
    let base = generate_test_data(&test_data_dir, &config).unwrap();

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        poll_interval_secs: 1,
        ..Default::default()
    };

    let coordinator = Arc::new(Coordinator::new(storage_config));
    coordinator.start().await.unwrap();

    // Wait for v1 to be ready
    wait_for_version(&coordinator, ns, "v1", Duration::from_secs(10)).await;

    // Write a broken v2 manifest (references non-existent SST files) that
    // still matches the current slot-group schema, so parsing succeeds and
    // the update fails during download.
    let manifest_path = manifests_dir.join(format!("{}.json", ns));
    let bad_manifest = format!(
        r#"{{
            "keyspace": "{}",
            "version": "v2_bad",
            "num_slot_groups": 1,
            "slot_groups": [{{
                "start_slot": 0,
                "end_slot": 16383,
                "base": [{{
                    "path": "file:///nonexistent/fake.sst",
                    "checksum": "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                    "size_bytes": 1024
                }}]
            }}]
        }}"#,
        ns
    );
    std::fs::write(&manifest_path, &bad_manifest).unwrap();

    // Wait for the poller to attempt and fail the update (poll interval is 1s).
    // Verify the failure was actually observed by checking consecutive_failures.
    let start = std::time::Instant::now();
    loop {
        let store = coordinator.get_store(ns).unwrap();
        if store.update_state().consecutive_failures > 0 {
            break;
        }
        // The failure surfaces only after the downloader's retries sleep
        // 0.5 + 1 + 2 s on the missing file, plus up to a poll interval; under
        // TSan the rest of that path is slow enough that 10 s ran out.
        if start.elapsed() > Duration::from_secs(30) {
            panic!("Timed out waiting for the bad manifest to trigger a failure");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Keyspace should still be serving v1 data (availability preserved)
    assert_eq!(
        coordinator.get_store(ns).unwrap().current_version(),
        Some("v1".to_string()),
        "should still be serving v1 after failed update"
    );
    for (key, expected) in base.expected_data.iter().take(3) {
        let actual = tokio_get(
            &coordinator.get_store(ns).unwrap(),
            storage_key(key).as_bytes(),
        )
        .await
        .unwrap();
        assert_eq!(actual.as_deref(), Some(expected.as_slice()));
    }

    // Now fix the manifest with real v2 data
    let all_indices = pick_key_indices(&base.expected_data, ns, 50);
    let update_config = SnapshotUpdateConfig {
        override_key_indices: all_indices[..3].to_vec(),
        new_key_indices: vec![88880],
        delete_key_indices: vec![],
        seed: 555,
    };
    generate_snapshot_update(&test_data_dir, &base, &update_config, "v2").unwrap();

    // Wait for the system to recover and reach v2
    wait_for_version(&coordinator, ns, "v2", Duration::from_secs(60)).await;

    // Verify v2 data — the new key from the update should be queryable
    let store = coordinator.get_store(ns).unwrap();
    let actual = tokio_get(&store, b"88880").await.unwrap();
    assert!(actual.is_some(), "new key should exist after recovery");

    coordinator.stop();
}

// ---------------------------------------------------------------------------
// Group 3: Concurrent multi-keyspace updates
// ---------------------------------------------------------------------------

/// Verify two keyspaces independently progress from v1 to v2 through the execution loop.
#[tokio::test]
async fn test_multi_keyspace_sequential_version_progression() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate v1 data for two keyspaces
    let config_a = TestDataConfig {
        keyspace: "ns_a".to_string(),
        num_keys: 30,

        seed: 42,
        ..Default::default()
    };
    let config_b = TestDataConfig {
        keyspace: "ns_b".to_string(),
        num_keys: 30,

        seed: 99,
        ..Default::default()
    };
    let base_a = generate_test_data(&test_data_dir, &config_a).unwrap();
    let base_b = generate_test_data(&test_data_dir, &config_b).unwrap();

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        poll_interval_secs: 1,
        ..Default::default()
    };

    let coordinator = Arc::new(Coordinator::new(storage_config));
    coordinator.start().await.unwrap();

    // Wait for both to be ready at v1
    wait_for_version(&coordinator, "ns_a", "v1", Duration::from_secs(10)).await;
    wait_for_version(&coordinator, "ns_b", "v1", Duration::from_secs(10)).await;

    // Generate v2 snapshot updates for both keyspaces
    let indices_a = pick_key_indices(&base_a.expected_data, "ns_a", 30);
    let update_a = generate_snapshot_update(
        &test_data_dir,
        &base_a,
        &SnapshotUpdateConfig {
            override_key_indices: indices_a[..3].to_vec(),
            new_key_indices: vec![77770],
            delete_key_indices: vec![],
            seed: 111,
        },
        "v2",
    )
    .unwrap();

    let indices_b = pick_key_indices(&base_b.expected_data, "ns_b", 30);
    let update_b = generate_snapshot_update(
        &test_data_dir,
        &base_b,
        &SnapshotUpdateConfig {
            override_key_indices: indices_b[..3].to_vec(),
            new_key_indices: vec![77771],
            delete_key_indices: vec![],
            seed: 222,
        },
        "v2",
    )
    .unwrap();

    // Wait for both to reach v2
    wait_for_version(&coordinator, "ns_a", "v2", Duration::from_secs(10)).await;
    wait_for_version(&coordinator, "ns_b", "v2", Duration::from_secs(10)).await;

    // Verify v2 data for ns_a
    let store_a = coordinator.get_store("ns_a").unwrap();
    let key_a = "ns_a:77770";
    let actual = tokio_get(&store_a, storage_key(key_a).as_bytes())
        .await
        .unwrap();
    assert!(actual.is_some(), "ns_a new key should exist");
    assert_eq!(
        actual.as_deref(),
        Some(update_a.expected_data[key_a].as_slice())
    );

    // Verify v2 data for ns_b
    let store_b = coordinator.get_store("ns_b").unwrap();
    let key_b = "ns_b:77771";
    let actual = tokio_get(&store_b, storage_key(key_b).as_bytes())
        .await
        .unwrap();
    assert!(actual.is_some(), "ns_b new key should exist");
    assert_eq!(
        actual.as_deref(),
        Some(update_b.expected_data[key_b].as_slice())
    );

    coordinator.stop();
}

/// Verify a new keyspace appearing mid-update gets picked up by the execution loop.
#[tokio::test]
async fn test_new_keyspace_added_while_existing_updates() {
    let temp_dir = TempDir::new().unwrap();
    let data_dir = temp_dir.path().join("data");
    let test_data_dir = temp_dir.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate v1 data for existing_ns only
    let config_existing = TestDataConfig {
        keyspace: "existing_ns".to_string(),
        num_keys: 30,

        seed: 42,
        ..Default::default()
    };
    let base_existing = generate_test_data(&test_data_dir, &config_existing).unwrap();

    let manifests_dir = test_data_dir.join("manifests");
    let storage_config = StorageConfig {
        manifest_path: manifests_dir.to_string_lossy().to_string(),
        data_dir: data_dir.clone(),
        poll_interval_secs: 1,
        ..Default::default()
    };

    let coordinator = Arc::new(Coordinator::new(storage_config));
    coordinator.start().await.unwrap();

    // Wait for existing_ns to be ready
    wait_for_version(&coordinator, "existing_ns", "v1", Duration::from_secs(10)).await;
    assert!(
        coordinator.get_store("new_ns").is_none(),
        "new_ns should not exist yet"
    );

    // Now generate v2 for existing_ns AND v1 for new_ns simultaneously
    let indices_existing = pick_key_indices(&base_existing.expected_data, "existing_ns", 30);
    let update_existing = generate_snapshot_update(
        &test_data_dir,
        &base_existing,
        &SnapshotUpdateConfig {
            override_key_indices: indices_existing[..3].to_vec(),
            new_key_indices: vec![66660],
            delete_key_indices: vec![],
            seed: 333,
        },
        "v2",
    )
    .unwrap();

    let config_new = TestDataConfig {
        keyspace: "new_ns".to_string(),
        num_keys: 20,

        seed: 99,
        ..Default::default()
    };
    let new_ns_data = generate_test_data(&test_data_dir, &config_new).unwrap();

    // Wait for new_ns to appear and become ready
    wait_for_ready(&coordinator, "new_ns", Duration::from_secs(10)).await;

    // Verify new_ns data
    let store_new = coordinator.get_store("new_ns").unwrap();
    for (key, expected) in new_ns_data.expected_data.iter().take(5) {
        let actual = tokio_get(&store_new, storage_key(key).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            actual.as_deref(),
            Some(expected.as_slice()),
            "new_ns key {} mismatch",
            key
        );
    }

    // Verify existing_ns has progressed to v2
    wait_for_version(&coordinator, "existing_ns", "v2", Duration::from_secs(10)).await;
    let store_existing = coordinator.get_store("existing_ns").unwrap();
    let key = "existing_ns:66660";
    let actual = tokio_get(&store_existing, storage_key(key).as_bytes())
        .await
        .unwrap();
    assert!(
        actual.is_some(),
        "existing_ns should have new key after v2 update"
    );
    assert_eq!(
        actual.as_deref(),
        Some(update_existing.expected_data[key].as_slice())
    );

    coordinator.stop();
}
