//! Integration tests for the production startup path.
//!
//! Generates test data, writes a TOML config, and calls `setup_normal()` /
//! `setup_in_place()` to exercise the same code paths the `brr` binary uses.

use brr_protocol::compute_slot;
use brr_server::self_identity::{IdentitySource, BRR_POD_NAME_ENV};
use brr_testgen::{generate_test_data, TestDataConfig};
use bytes::Bytes;
use std::time::Duration;
use tempfile::TempDir;

static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn env_lock() -> std::sync::MutexGuard<'static, ()> {
    ENV_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

async fn read_from_store(
    store: &brr_storage::keyspace_store::KeyspaceStore,
    key: &[u8],
) -> Option<Bytes> {
    let engine_snapshot = store
        .engine_snapshot()
        .expect("store should have loaded engine snapshot");
    let key = key.to_vec();
    let mut full_key = Vec::with_capacity(store.keyspace().len() + 1 + key.len());
    full_key.extend_from_slice(store.keyspace().as_bytes());
    full_key.push(b':');
    full_key.extend_from_slice(&key);
    let slot = compute_slot(&full_key);

    tokio::task::spawn_blocking(move || {
        let runtime =
            compio::runtime::Runtime::new().expect("should create compio runtime for startup test");

        runtime.block_on(async move {
            let handle = engine_snapshot
                .open_handle()
                .await
                .expect("should open real engine handle");
            handle
                .get(slot, &key)
                .await
                .expect("real handle read should succeed")
        })
    })
    .await
    .expect("blocking startup read task should succeed")
}

/// Exercise the production `setup_normal` path end-to-end:
/// config load → topology → reconciler config → coordinator start → data ready.
#[tokio::test]
async fn test_setup_normal_loads_and_serves_data() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate test data
    let td_config = TestDataConfig {
        keyspace: "users".to_string(),
        num_keys: 50,

        seed: 42,
        ..Default::default()
    };
    let generated = generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    // Write a minimal TOML config — only manifest_path is required,
    // everything else uses defaults. Metrics disabled to avoid global
    // recorder conflicts across tests.
    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n[metrics]\nenabled = false\n",
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    // Run the production startup path
    let setup = brr_server::startup::setup_normal(&config_path)
        .await
        .unwrap();
    setup.coordinator.wait_for_initial_reconcile().await;

    // Verify the keyspace was discovered, reconciled, and is queryable
    let store = setup
        .coordinator
        .get_store("users")
        .expect("keyspace 'users' should be loaded");

    let mut verified = 0;
    for (key, expected) in generated.expected_data.iter().take(10) {
        let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
        let actual = read_from_store(&store, storage_key.as_bytes()).await;
        assert_eq!(
            actual.as_deref(),
            Some(expected.as_slice()),
            "mismatch for key '{key}'"
        );
        verified += 1;
    }
    assert_eq!(verified, 10);

    // Verify topology is single-shard (no topology section in config)
    let topo = setup.topology_manager.current();
    assert_eq!(topo.shards.len(), 1);

    // Verify shard count was propagated to reconciler
    // (setup_normal sets expected_shard_count from topology)
    assert_eq!(
        setup
            .coordinator
            .get_store("users")
            .unwrap()
            .current_version()
            .as_deref(),
        Some("v1"),
    );

    setup.coordinator.stop();
}

/// Exercise `in_place::init()` directly: generate test data, create a
/// coordinator, call init(), and verify the keyspace is loaded and queryable.
#[tokio::test]
async fn test_in_place_init_loads_keyspace() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let td_config = TestDataConfig {
        keyspace: "inplace".to_string(),
        num_keys: 50,

        seed: 77,
        ..Default::default()
    };
    let generated = generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let storage_config = brr_storage::StorageConfig::for_in_place(data_dir);
    let coordinator = std::sync::Arc::new(brr_storage::Coordinator::new(storage_config));

    brr_server::in_place::init(&coordinator, &manifests_dir)
        .await
        .unwrap();

    assert!(
        coordinator.initial_reconcile_complete(),
        "in-place init should satisfy the server startup reconciliation gate"
    );

    // Verify keyspace is present and queryable
    let store = coordinator
        .get_store("inplace")
        .expect("keyspace 'inplace' should be loaded");

    let mut verified = 0;
    for (key, expected) in generated.expected_data.iter().take(10) {
        let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
        let actual = read_from_store(&store, storage_key.as_bytes()).await;
        assert_eq!(
            actual.as_deref(),
            Some(expected.as_slice()),
            "mismatch for key '{key}'"
        );
        verified += 1;
    }
    assert_eq!(verified, 10);

    assert_eq!(store.current_version().as_deref(), Some("v1"),);
}

/// Two keyspaces discovered from the same manifest directory.
#[tokio::test]
async fn test_setup_normal_multi_keyspace() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    for (ks, seed) in [("alpha", 1), ("beta", 2)] {
        let td_config = TestDataConfig {
            keyspace: ks.to_string(),
            num_keys: 20,

            seed,
            ..Default::default()
        };
        generate_test_data(&test_data_dir, &td_config).unwrap();
    }

    let manifests_dir = test_data_dir.join("manifests");
    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n[metrics]\nenabled = false\n",
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let setup = brr_server::startup::setup_normal(&config_path)
        .await
        .unwrap();
    setup.coordinator.wait_for_initial_reconcile().await;

    assert!(setup.coordinator.get_store("alpha").is_some());
    assert!(setup.coordinator.get_store("beta").is_some());
    assert_eq!(setup.coordinator.keyspace_count(), 2);

    setup.coordinator.stop();
}

#[tokio::test]
async fn test_setup_normal_returns_before_initial_reconcile_for_observability() {
    let temp = TempDir::new().unwrap();
    let manifests_dir = temp.path().join("manifests");
    let data_dir = temp.path().join("data");
    std::fs::create_dir_all(&manifests_dir).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n[metrics]\nenabled = false\n",
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let setup = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        brr_server::startup::setup_normal(&config_path),
    )
    .await
    .expect("setup_normal should return before initial reconciliation")
    .unwrap();

    assert!(
        !setup.coordinator.initial_reconcile_complete(),
        "empty manifests should leave the server startup gate closed"
    );

    setup.coordinator.stop();
}

#[tokio::test]
async fn test_setup_normal_rejects_invalid_local_shard_id() {
    let temp = TempDir::new().unwrap();
    let manifests_dir = temp.path().join("manifests");
    let data_dir = temp.path().join("data");
    std::fs::create_dir_all(&manifests_dir).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            concat!(
                "shard_id = 2\n\n",
                "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n",
                "[metrics]\nenabled = false\n\n",
                "[topology]\n",
                "type = \"static\"\n",
                "shard_count = 2\n\n",
                "[topology.static.shards]\n",
                "0 = {{ nodes = [\"brr-shard0-0.brr.svc:6379\"] }}\n",
                "1 = {{ nodes = [\"brr-shard1-0.brr.svc:6379\"] }}\n",
            ),
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let err = brr_server::startup::setup_normal(&config_path)
        .await
        .err()
        .expect("startup should reject an out-of-range local shard_id");
    assert!(
        err.to_string()
            .contains("invalid local shard_id 2 for topology with 2 shard(s)"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_setup_normal_rejects_invalid_local_shard_id_single_shard() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let td_config = TestDataConfig {
        keyspace: "users".to_string(),
        num_keys: 10,

        seed: 123,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            "shard_id = 1\n\n[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n[metrics]\nenabled = false\n",
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let err = match brr_server::startup::setup_normal(&config_path).await {
        Ok(_) => panic!("startup should reject an out-of-range local shard_id"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("invalid local shard_id 1 for topology with 1 shard(s)"),
        "unexpected error: {err:?}"
    );
}

/// Exercise the `setup_in_place` path end-to-end: parse args, build config,
/// acquire PID lock, create coordinator, load data, verify it is queryable.
#[tokio::test]
async fn test_setup_in_place_loads_and_serves_data() {
    let temp = TempDir::new().unwrap();
    let test_data_dir = temp.path().join("testdata");

    let td_config = TestDataConfig {
        keyspace: "inplace_e2e".to_string(),
        num_keys: 50,
        seed: 99,
        ..Default::default()
    };
    let generated = generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    // setup_in_place parses raw CLI args (after the "serve-in-place" subcommand).
    let args: Vec<String> = vec![
        manifests_dir.display().to_string(),
        "--bind".into(),
        "127.0.0.1:0".into(),
    ];

    let setup = brr_server::startup::setup_in_place(&args).await.unwrap();
    assert!(
        setup.coordinator.initial_reconcile_complete(),
        "serve-in-place should enter serve() with reconciliation already complete"
    );

    // Verify the keyspace was loaded and is queryable
    let store = setup
        .coordinator
        .get_store("inplace_e2e")
        .expect("keyspace 'inplace_e2e' should be loaded");

    let mut verified = 0;
    for (key, expected) in generated.expected_data.iter().take(10) {
        let storage_key = key.find(':').map_or(key.as_str(), |pos| &key[pos + 1..]);
        let actual = read_from_store(&store, storage_key.as_bytes()).await;
        assert_eq!(
            actual.as_deref(),
            Some(expected.as_slice()),
            "mismatch for key '{key}'"
        );
        verified += 1;
    }
    assert_eq!(verified, 10);

    assert!(setup.self_identity.hostname.is_none());
    assert_eq!(setup.self_identity.source, IdentitySource::Unset);

    // In-place mode always uses single-shard topology
    let topo = setup.topology_manager.current();
    assert_eq!(topo.shards.len(), 1);
}

/// Multi-shard topology: exercises the `known_shard_count > 1` reconciler
/// configuration path that sets `local_shard_id` and `shard_count`.
#[tokio::test]
async fn test_setup_normal_multi_shard_configures_reconciler() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    // Generate test data with 2 slot groups to match the 2-shard topology.
    let td_config = TestDataConfig {
        keyspace: "multishard".to_string(),
        num_keys: 50,
        num_slot_groups: 2,
        seed: 200,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            concat!(
                "shard_id = 0\n\n",
                "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n",
                "[metrics]\nenabled = false\n\n",
                "[node]\n",
                "hostname = \"brr-shard0-0.brr.svc\"\n\n",
                "[topology]\n",
                "type = \"static\"\n",
                "shard_count = 2\n",
                "num_slot_groups = 2\n\n",
                "[topology.static.shards]\n",
                "0 = {{ nodes = [\"brr-shard0-0.brr.svc:6379\"] }}\n",
                "1 = {{ nodes = [\"brr-shard1-0.brr.svc:6379\"] }}\n",
            ),
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let setup = brr_server::startup::setup_normal(&config_path)
        .await
        .unwrap();
    setup.coordinator.wait_for_initial_reconcile().await;

    // Verify the keyspace was discovered and loaded for our shard.
    assert!(
        setup.coordinator.get_store("multishard").is_some(),
        "keyspace 'multishard' should be loaded for shard 0"
    );

    // Verify the topology reflects 2 shards.
    let topo = setup.topology_manager.current();
    assert_eq!(topo.shards.len(), 2);

    setup.coordinator.stop();
}

#[allow(clippy::await_holding_lock)]
#[tokio::test]
async fn test_setup_normal_rejects_unresolved_self_identity_in_multi_shard_topology() {
    let _guard = env_lock();
    std::env::remove_var(BRR_POD_NAME_ENV);

    let temp = TempDir::new().unwrap();
    let manifests_dir = temp.path().join("manifests");
    let data_dir = temp.path().join("data");
    std::fs::create_dir_all(&manifests_dir).unwrap();
    std::fs::create_dir_all(&data_dir).unwrap();

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            concat!(
                "shard_id = 0\n\n",
                "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n",
                "[metrics]\nenabled = false\n\n",
                "[topology]\n",
                "type = \"static\"\n",
                "shard_count = 2\n\n",
                "[topology.static.shards]\n",
                "0 = {{ nodes = [\"brr-shard0-0.brr.svc:6379\"] }}\n",
                "1 = {{ nodes = [\"brr-shard1-0.brr.svc:6379\"] }}\n",
            ),
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let err = match brr_server::startup::setup_normal(&config_path).await {
        Ok(_) => panic!("startup should reject a multi-shard config with unresolved self identity"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("self identity must resolve this node within shard 0"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn test_serve_fails_fast_when_http_status_bind_fails() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let td_config = TestDataConfig {
        keyspace: "status_bind".to_string(),
        num_keys: 10,
        seed: 1234,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let server_addr = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let status_guard = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let status_addr = status_guard.local_addr().unwrap();

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            concat!(
                "[server]\n",
                "bind = \"{}\"\n\n",
                "[status]\n",
                "bind = \"{}\"\n\n",
                "[storage]\n",
                "manifest_path = \"{}\"\n",
                "data_dir = \"{}\"\n\n",
                "[metrics]\n",
                "enabled = false\n",
            ),
            server_addr,
            status_addr,
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let setup = brr_server::startup::setup_normal(&config_path)
        .await
        .unwrap();

    let err = tokio::time::timeout(Duration::from_secs(5), brr_server::startup::serve(setup))
        .await
        .expect("serve() should fail fast when the status bind is occupied")
        .expect_err("serve() should return an error when the status server exits");
    assert!(
        err.to_string().contains("HTTP status server failed"),
        "unexpected serve error: {err:#}"
    );

    drop(status_guard);
    let status_listener = std::net::TcpListener::bind(status_addr)
        .expect("status port should be reusable after serve() returns");
    drop(status_listener);
    let server_listener = std::net::TcpListener::bind(server_addr)
        .expect("server port should not be left listening after serve() returns");
    drop(server_listener);
}

#[tokio::test]
async fn test_setup_normal_rejects_hostname_that_conflicts_with_bind_match() {
    let temp = TempDir::new().unwrap();
    let data_dir = temp.path().join("data");
    let test_data_dir = temp.path().join("testdata");
    std::fs::create_dir_all(&data_dir).unwrap();

    let td_config = TestDataConfig {
        keyspace: "identity_conflict".to_string(),
        num_keys: 5,
        seed: 808,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &td_config).unwrap();
    let manifests_dir = test_data_dir.join("manifests");

    let config_path = temp.path().join("brr.toml");
    std::fs::write(
        &config_path,
        format!(
            concat!(
                "[storage]\nmanifest_path = \"{}\"\ndata_dir = \"{}\"\n\n",
                "[metrics]\nenabled = false\n\n",
                "[server]\n",
                "bind = \"127.0.0.1:6379\"\n\n",
                "[node]\n",
                "hostname = \"wrong-host\"\n\n",
                "[topology]\n",
                "type = \"static\"\n",
                "shard_count = 1\n\n",
                "[topology.static.shards]\n",
                "0 = {{ nodes = [\"127.0.0.1:6379\"] }}\n",
            ),
            manifests_dir.display(),
            data_dir.display(),
        ),
    )
    .unwrap();

    let err = match brr_server::startup::setup_normal(&config_path).await {
        Ok(_) => panic!("hostname should not fall back to bind-address matching"),
        Err(err) => err,
    };
    assert!(
        err.to_string()
            .contains("self identity must resolve this node within shard 0"),
        "unexpected error: {err}"
    );
}
