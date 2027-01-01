use super::super::error::ManifestRejection;
use super::super::types::ReconciliationPlan;
use super::*;
use crate::manifest::FileInfo;
use crate::tests::metric_capture::counters_after;
use brr_testgen::{generate_test_data, TestDataConfig};
use sha2::Digest;
use tempfile::TempDir;

fn create_test_config(temp_dir: &TempDir) -> StorageConfig {
    let manifest_dir = temp_dir.path().join("manifests");
    std::fs::create_dir_all(&manifest_dir).unwrap();

    StorageConfig {
        manifest_path: manifest_dir.to_string_lossy().to_string(),
        data_dir: temp_dir.path().to_path_buf(),
        ..Default::default()
    }
}

fn empty_manifest_json(keyspace: &str) -> String {
    format!(
        r#"{{
            "keyspace": "{keyspace}",
            "version": "v1",
            "num_slot_groups": 1,
            "slot_groups": [{{ "start_slot": 0, "end_slot": 16383, "base": [] }}]
        }}"#
    )
}

#[tokio::test]
async fn test_replanning_an_old_listing_does_not_run_out_the_removal_grace() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_kept.json"),
        empty_manifest_json("aa_kept"),
    )
    .unwrap();
    std::fs::write(
        manifest_dir.join("bb_other.json"),
        empty_manifest_json("bb_other"),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            removal_grace: Duration::from_secs(1),
            removal_bulk_max_percent: 100,
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), coord.wait_for_initial_reconcile())
        .await
        .unwrap();

    // One listing without aa_kept, next to an update that keeps failing so
    // the loop keeps re-planning that same listing.
    std::fs::remove_file(manifest_dir.join("aa_kept.json")).unwrap();
    std::fs::write(
        manifest_dir.join("bb_other.json"),
        empty_manifest_json("bb_other")
            .replace(r#""version": "v1""#, r#""version": "v2""#)
            .replace(
                r#""base": []"#,
                r#""base": [{"path": "gs://bucket/missing.sst", "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890", "size_bytes": 1}]"#,
            ),
    )
    .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while coord
        .get_store("bb_other")
        .is_none_or(|store| store.update_state().consecutive_failures == 0)
    {
        assert!(tokio::time::Instant::now() < deadline, "the update fails");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Every later fetch fails, so that listing stays the newest one.
    let hidden = temp_dir.path().join("manifests_hidden");
    std::fs::rename(&manifest_dir, &hidden).unwrap();
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(
        coord.contains_keyspace("aa_kept"),
        "no listing taken after the grace ran out confirmed the manifest is still gone"
    );

    coord.stop();
}

#[test]
fn test_new_coordinator() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    assert_eq!(coord.keyspace_count(), 0);
    assert!(coord.list_keyspaces().is_empty());

    for name in ["b", "a"] {
        coord.create_store(name.to_string()).unwrap();
    }
    let mut names = coord.list_keyspaces();
    names.sort();
    assert_eq!(names, ["a", "b"]);
}

#[test]
fn test_record_stats_does_not_panic() {
    // Without a recorder installed every gauge set is a no-op; this exercises
    // each emission in `record_stats` to guard the no-recorder path.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord.record_stats();
}

#[test]
fn test_create_store() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // create_store creates in Initializing state
    let store = coord.create_store("ns1".to_string()).unwrap();

    assert_eq!(store.keyspace(), "ns1");
    assert_eq!(store.keyspace_identifier().as_u16(), 1);
    assert_eq!(
        store.lifecycle_state(),
        KeyspaceLifecycleState::Initializing
    );
    assert!(!store.has_storage());
    assert_eq!(coord.keyspace_count(), 1);
    assert!(coord.contains_keyspace("ns1"));

    // Mark ready
    store.mark_ready();
    assert_eq!(store.lifecycle_state(), KeyspaceLifecycleState::Ready);
    assert!(coord.get_store("ns1").is_some());
}

#[test]
fn test_create_store_assigns_unique_keyspace_identifiers() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    let store1 = coord.create_store("ns1".to_string()).unwrap();
    let store2 = coord.create_store("ns2".to_string()).unwrap();

    assert_eq!(store1.keyspace_identifier().as_u16(), 1);
    assert_eq!(store2.keyspace_identifier().as_u16(), 2);
    assert_ne!(store1.keyspace_identifier(), store2.keyspace_identifier());
}

#[test]
fn test_create_store_rejects_keyspace_identifier_exhaustion() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord
        .next_keyspace_identifier
        .store(u16::MAX as u32 + 1, std::sync::atomic::Ordering::Relaxed);

    let err = match coord.create_store("overflow".to_string()) {
        Ok(_) => panic!("expected keyspace identifier exhaustion"),
        Err(err) => err,
    };
    match err {
        CoordinatorError::KeyspaceIdentifierExhausted { max_identifiers } => {
            assert_eq!(max_identifiers, u16::MAX);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(coord.keyspace_count(), 0);
}

#[test]
fn test_get_store() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord.create_ready_store("ns1".to_string());

    let retrieved = coord.get_store("ns1");
    assert!(retrieved.is_some());
    assert_eq!(retrieved.unwrap().keyspace(), "ns1");

    assert!(coord.get_store("nonexistent").is_none());
}

#[test]
fn test_get_store_with_storage() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord.create_ready_store("ns1".to_string());

    let retrieved = coord.get_store("ns1");
    assert!(retrieved.is_some());
}

#[test]
fn test_remove_store() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_ready();
    assert_eq!(coord.keyspace_count(), 1);

    let removed = coord.remove_store("ns1");
    assert!(removed.is_some());
    assert_eq!(coord.keyspace_count(), 0);
    assert!(!coord.contains_keyspace("ns1"));
}

#[test]
fn test_health_status() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Empty coordinator
    let counts = coord.state_counts();
    assert_eq!(counts.ready, 0);
    assert_eq!(counts.unhealthy(), 0);

    // Add ready keyspace
    let store1 = coord.create_store("ns1".to_string()).unwrap();
    store1.mark_ready();

    let counts = coord.state_counts();
    assert_eq!(counts.ready, 1);
    assert_eq!(counts.total(), 1);
    assert_eq!(counts.unhealthy(), 0);

    // Add degraded keyspace
    let store2 = coord.create_store("ns2".to_string()).unwrap();
    store2.mark_ready();
    store2.begin_update();
    store2.fail_update(1, "test error", None); // threshold 1 = immediate degraded

    let counts = coord.state_counts();
    assert_eq!(counts.ready, 1);
    assert_eq!(counts.degraded, 1);
    assert_eq!(counts.unhealthy(), 1);
}

#[test]
fn test_state_counts() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Add stores in different states
    let store1 = coord.create_store("ready1".to_string()).unwrap();
    store1.mark_ready();

    let store2 = coord.create_store("updating".to_string()).unwrap();
    store2.mark_ready();
    store2.begin_update();

    let store3 = coord.create_store("degraded".to_string()).unwrap();
    store3.mark_ready();
    store3.begin_update();
    store3.fail_update(1, "test error", None);

    let counts = coord.state_counts();
    assert_eq!(counts.ready, 1);
    assert_eq!(counts.updating, 1);
    assert_eq!(counts.degraded, 1);
    assert_eq!(counts.total(), 3);
    assert_eq!(counts.healthy(), 2);
    assert_eq!(counts.unhealthy(), 1);
}

#[test]
fn test_list_keyspace_states() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    let store1 = coord.create_store("ns1".to_string()).unwrap();
    store1.mark_ready();

    let store2 = coord.create_store("ns2".to_string()).unwrap();
    store2.mark_ready();
    store2.begin_update();

    let states = coord.list_keyspace_states();
    assert_eq!(states.len(), 2);

    let ns1_state = states.iter().find(|(ns, _)| ns == "ns1");
    let ns2_state = states.iter().find(|(ns, _)| ns == "ns2");

    assert!(ns1_state.is_some());
    assert!(ns2_state.is_some());
    assert_eq!(ns1_state.unwrap().1.state, KeyspaceLifecycleState::Ready);
    assert_eq!(ns2_state.unwrap().1.state, KeyspaceLifecycleState::Updating);
}

#[test]
fn test_listing_history_drops_names_unlisted_past_the_window() {
    let t0 = std::time::Instant::now();
    let keep = Duration::from_secs(60);
    let manifest = |keyspace: &str| KeyspaceManifest {
        keyspace: keyspace.to_string(),
        version: "v1".to_string(),
        remove: false,
        num_slot_groups: 1,
        slot_groups: vec![],
        stale_after_secs: None,
    };
    let listed = |names: &[&str]| ManifestSet {
        manifests: names.iter().map(|name| manifest(name)).collect(),
        invalid: Vec::new(),
        modified: HashMap::new(),
    };
    let first = with_listed(&HashMap::new(), &listed(&["old", "kept"]), t0, keep, |_| {
        false
    });
    let within = with_listed(&first, &listed(&["kept"]), t0 + keep, keep, |_| false);
    assert_eq!(within.get("old"), Some(&t0), "still inside the window");

    let past = with_listed(
        &within,
        &listed(&["kept"]),
        t0 + keep + Duration::from_secs(1),
        keep,
        |_| false,
    );
    assert!(!past.contains_key("old"));
    assert!(past.contains_key("kept"));

    let stored = with_listed(
        &within,
        &listed(&["kept"]),
        t0 + keep + Duration::from_secs(1),
        keep,
        |keyspace| keyspace == "old",
    );
    assert_eq!(
        stored.get("old"),
        Some(&t0),
        "a keyspace still stored locally keeps its record past the window"
    );
}

#[test]
fn test_an_unparseable_manifest_counts_as_listed() {
    let t0 = std::time::Instant::now();
    let set = ManifestSet {
        manifests: Vec::new(),
        invalid: vec![InvalidManifest {
            keyspace: "broken".to_string(),
            reason: "bad json".to_string(),
        }],
        modified: HashMap::new(),
    };
    let listed = with_listed(&HashMap::new(), &set, t0, Duration::from_secs(60), |_| {
        false
    });
    assert_eq!(
        listed.get("broken"),
        Some(&t0),
        "an unparseable manifest is held back as invalid, so it must restart removal grace"
    );
}

#[tokio::test]
async fn test_execute_plan_remove() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Pre-populate a keyspace
    coord.create_ready_store("to_remove".to_string());
    assert!(coord.contains_keyspace("to_remove"));

    // Build a plan with a single Remove action
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "to_remove".to_string(),
    });

    for action in &plan.actions {
        let result = coord.execute_single_action(action, 1).await;
        assert!(result.success);
    }

    // Keyspace should be gone
    assert!(!coord.contains_keyspace("to_remove"));
    assert!(coord.get_store("to_remove").is_none());
}

#[tokio::test]
async fn test_start() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    // Start should succeed (even with empty manifest directory)
    let result = coord.start().await;
    assert!(result.is_ok());

    // Cleanup
    coord.stop();
}

#[tokio::test]
async fn test_initial_reconcile_wait_blocks_without_manifests() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    coord.start().await.unwrap();

    let waited = tokio::time::timeout(
        Duration::from_millis(300),
        coord.wait_for_initial_reconcile(),
    )
    .await;
    assert!(
        waited.is_err(),
        "wait_for_initial_reconcile should remain pending when no manifests are discovered"
    );

    coord.stop();
}

#[tokio::test]
async fn test_initial_reconcile_wait_is_latched_after_completion() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord.mark_initial_reconcile_complete();
    coord.wait_for_initial_reconcile().await;
    coord.wait_for_initial_reconcile().await;
    assert!(coord.initial_reconcile_complete());
}

const BROKEN_MANIFEST: &str = r#"{
    "keyspace": "zz_bad",
    "version": "v1",
    "num_slot_groups": 1,
    "slot_groups": [{
        "start_slot": 0,
        "end_slot": 16383,
        "base": [{
            "path": "file:///definitely/missing.sst",
            "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
            "size_bytes": 1
        }]
    }]
}"#;

fn empty_manifest(keyspace: &str, version: &str) -> String {
    format!(
        r#"{{
            "keyspace": "{keyspace}",
            "version": "{version}",
            "num_slot_groups": 1,
            "slot_groups": [{{ "start_slot": 0, "end_slot": 16383, "base": [] }}]
        }}"#
    )
}

#[tokio::test]
async fn test_cold_start_with_one_broken_keyspace_becomes_ready_with_the_rest() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    std::fs::write(manifest_dir.join("zz_bad.json"), BROKEN_MANIFEST).unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            startup_max_missing_percent: 50,
            startup_failed_load_wait: Duration::from_millis(500),
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();

    tokio::time::timeout(Duration::from_secs(30), coord.wait_for_initial_reconcile())
        .await
        .expect("a cold pod becomes ready once every keyspace that can load has loaded");
    assert!(coord.contains_keyspace("aa_ok"));
    assert!(!coord.contains_keyspace("zz_bad"));
    assert_eq!(
        held_back_reasons(&coord),
        vec![("zz_bad".to_string(), HeldBackReason::FailedToLoad)]
    );
    assert_eq!(
        coord
            .last_up_to_date_at_ns
            .load(std::sync::atomic::Ordering::Acquire),
        0,
        "not up to date while a keyspace cannot load"
    );

    std::fs::write(
        manifest_dir.join("zz_bad.json"),
        empty_manifest("zz_bad", "v2"),
    )
    .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while !coord.contains_keyspace("zz_bad") || !held_back_reasons(&coord).is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a fixed manifest loads in the background after startup"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_stays_unready_when_no_keyspace_can_load() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("zz_bad.json"),
        BROKEN_MANIFEST.replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::ZERO,
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();

    let waited = tokio::time::timeout(
        Duration::from_millis(1500),
        coord.wait_for_initial_reconcile(),
    )
    .await;
    assert!(
        waited.is_err(),
        "a pod that can load nothing must not become ready"
    );
    assert_eq!(
        held_back_reasons(&coord),
        vec![("zz_bad".to_string(), HeldBackReason::FailedToLoad)]
    );

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_stays_unready_while_more_keyspaces_are_missing_than_allowed() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    for keyspace in ["zz_bad1", "zz_bad2"] {
        std::fs::write(
            manifest_dir.join(format!("{keyspace}.json")),
            BROKEN_MANIFEST
                .replace("zz_bad", keyspace)
                .replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
        )
        .unwrap();
    }

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_keyspaces: 1,
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::ZERO,
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();

    let waited = tokio::time::timeout(
        Duration::from_millis(1500),
        coord.wait_for_initial_reconcile(),
    )
    .await;
    assert!(
        waited.is_err(),
        "a pod missing more keyspaces than allowed must not become ready"
    );
    assert!(coord.contains_keyspace("aa_ok"));

    std::fs::write(
        manifest_dir.join("zz_bad2.json"),
        empty_manifest("zz_bad2", "v2"),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(15), coord.wait_for_initial_reconcile())
        .await
        .expect("the pod becomes ready once the missing keyspaces fit the allowance");
    assert!(coord.contains_keyspace("zz_bad2"));
    assert_eq!(
        held_back_reasons(&coord),
        vec![("zz_bad1".to_string(), HeldBackReason::FailedToLoad)]
    );

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_stays_unready_while_manifest_fetches_fail() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    std::fs::write(
        manifest_dir.join("zz_bad.json"),
        BROKEN_MANIFEST.replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::from_secs(2),
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !coord.contains_keyspace("aa_ok") {
        assert!(tokio::time::Instant::now() < deadline, "aa_ok loads");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Every fetch fails from here, so the failed-load wait ends on retries of
    // the last successful listing.
    let hidden = temp_dir.path().join("manifests_hidden");
    std::fs::rename(&manifest_dir, &hidden).unwrap();
    let waited =
        tokio::time::timeout(Duration::from_secs(4), coord.wait_for_initial_reconcile()).await;
    assert!(
        waited.is_err(),
        "startup must not open on a listing a newer failed fetch superseded"
    );

    std::fs::rename(&hidden, &manifest_dir).unwrap();
    tokio::time::timeout(Duration::from_secs(10), coord.wait_for_initial_reconcile())
        .await
        .expect("the next successful fetch opens startup");

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_stays_unready_after_a_failed_access_refresh() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    std::fs::write(
        manifest_dir.join("zz_bad.json"),
        BROKEN_MANIFEST.replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::ZERO,
            ..ReconcilerConfig::default()
        },
    ));
    coord.set_expected_access_workers(1);
    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();
    tokio::spawn(async move {
        while let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            let _ = done.send(Err(crate::engine::EngineError::Engine(
                "test failure".into(),
            )));
        }
    });
    coord.start().await.unwrap();

    let waited =
        tokio::time::timeout(Duration::from_secs(3), coord.wait_for_initial_reconcile()).await;
    assert!(
        waited.is_err(),
        "a coordinator halted by a failed refresh must not open startup"
    );
    assert!(coord.is_access_halted());

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_counts_only_the_current_manifest_set() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_gone.json"),
        empty_manifest("aa_gone", "v1"),
    )
    .unwrap();
    std::fs::write(
        manifest_dir.join("zz_bad.json"),
        BROKEN_MANIFEST.replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_keyspaces: 1,
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::from_secs(3),
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !coord.contains_keyspace("aa_gone") {
        assert!(tokio::time::Instant::now() < deadline, "aa_gone loads");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::remove_file(manifest_dir.join("aa_gone.json")).unwrap();

    let waited =
        tokio::time::timeout(Duration::from_secs(6), coord.wait_for_initial_reconcile()).await;
    assert!(
        waited.is_err(),
        "a store kept through its removal grace must not count as serving the current set"
    );
    assert!(coord.contains_keyspace("aa_gone"));

    coord.stop();
}

#[test]
fn test_startup_missing_allowance_is_the_smaller_of_count_and_percent() {
    let config = ReconcilerConfig::default();
    assert_eq!(startup_missing_allowance(&config, 200), 3);
    assert_eq!(startup_missing_allowance(&config, 40), 2);
    assert_eq!(startup_missing_allowance(&config, 20), 1);
    assert_eq!(startup_missing_allowance(&config, 19), 0);
}

#[test]
fn test_startup_missing_allowance_override_allows_every_keyspace() {
    let config = ReconcilerConfig {
        startup_ignore_missing_limit: true,
        ..ReconcilerConfig::default()
    };
    assert_eq!(startup_missing_allowance(&config, 200), 200);
    assert_eq!(startup_missing_allowance(&config, 19), 19);
}

#[tokio::test]
async fn test_cold_start_override_becomes_ready_with_more_keyspaces_missing_than_allowed() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    for keyspace in ["zz_bad1", "zz_bad2"] {
        std::fs::write(
            manifest_dir.join(format!("{keyspace}.json")),
            BROKEN_MANIFEST
                .replace("zz_bad", keyspace)
                .replace("file:///definitely/missing.sst", "gs://bucket/missing.sst"),
        )
        .unwrap();
    }

    let coord = Arc::new(Coordinator::with_reconciler_config(
        config,
        ReconcilerConfig {
            allowed_schemes: vec!["file://".into(), "s3://".into(), "gs://".into()],
            startup_max_missing_keyspaces: 1,
            startup_max_missing_percent: 100,
            startup_failed_load_wait: Duration::ZERO,
            startup_ignore_missing_limit: true,
            ..ReconcilerConfig::default()
        },
    ));
    coord.start().await.unwrap();

    tokio::time::timeout(Duration::from_secs(15), coord.wait_for_initial_reconcile())
        .await
        .expect("the override lets the pod become ready without both broken keyspaces");
    assert!(coord.contains_keyspace("aa_ok"));
    assert_eq!(
        held_back_reasons(&coord),
        vec![
            ("zz_bad1".to_string(), HeldBackReason::FailedToLoad),
            ("zz_bad2".to_string(), HeldBackReason::FailedToLoad),
        ]
    );

    coord.stop();
}

#[tokio::test]
async fn test_unparseable_manifest_holds_its_keyspace_while_the_rest_update() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    for keyspace in ["broken", "other"] {
        std::fs::write(
            manifest_dir.join(format!("{keyspace}.json")),
            empty_manifest(keyspace, "v1"),
        )
        .unwrap();
    }

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), coord.wait_for_initial_reconcile())
        .await
        .unwrap();

    std::fs::write(manifest_dir.join("broken.json"), "not valid json {{{").unwrap();
    std::fs::write(
        manifest_dir.join("other.json"),
        empty_manifest("other", "v2"),
    )
    .unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while coord
        .get_store("other")
        .and_then(|store| store.current_version())
        != Some("v2".into())
        || held_back_reasons(&coord).is_empty()
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "an unparseable manifest must not stop the rest of the set"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        held_back_reasons(&coord),
        vec![("broken".to_string(), HeldBackReason::Invalid)]
    );
    assert_eq!(
        coord
            .get_store("broken")
            .and_then(|store| store.current_version()),
        Some("v1".into())
    );

    coord.stop();
}

#[tokio::test]
async fn test_cold_start_counts_an_unparseable_manifest_as_missing() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(
        manifest_dir.join("aa_ok.json"),
        empty_manifest("aa_ok", "v1"),
    )
    .unwrap();
    std::fs::write(manifest_dir.join("zz_broken.json"), "not valid json {{{").unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();

    let waited = tokio::time::timeout(
        Duration::from_millis(2500),
        coord.wait_for_initial_reconcile(),
    )
    .await;
    assert!(
        waited.is_err(),
        "a set of two keyspaces must load completely, and an unparseable one cannot"
    );
    assert!(coord.contains_keyspace("aa_ok"));
    assert_eq!(
        held_back_reasons(&coord),
        vec![("zz_broken".to_string(), HeldBackReason::Invalid)]
    );

    std::fs::write(
        manifest_dir.join("zz_broken.json"),
        empty_manifest("zz_broken", "v1"),
    )
    .unwrap();
    tokio::time::timeout(Duration::from_secs(10), coord.wait_for_initial_reconcile())
        .await
        .expect("the pod becomes ready once the manifest is fixed");

    coord.stop();
}

#[tokio::test]
async fn test_stores_are_verified_on_the_first_listing_after_a_failed_initial_fetch() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 1;
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::remove_dir_all(&manifest_dir).unwrap();
    let cached = config.data_dir.join("store").join("broken");
    std::fs::create_dir_all(&cached).unwrap();
    std::fs::write(cached.join("left_by_a_crash.sst"), b"data").unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        cached.exists(),
        "nothing is verified before a listing succeeds"
    );

    std::fs::create_dir_all(&manifest_dir).unwrap();
    std::fs::write(manifest_dir.join("broken.json"), "not valid json {{{").unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while cached.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "verification runs on the first successful listing"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    coord.stop();
}

#[tokio::test]
async fn test_restart_with_only_unparseable_manifests_still_verifies_stores() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(manifest_dir.join("broken.json"), "not valid json {{{").unwrap();
    let cached = config.data_dir.join("store").join("broken");
    std::fs::create_dir_all(&cached).unwrap();
    std::fs::write(cached.join("left_by_a_crash.sst"), b"data").unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while cached.exists() || held_back_reasons(&coord).is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "startup verification runs when every listed manifest fails to parse"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        held_back_reasons(&coord),
        vec![("broken".to_string(), HeldBackReason::Invalid)]
    );

    coord.stop();
}

fn add_action(keyspace: &str, version: &str) -> KeyspaceAction {
    KeyspaceAction::Add {
        keyspace: keyspace.to_string(),
        files: VersionedFileSet::new(version.to_string()),
    }
}

fn plan_of(actions: Vec<KeyspaceAction>) -> ReconciliationPlan {
    let mut plan = ReconciliationPlan::new();
    for action in actions {
        plan.push_action(action);
    }
    plan
}

/// What the reconciler and `LoadFailures::defer` together do to a plan at `now`.
fn defer_at(failures: &mut LoadFailures, plan: &mut ReconciliationPlan, now: tokio::time::Instant) {
    let versions: Vec<(String, String)> = plan
        .actions
        .iter()
        .filter_map(|action| {
            action
                .target_version()
                .map(|version| (action.keyspace().to_string(), version.to_string()))
        })
        .collect();
    let targets: HashMap<&str, &str> = versions
        .iter()
        .map(|(keyspace, version)| (keyspace.as_str(), version.as_str()))
        .collect();
    let not_due = failures.not_yet_due(now);
    for action in std::mem::take(&mut plan.actions) {
        match not_due.get(action.keyspace()) {
            Some(deferred) if action.target_version() == Some(deferred.version.as_str()) => {
                plan.held.push(HeldKeyspace {
                    keyspace: action.keyspace().to_string(),
                    reason: deferred.hold.clone(),
                });
            }
            _ => plan.actions.push(action),
        }
    }
    failures.defer(plan, &targets);
}

fn outcome_of(results: Vec<ActionResult>) -> PlanExecutionOutcome {
    PlanExecutionOutcome {
        had_failed_action: results.iter().any(|result| !result.success),
        results,
        fan_out_failed: false,
    }
}

fn failed(keyspace: &str) -> PlanExecutionOutcome {
    outcome_of(vec![ActionResult::failure(
        keyspace.to_string(),
        "missing file".to_string(),
    )])
}

#[test]
fn test_failed_action_waits_out_its_backoff_while_others_run() {
    let mut failures = LoadFailures::default();
    let t0 = tokio::time::Instant::now();
    let broken = add_action("broken", "v1");
    failures.record(std::slice::from_ref(&broken), &failed("broken"), t0);

    let mut plan = plan_of(vec![broken.clone(), add_action("fine", "v1")]);
    defer_at(&mut failures, &mut plan, t0 + Duration::from_millis(10));
    let runnable: Vec<&str> = plan.actions.iter().map(KeyspaceAction::keyspace).collect();
    assert_eq!(runnable, vec!["fine"]);
    assert_eq!(
        plan.held,
        vec![HeldKeyspace {
            keyspace: "broken".to_string(),
            reason: HoldReason::FailedToLoad {
                attempts: 1,
                error: "missing file".to_string(),
            },
        }]
    );
    assert_eq!(failures.next_retry(t0), Some(t0 + FAILURE_BACKOFF_BASE));

    let mut plan = plan_of(vec![broken]);
    defer_at(&mut failures, &mut plan, t0 + FAILURE_BACKOFF_BASE);
    assert_eq!(plan.action_count(), 1);
    assert_eq!(
        plan.held
            .iter()
            .map(|held| held.keyspace.as_str())
            .collect::<Vec<_>>(),
        vec!["broken"],
        "a keyspace stays held back while its retry runs"
    );
}

#[test]
fn test_startup_wait_retries_at_its_end_and_ends_when_that_retry_fails() {
    let wait = Duration::from_secs(120);
    let mut failures = LoadFailures::new(wait);
    let t0 = tokio::time::Instant::now();
    let action = add_action("ks", "v1");
    failures.record(std::slice::from_ref(&action), &failed("ks"), t0);
    assert!(failures.waiting_on_failed_loads());

    failures.record(
        std::slice::from_ref(&action),
        &failed("ks"),
        t0 + wait - Duration::from_millis(50),
    );
    assert_eq!(
        failures.next_retry(t0 + wait - Duration::from_millis(50)),
        Some(t0 + wait)
    );
    assert!(failures.waiting_on_failed_loads());

    failures.record(std::slice::from_ref(&action), &failed("ks"), t0 + wait);
    assert!(!failures.waiting_on_failed_loads());
    assert_eq!(
        failures.next_retry(t0 + wait),
        Some(t0 + wait + failure_backoff(3))
    );
}

#[test]
fn test_the_largest_startup_wait_schedules_retries_without_overflow() {
    let mut failures = LoadFailures::new(Duration::from_secs(i64::MAX as u64));
    let t0 = tokio::time::Instant::now();
    let action = add_action("ks", "v1");
    failures.record(std::slice::from_ref(&action), &failed("ks"), t0);
    assert_eq!(failures.next_retry(t0), Some(t0 + FAILURE_BACKOFF_BASE));
    assert!(failures.waiting_on_failed_loads());

    let later = t0 + Duration::from_secs(3600);
    failures.record(std::slice::from_ref(&action), &failed("ks"), later);
    assert_eq!(failures.next_retry(later), Some(later + failure_backoff(2)));
}

#[test]
fn test_failed_to_load_hold_keeps_its_clock_across_a_failed_retry() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        let mut failures = LoadFailures::default();
        let t0 = tokio::time::Instant::now();
        let broken = add_action("broken", "v1");
        failures.record(std::slice::from_ref(&broken), &failed("broken"), t0);

        let mut waiting = plan_of(vec![broken.clone()]);
        defer_at(&mut failures, &mut waiting, t0);
        coord.record_held_back(&waiting.held);
        coord
            .held_back
            .lock()
            .unwrap()
            .get_mut("broken")
            .unwrap()
            .since -= Duration::from_secs(30);

        let retry_at = t0 + FAILURE_BACKOFF_BASE;
        let mut retrying = plan_of(vec![broken.clone()]);
        defer_at(&mut failures, &mut retrying, retry_at);
        assert_eq!(retrying.action_count(), 1);
        coord.record_held_back(&retrying.held);
        failures.record(std::slice::from_ref(&broken), &failed("broken"), retry_at);

        let mut waiting = plan_of(vec![broken]);
        defer_at(&mut failures, &mut waiting, retry_at);
        coord.record_held_back(&waiting.held);
        coord.record_stats();

        assert!(held_back_gauge(&snapshotter, "broken", "failed_to_load").unwrap() >= 30.0);
    });
}

#[test]
fn test_a_due_retry_held_over_budget_keeps_its_failure_without_waking_the_loop() {
    let wait = Duration::from_secs(120);
    let mut failures = LoadFailures::new(wait);
    let t0 = tokio::time::Instant::now();
    let broken = add_action("broken", "v1");
    failures.record(std::slice::from_ref(&broken), &failed("broken"), t0);

    let due = t0 + FAILURE_BACKOFF_BASE;
    let mut plan = plan_of(vec![]);
    plan.held.push(HeldKeyspace {
        keyspace: "broken".to_string(),
        reason: HoldReason::OverBudget {
            required_bytes: 2,
            available_bytes: 1,
        },
    });
    failures.defer(&mut plan, &HashMap::from([("broken", "v1")]));

    assert!(
        failures.waiting_on_failed_loads(),
        "the failure and its startup wait survive a budget hold"
    );
    assert_eq!(
        failures.next_retry(due),
        None,
        "a past-due retry the budget holds back does not wake the loop"
    );

    let mut plan = plan_of(vec![broken.clone()]);
    defer_at(&mut failures, &mut plan, due);
    assert!(matches!(
        plan.held[0].reason,
        HoldReason::FailedToLoad { attempts: 1, .. }
    ));

    let mut plan = plan_of(vec![]);
    failures.defer(&mut plan, &HashMap::from([("broken", "v2")]));
    assert!(
        !failures.waiting_on_failed_loads(),
        "a new target version drops the old failure"
    );
}

#[test]
fn test_an_invalid_hold_drops_the_failure_so_the_startup_wait_ends() {
    let mut failures = LoadFailures::new(Duration::from_secs(120));
    let t0 = tokio::time::Instant::now();
    let broken = add_action("broken", "v1");
    failures.record(std::slice::from_ref(&broken), &failed("broken"), t0);
    assert!(failures.waiting_on_failed_loads());

    let mut plan = plan_of(vec![]);
    plan.held.push(HeldKeyspace {
        keyspace: "broken".to_string(),
        reason: HoldReason::Invalid(ManifestRejection::DuplicateKeyspaceName {
            keyspace: "broken".to_string(),
        }),
    });
    failures.defer(&mut plan, &HashMap::from([("broken", "v1")]));

    assert!(
        !failures.waiting_on_failed_loads(),
        "no retry can run while the manifest is invalid, so it must not hold startup"
    );
    assert_eq!(failures.next_retry(t0), None);
}

#[test]
fn test_a_retry_deferred_at_planning_is_scheduled_even_once_it_is_due() {
    let mut failures = LoadFailures::default();
    let t0 = tokio::time::Instant::now();
    let broken = add_action("broken", "v1");
    failures.record(std::slice::from_ref(&broken), &failed("broken"), t0);

    let planned_at = t0 + FAILURE_BACKOFF_BASE - Duration::from_millis(1);
    let mut plan = plan_of(vec![broken]);
    defer_at(&mut failures, &mut plan, planned_at);
    assert_eq!(plan.action_count(), 0, "not yet due when planned");
    assert_eq!(
        failures.next_retry(planned_at),
        Some(t0 + FAILURE_BACKOFF_BASE),
        "judged against the planning instant, the retry still wakes the loop"
    );
}

#[test]
fn test_new_target_version_retries_at_once() {
    let mut failures = LoadFailures::default();
    let t0 = tokio::time::Instant::now();
    failures.record(&[add_action("ks", "v1")], &failed("ks"), t0);

    let mut plan = plan_of(vec![add_action("ks", "v2")]);
    defer_at(&mut failures, &mut plan, t0);
    assert_eq!(plan.action_count(), 1);
    assert_eq!(failures.next_retry(t0), None);
}

#[test]
fn test_repeated_failures_back_off_and_success_clears_them() {
    let mut failures = LoadFailures::default();
    let t0 = tokio::time::Instant::now();
    let action = add_action("ks", "v1");
    for _ in 0..3 {
        failures.record(std::slice::from_ref(&action), &failed("ks"), t0);
    }
    assert_eq!(failures.next_retry(t0), Some(t0 + failure_backoff(3)));
    let mut plan = plan_of(vec![action.clone()]);
    defer_at(&mut failures, &mut plan, t0);
    assert!(matches!(
        plan.held[0].reason,
        HoldReason::FailedToLoad { attempts: 3, .. }
    ));

    failures.record(
        std::slice::from_ref(&action),
        &outcome_of(vec![ActionResult::success("ks".to_string())]),
        t0,
    );
    assert_eq!(failures.next_retry(t0), None);
}

#[tokio::test]
async fn test_start_retryable_after_failure() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);

    // Seed a valid manifest so the second start can reach initial success.
    let test_data_dir = temp_dir.path().join("testdata");
    let gen_config = TestDataConfig {
        keyspace: "retryable_start".to_string(),
        num_keys: 10,

        seed: 7,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &gen_config).unwrap();
    config.manifest_path = test_data_dir
        .join("manifests")
        .to_string_lossy()
        .to_string();

    // Point data_dir at a file so create_dir_all fails.
    let blocker = temp_dir.path().join("blocker");
    std::fs::write(&blocker, b"not a directory").unwrap();
    config.data_dir = blocker.clone();

    let coord = Arc::new(Coordinator::new(config));

    // First start should fail (can't create data dir).
    let err = coord.start().await.unwrap_err();
    assert!(
        err.to_string().contains("data directory"),
        "expected data directory error, got: {err}"
    );

    // Remove the blocker so the next attempt can succeed.
    std::fs::remove_file(&blocker).unwrap();

    // Second start must actually retry and bring up the background tasks,
    // not silently return Ok while stuck in Starting.
    coord.start().await.unwrap();

    // Prove the coordinator is genuinely running: wait_for_initial_reconcile
    // completes after a successful reconciliation.
    // If stuck in Starting, or if initial reconcile never succeeds, this hangs.
    tokio::time::timeout(Duration::from_secs(5), coord.wait_for_initial_reconcile())
        .await
        .expect("coordinator should be running — timed out waiting for initial reconcile");

    coord.stop();
}

#[tokio::test]
async fn test_start_after_stop_returns_error() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    coord.start().await.unwrap();
    coord.stop();

    // Starting again after stop must return an error, not silently succeed.
    let err = coord.start().await.unwrap_err();
    assert!(
        err.to_string().contains("cannot be restarted"),
        "expected restart error, got: {err}"
    );
}

#[tokio::test]
async fn test_double_stop_is_idempotent() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    coord.start().await.unwrap();
    coord.stop();
    coord.stop(); // must not panic or deadlock
}

// ========================================================================
// Up-to-date gauge — see docs/specs/coordinator.md, Observability →
// Time since up to date.
// ========================================================================

/// Before the shard has ever been up to date (no successful fetch yet),
/// the gauge reflects elapsed time since process start.
#[tokio::test]
async fn test_up_to_date_gauge_reflects_uptime_before_first_success() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    tokio::time::sleep(Duration::from_millis(50)).await;
    let age = coord.time_since_up_to_date();
    assert!(
        age >= Duration::from_millis(40),
        "before first up-to-date moment, gauge should reflect uptime \
             (got {age:?}, expected >= 40 ms)"
    );
}

/// After a single successful fetch followed by a zero-action reconcile
/// cycle, the gauge resets to ~0.
#[tokio::test]
async fn test_up_to_date_gauge_resets_after_first_quiescent_cycle() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    let test_data_dir = temp_dir.path().join("testdata");
    let gen_config = TestDataConfig {
        keyspace: "ok_ns".to_string(),
        num_keys: 10,
        seed: 42,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &gen_config).unwrap();
    config.manifest_path = test_data_dir
        .join("manifests")
        .to_string_lossy()
        .to_string();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();

    tokio::time::timeout(Duration::from_secs(5), coord.wait_for_initial_reconcile())
        .await
        .expect("initial reconcile should complete");

    // Unset, the gauge reports process uptime, which is also small here.
    assert_ne!(
        coord
            .last_up_to_date_at_ns
            .load(std::sync::atomic::Ordering::Acquire),
        0,
        "the quiescent cycle must stamp the gauge"
    );
    let age = coord.time_since_up_to_date();
    assert!(
        age < Duration::from_millis(500),
        "gauge should reset to ~0 after first up-to-date cycle (got {age:?})"
    );

    coord.stop();
}

/// While at least one keyspace's reconciliation keeps producing actions,
/// the loop never reaches a zero-action plan and the gauge keeps growing.
#[tokio::test]
async fn test_up_to_date_gauge_does_not_reset_while_actions_outstanding() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);

    // Manifest references a missing file → action keeps failing → loop
    // never reaches a zero-action plan.
    std::fs::write(
            manifest_dir.join("zz_bad.json"),
            r#"{
                "keyspace": "zz_bad",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [
                    {
                        "start_slot": 0,
                        "end_slot": 16383,
                        "base": [
                            {
                                "path": "file:///definitely/missing.sst",
                                "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                                "size_bytes": 1
                            }
                        ]
                    }
                ]
            }"#,
        )
        .unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();

    // Let the loop spin for a bit failing to download the missing file.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let age = coord.time_since_up_to_date();
    assert!(
        age >= Duration::from_millis(250),
        "gauge should keep growing while actions are outstanding (got {age:?})"
    );

    coord.stop();
}

fn held_back_reasons(coord: &Coordinator) -> Vec<(String, HeldBackReason)> {
    let mut held: Vec<_> = coord
        .held_back
        .lock()
        .unwrap()
        .iter()
        .map(|(keyspace, entry)| (keyspace.clone(), entry.reason))
        .collect();
    held.sort_by(|a, b| a.0.cmp(&b.0));
    held
}

#[tokio::test]
async fn test_coordinator_applies_the_configured_storage_capacity() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.storage_capacity = Some(100);
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(manifest_dir.join("fits.json"), empty_manifest_json("fits")).unwrap();
    std::fs::write(
        manifest_dir.join("big.json"),
        empty_manifest_json("big").replace(
            r#""base": []"#,
            r#""base": [{"path": "file:///missing.sst", "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890", "size_bytes": 101}]"#,
        ),
    )
    .unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while held_back_reasons(&coord).is_empty() || !coord.contains_keyspace("fits") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 'fits' to load and 'big' to be held back"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Without the budget, 'big' would be tried and held as failed to load.
    assert_eq!(
        held_back_reasons(&coord),
        vec![("big".to_string(), HeldBackReason::OverBudget)]
    );

    coord.stop();
}

fn held_back_gauge(
    snapshotter: &metrics_util::debugging::Snapshotter,
    keyspace: &str,
    reason: &str,
) -> Option<f64> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let key = key.key();
            let labelled = |name: &str, want: &str| {
                key.labels()
                    .any(|label| label.key() == name && label.value() == want)
            };
            match value {
                metrics_util::debugging::DebugValue::Gauge(v)
                    if key.name() == "keyspace.held_back_seconds"
                        && labelled("keyspace", keyspace)
                        && labelled("reason", reason) =>
                {
                    Some(v.into_inner())
                }
                _ => None,
            }
        })
}

#[tokio::test]
async fn test_held_back_keyspace_does_not_stop_the_rest_or_reset_up_to_date() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);

    std::fs::write(
        manifest_dir.join("good.json"),
        r#"{
                "keyspace": "good",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [{ "start_slot": 0, "end_slot": 16383, "base": [] }]
            }"#,
    )
    .unwrap();
    std::fs::write(
        manifest_dir.join("bad.json"),
        r#"{
                "keyspace": "bad",
                "version": "v1",
                "num_slot_groups": 1,
                "slot_groups": [{
                    "start_slot": 0,
                    "end_slot": 16383,
                    "base": [{
                        "path": "ftp://example.com/bad.sst",
                        "checksum": "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
                        "size_bytes": 1
                    }]
                }]
            }"#,
    )
    .unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while coord
        .get_store("good")
        .and_then(|store| store.current_version())
        != Some("v1".into())
        || held_back_reasons(&coord).is_empty()
        || coord
            .last_progressed_at_ns
            .load(std::sync::atomic::Ordering::Acquire)
            == 0
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 'good' to load next to the held-back 'bad'"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    assert_eq!(
        held_back_reasons(&coord),
        vec![("bad".to_string(), HeldBackReason::Invalid)]
    );
    assert!(!coord.contains_keyspace("bad"));
    assert_eq!(
        coord
            .last_up_to_date_at_ns
            .load(std::sync::atomic::Ordering::Acquire),
        0,
        "the shard is not up to date while a keyspace is held back"
    );
    assert!(
        coord.time_since_progress() > Duration::ZERO
            && coord.time_since_progress() < coord.time_since_up_to_date(),
        "a held-back keyspace does not stop the shard counting as progressing"
    );

    coord.stop();
}

fn keyspace_gauge(
    snapshotter: &metrics_util::debugging::Snapshotter,
    name: &str,
    keyspace: &str,
) -> Option<f64> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .find_map(|(key, _, _, value)| {
            let key = key.key();
            let for_keyspace = key
                .labels()
                .any(|label| label.key() == "keyspace" && label.value() == keyspace);
            match value {
                metrics_util::debugging::DebugValue::Gauge(v)
                    if key.name() == name && for_keyspace =>
                {
                    Some(v.into_inner())
                }
                _ => None,
            }
        })
}

#[test]
fn test_manifest_age_secs() {
    let modified = chrono::DateTime::from_timestamp(1_000_000, 0).unwrap();
    let at = |secs: i64| modified + chrono::Duration::seconds(secs);

    assert_eq!(manifest_age_secs(modified, at(7200)), 7200.0);
    assert_eq!(
        manifest_age_secs(modified, at(-60)),
        0.0,
        "a local clock behind the object store reads as age 0"
    );
}

#[test]
fn test_record_listing_publishes_ages_and_zeroes_unlisted_manifests() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        let modified = chrono::Utc::now() - chrono::Duration::hours(3);
        let manifest = |keyspace: &str, stale_after_secs: Option<u64>| KeyspaceManifest {
            keyspace: keyspace.to_string(),
            version: "v1".to_string(),
            remove: false,
            num_slot_groups: 1,
            slot_groups: Vec::new(),
            stale_after_secs,
        };
        let listing = |manifests: Vec<KeyspaceManifest>, invalid: &[&str]| {
            let invalid: Vec<InvalidManifest> = invalid
                .iter()
                .map(|keyspace| InvalidManifest {
                    keyspace: keyspace.to_string(),
                    reason: "bad json".to_string(),
                })
                .collect();
            let modified = manifests
                .iter()
                .map(|m| m.keyspace.clone())
                .chain(invalid.iter().map(|i| i.keyspace.clone()))
                .map(|keyspace| (keyspace, modified))
                .collect();
            ManifestSet {
                manifests,
                invalid,
                modified,
            }
        };

        coord.record_listing(&listing(
            vec![
                manifest("hourly", Some(7200)),
                manifest("daily", Some(172_800)),
            ],
            &["broken"],
        ));
        coord.record_stats();

        let age =
            |keyspace| keyspace_gauge(&snapshotter, "keyspace.manifest_age_seconds", keyspace);
        let overdue =
            |keyspace| keyspace_gauge(&snapshotter, "keyspace.manifest_overdue_seconds", keyspace);
        for keyspace in ["hourly", "daily", "broken"] {
            let age = age(keyspace).unwrap();
            assert!((10_799.0..10_900.0).contains(&age), "{keyspace}: {age}");
        }
        let hourly = overdue("hourly").unwrap();
        assert!((3599.0..3700.0).contains(&hourly), "{hourly}");
        assert_eq!(overdue("daily"), Some(0.0));
        assert_eq!(
            overdue("broken"),
            Some(0.0),
            "an unparseable manifest declares nothing to be overdue against"
        );

        coord.record_listing(&listing(vec![manifest("daily", Some(172_800))], &[]));
        coord.record_stats();
        assert_eq!(age("hourly"), Some(0.0));
        assert_eq!(overdue("hourly"), Some(0.0));
        assert_eq!(age("broken"), Some(0.0));
        assert!(age("daily").unwrap() > 10_799.0);

        // Dropping the threshold resets the overdue value while the write time
        // is still known.
        coord.record_listing(&listing(vec![manifest("hourly", Some(7200))], &[]));
        coord.record_stats();
        assert!(overdue("hourly").unwrap() > 0.0);
        coord.record_listing(&listing(vec![manifest("hourly", None)], &[]));
        coord.record_stats();
        assert_eq!(
            overdue("hourly"),
            Some(0.0),
            "a manifest that stops declaring stale_after_secs must not keep its old overdue value"
        );
        assert!(age("hourly").unwrap() > 10_799.0);

        // Losing the write time resets both gauges while the threshold is still
        // declared.
        coord.record_listing(&listing(vec![manifest("hourly", Some(7200))], &[]));
        coord.record_stats();
        assert!(overdue("hourly").unwrap() > 0.0);
        let mut unknown_write_time = listing(vec![manifest("hourly", Some(7200))], &[]);
        unknown_write_time.modified.clear();
        coord.record_listing(&unknown_write_time);
        coord.record_stats();
        assert_eq!(
            age("hourly"),
            Some(0.0),
            "a manifest whose write time the source cannot tell must not keep its old age"
        );
        assert_eq!(overdue("hourly"), Some(0.0), "nor its old overdue value");
    });
}

/// A manifest listed and gone again before any stats sample never had a
/// gauge, so removing it must not create one: exporters would keep sending it.
#[test]
fn test_manifest_unlisted_before_any_sample_creates_no_gauge() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        coord.record_listing(&ManifestSet {
            manifests: vec![KeyspaceManifest::from_json(&empty_manifest_json("brief")).unwrap()],
            invalid: Vec::new(),
            modified: [("brief".to_string(), chrono::Utc::now())].into(),
        });
        coord.record_listing(&ManifestSet::default());
        coord.record_stats();

        assert_eq!(
            keyspace_gauge(&snapshotter, "keyspace.manifest_age_seconds", "brief"),
            None
        );
    });
}

/// A legacy `remove: true` manifest behaves like a deleted one: the object is
/// still listed (and has a write time), but its keyspace reports no age.
#[test]
fn test_legacy_removal_manifest_reports_no_manifest_age() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        let written = chrono::Utc::now() - chrono::Duration::hours(3);
        let modified: HashMap<String, _> = [("daily".to_string(), written)].into();
        let age = || keyspace_gauge(&snapshotter, "keyspace.manifest_age_seconds", "daily");

        coord.record_listing(&ManifestSet {
            manifests: vec![KeyspaceManifest::from_json(&empty_manifest_json("daily")).unwrap()],
            invalid: Vec::new(),
            modified: modified.clone(),
        });
        coord.record_stats();
        assert!(age().unwrap() > 10_799.0);

        // The source drops a removal manifest but still reports its write time.
        coord.record_listing(&ManifestSet {
            manifests: Vec::new(),
            invalid: Vec::new(),
            modified,
        });
        coord.record_stats();
        assert_eq!(age(), Some(0.0));
    });
}

/// Each successful poll refreshes the write times the manifest-age gauges
/// count from, so a dataset that keeps publishing never looks stale.
#[tokio::test]
async fn test_successful_polls_refresh_manifest_write_times() {
    let temp_dir = TempDir::new().unwrap();
    let config = StorageConfig {
        poll_interval_secs: 1,
        ..create_test_config(&temp_dir)
    };
    let manifest_path = std::path::PathBuf::from(&config.manifest_path).join("good.json");
    std::fs::write(&manifest_path, empty_manifest_json("good")).unwrap();
    let republished = std::time::SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000_000);

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    let listed = |coord: &Coordinator| {
        coord
            .listed_manifests
            .lock()
            .unwrap()
            .get("good")
            .and_then(|m| m.modified)
    };
    assert_ne!(listed(&coord), Some(republished.into()));

    std::fs::File::options()
        .write(true)
        .open(&manifest_path)
        .unwrap()
        .set_modified(republished)
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while listed(&coord) != Some(republished.into()) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a successful poll must pick up the manifest's new write time"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    coord.stop();
}

/// The manifest-age gauges keep counting from the last successful listing
/// while listings fail, so a dataset that went stale during a listing outage
/// still alerts.
#[tokio::test]
async fn test_failed_listings_keep_manifest_write_times() {
    use std::sync::atomic::Ordering;

    let temp_dir = TempDir::new().unwrap();
    let config = StorageConfig {
        poll_interval_secs: 1,
        ..create_test_config(&temp_dir)
    };
    let manifest_dir = std::path::PathBuf::from(&config.manifest_path);
    std::fs::write(manifest_dir.join("good.json"), empty_manifest_json("good")).unwrap();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    let listed = |coord: &Coordinator| {
        coord
            .listed_manifests
            .lock()
            .unwrap()
            .get("good")
            .and_then(|m| m.modified)
    };
    let written = listed(&coord).expect("the initial listing records the write time");

    let failed_fetches_before = coord.latest_fetch_generation.load(Ordering::Acquire);
    std::fs::rename(&manifest_dir, temp_dir.path().join("unreachable")).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while coord.latest_fetch_generation.load(Ordering::Acquire) < failed_fetches_before + 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for listings to fail"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_ne!(
        coord
            .latest_successful_fetch_generation
            .load(Ordering::Acquire),
        coord.latest_fetch_generation.load(Ordering::Acquire),
        "the listings since the rename must have failed"
    );

    assert_eq!(
        listed(&coord),
        Some(written),
        "a failed listing must keep the last successful listing's write times"
    );
    coord.stop();
}

#[test]
fn test_record_held_back_tracks_holds_and_zeroes_released_gauges() {
    use metrics_util::debugging::DebuggingRecorder;

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        let hold = |keyspace: &str, reason: HoldReason| HeldKeyspace {
            keyspace: keyspace.to_string(),
            reason,
        };

        coord.record_held_back(&[
            hold(
                "full",
                HoldReason::OverBudget {
                    required_bytes: 2,
                    available_bytes: 1,
                },
            ),
            hold("hot", HoldReason::PendingRemoval),
        ]);
        assert_eq!(
            held_back_reasons(&coord),
            vec![
                ("full".to_string(), HeldBackReason::OverBudget),
                ("hot".to_string(), HeldBackReason::PendingRemoval),
            ]
        );

        coord
            .held_back
            .lock()
            .unwrap()
            .get_mut("hot")
            .unwrap()
            .since -= Duration::from_secs(30);
        coord.record_held_back(&[
            hold(
                "full",
                HoldReason::OverBudget {
                    required_bytes: 3,
                    available_bytes: 1,
                },
            ),
            hold("hot", HoldReason::PendingRemoval),
        ]);
        coord.record_stats();
        assert!(held_back_gauge(&snapshotter, "hot", "pending_removal").unwrap() >= 30.0);

        coord.record_held_back(&[hold(
            "hot",
            HoldReason::Invalid(ManifestRejection::DuplicateKeyspaceName {
                keyspace: "hot".to_string(),
            }),
        )]);
        assert_eq!(
            held_back_gauge(&snapshotter, "full", "over_budget"),
            Some(0.0)
        );
        assert_eq!(
            held_back_gauge(&snapshotter, "hot", "pending_removal"),
            Some(0.0)
        );
        assert!(held_back_gauge(&snapshotter, "hot", "invalid").unwrap() < 30.0);
        assert_eq!(
            held_back_reasons(&coord),
            vec![("hot".to_string(), HeldBackReason::Invalid)]
        );
    });
}

/// The gauge value is computed at observation time, so it continues to
/// advance even when nothing else updates the underlying timestamp
/// (e.g. after a poisoned-loop halt).
#[tokio::test]
async fn test_up_to_date_gauge_advances_at_observation_time() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Simulate one successful fetch + zero-action reconcile cycle, then
    // never touch the timestamp again — mimicking the halted-loop case.
    let gen = coord.allocate_fetch_generation();
    coord.record_fetch_success(gen);
    coord.mark_up_to_date_if_fetch_consistent(gen);

    let first = coord.time_since_up_to_date();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = coord.time_since_up_to_date();

    assert!(
        second > first,
        "gauge must advance at observation time \
             (first={first:?}, second={second:?})"
    );
    assert!(
        second.saturating_sub(first) >= Duration::from_millis(40),
        "gauge advance should approximate slept time \
             (delta={:?})",
        second.saturating_sub(first)
    );
}

/// `mark_up_to_date_if_fetch_consistent` only stamps when the planned
/// generation is still the most recent completed fetch AND that fetch
/// was a success. A failure that follows a success must keep the gauge
/// growing; a recovery success against the new generation must let it
/// reset again.
#[tokio::test]
async fn test_mark_up_to_date_tracks_most_recent_fetch_outcome() {
    use std::sync::atomic::Ordering;
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // No attempts yet — calling with the gen-0 sentinel must not stamp.
    coord.mark_up_to_date_if_fetch_consistent(FetchGeneration::NONE);
    assert_eq!(
        coord.last_up_to_date_at_ns.load(Ordering::Relaxed),
        0,
        "no stamp before any successful fetch"
    );

    // First success — stamps against its own generation.
    let gen1 = coord.allocate_fetch_generation();
    coord.record_fetch_success(gen1);
    coord.mark_up_to_date_if_fetch_consistent(gen1);
    let first_stamp = coord.last_up_to_date_at_ns.load(Ordering::Relaxed);
    assert!(first_stamp > 0, "stamp should advance after first success");

    // Failure follows — bumps `latest_fetch_generation` past `gen1`, so a
    // late zero-action plan against `gen1` is rejected and the existing
    // stamp is preserved.
    coord.allocate_fetch_generation();
    coord.record_fetch_failure("fetch failed", &ManifestSourceError::InvalidUrl("x".into()));
    coord.mark_up_to_date_if_fetch_consistent(gen1);
    assert_eq!(
        coord.last_up_to_date_at_ns.load(Ordering::Relaxed),
        first_stamp,
        "stale plan after a failed fetch must not advance stamp"
    );

    // Subsequent success — a fresh zero-action plan against the new
    // generation stamps again.
    tokio::time::sleep(Duration::from_millis(2)).await;
    let gen3 = coord.allocate_fetch_generation();
    coord.record_fetch_success(gen3);
    coord.mark_up_to_date_if_fetch_consistent(gen3);
    let recovered_stamp = coord.last_up_to_date_at_ns.load(Ordering::Relaxed);
    assert!(
        recovered_stamp > first_stamp,
        "stamp should advance after recovery success \
             ({first_stamp} -> {recovered_stamp})"
    );
}

/// Regression: a zero-action plan derived from generation N must not
/// stamp the up-to-date gauge after a newer successful fetch has bumped
/// `latest_fetch_generation` past N. The execution loop will see the
/// new snapshot on its next iteration; until then, the gauge must keep
/// growing because the plan was computed against stale manifests.
#[tokio::test]
async fn test_stale_zero_action_plan_does_not_reset_after_newer_successful_fetch() {
    use std::sync::atomic::Ordering;
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // First success at gen N — stamps.
    let stale_gen = coord.allocate_fetch_generation();
    coord.record_fetch_success(stale_gen);
    coord.mark_up_to_date_if_fetch_consistent(stale_gen);
    let first_stamp = coord.last_up_to_date_at_ns.load(Ordering::Relaxed);
    assert!(first_stamp > 0, "first success must stamp");

    // Newer successful fetch at gen N+1 happens before the execution
    // loop reaches `mark_up_to_date_if_fetch_consistent` for an earlier
    // empty plan that was computed against the stale gen N snapshot.
    tokio::time::sleep(Duration::from_millis(2)).await;
    let fresh_gen = coord.allocate_fetch_generation();
    coord.record_fetch_success(fresh_gen);
    assert_ne!(stale_gen, fresh_gen, "generations must be distinct");

    // The stale plan tries to stamp using the older generation. Both
    // `latest_fetch_generation` and `latest_successful_fetch_generation`
    // have already advanced, so the call is a no-op.
    coord.mark_up_to_date_if_fetch_consistent(stale_gen);
    assert_eq!(
        coord.last_up_to_date_at_ns.load(Ordering::Relaxed),
        first_stamp,
        "stale plan must not falsely re-stamp after a newer successful fetch"
    );

    // A fresh zero-action plan against gen N+1 stamps as expected.
    coord.mark_up_to_date_if_fetch_consistent(fresh_gen);
    let fresh_stamp = coord.last_up_to_date_at_ns.load(Ordering::Relaxed);
    assert!(
        fresh_stamp > first_stamp,
        "fresh plan against the newest generation must stamp \
             ({first_stamp} -> {fresh_stamp})"
    );
}

/// If the stored timestamp is somehow ahead of the current `elapsed()`
/// reading (a rare cross-thread instant skew), the gauge clamps to zero
/// rather than wrapping the unsigned subtraction.
#[tokio::test]
async fn test_up_to_date_gauge_clamps_when_stamp_is_in_the_future() {
    use std::sync::atomic::Ordering;
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    coord
        .last_up_to_date_at_ns
        .store(u64::MAX, Ordering::Release);

    assert_eq!(
        coord.time_since_up_to_date(),
        Duration::ZERO,
        "saturating_sub should clamp to zero when stamp is in the future"
    );
}

/// `time_since_up_to_date` must be safe to call after the reconciliation
/// loop is no longer running, since metrics scrapes happen at any time.
#[tokio::test]
async fn test_up_to_date_gauge_observable_after_stop() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    let test_data_dir = temp_dir.path().join("testdata");
    let gen_config = TestDataConfig {
        keyspace: "ok_ns".to_string(),
        num_keys: 10,
        seed: 7,
        ..Default::default()
    };
    generate_test_data(&test_data_dir, &gen_config).unwrap();
    config.manifest_path = test_data_dir
        .join("manifests")
        .to_string_lossy()
        .to_string();

    let coord = Arc::new(Coordinator::new(config));
    coord.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), coord.wait_for_initial_reconcile())
        .await
        .expect("initial reconcile should complete");

    coord.stop();

    // Sample twice with a gap; the gauge must keep advancing even after
    // the loop has exited.
    let first = coord.time_since_up_to_date();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = coord.time_since_up_to_date();
    assert!(
        second > first,
        "gauge must keep advancing after stop \
             (first={first:?}, second={second:?})"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_stop_concurrent_with_start() {
    // stop() can race with start() and see either Starting or Running.
    // Both transitions must converge to Stopped without panicking.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    let coord_for_start = Arc::clone(&coord);
    let start_handle = tokio::spawn(async move { coord_for_start.start().await });

    // Yield to give start() a chance to begin (may or may not
    // have transitioned to Starting by the time stop() runs).
    tokio::task::yield_now().await;

    coord.stop();

    // start() must complete without panic regardless of race outcome.
    let _start_result = start_handle.await.expect("start task must not panic");

    // Coordinator is Stopped — further start() must fail.
    let err = coord.start().await.unwrap_err();
    assert!(
        err.to_string().contains("cannot be restarted"),
        "expected restart error, got: {err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_concurrent_start_calls() {
    // Two concurrent start() calls: one does the work, the other
    // sees Starting or Running and returns Ok. Neither should panic.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    let c1 = Arc::clone(&coord);
    let c2 = Arc::clone(&coord);
    let h1 = tokio::spawn(async move { c1.start().await });
    let h2 = tokio::spawn(async move { c2.start().await });

    let r1 = h1.await.expect("start task 1 must not panic");
    let r2 = h2.await.expect("start task 2 must not panic");

    // Both should succeed — one does the work, the other gets the
    // "already started" fast path.
    assert!(r1.is_ok(), "start 1 failed: {:?}", r1);
    assert!(r2.is_ok(), "start 2 failed: {:?}", r2);

    coord.stop();
}

// ---- Serving thread SPSC + ack mechanism --------------------------

#[tokio::test]
async fn test_fan_out_refresh_returns_immediately_with_no_threads() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // No threads registered — fan-out should return instantly.
    let result = tokio::time::timeout(Duration::from_millis(100), coord.fan_out_refresh()).await;
    assert!(
        result.is_ok(),
        "fan_out_refresh should return immediately with no registered threads"
    );
    assert!(result.unwrap().is_ok());
}

#[test]
fn test_register_access_worker_assigns_stable_slots() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    let first = coord.register_access_worker(0);
    let second = coord.register_access_worker(1);

    assert_eq!(first.worker_slot, 0);
    assert_eq!(second.worker_slot, 1);
}

#[tokio::test]
async fn test_fan_out_refresh_waits_for_all_threads() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(2);

    let mut reg1 = coord.register_access_worker(0);
    let mut reg2 = coord.register_access_worker(1);

    // Signal registration readiness.
    let _ = reg1.ready_tx.send(Ok(()));
    let _ = reg2.ready_tx.send(Ok(()));

    // Promote threads to active (two-phase registration).
    coord.await_access_workers_ready().await.unwrap();

    // Spawn consumers that respond to refresh commands.
    let coord_clone = Arc::clone(&coord);
    let consumer1 = tokio::spawn(async move {
        if let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg1.cmd_rx.recv().await {
            let _ = done.send(Ok(()));
        }
    });
    let consumer2 = tokio::spawn(async move {
        // Slow consumer — delays before responding.
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg2.cmd_rx.recv().await {
            let _ = done.send(Ok(()));
        }
    });

    let result = tokio::time::timeout(Duration::from_secs(1), coord_clone.fan_out_refresh()).await;
    assert!(result.is_ok(), "should complete once all threads respond");
    assert!(result.unwrap().is_ok());

    consumer1.await.unwrap();
    consumer2.await.unwrap();
}

#[tokio::test]
async fn test_fan_out_refresh_propagates_thread_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(1);

    // Register and promote thread.
    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();

    // Count how many Refresh commands the worker receives. Fan-out is
    // fail-fast now, so a single handle-open error must propagate
    // without any retry attempts.
    let refresh_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refresh_count_clone = Arc::clone(&refresh_count);
    tokio::spawn(async move {
        while let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            refresh_count_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = done.send(Err(crate::engine::EngineError::Engine(
                "test failure".into(),
            )));
        }
    });

    let result = coord.fan_out_refresh().await;
    assert!(result.is_err(), "handle-open failure should propagate");
    // Give the consumer task a moment to observe any stray retry.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        refresh_count.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "fan-out must not retry after a handle-open failure",
    );
}

/// The fan-out must fail with `expected`, and a plan must halt the coordinator.
async fn assert_refresh_fails_and_halts(coord: &Coordinator, expected: &str) {
    let err = coord.fan_out_refresh().await.unwrap_err().to_string();
    assert!(err.contains(expected), "expected {expected:?}, got {err:?}");

    coord.create_ready_store("ks".to_string());
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "ks".to_string(),
    });
    assert!(!coord.is_access_halted());
    let outcome = coord.execute_plan(&plan, Phase::SteadyState).await;
    assert!(outcome.fan_out_failed);
    assert!(coord.is_access_halted());
}

#[tokio::test]
async fn test_worker_dying_during_refresh_halts_the_coordinator() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    coord.set_expected_access_workers(1);
    let mut reg = coord.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    coord.await_access_workers_ready().await.unwrap();

    // Accept every command, then drop its ack sender without answering.
    tokio::spawn(async move { while reg.cmd_rx.recv().await.is_some() {} });

    assert_refresh_fails_and_halts(&coord, "ack sender dropped").await;
}

#[tokio::test]
async fn test_worker_dead_before_refresh_halts_the_coordinator() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    coord.set_expected_access_workers(1);
    let reg = coord.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    coord.await_access_workers_ready().await.unwrap();

    drop(reg.cmd_rx);

    assert_refresh_fails_and_halts(&coord, "SPSC channel closed").await;
}

#[tokio::test]
async fn test_fan_out_skips_pending_workers() {
    // Workers that haven't been promoted via await_access_workers_ready must not
    // receive Refresh commands.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Register but do NOT promote.
    let _reg = coord.register_access_worker(0);

    // fan_out_refresh should see an empty active list and succeed.
    let result = coord.fan_out_refresh().await;
    assert!(result.is_ok(), "pending workers should not be contacted");
}

#[tokio::test]
async fn test_failed_registration_not_promoted() {
    // A worker that fails registration must not end up in access_workers.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);
    coord.set_expected_access_workers(1);

    let reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Err(crate::engine::EngineError::Engine(
        "init failed".into(),
    )));

    let result = coord.await_access_workers_ready().await;
    assert!(result.is_err());

    // access_workers should be empty — failed worker was not promoted.
    let threads = coord.access_workers.read().unwrap();
    assert!(threads.is_empty(), "failed worker should not be promoted");
}

#[tokio::test]
async fn test_await_access_workers_ready_success() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);
    coord.set_expected_access_workers(1);

    let reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));

    let result = coord.await_access_workers_ready().await;
    assert!(result.is_ok());
}

#[tokio::test]
async fn test_await_access_workers_ready_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);
    coord.set_expected_access_workers(1);

    let reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Err(crate::engine::EngineError::Engine(
        "init failed".into(),
    )));

    let result = coord.await_access_workers_ready().await;
    assert!(result.is_err());
}

// ---- Pipeline: execute_single_action sequence --------------------

#[tokio::test]
async fn test_execute_single_action_fans_out_on_success() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Pre-populate a keyspace to remove.
    coord.create_ready_store("ns1".to_string());

    let action = KeyspaceAction::Remove {
        keyspace: "ns1".to_string(),
    };
    // No access workers registered — fan-out is a no-op, action succeeds.
    let result = coord.execute_single_action(&action, 1).await;
    assert!(result.success);
}

#[tokio::test]
async fn test_execute_single_action_does_not_fan_out_on_failure() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Add action with a file that doesn't exist — should fail.
    let fi = crate::manifest::FileInfo::new(
        "file:///nonexistent/file.sst",
        "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
        1,
    )
    .unwrap();
    let files = crate::manifest::VersionedFileSet::single_group("v1".to_string(), vec![fi]);
    let action = KeyspaceAction::Add {
        keyspace: "bad".to_string(),
        files,
    };
    let result = coord.execute_single_action(&action, 1).await;
    assert!(!result.success);
}

#[tokio::test]
async fn test_remove_cleans_up_keyspace_directory() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Create store directory with a file in it.
    let store_dir = temp_dir.path().join("store").join("removed_ns");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("dummy.sst"), b"data").unwrap();
    // Also create staging directory.
    let staging_dir = temp_dir.path().join("removed_ns");
    std::fs::create_dir_all(&staging_dir).unwrap();
    assert!(store_dir.exists());

    coord.create_ready_store("removed_ns".to_string());

    let action = KeyspaceAction::Remove {
        keyspace: "removed_ns".to_string(),
    };
    let result = coord.execute_single_action(&action, 1).await;
    assert!(result.success);

    // Both directories should be cleaned up after the action completes.
    assert!(
        !store_dir.exists(),
        "keyspace store directory should be deleted after remove"
    );
    assert!(
        !staging_dir.exists(),
        "keyspace staging directory should be deleted after remove"
    );
}

// ---- Pipeline ordering: cleanup waits for access worker response ----

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_remove_cleanup_blocked_until_access_worker_responds() {
    // Proves the safety invariant: directory cleanup does not happen
    // until all access workers have acknowledged the refresh.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(1);

    // Create keyspace with store and staging directories.
    let store_dir = temp_dir.path().join("store").join("blocked_ns");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("dummy.sst"), b"data").unwrap();
    let ks_dir = temp_dir.path().join("blocked_ns");
    std::fs::create_dir_all(&ks_dir).unwrap();

    coord.create_ready_store("blocked_ns".to_string());

    // Register and promote an access worker (two-phase).
    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();

    // Use a channel to control when the simulated worker responds.
    let (respond_tx, respond_rx) = tokio::sync::oneshot::channel::<()>();

    // Spawn the simulated access worker — waits for signal before responding.
    tokio::spawn(async move {
        if let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            // Wait for the test to signal us.
            let _ = respond_rx.await;
            let _ = done.send(Ok(()));
        }
    });

    // Run execute_single_action in a background task — it will block
    // waiting for the access worker's acknowledgement response.
    let coord_clone = Arc::clone(&coord);
    let action_handle = tokio::spawn(async move {
        let action = KeyspaceAction::Remove {
            keyspace: "blocked_ns".to_string(),
        };
        coord_clone.execute_single_action(&action, 1).await
    });

    // Give the action time to execute the Remove and send the refresh,
    // but the access worker hasn't responded yet.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Store directory must still exist — cleanup hasn't happened because
    // the access worker hasn't responded.
    assert!(
        store_dir.exists(),
        "store directory should NOT be deleted while access worker response is pending"
    );

    // Now signal the access worker to respond.
    let _ = respond_tx.send(());

    let result = tokio::time::timeout(Duration::from_secs(2), action_handle)
        .await
        .expect("action should complete after access worker responds")
        .expect("task should not panic");
    assert!(result.success);

    // Now both directories should be gone.
    assert!(
        !store_dir.exists(),
        "store directory should be deleted after access worker response"
    );
    assert!(
        !ks_dir.exists(),
        "staging directory should be deleted after access worker response"
    );
}

// ========================================================================
// plan_start_order: removes first, then shuffled downloads
// ========================================================================

/// Build an Add action whose single file has the given size.
fn make_sized_add(keyspace: &str, size_bytes: u64) -> KeyspaceAction {
    let fi = FileInfo::new(
        "file:///test/file.sst",
        "sha256:1111111111111111111111111111111111111111111111111111111111111111",
        size_bytes,
    )
    .unwrap();
    let files = crate::manifest::VersionedFileSet::single_group("v1".to_string(), vec![fi]);
    KeyspaceAction::Add {
        keyspace: keyspace.to_string(),
        files,
    }
}

#[test]
fn test_plan_start_order_is_a_seeded_permutation() {
    // Every index appears exactly once, the order is deterministic per
    // seed, and different seeds produce different orders (over enough
    // actions that a collision would indicate the seed is ignored).
    let actions: Vec<KeyspaceAction> = (0..16)
        .map(|i| make_sized_add(&format!("ks{i}"), 100 + i))
        .collect();

    let order_a = plan_start_order(&actions, 4, 42);
    let order_b = plan_start_order(&actions, 4, 42);
    assert_eq!(order_a, order_b, "same seed must give the same order");

    let mut sorted = order_a.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (0..16).collect::<Vec<_>>(), "must be a permutation");

    let order_c = plan_start_order(&actions, 4, 43);
    assert_ne!(order_a, order_c, "different seeds must shuffle differently");
}

#[test]
fn test_plan_start_order_shuffles_rather_than_sorting_by_size() {
    // Sizes span three orders of magnitude in descending plan order; a
    // largest-first schedule would return the identity permutation for
    // every seed. At least one of a handful of seeds must deviate.
    let actions: Vec<KeyspaceAction> = (0..12)
        .map(|i| make_sized_add(&format!("ks{i}"), 1_000_000 >> i))
        .collect();
    let largest_first: Vec<usize> = (0..12).collect();
    let deviates = (0..4u64).any(|seed| plan_start_order(&actions, 4, seed) != largest_first);
    assert!(deviates, "start order must not be size-sorted");
}

#[test]
fn test_plan_start_order_starts_removes_before_downloads() {
    // Removes finish at once and must be cut over close to the listing they
    // were planned from, so they start before every add/update, whatever the
    // seed shuffles the downloads into.
    let actions = vec![
        KeyspaceAction::Remove {
            keyspace: "gone".to_string(),
        },
        make_sized_add("data", 50),
        make_sized_add("more", 70),
        KeyspaceAction::Remove {
            keyspace: "gone2".to_string(),
        },
    ];
    for seed in 0..8u64 {
        let order = plan_start_order(&actions, 4, seed);
        let names: Vec<&str> = order.iter().map(|&i| actions[i].keyspace()).collect();
        assert_eq!(&names[..2], ["gone", "gone2"], "seed {seed}: removes first");
        let mut downloads: Vec<&str> = names[2..].to_vec();
        downloads.sort_unstable();
        assert_eq!(downloads, ["data", "more"], "seed {seed}: downloads after");
    }
    let order = plan_start_order(&actions, 1, 0);
    assert_eq!(
        order,
        vec![0, 3, 1, 2],
        "removes first at concurrency 1 too"
    );
}

#[test]
fn test_plan_start_order_preserves_plan_order_at_concurrency_one() {
    // With concurrency 1, start order can't affect makespan, so don't
    // reshuffle — the plan's natural order is preserved.
    let actions = vec![make_sized_add("small", 10), make_sized_add("huge", 1000)];
    for seed in 0..8 {
        assert_eq!(plan_start_order(&actions, 1, seed), vec![0, 1]);
    }
}

/// A biased shuffle would keep some keyspaces at the back of every startup.
#[test]
fn test_plan_start_order_reaches_every_order_equally() {
    let actions = ["a", "b", "c"].map(|name| make_sized_add(name, 1));
    let mut seen = HashMap::new();
    for seed in 0..6000 {
        *seen.entry(plan_start_order(&actions, 2, seed)).or_insert(0) += 1;
    }
    assert_eq!(seen.len(), 6);
    assert!(seen.values().all(|n| (850..1150).contains(n)), "{seen:?}");
}

/// The reference sequence for seed 0.
#[test]
fn test_splitmix64_matches_the_reference() {
    let mut state = 0;
    let drawn = [(); 3].map(|()| splitmix64(&mut state));
    assert_eq!(
        drawn,
        [
            0xE220_A839_7B1D_CDAF,
            0x6E78_9E6A_A1B9_65F4,
            0x06C4_5D18_8009_454F
        ]
    );
}

#[test]
fn test_plan_order_seed_differs_per_call() {
    assert_ne!(plan_order_seed(), plan_order_seed());
}

// ========================================================================
// execute_plan: concurrent batch execution
// ========================================================================

/// Build an Add action for a keyspace whose first file is missing — the
/// update pipeline will fail synchronously when it tries to read it.
fn make_missing_file_add(keyspace: &str) -> KeyspaceAction {
    let fi = crate::manifest::FileInfo::new(
        "file:///nonexistent/file.sst",
        "sha256:abcdef1234567890abcdef1234567890abcdef1234567890abcdef1234567890",
        1,
    )
    .unwrap();
    let files = crate::manifest::VersionedFileSet::single_group("v1".to_string(), vec![fi]);
    KeyspaceAction::Add {
        keyspace: keyspace.to_string(),
        files,
    }
}

#[tokio::test]
async fn test_execute_plan_empty_plan_returns_empty_outcome() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    let plan = ReconciliationPlan::new();
    let outcome = coord.execute_plan(&plan, Phase::Startup).await;
    assert!(outcome.results.is_empty());
    assert!(!outcome.fan_out_failed);
    assert!(!outcome.had_failed_action);
}

#[tokio::test]
async fn test_execute_plan_fan_out_runs_once_per_batch() {
    // One Refresh command per batch, regardless of how many actions.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(1);

    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();

    // Pre-populate stores so Remove actions have something to drop.
    for name in ["ks_a", "ks_b", "ks_c", "ks_d", "ks_e"] {
        coord.create_ready_store(name.to_string());
    }

    let refresh_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let refresh_count_clone = Arc::clone(&refresh_count);
    tokio::spawn(async move {
        while let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            refresh_count_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = done.send(Ok(()));
        }
    });

    let mut plan = ReconciliationPlan::new();
    for name in ["ks_a", "ks_b", "ks_c", "ks_d", "ks_e"] {
        plan.push_action(KeyspaceAction::Remove {
            keyspace: name.to_string(),
        });
    }

    let outcome = coord.execute_plan(&plan, Phase::Startup).await;
    assert_eq!(outcome.results.len(), 5);
    assert!(outcome.results.iter().all(|r| r.success));
    assert!(!outcome.fan_out_failed);
    assert!(!outcome.had_failed_action);

    // Give the consumer task a tick to catch any stray Refresh.
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        refresh_count.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "batch must fan out exactly once"
    );
}

#[tokio::test]
async fn test_execute_plan_failure_isolation() {
    // A failed Add for one keyspace must not prevent a Remove for another
    // from completing (and the batch-level fan-out still publishes).
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(1);

    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();
    tokio::spawn(async move {
        while let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            let _ = done.send(Ok(()));
        }
    });

    // Seed a keyspace that we can remove successfully.
    coord.create_ready_store("sibling".to_string());

    let mut plan = ReconciliationPlan::new();
    plan.push_action(make_missing_file_add("bad"));
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "sibling".to_string(),
    });

    let outcome = coord.execute_plan(&plan, Phase::Startup).await;
    assert_eq!(outcome.results.len(), 2);
    let (bad_result, sibling_result) = outcome
        .results
        .iter()
        .partition::<Vec<_>, _>(|r| r.keyspace == "bad");
    assert!(!bad_result[0].success, "bad Add should fail");
    assert!(sibling_result[0].success, "sibling Remove should succeed");
    assert!(outcome.had_failed_action);
    assert!(!outcome.fan_out_failed);

    // Sibling removal really happened.
    assert!(!coord.contains_keyspace("sibling"));
    // Partial Add was rolled back.
    assert!(!coord.contains_keyspace("bad"));
}

#[tokio::test]
async fn test_execute_plan_fan_out_failure_halts_and_skips_cleanup() {
    // A fan-out failure leaves per-action cleanup undone: the Remove's
    // store directory stays on disk, the coordinator is halted.
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));
    coord.set_expected_access_workers(1);

    let mut reg = coord.register_access_worker(0);
    let _ = reg.ready_tx.send(Ok(()));
    coord.await_access_workers_ready().await.unwrap();
    // Consumer always errors — triggers fan-out failure.
    tokio::spawn(async move {
        while let Some(KeyspaceAccessCommand::Refresh { done, .. }) = reg.cmd_rx.recv().await {
            let _ = done.send(Err(crate::engine::EngineError::Engine(
                "test failure".into(),
            )));
        }
    });

    // Seed store directory on disk so we can tell cleanup did not run.
    let store_dir = temp_dir.path().join("store").join("halted");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("f.sst"), b"data").unwrap();
    coord.create_ready_store("halted".to_string());

    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "halted".to_string(),
    });

    let outcome = coord.execute_plan(&plan, Phase::Startup).await;
    assert!(outcome.fan_out_failed);
    assert!(coord.is_access_halted());
    // Store directory remains — cleanup was skipped.
    assert!(
        store_dir.exists(),
        "store directory should not be deleted after fan-out failure"
    );
}

#[tokio::test]
async fn test_execute_plan_respects_startup_concurrency_bound() {
    // Downloads never finish, and an Add registers its store before it starts
    // downloading, so the number of stores is the number of actions in flight.
    let temp_dir = TempDir::new().unwrap();
    let never = Arc::new(tokio::sync::Semaphore::new(0));
    let store = crate::tests::content_store::ConcurrencyProbeStore::with_get_gate(
        Arc::new(object_store::memory::InMemory::new()),
        never,
    );
    let coord = Coordinator::new(create_test_config(&temp_dir)).with_object_store(Arc::new(store));

    let limit = Phase::Startup.action_concurrency(&coord.config);
    let files = VersionedFileSet::single_group(
        "v1".to_string(),
        vec![FileInfo::new(
            "s3://bucket/file.sst",
            "sha256:1111111111111111111111111111111111111111111111111111111111111111",
            1,
        )
        .unwrap()],
    );
    let mut plan = ReconciliationPlan::new();
    for i in 0..limit + 8 {
        plan.push_action(KeyspaceAction::Add {
            keyspace: format!("ns{i}"),
            files: files.clone(),
        });
    }

    let run = coord.execute_plan(&plan, Phase::Startup);
    assert!(
        tokio::time::timeout(Duration::from_millis(300), run)
            .await
            .is_err(),
        "the plan cannot finish while downloads are blocked"
    );
    assert_eq!(coord.keyspace_count(), limit);
}

#[tokio::test]
async fn test_phase_action_concurrency_bounds() {
    // Startup bound is budget-derived: enough keyspaces that their minimum
    // per-keyspace stream contribution (download_concurrency single-range
    // files) spends the global range budget, floored by core count for
    // warm restarts where the per-action cost is engine opens, not
    // downloads. Steady-state is always 1.
    let config = StorageConfig {
        download_concurrency: 32,
        download_global_range_concurrency: 256,
        ..StorageConfig::default()
    };
    assert_eq!(startup_action_concurrency(&config, 4), 8);
    assert_eq!(Phase::SteadyState.action_concurrency(&config), 1);

    // Warm-restart floor: a big-core node keeps CPU-scaled parallelism
    // even when the budget-derived bound is smaller.
    assert_eq!(startup_action_concurrency(&config, 16), 16);

    // Lower per-keyspace file concurrency
    // admits proportionally more keyspaces; the budget still caps streams.
    let config = StorageConfig {
        download_concurrency: 8,
        download_global_range_concurrency: 256,
        ..StorageConfig::default()
    };
    assert_eq!(startup_action_concurrency(&config, 8), 32);

    // Degenerate configs stay within the clamp: both knobs zeroed floors
    // at 2, and a huge budget or core count caps at 64.
    let config = StorageConfig {
        download_concurrency: 0,
        download_global_range_concurrency: 0,
        ..StorageConfig::default()
    };
    assert_eq!(startup_action_concurrency(&config, 1), 2);
    let config = StorageConfig {
        download_concurrency: 1,
        download_global_range_concurrency: 10_000,
        ..StorageConfig::default()
    };
    assert_eq!(startup_action_concurrency(&config, 128), 64);

    // The Phase entry point stays within the same envelope regardless of
    // the host's actual core count.
    let concurrency = Phase::Startup.action_concurrency(&config);
    assert!((2..=64).contains(&concurrency));
}

// ========================================================================
// Cleanup retry
// ========================================================================

#[tokio::test]
async fn test_cleanup_after_action_retries_until_success() {
    use std::os::unix::fs::PermissionsExt;

    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Arc::new(Coordinator::new(config));

    // Seed a store directory we cannot delete (parent is read-only).
    let store_parent = temp_dir.path().join("store");
    std::fs::create_dir_all(&store_parent).unwrap();
    let store_dir = store_parent.join("stuck");
    std::fs::create_dir_all(&store_dir).unwrap();
    std::fs::write(store_dir.join("f.sst"), b"data").unwrap();
    std::fs::set_permissions(&store_parent, std::fs::Permissions::from_mode(0o555)).unwrap();

    let action = KeyspaceAction::Remove {
        keyspace: "stuck".to_string(),
    };
    let coord_clone = Arc::clone(&coord);
    let task = tokio::spawn(async move {
        coord_clone.cleanup_after_action(&action).await;
    });

    // The retry loop sleeps 50 ms between attempts, so it should still be
    // running after a short wait.
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(!task.is_finished(), "cleanup should still be retrying");

    // Resolve the fault; the next retry must succeed and the task ends.
    std::fs::set_permissions(&store_parent, std::fs::Permissions::from_mode(0o755)).unwrap();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("cleanup should finish once the filesystem permits deletion")
        .unwrap();
    assert!(!store_dir.exists(), "store directory should be deleted");
}

// ========================================================================
// Startup store verification tests
// ========================================================================

/// Helper to create a manifest with one keyspace containing one file per shard.
fn make_manifest(
    keyspace: &str,
    version: &str,
    files: Vec<(u32, Vec<FileInfo>)>,
) -> KeyspaceManifest {
    let group_count = files
        .iter()
        .map(|(group_id, _)| *group_id)
        .max()
        .map_or(1, |max_group_id| max_group_id + 1);
    let ranges = crate::manifest::keyspace::get_slot_group_ranges(group_count);

    let mut group_map: HashMap<u32, Vec<FileInfo>> = HashMap::new();
    for (group_id, base) in files {
        group_map.insert(group_id, base);
    }
    let slot_groups = (0..group_count)
        .map(|group_id| {
            let base = group_map.remove(&group_id).unwrap_or_default();
            let (start_slot, end_slot) = ranges[group_id as usize];
            crate::manifest::SlotGroupSpec {
                start_slot,
                end_slot,
                base,
            }
        })
        .collect();
    KeyspaceManifest {
        keyspace: keyspace.to_string(),
        version: version.to_string(),
        remove: false,
        num_slot_groups: group_count,
        slot_groups,
        stale_after_secs: None,
    }
}

fn make_digest(data: &[u8]) -> crate::manifest::Sha256Digest {
    crate::manifest::Sha256Digest::from_hash(sha2::Sha256::digest(data))
}

#[tokio::test]
async fn test_verify_stores_on_startup_fresh_install() {
    let tmp = TempDir::new().unwrap();
    // No store directory exists — should succeed without error.
    let manifests = vec![make_manifest("ns1", "v1", vec![])];
    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert_eq!(result.unwrap(), StartupVerification::default());
}

#[tokio::test]
async fn test_verify_stores_on_startup_orphan_keyspace_removed() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let orphan_dir = store_root.join("old_keyspace");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    std::fs::write(orphan_dir.join("somefile.sst"), b"data").unwrap();

    // Manifest only knows about "ns1", not "old_keyspace".
    let manifests = vec![make_manifest("ns1", "v1", vec![])];
    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert_eq!(
        result.unwrap(),
        StartupVerification {
            keyspaces_removed: 1,
            ..Default::default()
        }
    );
    assert!(
        !orphan_dir.exists(),
        "orphan keyspace dir should be deleted"
    );
}

#[tokio::test]
async fn test_a_keyspace_directory_that_cannot_be_deleted_is_not_counted_as_removed() {
    use std::os::unix::fs::PermissionsExt;
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("store");
    let orphan = root.join("old_keyspace");
    std::fs::create_dir_all(&orphan).unwrap();
    for (mode, keyspaces_removed) in [(0o555, 0), (0o755, 1)] {
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
        let found = verify_stores_on_startup(tmp.path(), &[], None, None).await;
        let expected = StartupVerification {
            keyspaces_removed,
            ..Default::default()
        };
        assert_eq!(found.unwrap(), expected);
        assert_eq!(orphan.exists(), keyspaces_removed == 0);
    }
}

#[tokio::test]
async fn test_verify_stores_on_startup_valid_files_kept() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let ns_dir = store_root.join("ns1");
    std::fs::create_dir_all(&ns_dir).unwrap();

    // Write a valid file.
    let data = b"valid sst content";
    let digest = make_digest(data);
    let filename = format!("{}.sst", digest.hex());
    std::fs::write(ns_dir.join(&filename), data).unwrap();

    // Manifest expects this file.
    let file_info =
        FileInfo::with_digest("file:///dummy.sst", digest.clone(), data.len() as u64).unwrap();
    let manifests = vec![make_manifest("ns1", "v1", vec![(0, vec![file_info])])];

    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert_eq!(
        result.unwrap(),
        StartupVerification {
            files_valid: 1,
            ..Default::default()
        }
    );
    assert!(ns_dir.join(&filename).exists(), "valid file should be kept");
}

#[tokio::test]
async fn test_verify_stores_on_startup_corrupt_file_removed() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let ns_dir = store_root.join("ns1");
    std::fs::create_dir_all(&ns_dir).unwrap();

    // Write a file with correct name and size but wrong content.
    let real_data = b"real data content";
    let fake_data = b"fake data content";
    let digest = make_digest(real_data);
    let filename = format!("{}.sst", digest.hex());
    // Same length, wrong content.
    assert_eq!(real_data.len(), fake_data.len());
    std::fs::write(ns_dir.join(&filename), fake_data).unwrap();

    let file_info =
        FileInfo::with_digest("file:///dummy.sst", digest.clone(), real_data.len() as u64).unwrap();
    let manifests = vec![make_manifest("ns1", "v1", vec![(0, vec![file_info])])];

    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert_eq!(
        result.unwrap(),
        StartupVerification {
            corrupt_removed: 1,
            corrupt_bytes_removed: 17,
            ..Default::default()
        }
    );
    assert!(
        !ns_dir.join(&filename).exists(),
        "corrupt file should be removed"
    );
}

#[tokio::test]
async fn test_verify_stores_on_startup_shard_filtering() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let ns_dir = store_root.join("ns1");
    std::fs::create_dir_all(&ns_dir).unwrap();

    // 2 slot groups across 2 shards. Find which group shard 1 owns under the
    // canonical Maglev assignment so the test holds regardless of the specific
    // mapping.
    let assignments = crate::manifest::slot_group_assignments(2, 2);
    let owned_group = (0u32..2)
        .find(|&g| assignments[g as usize] == 1)
        .expect("shard 1 must own a group");
    let orphan_group = 1 - owned_group;

    // File in shard 1's owned group — should be kept.
    let kept_data = b"owned group file content";
    let kept_digest = make_digest(kept_data);
    std::fs::write(ns_dir.join(format!("{}.sst", kept_digest.hex())), kept_data).unwrap();

    // File in the other shard's group — should be treated as an orphan.
    let orphan_data = b"other group file content";
    let orphan_digest = make_digest(orphan_data);
    std::fs::write(
        ns_dir.join(format!("{}.sst", orphan_digest.hex())),
        orphan_data,
    )
    .unwrap();

    let kept_file = FileInfo::with_digest(
        "file:///kept.sst",
        kept_digest.clone(),
        kept_data.len() as u64,
    )
    .unwrap();
    let orphan_file = FileInfo::with_digest(
        "file:///orphan.sst",
        orphan_digest.clone(),
        orphan_data.len() as u64,
    )
    .unwrap();
    let manifests = vec![make_manifest(
        "ns1",
        "v1",
        vec![
            (owned_group, vec![kept_file]),
            (orphan_group, vec![orphan_file]),
        ],
    )];

    // Verify with local_shard_id=1 — only shard 1's owned slot groups are expected.
    let result = verify_stores_on_startup(tmp.path(), &manifests, Some(1), Some(2)).await;
    assert_eq!(
        result.unwrap(),
        StartupVerification {
            files_valid: 1,
            orphans_removed: 1,
            orphan_bytes_removed: 24,
            ..Default::default()
        }
    );

    assert!(
        ns_dir.join(format!("{}.sst", kept_digest.hex())).exists(),
        "file in shard 1's owned group should be kept"
    );
    assert!(
        !ns_dir.join(format!("{}.sst", orphan_digest.hex())).exists(),
        "file in another shard's group should be removed as orphan"
    );
}

#[tokio::test]
async fn test_verify_stores_on_startup_staging_cleaned() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let ns_dir = store_root.join("ns1");
    std::fs::create_dir_all(&ns_dir).unwrap();

    // Create a staging leftover.
    let staging_dir = tmp.path().join("ns1").join("staging");
    std::fs::create_dir_all(&staging_dir).unwrap();
    std::fs::write(staging_dir.join("partial.sst"), b"incomplete").unwrap();

    let manifests = vec![make_manifest("ns1", "v1", vec![])];
    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert!(result.is_ok());
    assert!(!staging_dir.exists(), "staging should be cleaned");
}

#[tokio::test]
async fn test_verify_stores_on_startup_empty_manifests_skips() {
    let tmp = TempDir::new().unwrap();
    // Even with store dirs on disk, empty manifests = no verification.
    let store_root = tmp.path().join("store");
    let orphan_dir = store_root.join("ns1");
    std::fs::create_dir_all(&orphan_dir).unwrap();
    std::fs::write(orphan_dir.join("file.sst"), b"data").unwrap();

    // Note: verify_stores_on_startup is never called for empty manifests
    // (the caller guards this). Test the function itself with empty list.
    let result = verify_stores_on_startup(tmp.path(), &[], None, None).await;
    assert!(result.is_ok());
    // With empty manifests, all keyspace dirs are orphans and get deleted.
    assert!(!orphan_dir.exists());
}

/// A check that panics proves nothing about its file: the file is not counted as
/// valid, stays in the store, and does not stop the others from being checked.
/// Release builds abort on a panic and never get here.
#[tokio::test]
async fn test_a_file_whose_check_panics_is_counted_as_unverified() {
    let tmp = TempDir::new().unwrap();
    let file = |name: &str| {
        let path = tmp.path().join(name);
        std::fs::write(&path, b"x").unwrap();
        FileToVerify {
            path,
            checksum: make_digest(b""),
            expected_size: 1,
        }
    };
    let files = vec![file("panics"), file("corrupt"), file("valid")];
    let verify = |file: FileToVerify| {
        assert!(!file.path.ends_with("panics"), "boom");
        if file.path.ends_with("valid") {
            return FileVerificationOutcome::Valid;
        }
        FileVerificationOutcome::Corrupt {
            path: file.path,
            reason: "test".to_string(),
            size: 5,
        }
    };
    // Earlier counts are added to, not replaced.
    let mut found = StartupVerification {
        files_valid: 10,
        ..Default::default()
    };
    verify_file_contents(files, verify, &mut found)
        .await
        .unwrap();
    assert_eq!(
        found,
        StartupVerification {
            files_valid: 11,
            corrupt_removed: 1,
            corrupt_bytes_removed: 5,
            files_unverified: 1,
            ..Default::default()
        }
    );
    assert!(tmp.path().join("panics").exists());
    assert!(!tmp.path().join("corrupt").exists());
}

#[test]
fn test_compute_expected_files_single_shard() {
    let data = b"test file";
    let digest = make_digest(data);
    let file_info =
        FileInfo::with_digest("file:///test.sst", digest.clone(), data.len() as u64).unwrap();
    let manifest = make_manifest("ns1", "v1", vec![(0, vec![file_info])]);

    let expected = compute_expected_files(&manifest, None, None);
    assert_eq!(expected.len(), 1);
    assert_eq!(expected.get(&digest), Some(&(data.len() as u64)));
}

#[test]
fn test_compute_expected_files_filters_shard() {
    let data0 = b"group 0";
    let data1 = b"group 1";
    let digest0 = make_digest(data0);
    let digest1 = make_digest(data1);
    let file0 =
        FileInfo::with_digest("file:///g0.sst", digest0.clone(), data0.len() as u64).unwrap();
    let file1 =
        FileInfo::with_digest("file:///g1.sst", digest1.clone(), data1.len() as u64).unwrap();
    let manifest = make_manifest("ns1", "v1", vec![(0, vec![file0]), (1, vec![file1])]);

    // Filter to shard 1 — it owns exactly one of the two groups under the
    // canonical Maglev assignment. Pin to whichever that is.
    let (kept, dropped) = if crate::manifest::slot_group_assignments(2, 2)[0] == 1 {
        (&digest0, &digest1)
    } else {
        (&digest1, &digest0)
    };
    let expected = compute_expected_files(&manifest, Some(1), Some(2));
    assert_eq!(expected.len(), 1);
    assert!(expected.contains_key(kept));
    assert!(!expected.contains_key(dropped));
}

#[tokio::test]
async fn test_verify_stores_on_startup_multiple_keyspaces() {
    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");

    // Set up two keyspaces, each with a valid file and an orphan.
    let valid1 = b"ns1 valid file!!";
    let valid2 = b"ns2 valid file!!";
    let orphan1 = b"ns1 orphan file!";
    let orphan2 = b"ns2 orphan file!";
    let valid1_digest = make_digest(valid1);
    let valid2_digest = make_digest(valid2);
    let orphan1_digest = make_digest(orphan1);
    let orphan2_digest = make_digest(orphan2);

    let ns1_dir = store_root.join("ns1");
    let ns2_dir = store_root.join("ns2");
    std::fs::create_dir_all(&ns1_dir).unwrap();
    std::fs::create_dir_all(&ns2_dir).unwrap();

    std::fs::write(ns1_dir.join(format!("{}.sst", valid1_digest.hex())), valid1).unwrap();
    std::fs::write(
        ns1_dir.join(format!("{}.sst", orphan1_digest.hex())),
        orphan1,
    )
    .unwrap();
    std::fs::write(ns2_dir.join(format!("{}.sst", valid2_digest.hex())), valid2).unwrap();
    std::fs::write(
        ns2_dir.join(format!("{}.sst", orphan2_digest.hex())),
        orphan2,
    )
    .unwrap();

    let file1 = FileInfo::with_digest(
        "file:///ns1.sst",
        valid1_digest.clone(),
        valid1.len() as u64,
    )
    .unwrap();
    let file2 = FileInfo::with_digest(
        "file:///ns2.sst",
        valid2_digest.clone(),
        valid2.len() as u64,
    )
    .unwrap();

    let manifests = vec![
        make_manifest("ns1", "v1", vec![(0, vec![file1])]),
        make_manifest("ns2", "v1", vec![(0, vec![file2])]),
    ];

    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert_eq!(
        result.unwrap(),
        StartupVerification {
            files_valid: 2,
            orphans_removed: 2,
            orphan_bytes_removed: 32,
            ..Default::default()
        }
    );

    // Valid files kept.
    assert!(ns1_dir
        .join(format!("{}.sst", valid1_digest.hex()))
        .exists());
    assert!(ns2_dir
        .join(format!("{}.sst", valid2_digest.hex()))
        .exists());
    // Orphans removed.
    assert!(!ns1_dir
        .join(format!("{}.sst", orphan1_digest.hex()))
        .exists());
    assert!(!ns2_dir
        .join(format!("{}.sst", orphan2_digest.hex()))
        .exists());
}

#[tokio::test]
async fn test_verify_stores_on_startup_aborts_if_corrupt_file_undeletable() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let ns_dir = store_root.join("ns1");
    std::fs::create_dir_all(&ns_dir).unwrap();

    // Write a corrupt file (right name/size, wrong content).
    let real_data = b"the real content!";
    let fake_data = b"totally wrong!!!?";
    assert_eq!(real_data.len(), fake_data.len());
    let digest = make_digest(real_data);
    std::fs::write(ns_dir.join(format!("{}.sst", digest.hex())), fake_data).unwrap();

    let file_info =
        FileInfo::with_digest("file:///f.sst", digest.clone(), real_data.len() as u64).unwrap();
    let manifests = vec![make_manifest("ns1", "v1", vec![(0, vec![file_info])])];

    // Make the directory read-only so unlink fails.
    std::fs::set_permissions(&ns_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    assert!(
        result.is_err(),
        "should abort when corrupt file can't be deleted"
    );
    let err = result.unwrap_err().to_string();
    assert!(
        err.contains("corrupt store files"),
        "error should mention corrupt files: {err}"
    );

    // Restore permissions for cleanup.
    std::fs::set_permissions(&ns_dir, std::fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn test_summary_snapshot_is_sampled_from_live_state() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);

    // Before the first sample the snapshot is the zero-valued default, even
    // though stores may already exist — the snapshot is pulled on a cadence,
    // not pushed on mutation.
    let ready = coord.create_store("ready1".to_string()).unwrap();
    ready.mark_ready();
    let updating = coord.create_store("updating1".to_string()).unwrap();
    updating.mark_ready();
    updating.begin_update();
    assert_eq!(
        coord.summary_snapshot(),
        CoordinatorSummary::default(),
        "snapshot should be empty until the first sample"
    );

    // A sampling tick (driven by the stats loop in production) recomputes the
    // snapshot from the live store set.
    for (name, sizes) in [("ready1", &[1, 20][..]), ("updating1", &[300])] {
        let files: Vec<_> = sizes
            .iter()
            .map(|&size| {
                let digest = make_digest(&[size as u8]);
                FileInfo::with_digest("file:///f.sst", digest, size).unwrap()
            })
            .collect();
        let files: Vec<_> = files.iter().collect();
        coord.get_store(name).unwrap().set_current_files(&files);
    }
    coord.record_stats();
    let snap = coord.summary_snapshot();
    assert_eq!(snap.totals.keyspace_count, 2);
    assert_eq!(snap.totals.total_files, 3);
    assert_eq!(snap.totals.total_size_bytes, 321);
    assert_eq!(snap.state_counts.ready, 1);
    assert_eq!(snap.state_counts.updating, 1);

    // The published snapshot must equal a fresh recomputation via the exact,
    // iterating accessors that INFO no longer calls on the request path.
    assert_eq!(snap.totals, coord.keyspace_totals());
    assert_eq!(snap.state_counts, coord.state_counts());

    // Mutations after the sample are not reflected until the next sample...
    coord.remove_store("updating1");
    assert_eq!(
        coord.summary_snapshot().totals.keyspace_count,
        2,
        "snapshot is stale between samples by design"
    );
    // ...and the next sample picks them up and still matches a recomputation.
    coord.record_stats();
    let snap = coord.summary_snapshot();
    assert_eq!(snap.totals.keyspace_count, 1);
    assert_eq!(snap.state_counts.updating, 0);
    assert_eq!(snap.totals, coord.keyspace_totals());
    assert_eq!(snap.state_counts, coord.state_counts());
}

#[test]
fn failure_backoff_starts_at_base_and_doubles() {
    assert_eq!(failure_backoff(1), FAILURE_BACKOFF_BASE);
    assert_eq!(failure_backoff(2), FAILURE_BACKOFF_BASE * 2);
    assert_eq!(failure_backoff(3), FAILURE_BACKOFF_BASE * 4);
}

#[test]
fn failure_backoff_saturates_at_max() {
    // A count large enough to overflow a naive shift must still land on the ceiling.
    assert_eq!(failure_backoff(u32::MAX), FAILURE_BACKOFF_MAX);
    for count in [20u32, 64, 1_000, u32::MAX - 1] {
        assert_eq!(failure_backoff(count), FAILURE_BACKOFF_MAX);
    }
}

#[test]
fn failure_backoff_is_monotonic_and_bounded() {
    let mut previous = Duration::ZERO;
    for count in 1..40u32 {
        let backoff = failure_backoff(count);
        assert!(backoff >= previous, "backoff must not shrink at {count}");
        assert!(backoff >= FAILURE_BACKOFF_BASE);
        assert!(backoff <= FAILURE_BACKOFF_MAX);
        previous = backoff;
    }
}

#[test]
fn failure_backoff_handles_zero_defensively() {
    assert_eq!(failure_backoff(0), FAILURE_BACKOFF_BASE);
}

// ============================================================================
// Post-GC page-cache warm gating
// ============================================================================

/// A one-file version whose store path need not exist: `plan_warm` only maps
/// paths and sizes, it does not open anything.
fn warm_test_fileset() -> VersionedFileSet {
    let checksum = crate::manifest::Sha256Digest::from_hash(sha2::Sha256::digest(b"warm"));
    let fi = FileInfo::with_digest("file:///tmp/warm.sst", checksum, 4 * 1024 * 1024).unwrap();
    VersionedFileSet::single_group("v1".to_string(), vec![fi])
}

/// A GC outcome that freed a measurable hole, i.e. the case that should warm.
fn gc_with_hole(resident: u64) -> GcOutcome {
    GcOutcome {
        removed_files: 1,
        removed_bytes: resident,
        removed_resident_bytes: resident,
        resident_by_checksum: std::collections::HashMap::new(),
    }
}

#[test]
fn test_plan_warm_accepts_a_hot_keyspace_with_a_measured_hole() {
    let temp_dir = TempDir::new().unwrap();
    let mut coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();

    coord.cgroup_root = temp_dir.path().join("no-cgroup");
    let request = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .expect("a hot keyspace with a freed hole must warm");

    assert_eq!(request.keyspace, "ns1");
    assert_eq!(request.budget_bytes, 1024 * 1024);
    assert_eq!(request.files.len(), 1);
    assert_eq!(
        request.rate_bytes_per_sec,
        coord.config.warm_rate_bytes_per_sec.get()
    );
}

#[test]
fn test_plan_warm_budget_is_capped_to_the_new_version_size() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();

    // The outgoing version was far bigger than the incoming one; we must never
    // advise more than the new files actually contain.
    let request = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1 << 30))
        .expect("should still warm");

    assert_eq!(request.budget_bytes, 4 * 1024 * 1024);
}

#[test]
fn test_plan_warm_spends_half_the_free_cgroup_memory() {
    let temp_dir = TempDir::new().unwrap();
    let mut coord = Coordinator::new(create_test_config(&temp_dir));
    coord.cgroup_root = temp_dir.path().join("cgroup");
    std::fs::create_dir(&coord.cgroup_root).unwrap();
    std::fs::write(coord.cgroup_root.join("memory.max"), "5000000").unwrap();
    std::fs::write(coord.cgroup_root.join("memory.current"), "1000000").unwrap();
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();
    let request = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024))
        .unwrap();
    assert_eq!(request.budget_bytes, 2_000_000);

    let production = Coordinator::new(StorageConfig::default());
    assert_eq!(
        production.cgroup_root,
        std::path::Path::new("/sys/fs/cgroup")
    );
}

#[test]
fn test_plan_warm_skips_when_disabled() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.warm_after_gc = false;
    let coord = Coordinator::new(config);
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();

    assert!(coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .is_none());
}

#[test]
fn test_plan_warm_skips_direct_io_keyspaces() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    // With O_DIRECT the serving path bypasses the page cache, so warming it
    // would be pure waste.
    config.direct_io = true;
    let coord = Coordinator::new(config);
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();

    assert!(coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .is_none());
}

#[test]
fn test_plan_warm_skips_a_keyspace_that_is_not_actively_queried() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    // Never queried at all.
    coord.create_store("ns1".to_string()).unwrap();

    assert!(coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .is_none());
}

#[test]
fn test_plan_warm_skips_a_keyspace_queried_outside_the_window() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    let warms = |offset| {
        store.set_last_queried_offset(offset);
        coord
            .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
            .is_some()
    };
    // DEFAULT_QUERY_ACTIVITY_WINDOW is 5 minutes; leave room for a slow test.
    assert!(warms(-280));
    assert!(!warms(-301));
}

#[test]
fn test_plan_warm_skips_when_gc_freed_no_measurable_residency() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();

    // Files were deleted but none of their pages were cached (or cachestat is
    // unavailable): there is no hole to refill, so warming would only add
    // pressure.
    let gc = GcOutcome {
        removed_files: 3,
        removed_bytes: 900 * 1024 * 1024,
        removed_resident_bytes: 0,
        resident_by_checksum: std::collections::HashMap::new(),
    };
    assert!(coord.plan_warm("ns1", &warm_test_fileset(), &gc).is_none());
}

#[test]
fn test_plan_warm_skips_an_unknown_keyspace() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));

    assert!(coord
        .plan_warm(
            "never_created",
            &warm_test_fileset(),
            &gc_with_hole(1 << 20)
        )
        .is_none());
}

/// Take the only warm permit, so every pass spawned from now on stays queued
/// until something aborts it.
fn hold_warm_gate(coord: &Coordinator) -> tokio::sync::OwnedSemaphorePermit {
    let permit = Arc::clone(&coord.warm_gate).try_acquire_owned().unwrap();
    assert_eq!(
        coord.warm_gate.available_permits(),
        0,
        "only one warm pass may run at a time"
    );
    permit
}

fn warm_abort_handle(coord: &Coordinator, keyspace: &str) -> tokio::task::AbortHandle {
    coord.warm_tasks.lock().unwrap()[keyspace].abort_handle()
}

async fn assert_finishes(task: &tokio::task::AbortHandle) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !task.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the warm pass must be aborted, not left queued");
}

#[tokio::test]
async fn test_spawn_warm_supersedes_the_previous_pass_for_a_keyspace() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();
    let _gate = hold_warm_gate(&coord);

    let first = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .unwrap();
    coord.spawn_warm(first);
    let first = warm_abort_handle(&coord, "ns1");
    let second = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024 * 1024))
        .unwrap();
    coord.spawn_warm(second);

    // Exactly one live pass per keyspace: the second replaced (and aborted) the
    // first rather than running alongside it.
    assert_eq!(coord.warm_tasks.lock().unwrap().len(), 1);
    assert_finishes(&first).await;
    let second = warm_abort_handle(&coord, "ns1");
    assert!(!second.is_finished(), "the newer pass must survive");

    coord.cancel_warm("ns1");
    assert!(coord.warm_tasks.lock().unwrap().is_empty());
    assert_finishes(&second).await;
}

#[tokio::test]
async fn test_cancel_all_warms_aborts_every_pass() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let _gate = hold_warm_gate(&coord);
    for ns in ["ns1", "ns2"] {
        let store = coord.create_store(ns.to_string()).unwrap();
        store.mark_queried();
        store.flush_query_flag();
        let request = coord
            .plan_warm(ns, &warm_test_fileset(), &gc_with_hole(1024 * 1024))
            .unwrap();
        coord.spawn_warm(request);
    }
    assert_eq!(coord.warm_tasks.lock().unwrap().len(), 2);
    let passes = ["ns1", "ns2"].map(|ns| warm_abort_handle(&coord, ns));

    coord.cancel_all_warms();
    assert!(coord.warm_tasks.lock().unwrap().is_empty());
    for pass in &passes {
        assert_finishes(pass).await;
    }
}

/// The warm hook is wired into `execute_plan` after cleanup, not just reachable
/// in isolation. Drives a real `Update` through the plan with no registered
/// workers (fan-out short-circuits) and asserts a pass was registered for the
/// keyspace.
#[tokio::test]
async fn test_execute_plan_spawns_a_warm_pass_after_gc() {
    let temp_dir = TempDir::new().unwrap();
    let source = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));

    // Real SST so the update actually succeeds and publishes.
    let (fi, _data) = crate::tests::update_flow::generate_sst_file(source.path(), 7, 20, "warm_v1");
    let files = VersionedFileSet::single_group("v1".to_string(), vec![fi]);

    let store = coord.create_store("ns_warm".to_string()).unwrap();
    store
        .update(&files, crate::keyspace_store::DownloadMode::Startup)
        .await
        .unwrap();
    // Mark hot so the gate admits it, and leave a measurable hole behind.
    store.mark_queried();
    store.flush_query_flag();
    store.assume_resident_for_gc();

    // A second version: its update GCs v1's file, which is what opens the hole.
    let (fi2, _data2) =
        crate::tests::update_flow::generate_sst_file(source.path(), 8, 20, "warm_v2");
    let files2 = VersionedFileSet::single_group("v2".to_string(), vec![fi2]);
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Update {
        keyspace: "ns_warm".to_string(),
        files: files2,
    });

    let outcome = coord.execute_plan(&plan, Phase::SteadyState).await;
    assert!(!outcome.had_failed_action, "update should succeed");
    assert!(!outcome.fan_out_failed);

    let spawned: Vec<_> = coord.warm_tasks.lock().unwrap().keys().cloned().collect();
    assert_eq!(spawned, ["ns_warm"]);
    coord.cancel_all_warms();
}

#[test]
fn test_warm_budget_is_the_hole_or_half_the_headroom_within_the_version() {
    let budget = Coordinator::warm_budget;
    // At the memory limit, or without one, refill exactly what GC released.
    assert_eq!(budget(600, Some(0), 1000), 600);
    assert_eq!(budget(600, None, 1000), 600);
    // Headroom can only raise the budget, and only by half of it.
    assert_eq!(budget(600, Some(1000), 1000), 600);
    assert_eq!(budget(600, Some(1400), 1000), 700);
    // There is nothing to warm beyond the version's own bytes.
    assert_eq!(budget(600, Some(9000), 1000), 1000);
    assert_eq!(budget(5000, None, 1000), 1000);
}

/// Replacing a pass counts as superseding it only if it was still running.
#[test]
fn test_only_an_unfinished_warm_pass_is_superseded() {
    for (running, superseded) in [(false, 0), (true, 1)] {
        let counters = counters_after(async {
            let temp_dir = TempDir::new().unwrap();
            let coord = Coordinator::new(create_test_config(&temp_dir));
            let store = coord.create_store("ns1".to_string()).unwrap();
            store.mark_queried();
            store.flush_query_flag();
            let request = || {
                coord
                    .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024))
                    .unwrap()
            };
            // The file does not exist, so a pass that gets the gate ends by
            // itself; one that does not keeps waiting.
            let gate = running.then(|| hold_warm_gate(&coord));
            coord.spawn_warm(request());
            let first = warm_abort_handle(&coord, "ns1");
            if !running {
                assert_finishes(&first).await;
            }
            coord.spawn_warm(request());
            assert_finishes(&first).await;
            drop(gate);
            assert_finishes(&warm_abort_handle(&coord, "ns1")).await;
        });
        let name = "keyspace.warm.skipped_total{keyspace=ns1,reason=superseded}";
        let counted = counters.iter().find(|(counter, _)| counter == name);
        assert_eq!(counted.map_or(0, |(_, count)| *count), superseded);
    }
}

/// Every reason not to warm is counted under its own label.
#[test]
fn test_plan_warm_counts_why_it_skipped() {
    let skipped = |config: fn(&mut StorageConfig), queried: bool, files: &VersionedFileSet, gc| {
        counters_after(async move {
            let temp_dir = TempDir::new().unwrap();
            let mut storage = create_test_config(&temp_dir);
            config(&mut storage);
            let coord = Coordinator::new(storage);
            let store = coord.create_store("ns1".to_string()).unwrap();
            if queried {
                store.mark_queried();
                store.flush_query_flag();
            }
            assert!(coord.plan_warm("ns1", files, &gc).is_none());
        })
    };
    let once = |reason: &str| {
        let name = format!("keyspace.warm.skipped_total{{keyspace=ns1,reason={reason}}}");
        [(name, 1)]
    };
    let files = warm_test_fileset();
    let hole = gc_with_hole(1024);
    let off = |config: &mut StorageConfig| config.warm_after_gc = false;
    let direct = |config: &mut StorageConfig| config.direct_io = true;
    assert_eq!(skipped(off, true, &files, hole.clone()), once("disabled"));
    assert_eq!(
        skipped(direct, true, &files, hole.clone()),
        once("direct_io")
    );
    assert_eq!(
        skipped(|_| (), false, &files, hole.clone()),
        once("not_queried")
    );
    // A version without files leaves nothing to spend the budget on.
    let empty = VersionedFileSet::new("v2".to_string());
    assert_eq!(skipped(|_| (), true, &empty, hole), once("no_budget"));

    let measurable = brr_sstfile::pagecache::cachestat_available();
    assert_eq!(
        skipped(|_| (), true, &files, gc_with_hole(0)),
        once(no_hole_reason(measurable).as_str())
    );
    assert_eq!(no_hole_reason(true).as_str(), "no_budget");
    assert_eq!(no_hole_reason(false).as_str(), "cachestat_unavailable");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn test_startup_fails_when_the_store_root_listing_breaks_off() {
    let tmp = TempDir::new().unwrap();
    let broken = crate::tests::broken_dir::BrokenDir::new();
    std::os::unix::fs::symlink(broken.path(), tmp.path().join("store")).unwrap();
    let err = verify_stores_on_startup(tmp.path(), &[], None, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Cannot read store directory"),
        "{err}"
    );
}

/// A symlink to itself cannot be examined; one to nowhere is not a directory.
#[tokio::test]
async fn test_startup_fails_when_a_listed_keyspace_directory_cannot_be_examined() {
    let tmp = TempDir::new().unwrap();
    let root = tmp.path().join("store");
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("file"), b"").unwrap();
    std::os::unix::fs::symlink(root.join("missing"), root.join("dangling")).unwrap();
    verify_stores_on_startup(tmp.path(), &[], None, None)
        .await
        .unwrap();

    let looped = root.join("ks");
    std::os::unix::fs::symlink(&looped, &looped).unwrap();
    // A keyspace that is not in the manifest is not about to be served.
    let other = [make_manifest("other", "v1", vec![])];
    verify_stores_on_startup(tmp.path(), &other, None, None)
        .await
        .unwrap();

    let listed = [make_manifest("ks", "v1", vec![])];
    let err = verify_stores_on_startup(tmp.path(), &listed, None, None)
        .await
        .unwrap_err();
    let expected = format!("Cannot examine {}", looped.display());
    assert!(err.to_string().contains(&expected), "{err}");
}

// ========================================================================
// Failure counters
// ========================================================================

/// The initial fetch and each poll count their own failure, and a fetch that
/// succeeds counts none.
#[test]
fn test_every_failed_manifest_fetch_is_counted() {
    // Polls are due every 10 s. Only the initial fetch falls into the first
    // outage; one poll and two polls also fall into the others.
    for (outage_secs, failures) in [(5, 1), (15, 2), (25, 3)] {
        let counters = counters_after(async {
            let temp_dir = TempDir::new().unwrap();
            let mut config = create_test_config(&temp_dir);
            config.poll_interval_secs = 10;
            let manifests = std::path::PathBuf::from(&config.manifest_path);
            std::fs::remove_dir(&manifests).unwrap();
            let coord = Arc::new(Coordinator::new(config));
            coord.start().await.unwrap();
            tokio::time::sleep(Duration::from_secs(outage_secs)).await;
            // The next poll succeeds.
            std::fs::create_dir(&manifests).unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
            assert!(
                coord
                    .latest_successful_fetch_generation
                    .load(std::sync::atomic::Ordering::Relaxed)
                    > 0
            );
            coord.stop_async().await;
        });
        let series = "coordinator.manifest_fetch_failures_total{reason=filesystem}";
        assert_eq!(
            counters,
            [(series.to_string(), failures)],
            "outage of {outage_secs} s"
        );
    }
}

/// Refresh `workers` workers, which `behave` controls, and return whether the
/// refresh succeeded and the counters.
fn refresh_outcome<F: std::future::Future<Output = ()>>(
    workers: usize,
    behave: impl FnOnce(Vec<KeyspaceAccessRegistration>) -> F,
) -> (bool, Vec<(String, u64)>) {
    let mut succeeded = false;
    let counters = counters_after(async {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        coord.set_expected_access_workers(workers);
        let mut regs = Vec::new();
        for worker in 0..workers {
            let mut reg = coord.register_access_worker(worker);
            let (ready_tx, _) = ack_channel();
            std::mem::replace(&mut reg.ready_tx, ready_tx)
                .send(Ok(()))
                .unwrap();
            regs.push(reg);
        }
        coord.await_access_workers_ready().await.unwrap();
        let (result, ()) = tokio::join!(coord.fan_out_refresh(), behave(regs));
        succeeded = result.is_ok();
    });
    (succeeded, counters)
}

async fn next_refresh(reg: &mut KeyspaceAccessRegistration) -> AckSender<Result<(), EngineError>> {
    match reg.cmd_rx.recv().await {
        Some(KeyspaceAccessCommand::Refresh { done, .. }) => done,
        _ => panic!("expected a refresh"),
    }
}

#[test]
fn test_a_failed_worker_refresh_is_counted_by_reason() {
    let failure = |reason: &str| {
        let name = format!("coordinator.worker_refresh_failures_total{{reason={reason}}}");
        (false, vec![(name, 1)])
    };
    let succeeded = refresh_outcome(1, |mut regs| async move {
        next_refresh(&mut regs[0]).await.send(Ok(())).unwrap();
    });
    assert_eq!(succeeded, (true, vec![]));

    let failed = refresh_outcome(1, |mut regs| async move {
        let error = EngineError::Engine("injected".into());
        next_refresh(&mut regs[0]).await.send(Err(error)).unwrap();
    });
    assert_eq!(failed, failure("failed"));

    let died = refresh_outcome(1, |mut regs| async move {
        drop(next_refresh(&mut regs[0]).await);
    });
    assert_eq!(died, failure("died"));

    let timed_out = refresh_outcome(1, |mut regs| async move {
        let _unanswered = next_refresh(&mut regs[0]).await;
        tokio::time::sleep(ACCESS_REFRESH_TIMEOUT * 2).await;
    });
    assert_eq!(timed_out, failure("timed_out"));

    // Several failed workers are one failed refresh.
    let two_failed = refresh_outcome(3, |mut regs| async move {
        next_refresh(&mut regs[0]).await.send(Ok(())).unwrap();
        drop(next_refresh(&mut regs[1]).await);
        let error = EngineError::Engine("injected".into());
        next_refresh(&mut regs[2]).await.send(Err(error)).unwrap();
    });
    assert_eq!(two_failed, failure("died"));
}

#[test]
fn test_a_refresh_that_cannot_be_sent_is_counted_by_reason() {
    for (worker_gone, reason) in [(true, "channel_closed"), (false, "channel_full")] {
        let counters = counters_after(async {
            let temp_dir = TempDir::new().unwrap();
            let coord = Coordinator::new(create_test_config(&temp_dir));
            coord.set_expected_access_workers(1);
            let KeyspaceAccessRegistration {
                ready_tx, cmd_rx, ..
            } = coord.register_access_worker(0);
            ready_tx.send(Ok(())).unwrap();
            coord.await_access_workers_ready().await.unwrap();
            let _cmd_rx = if worker_gone {
                drop(cmd_rx);
                None
            } else {
                let (done, _) = ack_channel();
                let workers = coord.access_workers.read().unwrap();
                let update = coord.access_update_for_worker(workers[0].worker_slot);
                let taken = KeyspaceAccessCommand::Refresh { update, done };
                assert!(workers[0].cmd_tx.try_send(taken).is_ok());
                Some(cmd_rx)
            };
            coord.fan_out_refresh().await.unwrap_err();
        });
        let name = format!("coordinator.worker_refresh_failures_total{{reason={reason}}}");
        assert_eq!(counters, [(name, 1)]);
    }
}

#[test]
fn test_every_cleanup_retry_is_counted() {
    use std::os::unix::fs::PermissionsExt;
    let counters = counters_after(async {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        let root = temp_dir.path().join("store");
        let remove = |keyspace: &str| {
            std::fs::create_dir_all(root.join(keyspace)).unwrap();
            KeyspaceAction::Remove {
                keyspace: keyspace.to_string(),
            }
        };
        coord.cleanup_after_action(&remove("easy")).await;

        let stuck = remove("stuck");
        let writable = |mode| {
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        writable(0o555);
        // Attempts at 0, 50 and 100 ms fail; the one at 150 ms succeeds.
        tokio::join!(coord.cleanup_after_action(&stuck), async {
            tokio::time::sleep(Duration::from_millis(125)).await;
            writable(0o755);
        });
        assert!(!root.join("stuck").exists());
    });
    let retries = "keyspace.cleanup_retries_total{keyspace=stuck}";
    assert_eq!(counters, [(retries.to_string(), 3)]);
}

// ========================================================================
// Construction
// ========================================================================

#[test]
fn test_shared_s3_client_is_created_only_from_a_usable_s3_path() {
    let coordinator = |manifest_path: &str| {
        Coordinator::new(StorageConfig {
            manifest_path: manifest_path.to_string(),
            ..StorageConfig::default()
        })
    };
    assert!(coordinator("s3://bucket/manifests").object_store.is_some());
    assert!(coordinator("/manifests").object_store.is_none());

    assert!(coordinator("s3://[").object_store.is_none());
}

#[test]
fn test_shared_budgets_follow_the_config() {
    let budgets = |ranges: usize, verifies: usize| {
        let coord = Coordinator::new(StorageConfig {
            download_global_range_concurrency: ranges,
            download_verify_concurrency: verifies,
            ..StorageConfig::default()
        });
        (
            coord.download_range_budget.available_permits(),
            coord.download_verify_budget.available_permits(),
        )
    };
    let cores = crate::cpu::effective_cpu_cores().max(1);
    // One more than the core count, so it cannot be the automatic value.
    assert_eq!(budgets(7, cores + 1), (7, cores + 1));
    // Zero would block every download forever.
    assert_eq!(budgets(0, 0), (1, cores));
}

#[test]
fn test_config_returns_the_given_config() {
    let temp_dir = TempDir::new().unwrap();
    let config = create_test_config(&temp_dir);
    let coord = Coordinator::new(config);
    assert_eq!(coord.config().data_dir, temp_dir.path());
}

// ========================================================================
// Listings
// ========================================================================

fn listing_of(names: &[&str]) -> ManifestSet {
    ManifestSet {
        manifests: names
            .iter()
            .map(|name| make_manifest(name, "v1", vec![]))
            .collect(),
        ..ManifestSet::default()
    }
}

/// A listing as the poller publishes it: `names` parse, `invalid` do not.
fn accepted(coord: &Coordinator, names: &[&str], invalid: &[&str]) -> ManifestSnapshot {
    let mut set = listing_of(names);
    for keyspace in invalid {
        set.invalid.push(InvalidManifest {
            keyspace: keyspace.to_string(),
            reason: "bad json".to_string(),
        });
    }
    let generation = coord.allocate_fetch_generation();
    let now = std::time::Instant::now();
    coord.accept_listing(&HashMap::new(), set, generation, now)
}

/// The longer of the two graces, twice.
#[test]
fn test_listing_history_outlives_both_removal_graces() {
    let window = |single: u64, bulk: u64| {
        let config = ReconcilerConfig {
            removal_grace: Duration::from_secs(single),
            removal_bulk_grace: Duration::from_secs(bulk),
            ..ReconcilerConfig::default()
        };
        Coordinator::with_reconciler_config(StorageConfig::default(), config)
            .listing_history_window()
            .as_secs()
    };
    assert_eq!(window(10, 7), 20);
    assert_eq!(window(7, 10), 20);
}

#[test]
fn test_accepting_a_listing_records_it_and_remembers_stored_keyspaces() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    coord.create_store("stored".to_string()).unwrap();
    let long_ago = std::time::Instant::now();
    let listed_at = long_ago + coord.listing_history_window() + Duration::from_secs(1);
    let previous = HashMap::from([
        ("stored".to_string(), long_ago),
        ("gone".to_string(), long_ago),
    ]);

    let generation = coord.allocate_fetch_generation();
    assert!(!coord.fetch_is_current(generation));
    let mut set = listing_of(&["new"]);
    set.invalid.push(InvalidManifest {
        keyspace: "bad".to_string(),
        reason: "bad json".to_string(),
    });
    let snapshot = coord.accept_listing(&previous, set, generation, listed_at);

    assert!(coord.fetch_is_current(generation));
    assert_eq!(snapshot.fetch_generation, generation);
    assert_eq!(snapshot.listed_at, Some(listed_at));
    assert_eq!(snapshot.manifests[0].keyspace, "new");
    assert_eq!(snapshot.invalid[0].keyspace, "bad");
    assert_eq!(
        *snapshot.last_listed,
        HashMap::from([
            ("stored".to_string(), long_ago),
            ("new".to_string(), listed_at),
            ("bad".to_string(), listed_at),
        ])
    );
    assert_eq!(coord.listed_manifests.lock().unwrap().len(), 2);
}

// ========================================================================
// Start and stop
// ========================================================================

/// A stop that arrives while start is still fetching manifests wins.
#[tokio::test]
async fn test_stop_during_start_leaves_nothing_running() {
    let temp_dir = TempDir::new().unwrap();
    // This store is never ready at once, so the first poll ends in the fetch.
    let mut coord = Coordinator::new(create_test_config(&temp_dir))
        .with_object_store(Arc::new(ListOnlyStore::default()));
    coord.config.manifest_path = "s3://bucket/manifests/".to_string();
    let coord = Arc::new(coord);
    {
        let mut start = std::pin::pin!(coord.start());
        assert!(futures::poll!(&mut start).is_pending());
        coord.stop();
        start.await.unwrap();
    }

    // Each background task holds a reference to the coordinator.
    tokio::time::timeout(Duration::from_secs(5), async {
        while Arc::strong_count(&coord) > 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every background task must end");
    let err = coord.start().await.unwrap_err();
    assert!(err.to_string().contains("cannot be restarted"), "{err}");
}

/// Put `tasks` in place of the background tasks of a started coordinator.
fn run_tasks(
    coord: &Coordinator,
    tasks: Vec<tokio::task::JoinHandle<()>>,
) -> watch::Receiver<bool> {
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    *coord.lifecycle.lock().unwrap() = CoordinatorLifecycle::Running { shutdown_tx, tasks };
    shutdown_rx
}

#[tokio::test(start_paused = true)]
async fn test_stop_async_aborts_only_tasks_that_do_not_stop() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let hung = tokio::spawn(std::future::pending());
    let hung_state = hung.abort_handle();
    let panicked = tokio::spawn(async { panic!("boom") });
    let cancelled = tokio::spawn(std::future::pending());
    cancelled.abort();
    let shutdown_rx = run_tasks(&coord, vec![panicked, cancelled, hung]);

    let started = tokio::time::Instant::now();
    coord.stop_async().await;
    assert!(*shutdown_rx.borrow(), "tasks must be told to stop first");
    assert!(hung_state.is_finished());
    assert_eq!(started.elapsed(), Duration::from_secs(5));

    // Nothing is left to stop.
    coord.stop_async().await;
}

#[tokio::test(start_paused = true)]
async fn test_stop_async_gives_warm_passes_two_seconds() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store = coord.create_store("ns1".to_string()).unwrap();
    store.mark_queried();
    store.flush_query_flag();
    // The pass waits for the gate, where it does not see the shutdown.
    let _gate = hold_warm_gate(&coord);
    let request = coord
        .plan_warm("ns1", &warm_test_fileset(), &gc_with_hole(1024))
        .unwrap();
    coord.spawn_warm(request);
    let pass = warm_abort_handle(&coord, "ns1");
    run_tasks(&coord, vec![]);

    let started = tokio::time::Instant::now();
    coord.stop_async().await;
    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert_finishes(&pass).await;
}

#[tokio::test(start_paused = true)]
async fn test_stop_async_does_not_wait_out_the_grace_of_a_finished_pass() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let pass = tokio::spawn(async { warm::WarmSummary::default() });
    coord
        .warm_tasks
        .lock()
        .unwrap()
        .insert("ns1".to_string(), pass);
    run_tasks(&coord, vec![]);
    let started = tokio::time::Instant::now();
    coord.stop_async().await;
    assert_eq!(started.elapsed(), Duration::ZERO);
}

// ========================================================================
// Access workers
// ========================================================================

#[tokio::test(start_paused = true)]
async fn test_worker_readiness_waits_for_every_registration() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    // Nothing expected, nothing to wait for.
    coord.await_access_workers_ready().await.unwrap();

    coord.set_expected_access_workers(2);
    let mut ready = std::pin::pin!(coord.await_access_workers_ready());
    assert!(futures::poll!(&mut ready).is_pending());
    let first = coord.register_access_worker(10);
    first.ready_tx.send(Ok(())).unwrap();
    assert!(futures::poll!(&mut ready).is_pending());
    assert!(coord.access_workers.read().unwrap().is_empty());
    let second = coord.register_access_worker(11);
    second.ready_tx.send(Ok(())).unwrap();
    ready.await.unwrap();

    let workers = coord.access_workers.read().unwrap();
    let ids: Vec<_> = workers.iter().map(|w| w.worker_id).collect();
    assert_eq!(ids, [10, 11]);
}

/// Registering and opening the first handles share one 60-second limit.
#[tokio::test(start_paused = true)]
async fn test_worker_readiness_failures() {
    let expect = |expected: usize| {
        let temp_dir = TempDir::new().unwrap();
        let coord = Coordinator::new(create_test_config(&temp_dir));
        coord.set_expected_access_workers(expected);
        coord
    };
    let limit = Duration::from_secs(60);

    let coord = expect(2);
    let _only = coord.register_access_worker(0);
    let started = tokio::time::Instant::now();
    let err = coord.await_access_workers_ready().await.unwrap_err();
    assert_eq!(started.elapsed(), limit);
    let expected = "expected 2 data-plane access workers but only 1 registered within 60s";
    assert!(err.to_string().contains(expected), "{err}");

    let coord = expect(1);
    let _silent = coord.register_access_worker(7);
    let started = tokio::time::Instant::now();
    let err = coord.await_access_workers_ready().await.unwrap_err();
    assert_eq!(started.elapsed(), limit);
    let expected = "data-plane worker 7 timed out during initial handle opening";
    assert!(err.to_string().contains(expected), "{err}");

    let coord = expect(1);
    let started = tokio::time::Instant::now();
    // The join keeps the late registration alive, so the worker is silent,
    // not gone.
    let (ready, _silent) = tokio::join!(coord.await_access_workers_ready(), async {
        tokio::time::sleep(Duration::from_secs(40)).await;
        coord.register_access_worker(7)
    });
    assert_eq!(started.elapsed(), limit);
    let err = ready.unwrap_err();
    assert!(err.to_string().contains(expected), "{err}");

    let coord = expect(1);
    drop(coord.register_access_worker(7));
    let started = tokio::time::Instant::now();
    let err = coord.await_access_workers_ready().await.unwrap_err();
    assert_eq!(started.elapsed(), Duration::ZERO);
    let expected = "data-plane worker 7 died during registration";
    assert!(err.to_string().contains(expected), "{err}");
}

/// A worker that never takes its command fails the refresh after the timeout,
/// and the next one at once because its channel is still full.
#[tokio::test(start_paused = true)]
async fn test_stuck_worker_times_out_and_then_has_a_full_channel() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    coord.set_expected_access_workers(1);
    let reg = coord.register_access_worker(4);
    reg.ready_tx.send(Ok(())).unwrap();
    coord.await_access_workers_ready().await.unwrap();

    let started = tokio::time::Instant::now();
    let err = coord.fan_out_refresh().await.unwrap_err();
    assert_eq!(started.elapsed(), ACCESS_REFRESH_TIMEOUT);
    let expected = "data-plane worker 4 timed out during refresh after 120s";
    assert!(err.to_string().contains(expected), "{err}");

    let started = tokio::time::Instant::now();
    let err = coord.fan_out_refresh().await.unwrap_err();
    assert_eq!(started.elapsed(), Duration::ZERO);
    let expected = "data-plane worker 4 unresponsive (SPSC channel full)";
    assert!(err.to_string().contains(expected), "{err}");
}

// ========================================================================
// Actions and cleanup
// ========================================================================

#[tokio::test]
async fn test_an_update_of_a_missing_store_adds_it() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let update = KeyspaceAction::Update {
        keyspace: "ns1".to_string(),
        files: VersionedFileSet::new("v1".to_string()),
    };
    let outcome = coord
        .execute_plan(&plan_of(vec![update]), Phase::Startup)
        .await;
    assert!(!outcome.had_failed_action);
    let store = coord.get_store("ns1").unwrap();
    assert_eq!(store.current_version().as_deref(), Some("v1"));
}

#[tokio::test]
async fn test_an_add_without_a_free_identifier_fails() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    coord.next_keyspace_identifier.store(
        u32::from(u16::MAX) + 1,
        std::sync::atomic::Ordering::Relaxed,
    );
    let result = coord
        .execute_single_action(&add_action("ns1", "v1"), 1)
        .await;
    let exhausted = CoordinatorError::KeyspaceIdentifierExhausted {
        max_identifiers: u16::MAX,
    };
    assert_eq!(result.error, Some(exhausted.to_string()));
    assert!(!coord.contains_keyspace("ns1"));

    // The last identifier is usable.
    coord
        .next_keyspace_identifier
        .store(u32::from(u16::MAX), std::sync::atomic::Ordering::Relaxed);
    coord.create_store("last".to_string()).unwrap();
    assert!(coord.create_store("one too many".to_string()).is_err());
}

/// The store can be gone by the time its update is cleaned up.
#[tokio::test]
async fn test_cleanup_without_a_store_has_nothing_to_collect() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let files = VersionedFileSet::new("v1".to_string());
    let update = |keyspace: &str| KeyspaceAction::Update {
        keyspace: keyspace.to_string(),
        files: files.clone(),
    };
    assert_eq!(coord.cleanup_after_action(&update("gone")).await, None);
    coord.create_store("present".to_string()).unwrap();
    assert_eq!(
        coord.cleanup_after_action(&update("present")).await,
        Some(GcOutcome::default())
    );

    let store_dir = temp_dir.path().join("store/present");
    std::fs::create_dir_all(&store_dir).unwrap();
    let orphan = format!("{}.sst", make_digest(b"orphan").hex());
    std::fs::write(store_dir.join(orphan), b"orphan").unwrap();
    let outcome = coord.cleanup_after_action(&update("present")).await;
    let outcome = outcome.unwrap();
    assert_eq!((outcome.removed_files, outcome.removed_bytes), (1, 6));
}

#[test]
fn test_keyspace_cleanup_tries_both_directories_and_reports_failure() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let store_dir = temp_dir.path().join("store/ks");
    let staging_dir = temp_dir.path().join("ks");
    let fill = |dir: &std::path::Path| {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("f"), b"data").unwrap();
    };
    // A file in place of a directory cannot be removed as one.
    let block = |dir: &std::path::Path| {
        std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
        std::fs::write(dir, b"file").unwrap();
    };

    coord.cleanup_keyspace_dir("ks").unwrap();

    block(&store_dir);
    fill(&staging_dir);
    assert!(coord.cleanup_keyspace_dir("ks").is_err());
    assert!(store_dir.exists() && !staging_dir.exists());

    std::fs::remove_file(&store_dir).unwrap();
    fill(&store_dir);
    block(&staging_dir);
    assert!(coord.cleanup_keyspace_dir("ks").is_err());
    assert!(!store_dir.exists() && staging_dir.exists());
}

// ========================================================================
// Status
// ========================================================================

#[tokio::test]
async fn test_stores_loaded_without_reconciliation_open_the_startup_gate() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    assert!(!coord.initial_reconcile_complete());
    let mut waiting = std::pin::pin!(coord.wait_for_initial_reconcile());
    assert!(futures::poll!(&mut waiting).is_pending());
    coord.mark_initial_reconcile_complete_for_loaded_stores();
    assert!(coord.initial_reconcile_complete());
    assert!(futures::poll!(&mut waiting).is_ready());
}

#[test]
fn test_overall_status_reports_the_worst_state() {
    let status = |initializing, ready, updating, degraded, error| {
        OverallStatus::from_counts(&StateCountSummary {
            initializing,
            ready,
            updating,
            degraded,
            error,
        })
        .to_string()
    };
    let counts = StateCountSummary {
        degraded: 3,
        error: 2,
        ..StateCountSummary::default()
    };
    assert_eq!(counts.unhealthy(), 5);
    assert_eq!(status(0, 0, 0, 0, 0), "empty");
    assert_eq!(status(1, 1, 1, 1, 1), "error");
    assert_eq!(status(1, 1, 1, 1, 0), "degraded");
    assert_eq!(status(1, 1, 1, 0, 0), "updating");
    assert_eq!(status(1, 0, 1, 0, 0), "updating");
    assert_eq!(status(1, 1, 0, 0, 0), "ready");
    assert_eq!(status(0, 1, 0, 0, 0), "ready");
    assert_eq!(status(1, 0, 0, 0, 0), "initializing");
}

#[test]
fn test_format_timestamp() {
    assert_eq!(format_timestamp(0), "1970-01-01T00:00:00Z");
    assert_eq!(format_timestamp(1_700_000_000), "2023-11-14T22:13:20Z");
}

/// The JSON served by `/status` and `BRR STATUS`. Fields that do not apply are
/// left out.
#[test]
fn test_status_json() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let create = |name: &str| coord.create_store(name.to_string()).unwrap();
    create("initializing");
    let ready = create("ready");
    ready.mark_ready();
    ready.begin_update();
    ready.complete_update();
    let updating = create("updating");
    updating.mark_ready();
    updating.begin_update();
    updating.advance_phase(UpdatePhase::Ingesting);
    let degraded = create("degraded");
    degraded.mark_ready();
    degraded.begin_update();
    degraded.fail_update(1, "no space", Some("v2"));
    create("error").set_error(Some("broken"));

    // The clock may tick between the updates, so ask each store.
    let updated = |name: &str| {
        let state = coord.get_store(name).unwrap().update_state();
        format_timestamp(state.last_update_success.unwrap())
    };
    let failed = |name: &str| {
        let state = coord.get_store(name).unwrap().update_state();
        format_timestamp(state.last_error_ts.unwrap())
    };
    let mut status = serde_json::to_value(coord.status()).unwrap();
    // The stores are in a hash map.
    status["keyspaces"]
        .as_array_mut()
        .unwrap()
        .sort_by_key(|entry| entry["name"].as_str().unwrap().to_string());
    assert_eq!(
        status,
        serde_json::json!({
            "status": "error",
            "keyspace_count": 5,
            "counts": {
                "initializing": 1, "ready": 1, "updating": 1, "degraded": 1, "error": 1,
            },
            "keyspaces": [
                {
                    "name": "degraded", "status": "degraded", "consecutive_failures": 1,
                    "last_update_success": updated("degraded"), "last_error": "no space",
                    "last_error_ts": failed("degraded"), "last_error_version": "v2",
                },
                {
                    "name": "error", "status": "error",
                    "last_error": "broken", "last_error_ts": failed("error"),
                },
                { "name": "initializing", "status": "initializing" },
                {
                    "name": "ready", "status": "ready",
                    "last_update_success": updated("ready"),
                },
                {
                    "name": "updating", "status": "updating", "phase": "ingesting",
                    "last_update_success": updated("updating"),
                },
            ],
        })
    );
}

// ========================================================================
// Startup verification failures
// ========================================================================

#[tokio::test]
async fn test_startup_verification_fails_when_a_store_cannot_be_listed() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let manifests = [make_manifest("ns1", "v1", vec![])];
    let store_root = tmp.path().join("store");
    std::fs::write(&store_root, b"not a directory").unwrap();
    let err = verify_stores_on_startup(tmp.path(), &manifests, None, None)
        .await
        .unwrap_err();
    let expected = format!("Cannot read store directory {}: ", store_root.display());
    assert!(err.to_string().contains(&expected), "{err}");

    std::fs::remove_file(&store_root).unwrap();
    let keyspace_dir = store_root.join("ns1");
    std::fs::create_dir_all(&keyspace_dir).unwrap();
    let mode = |bits| std::fs::Permissions::from_mode(bits);
    std::fs::set_permissions(&keyspace_dir, mode(0o000)).unwrap();
    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    std::fs::set_permissions(&keyspace_dir, mode(0o755)).unwrap();
    let err = result.unwrap_err();
    let expected = "Cannot read store directory for keyspace 'ns1': ";
    assert!(err.to_string().contains(expected), "{err}");
}

/// Only directories named after an unlisted keyspace are orphans, and one that
/// cannot be deleted does not stop startup.
#[tokio::test]
async fn test_startup_verification_of_unlisted_entries() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;

    let tmp = TempDir::new().unwrap();
    let store_root = tmp.path().join("store");
    let not_utf8 = store_root.join(std::ffi::OsStr::from_bytes(b"bad\xff"));
    let stuck = store_root.join("stuck");
    // Listed keyspaces: one with only a staging directory, one with only a
    // store directory.
    let staging_only = tmp.path().join("listed/staging");
    let stored = store_root.join("stored");
    let orphan_staging = tmp.path().join("orphan/staging");
    for dir in [
        &stuck,
        &stored,
        &store_root.join("orphan"),
        &staging_only,
        &orphan_staging,
    ] {
        std::fs::create_dir_all(dir).unwrap();
    }
    // macOS refuses to create such a name.
    if cfg!(target_os = "linux") {
        std::fs::create_dir(&not_utf8).unwrap();
    }
    std::fs::write(store_root.join("file"), b"").unwrap();
    std::fs::write(stuck.join("f"), b"").unwrap();
    let mode = |bits| std::fs::Permissions::from_mode(bits);
    std::fs::set_permissions(&stuck, mode(0o555)).unwrap();

    let manifests = ["listed", "stored"].map(|name| make_manifest(name, "v1", vec![]));
    let result = verify_stores_on_startup(tmp.path(), &manifests, None, None).await;
    std::fs::set_permissions(&stuck, mode(0o755)).unwrap();
    // `orphan` is gone; `stuck` and the entries that are not ours remain.
    let expected = StartupVerification {
        keyspaces_removed: 1,
        ..Default::default()
    };
    assert_eq!(result.unwrap(), expected);

    assert_eq!(not_utf8.exists(), cfg!(target_os = "linux"));
    assert!(store_root.join("file").exists());
    assert!(!store_root.join("orphan").exists());
    assert!(!tmp.path().join("orphan").exists());
    assert!(!staging_only.exists());
    assert!(stuck.exists() && stored.exists());
}

/// Neither a corrupt file that cannot be deleted nor a check that panics stops
/// the other files from being checked, but the undeletable one fails startup.
#[tokio::test]
async fn test_file_verification_continues_past_failures() {
    let tmp = TempDir::new().unwrap();
    let corrupt = tmp.path().join("corrupt");
    std::fs::write(&corrupt, b"x").unwrap();
    // A directory cannot be unlinked.
    let stuck = tmp.path().join("stuck");
    std::fs::create_dir(&stuck).unwrap();
    let files = [tmp.path().join("panics"), stuck, corrupt.clone()].map(|path| FileToVerify {
        path,
        checksum: make_digest(b""),
        expected_size: 1,
    });
    // Hashing must not hold up the runtime, which has only this thread.
    thread_local!(static RUNTIME: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });
    RUNTIME.set(true);
    let verify = |file: FileToVerify| {
        assert!(!file.path.ends_with("panics"), "boom");
        FileVerificationOutcome::Corrupt {
            // Reported as a failure to delete, below.
            path: if RUNTIME.get() {
                "hashed on the runtime thread".into()
            } else {
                file.path
            },
            reason: "test".to_string(),
            size: 1,
        }
    };

    let mut found = StartupVerification::default();
    let err = verify_file_contents(files.into(), verify, &mut found)
        .await
        .unwrap_err();
    let expected = "Cannot remove corrupt store files";
    assert!(err.to_string().contains(expected), "{err}");
    assert!(!corrupt.exists());
    let expected = StartupVerification {
        corrupt_removed: 1,
        corrupt_bytes_removed: 1,
        files_unverified: 1,
        ..Default::default()
    };
    assert_eq!(found, expected);
}

// ========================================================================
// Failed loads and the execution loop
// ========================================================================

#[test]
fn test_a_failure_of_another_version_starts_over() {
    let wait = Duration::from_secs(120);
    let mut failures = LoadFailures::new(wait);
    let t0 = tokio::time::Instant::now();
    for _ in 0..3 {
        failures.record(&[add_action("ks", "v1")], &failed("ks"), t0);
    }

    let later = t0 + wait;
    failures.record(&[add_action("ks", "v2")], &failed("ks"), later);
    let deferred = &failures.not_yet_due(later)["ks"];
    assert_eq!(deferred.version, "v2");
    assert!(matches!(
        deferred.hold,
        HoldReason::FailedToLoad { attempts: 1, .. }
    ));
    assert_eq!(
        failures.next_retry(later),
        Some(later + FAILURE_BACKOFF_BASE)
    );
    assert!(failures.waiting_on_failed_loads(), "the wait starts over");
}

/// The execution loop on its own, fed by hand.
struct ExecutionLoop {
    manifests: watch::Sender<ManifestSnapshot>,
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl ExecutionLoop {
    fn start(
        coord: &Arc<Coordinator>,
        first: ManifestSnapshot,
        initial_fetch_failed: bool,
    ) -> Self {
        let (manifests, manifest_rx) = watch::channel(first);
        let (shutdown, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(run_execution_loop(
            Arc::clone(coord),
            manifest_rx,
            shutdown_rx,
            initial_fetch_failed,
        ));
        Self {
            manifests,
            shutdown,
            task,
        }
    }

    /// Let the loop handle everything sent so far. It has nothing to wait for
    /// but its inputs, so on this single thread a few turns are enough.
    async fn settle(&self) {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    /// Send `listing` and wait until the loop has nothing left to do for it.
    async fn apply(&self, coord: &Coordinator, listing: ManifestSnapshot) {
        let applied = progress(coord);
        self.manifests.send(listing).unwrap();
        wait_until("the listing must be handled", || progress(coord) > applied).await;
    }

    async fn join(self) {
        join_loop(self.task).await;
    }
}

async fn join_loop(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the loop must exit")
        .unwrap();
}

/// When the loop last ran out of actions for a current listing.
fn progress(coord: &Coordinator) -> u64 {
    coord
        .last_progressed_at_ns
        .load(std::sync::atomic::Ordering::Acquire)
}

/// Wait up to 10 seconds of real time for `condition`.
async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect(what);
}

/// An empty listing is more likely a wrong path or missing permissions than a
/// wish to serve nothing.
#[tokio::test]
async fn test_execution_loop_changes_nothing_on_empty_listings() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::with_reconciler_config(
        create_test_config(&temp_dir),
        ReconcilerConfig {
            alert_after_rejections: 3,
            removal_grace: Duration::ZERO,
            removal_bulk_grace: Duration::ZERO,
            ..ReconcilerConfig::default()
        },
    ));
    // The loop keeps the history of the listing it handled last, so a third
    // owner, next to this test and the channel, shows that it got that far.
    // It handles an empty listing without waiting for anything, so on this
    // single thread it is then also done with it.
    let handled = async |history: &Arc<HashMap<String, std::time::Instant>>| {
        wait_until("the empty listing must be handled", || {
            Arc::strong_count(history) == 3
        })
        .await;
    };
    // The first empty listing stands for a failed fetch, the rest for
    // successful ones. The last two also reach the alert, which is only logged
    // and not checked here.
    let first = ManifestSnapshot::default();
    let history = Arc::clone(&first.last_listed);
    let run = ExecutionLoop::start(&coord, first, true);
    handled(&history).await;
    for listings in 2..=4 {
        if listings == 3 {
            coord.create_ready_store("ks".to_string());
        }
        let empty = accepted(&coord, &[], &[]);
        let history = Arc::clone(&empty.last_listed);
        run.manifests.send(empty).unwrap();
        handled(&history).await;
        assert!(!run.manifests.is_closed(), "the loop must go on");
        assert_eq!(coord.contains_keyspace("ks"), listings >= 3);
        assert!(!coord.initial_reconcile_complete());
        assert_eq!(progress(&coord), 0);
    }

    // The next usable listing is applied as usual.
    run.apply(&coord, accepted(&coord, &["new"], &[])).await;
    assert_eq!(coord.list_keyspaces(), ["new"]);
    run.shutdown.send(true).unwrap();
    run.join().await;
}

#[tokio::test]
async fn test_execution_loop_ends_with_its_inputs() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::new(create_test_config(&temp_dir)));

    let run = ExecutionLoop::start(&coord, ManifestSnapshot::default(), false);
    run.settle().await;
    let ExecutionLoop {
        manifests,
        shutdown: _shutdown,
        task,
    } = run;
    assert!(!task.is_finished());
    drop(manifests);
    join_loop(task).await;

    // Told to stop while it waits.
    let run = ExecutionLoop::start(&coord, ManifestSnapshot::default(), false);
    run.settle().await;
    run.shutdown.send(true).unwrap();
    run.join().await;

    // Told to stop before it began: the listing is not applied.
    let run = ExecutionLoop::start(&coord, accepted(&coord, &["ks"], &[]), false);
    run.shutdown.send(true).unwrap();
    run.join().await;
    assert!(!coord.contains_keyspace("ks"));

    // Workers may hold any mix of versions, so nothing more may be changed.
    coord
        .access_halted
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let run = ExecutionLoop::start(&coord, accepted(&coord, &["ks"], &[]), false);
    run.join().await;
    assert!(!coord.contains_keyspace("ks"));
}

#[tokio::test]
async fn test_execution_loop_does_not_serve_unverifiable_stores() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::new(create_test_config(&temp_dir)));
    std::fs::write(temp_dir.path().join("store"), b"not a directory").unwrap();
    let listing = ManifestSnapshot {
        manifests: listing_of(&["ks"]).manifests,
        ..ManifestSnapshot::default()
    };
    ExecutionLoop::start(&coord, listing, false).join().await;
    assert!(!coord.contains_keyspace("ks"));
    assert!(!coord.initial_reconcile_complete());
}

/// Startup may leave out as many keyspaces as the allowance permits, but no
/// more, and what is listed later is still loaded.
#[tokio::test]
async fn test_execution_loop_opens_startup_within_the_allowance() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::with_reconciler_config(
        create_test_config(&temp_dir),
        ReconcilerConfig {
            startup_max_missing_percent: 50,
            ..ReconcilerConfig::default()
        },
    ));
    let run = ExecutionLoop::start(&coord, ManifestSnapshot::default(), false);
    // Of the keyspaces listed, rounded up to whole ones, half may be missing.
    for missing in [&["bad1", "bad2"][..], &["bad1", "bad2", "bad3"]] {
        run.apply(&coord, accepted(&coord, &["ks"], missing)).await;
        run.settle().await;
        assert_eq!(coord.list_keyspaces(), ["ks"]);
        assert_eq!(coord.held_back_keyspaces(), missing);
        assert!(!coord.initial_reconcile_complete(), "{missing:?}");
    }
    run.apply(&coord, accepted(&coord, &["ks"], &["bad1"]))
        .await;
    run.settle().await;
    assert!(coord.initial_reconcile_complete());

    let later = accepted(&coord, &["ks", "later"], &["bad1"]);
    run.apply(&coord, later).await;
    assert!(coord.contains_keyspace("later"));
    run.shutdown.send(true).unwrap();
    run.join().await;
}

/// A load that just failed is retried before its keyspace counts as missing,
/// and without waiting for another listing.
#[tokio::test]
async fn test_execution_loop_retries_a_failed_load_by_itself() {
    let temp_dir = TempDir::new().unwrap();
    // Losing every keyspace would not block startup, so only the wait does.
    let coord = Arc::new(Coordinator::with_reconciler_config(
        create_test_config(&temp_dir),
        ReconcilerConfig {
            startup_max_missing_percent: 100,
            ..ReconcilerConfig::default()
        },
    ));
    let source = TempDir::new().unwrap();
    let (file, _) = crate::tests::update_flow::generate_sst_file(source.path(), 1, 5, "late");
    let path = file.url().to_file_path().unwrap();
    let away = path.with_extension("away");
    std::fs::rename(&path, &away).unwrap();
    let mut listing = accepted(&coord, &["ok"], &[]);
    let late = make_manifest("ks", "v1", vec![(0, vec![file])]);
    listing.manifests.push(late);
    let run = ExecutionLoop::start(&coord, listing, false);
    wait_until("the failed load must be held back", || {
        held_back_reasons(&coord) == [("ks".to_string(), HeldBackReason::FailedToLoad)]
    })
    .await;
    assert!(coord.contains_keyspace("ok"));
    assert!(!coord.initial_reconcile_complete());

    std::fs::rename(&away, &path).unwrap();
    wait_until("the load must be retried", || {
        coord.initial_reconcile_complete()
    })
    .await;
    let loaded = coord.get_store("ks").unwrap().current_version();
    assert_eq!(loaded.as_deref(), Some("v1"));
    assert!(coord.held_back_keyspaces().is_empty());
    run.shutdown.send(true).unwrap();
    run.join().await;
}

// ========================================================================
// Background loops
// ========================================================================

#[tokio::test(start_paused = true)]
async fn test_stats_loop_samples_every_interval() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::new(create_test_config(&temp_dir)));
    let (shutdown, shutdown_rx) = watch::channel(false);
    let run = tokio::spawn(run_stats_loop(Arc::clone(&coord), shutdown_rx));
    for stores in 1..=2 {
        coord.create_store(format!("ks{stores}")).unwrap();
        let sampled = || coord.summary_snapshot().totals.keyspace_count;
        assert_eq!(sampled(), stores - 1);
        // Each round starts at most 100 ms after a sample.
        tokio::time::sleep(STATS_SAMPLE_INTERVAL - Duration::from_millis(200)).await;
        assert_eq!(sampled(), stores - 1);
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(sampled(), stores);
    }
    shutdown.send(true).unwrap();
    run.await.unwrap();
}

/// The poller on its own, publishing to the returned channel.
fn poller(
    coord: &Arc<Coordinator>,
    first: ManifestSnapshot,
) -> (
    impl std::future::Future<Output = ()>,
    watch::Receiver<ManifestSnapshot>,
    watch::Sender<bool>,
) {
    let (manifests, manifest_rx) = watch::channel(first);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let run = run_manifest_poller(
        Arc::clone(coord),
        coord.config.manifest_path.clone(),
        60,
        manifests,
        shutdown_rx,
        coord.object_store.clone(),
    );
    (run, manifest_rx, shutdown)
}

#[tokio::test(start_paused = true)]
async fn test_poller_starts_no_fetch_after_shutdown() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::new(create_test_config(&temp_dir)));
    // Repeated because an unbiased `select!` picks at random.
    for _ in 0..20 {
        let (run, _manifests, shutdown) = poller(&coord, ManifestSnapshot::default());
        let mut run = std::pin::pin!(run);
        assert!(futures::poll!(&mut run).is_pending());
        // Both are ready by the time the poller runs again.
        tokio::time::advance(Duration::from_secs(61)).await;
        shutdown.send(true).unwrap();
        run.await;
    }
    let fetches = coord
        .latest_fetch_generation
        .load(std::sync::atomic::Ordering::Acquire);
    assert_eq!(fetches, 0);
}

/// Without the history, a keyspace that was listed again while the execution
/// loop was busy would not get its removal grace back.
#[tokio::test(start_paused = true)]
async fn test_poller_carries_the_listing_history_forward() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Arc::new(Coordinator::new(create_test_config(&temp_dir)));
    let first = accepted(&coord, &["earlier"], &[]);
    let earlier = first.last_listed["earlier"];
    let (run, mut manifests, shutdown) = poller(&coord, first);
    let started = tokio::time::Instant::now();
    let run = tokio::spawn(run);
    manifests.changed().await.unwrap();
    assert_eq!(started.elapsed().as_secs(), 60);
    let snapshot = manifests.borrow().clone();
    assert!(snapshot.manifests.is_empty());
    assert_eq!(snapshot.last_listed.get("earlier"), Some(&earlier));
    shutdown.send(true).unwrap();
    run.await.unwrap();
}

/// An object store that can only be listed: it is empty, or refuses.
/// The answer always takes more than one poll.
#[derive(Debug, Default)]
struct ListOnlyStore {
    denied: bool,
    listed_at: std::sync::Mutex<Vec<std::time::Instant>>,
}

impl std::fmt::Display for ListOnlyStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ListOnlyStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ListOnlyStore {
    async fn list_with_delimiter(
        &self,
        _prefix: Option<&object_store::path::Path>,
    ) -> object_store::Result<object_store::ListResult> {
        tokio::task::yield_now().await;
        self.listed_at
            .lock()
            .unwrap()
            .push(std::time::Instant::now());
        if !self.denied {
            return Ok(object_store::ListResult {
                common_prefixes: Vec::new(),
                objects: Vec::new(),
            });
        }
        Err(object_store::Error::PermissionDenied {
            path: "manifests".to_string(),
            source: "refused".into(),
        })
    }

    async fn put_opts(
        &self,
        _location: &object_store::path::Path,
        _payload: object_store::PutPayload,
        _opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        unreachable!("only listed")
    }

    async fn put_multipart_opts(
        &self,
        _location: &object_store::path::Path,
        _opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        unreachable!("only listed")
    }

    async fn get_opts(
        &self,
        _location: &object_store::path::Path,
        _options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        unreachable!("only listed")
    }

    fn delete_stream(
        &self,
        _locations: futures::stream::BoxStream<
            'static,
            object_store::Result<object_store::path::Path>,
        >,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::path::Path>> {
        unreachable!("only listed")
    }

    fn list(
        &self,
        _prefix: Option<&object_store::path::Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        unreachable!("only listed")
    }

    async fn copy_opts(
        &self,
        _from: &object_store::path::Path,
        _to: &object_store::path::Path,
        _options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        unreachable!("only listed")
    }
}

/// A listing is only known to be true from when it was asked for, so grace
/// periods start then and not when the answer arrives.
#[tokio::test(start_paused = true)]
async fn test_a_listing_is_dated_before_its_fetch() {
    let temp_dir = TempDir::new().unwrap();
    let store = Arc::new(ListOnlyStore::default());
    let mut coord =
        Coordinator::new(create_test_config(&temp_dir)).with_object_store(store.clone());
    coord.config.manifest_path = "s3://bucket/manifests/".to_string();
    let coord = Arc::new(coord);
    let (run, mut manifests, shutdown) = poller(&coord, ManifestSnapshot::default());
    let run = tokio::spawn(run);
    tokio::time::timeout(Duration::from_secs(600), manifests.changed())
        .await
        .expect("the poller must publish")
        .unwrap();
    let dated = manifests.borrow().listed_at.unwrap();
    assert!(dated <= store.listed_at.lock().unwrap()[0]);
    shutdown.send(true).unwrap();
    run.await.unwrap();
}

/// While a fetch is in flight, older snapshots must not count as current.
#[tokio::test]
async fn test_a_fetch_is_numbered_before_it_ends() {
    let temp_dir = TempDir::new().unwrap();
    let coord = Coordinator::new(create_test_config(&temp_dir));
    let older = coord.allocate_fetch_generation();
    coord.record_fetch_success(older);
    let mut source = ManifestSource::new("s3://bucket/manifests/".to_string())
        .with_object_store(Arc::new(ListOnlyStore::default()));
    let before = std::time::Instant::now();
    let mut fetch = std::pin::pin!(coord.fetch_listing(&mut source));
    assert!(coord.fetch_is_current(older));
    assert!(futures::poll!(&mut fetch).is_pending());
    assert!(!coord.fetch_is_current(older));
    let (generation, listed_at, fetched) = fetch.await;
    assert!(before <= listed_at);
    fetched.unwrap();
    coord.record_fetch_success(generation);
    assert!(coord.fetch_is_current(generation));
}

/// Failures at startup and in the poller are counted under their cause.
#[test]
fn test_refused_listings_are_counted_as_access_denied() {
    let counters = counters_after(async {
        let temp_dir = TempDir::new().unwrap();
        let mut config = create_test_config(&temp_dir);
        config.poll_interval_secs = 60;
        let store = ListOnlyStore {
            denied: true,
            ..ListOnlyStore::default()
        };
        let mut coord = Coordinator::new(config).with_object_store(Arc::new(store));
        coord.config.manifest_path = "s3://bucket/manifests/".to_string();
        let coord = Arc::new(coord);
        coord.start().await.unwrap();
        tokio::time::sleep(Duration::from_secs(150)).await;
        coord.stop_async().await;
    });
    let failures = "coordinator.manifest_fetch_failures_total{reason=access_denied}";
    assert_eq!(counters, [(failures.to_string(), 3)]);
}

/// No loop may outlive, or spin on, a shutdown channel without a sender.
#[tokio::test]
async fn test_background_loops_end_when_the_shutdown_sender_is_gone() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = create_test_config(&temp_dir);
    config.poll_interval_secs = 3600;
    let coord = Arc::new(Coordinator::new(config));
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (manifests, manifest_rx) = watch::channel(ManifestSnapshot::default());
    // The execution loop keeps its own live sender, so that only the shutdown
    // channel can end it.
    let (poller_manifests, _poller_rx) = watch::channel(ManifestSnapshot::default());
    let loops = [
        tokio::spawn(run_execution_loop(
            Arc::clone(&coord),
            manifest_rx,
            shutdown_rx.clone(),
            false,
        )),
        tokio::spawn(run_manifest_poller(
            Arc::clone(&coord),
            coord.config.manifest_path.clone(),
            3600,
            poller_manifests,
            shutdown_rx.clone(),
            None,
        )),
        tokio::spawn(run_stats_loop(Arc::clone(&coord), shutdown_rx)),
    ];
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(loops.iter().all(|task| !task.is_finished()));
    drop(shutdown);
    for task in loops {
        tokio::time::timeout(Duration::from_secs(4), task)
            .await
            .expect("the loop must end")
            .unwrap();
    }
    drop(manifests);
}
