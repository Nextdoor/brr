use super::*;
use crate::access::{EngineKeyspaceAccessCell, KeyspaceAccess, KeyspaceScanner};
use crate::coordinator::types::ReconciliationPlan;
use crate::keyspace_store::DownloadMode;
use crate::manifest::{FileInfo, Sha256Digest, VersionedFileSet, VersionedSlotGroup};
use crate::tests::metric_capture::counters_after;
use brr_protocol::compute_slot;
use futures::poll;
use sha2::Digest;
use std::path::PathBuf;
use tempfile::TempDir;

mod reclamation;

struct Fixture {
    _tmp: TempDir,
    source: PathBuf,
    coordinator: Arc<Coordinator>,
}

impl Fixture {
    fn new(enabled: bool, interval: u64) -> Self {
        Self::with_mmap(enabled, interval, false)
    }

    fn with_mmap(enabled: bool, interval: u64, enable_mmap: bool) -> Self {
        Self::with_config(StorageConfig {
            progressive_activation_steady_state: enabled,
            activation_interval_steady_state_ms: Some(interval),
            warm_after_gc: false,
            enable_mmap,
            ..StorageConfig::default()
        })
    }

    fn with_config(config: StorageConfig) -> Self {
        let tmp = TempDir::new().unwrap();
        let source = tmp.path().join("source");
        std::fs::create_dir_all(&source).unwrap();
        let coordinator = Arc::new(Coordinator::new(StorageConfig {
            data_dir: tmp.path().join("data"),
            ..config
        }));
        Self {
            _tmp: tmp,
            source,
            coordinator,
        }
    }

    fn version(&self, keyspace: &str, version: &str, groups: u32) -> VersionedFileSet {
        // TSan reported shared initialization inside the prebuilt RocksDB library
        // when these fixtures constructed Options concurrently. Serialize only
        // SST generation; activation and reader concurrency remain exercised.
        static SST_GENERATION: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _generation = SST_GENERATION.lock().unwrap();
        let slot_groups = crate::manifest::keyspace::get_slot_group_ranges(groups)
            .into_iter()
            .enumerate()
            .map(|(i, (start, end))| {
                let entries = keys(keyspace, start, end)
                    .into_iter()
                    .map(|key| (key, version.as_bytes().to_vec()))
                    .collect();
                let path = self.source.join(format!("{keyspace}-{version}-{i}.sst"));
                let path = brr_testutil::sst::create_sst_file(&path, entries).unwrap();
                let content = std::fs::read(&path).unwrap();
                let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
                let file = FileInfo::with_digest(
                    &format!("file://{}", path.display()),
                    checksum,
                    content.len() as u64,
                )
                .unwrap();
                VersionedSlotGroup::new(start, end, vec![file])
            })
            .collect();
        VersionedFileSet::with_slot_groups(version.into(), groups, slot_groups)
    }

    async fn load(&self, name: &str, files: &VersionedFileSet) -> Arc<KeyspaceStore> {
        let store = self.coordinator.create_store(name.into()).unwrap();
        store.update(files, DownloadMode::Startup).await.unwrap();
        store
    }

    fn path(&self, name: &str, file: &FileInfo) -> PathBuf {
        self.coordinator
            .config
            .data_dir
            .join("store")
            .join(name)
            .join(format!("{}.sst", file.checksum.hex()))
    }
}

fn keys(keyspace: &str, start: u16, end: u16) -> Vec<Vec<u8>> {
    (0..1_000_000)
        .map(|i| format!("key{i:06}").into_bytes())
        .filter(|key| {
            (start..=end).contains(&compute_slot(&[keyspace.as_bytes(), b":", key].concat()))
        })
        .take(3)
        .collect()
}

fn update(name: &str, files: VersionedFileSet) -> ReconciliationPlan {
    let mut plan = ReconciliationPlan::new();
    plan.push_action(KeyspaceAction::Update {
        keyspace: name.into(),
        files,
    });
    plan
}

async fn values(
    snapshot: &KeyspaceEngineSnapshot,
    name: &str,
    files: &VersionedFileSet,
) -> Vec<Option<Vec<u8>>> {
    let handle = snapshot.open_compat_handle().await.unwrap();
    let mut values = Vec::new();
    for group in &files.slot_groups {
        let key = &keys(name, group.start_slot, group.end_slot)[0];
        let slot = compute_slot(&[name.as_bytes(), b":", key].concat());
        values.push(handle.get(slot, key).await.unwrap().map(|v| v.to_vec()));
    }
    values
}

#[tokio::test]
async fn progressive_prepares_all_then_paces_and_retains_future_groups() {
    let fixture = Fixture::new(true, 1000);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    let coordinator = fixture.coordinator.clone();
    coordinator.set_expected_access_workers(1);
    let mut reg = coordinator.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    coordinator.await_access_workers_ready().await.unwrap();
    let (events, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let worker = tokio::spawn(async move {
        while let Some(cmd) = reg.cmd_rx.recv().await {
            match cmd {
                KeyspaceAccessCommand::PrepareActivation { target, done, .. } => {
                    // Opening every target SST succeeds before any activation.
                    target.open_compat_handle().await.unwrap();
                    done.send(Ok(())).unwrap();
                }
                KeyspaceAccessCommand::Refresh { update, done } => {
                    events
                        .send((
                            update.keyspaces["ks"].engine_snapshot.clone().unwrap(),
                            done,
                        ))
                        .unwrap();
                }
                KeyspaceAccessCommand::ReleasePrepared { done, .. } => {
                    done.send(Ok(())).unwrap();
                }
            }
        }
    });
    let c = coordinator.clone();
    let plan = update("ks", v2.clone());
    let run = tokio::spawn(async move { c.execute_plan(&plan, Phase::SteadyState).await });
    let (first, ack) = event_rx.recv().await.unwrap();
    assert_eq!(
        values(&first, "ks", &v2).await,
        vec![Some(b"v2".to_vec()), Some(b"v1".to_vec())]
    );
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert!(v1
        .all_files()
        .iter()
        .chain(v2.all_files().iter())
        .all(|file| fixture.path("ks", file).exists()));
    let progress = store.update_state().activation.unwrap();
    assert_eq!((progress.completed_groups, progress.total_groups), (0, 2));
    tokio::time::pause();
    ack.send(Ok(())).unwrap();
    while coordinator.next_activation.lock().unwrap().is_none() {
        tokio::task::yield_now().await;
    }
    assert!(!fixture.path("ks", &v1.slot_groups[0].base[0]).exists());
    assert!(fixture.path("ks", &v1.slot_groups[1].base[0]).exists());
    assert!(v2
        .all_files()
        .iter()
        .all(|file| fixture.path("ks", file).exists()));
    tokio::time::advance(Duration::from_millis(999)).await;
    assert!(
        event_rx.try_recv().is_err(),
        "next activation must wait for the full interval"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    let (second, ack) = event_rx.recv().await.unwrap();
    // Resume real time before file I/O through the compatibility adapter.
    tokio::time::resume();
    assert_eq!(
        values(&second, "ks", &v2).await,
        vec![Some(b"v2".to_vec()), Some(b"v2".to_vec())]
    );
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    ack.send(Ok(())).unwrap();
    let result = run.await.unwrap();
    assert!(!result.had_failed_action && !result.fan_out_failed);
    assert_eq!(store.current_version().as_deref(), Some("v2"));
    assert!(store.update_state().activation.is_none());
    assert!(v1
        .all_files()
        .iter()
        .all(|file| !fixture.path("ks", file).exists()));
    // The cooldown is retained after the final group, across future batches.
    assert!(coordinator.next_activation.lock().unwrap().unwrap() > tokio::time::Instant::now());
    worker.abort();
}

#[tokio::test]
async fn progressive_rejects_failed_preparation_without_publication() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let mut v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    let before = store.published_snapshot().unwrap().snapshot_identifier;
    // Last file has a bad checksum; another target file may already be downloaded.
    v2.slot_groups[1].base[0].checksum = Sha256Digest::from_hash([0; 32].into());
    let result = fixture
        .coordinator
        .execute_plan(&update("ks", v2), Phase::SteadyState)
        .await;
    assert!(result.had_failed_action);
    assert!(!result.fan_out_failed);
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        before
    );
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert_eq!(
        values(
            &store.published_snapshot().unwrap().engine_snapshot,
            "ks",
            &v1
        )
        .await,
        vec![Some(b"v1".to_vec()), Some(b"v1".to_vec())]
    );
}

#[tokio::test]
async fn progressive_rejects_layout_changes_and_skips_unchanged_groups() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let store = fixture.load("ks", &v1).await;
    let before = store.published_snapshot().unwrap().snapshot_identifier;
    let wrong_layout = fixture.version("ks", "wrong", 4);
    let result = fixture
        .coordinator
        .execute_plan(&update("ks", wrong_layout), Phase::SteadyState)
        .await;
    assert!(result.had_failed_action);
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        before
    );
    let mut same = v1.clone();
    same.version = "v2".into();
    let result = fixture
        .coordinator
        .execute_plan(&update("ks", same), Phase::SteadyState)
        .await;
    assert!(!result.had_failed_action);
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        before
    );
    assert_eq!(store.current_version().as_deref(), Some("v2"));
    assert!(fixture
        .coordinator
        .next_activation
        .lock()
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn progressive_handles_empty_groups_and_many_scan_generations() {
    let fixture = Fixture::new(true, 1);
    let mut v1 = fixture.version("ks", "v1", 64);
    let mut v2 = fixture.version("ks", "v2", 64);
    v1.slot_groups[0].base.clear();
    v2.slot_groups[1].base.clear();
    // An unchanged group keeps its generation throughout the rollout.
    v2.slot_groups[63].base = v1.slot_groups[63].base.clone();
    let store = fixture.load("ks", &v1).await;
    let mut prepared = store.prepare_activation(&v2).await.unwrap();
    assert_eq!(prepared.total, 63);
    for _ in 0..63 {
        store.activate_next_group(&mut prepared).unwrap();
        let snapshot = store.published_snapshot().unwrap().engine_snapshot;
        let handle = snapshot.open_compat_handle().await.unwrap();
        let cursor =
            crate::KeyspaceScanCursor::from_parts(63, crate::access::EngineScanCursor::START);
        assert_eq!(handle.scan_group_version(cursor), Some(1));
        let first = crate::KeyspaceScanCursor::START;
        assert_eq!(handle.scan_group_version(first), Some(2));
        store.acknowledge_activation(&mut prepared);
    }
    store.complete_activation(&prepared);
    let snapshot = store.published_snapshot().unwrap().engine_snapshot;
    let handle = snapshot.open_compat_handle().await.unwrap();
    let scan = handle
        .scan_positioned(crate::KeyspaceScanCursor::START, 1000)
        .await
        .unwrap();
    assert_eq!(scan.keys.len(), 63 * 3);
    assert!(scan.next.is_none());
}

#[tokio::test]
async fn progressive_worker_failure_halts_without_collecting_files() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    fixture.coordinator.set_expected_access_workers(1);
    let mut reg = fixture.coordinator.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    fixture
        .coordinator
        .await_access_workers_ready()
        .await
        .unwrap();
    let worker = tokio::spawn(async move {
        while let Some(cmd) = reg.cmd_rx.recv().await {
            match cmd {
                KeyspaceAccessCommand::PrepareActivation { done, .. } => {
                    done.send(Ok(())).unwrap();
                }
                KeyspaceAccessCommand::Refresh { done, .. } => {
                    done.send(Err(EngineError::Engine("injected failure".into())))
                        .unwrap();
                    break;
                }
                KeyspaceAccessCommand::ReleasePrepared { .. } => {
                    panic!("must not finish a failed activation")
                }
            }
        }
    });
    let result = fixture
        .coordinator
        .execute_plan(&update("ks", v2.clone()), Phase::SteadyState)
        .await;
    assert!(result.fan_out_failed);
    assert!(fixture
        .coordinator
        .access_halted
        .load(std::sync::atomic::Ordering::Relaxed));
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert_eq!(store.update_phase(), UpdatePhase::Activating);
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Degraded
    );
    assert_eq!(store.update_state().activation.unwrap().completed_groups, 0);
    assert!(v1
        .all_files()
        .iter()
        .chain(v2.all_files().iter())
        .all(|file| fixture.path("ks", file).exists()));
    worker.await.unwrap();
}

/// Preparing, each group's refresh and the final release all halt reconciliation
/// when a worker fails them, so each is counted.
#[test]
fn progressive_counts_a_worker_failure_at_any_step() {
    // Two groups: prepare, refresh, refresh, release.
    for failing_step in 0..4 {
        let counters = counters_after(async {
            let fixture = Fixture::new(true, 1);
            let v1 = fixture.version("ks", "v1", 2);
            let v2 = fixture.version("ks", "v2", 2);
            fixture.load("ks", &v1).await;
            let coordinator = &fixture.coordinator;
            coordinator.set_expected_access_workers(1);
            let mut reg = coordinator.register_access_worker(0);
            reg.ready_tx.send(Ok(())).unwrap();
            coordinator.await_access_workers_ready().await.unwrap();
            let worker = async {
                for step in 0..=failing_step {
                    let done = match (step, reg.cmd_rx.recv().await.unwrap()) {
                        (0, KeyspaceAccessCommand::PrepareActivation { done, .. })
                        | (1 | 2, KeyspaceAccessCommand::Refresh { done, .. })
                        | (3, KeyspaceAccessCommand::ReleasePrepared { done, .. }) => done,
                        _ => panic!("unexpected command at step {step}"),
                    };
                    let result = if step == failing_step {
                        Err(EngineError::Engine("injected failure".into()))
                    } else {
                        Ok(())
                    };
                    done.send(result).unwrap();
                }
            };
            let plan = update("ks", v2);
            let (result, ()) =
                tokio::join!(coordinator.execute_plan(&plan, Phase::SteadyState), worker);
            assert!(result.fan_out_failed, "step {failing_step}");
        });
        let failures: Vec<_> = counters
            .into_iter()
            .filter(|(name, _)| name.starts_with("coordinator."))
            .collect();
        let failed = "coordinator.worker_refresh_failures_total{reason=failed}";
        assert_eq!(failures, [(failed.to_string(), 1)], "step {failing_step}");
    }
}

#[tokio::test]
async fn progressive_removes_before_updating() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 1);
    let v2 = fixture.version("ks", "v2", 1);
    let gone = fixture.version("gone", "v1", 1);
    let store = fixture.load("ks", &v1).await;
    fixture.load("gone", &gone).await;
    let coordinator = fixture.coordinator.clone();
    coordinator.set_expected_access_workers(1);
    let mut reg = coordinator.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    coordinator.await_access_workers_ready().await.unwrap();
    let observer = coordinator.clone();
    let (prepared, mut prepared_rx) = tokio::sync::mpsc::unbounded_channel();
    let worker = tokio::spawn(async move {
        while let Some(cmd) = reg.cmd_rx.recv().await {
            match cmd {
                KeyspaceAccessCommand::PrepareActivation { done, .. } => {
                    prepared.send(observer.contains_keyspace("gone")).unwrap();
                    done.send(Ok(())).unwrap();
                }
                KeyspaceAccessCommand::Refresh { done, .. } => done.send(Ok(())).unwrap(),
                KeyspaceAccessCommand::ReleasePrepared { done, .. } => {
                    done.send(Ok(())).unwrap();
                }
            }
        }
    });
    let mut plan = update("ks", v2);
    plan.push_action(KeyspaceAction::Remove {
        keyspace: "gone".into(),
    });
    let outcome = coordinator.execute_plan(&plan, Phase::SteadyState).await;
    assert!(!outcome.had_failed_action && !outcome.fan_out_failed);
    assert_eq!(
        outcome
            .results
            .iter()
            .map(|result| result.keyspace.as_str())
            .collect::<Vec<_>>(),
        ["ks", "gone"]
    );
    assert_eq!(
        prepared_rx.try_recv(),
        Ok(false),
        "the removal must cut over before the update starts"
    );
    assert_eq!(store.current_version().as_deref(), Some("v2"));
    worker.abort();
}

#[test]
fn progressive_worker_reuses_prepared_handles_and_waits_for_old_readers() {
    brr_testutil::uring::start(async {
        let fixture = Fixture::new(true, 1);
        let v1 = fixture.version("ks", "v1", 2);
        let mut v2 = fixture.version("ks", "v2", 2);
        v2.slot_groups[1].base = v1.slot_groups[1].base.clone();
        let store = fixture.load("ks", &v1).await;
        let cell =
            EngineKeyspaceAccessCell::open(0, fixture.coordinator.access_update_for_worker(0), 8)
                .await
                .unwrap();
        let old = cell.current();
        let key = &keys("ks", 0, 8191)[0];
        let slot = compute_slot(&[b"ks:", key.as_slice()].concat());
        let old_scan = old.scan("ks").unwrap();
        let first = old_scan
            .scan_positioned(crate::KeyspaceScanCursor::START, 1)
            .await
            .unwrap();
        let cursor = first.next.unwrap();
        let version = old_scan.cursor_version(cursor);
        let mut prepared = store.prepare_activation(&v2).await.unwrap();
        cell.prepare_activation("ks".into(), prepared.snapshot.clone())
            .await
            .unwrap();
        // Preparation must not change reads.
        assert_eq!(
            cell.current()
                .get("ks", slot, key)
                .await
                .unwrap()
                .as_deref(),
            Some(b"v1".as_slice())
        );
        store.activate_next_group(&mut prepared).unwrap();
        // Prepared and unchanged handles survive unlink: refreshing must not reopen.
        for file in v2.all_files() {
            std::fs::remove_file(fixture.path("ks", file)).unwrap();
        }
        let mut refresh = Box::pin(cell.refresh(fixture.coordinator.access_update_for_worker(0)));
        assert!(
            poll!(refresh.as_mut()).is_pending(),
            "old reader must hold retirement barrier"
        );
        assert_eq!(
            cell.current()
                .get("ks", slot, key)
                .await
                .unwrap()
                .as_deref(),
            Some(b"v2".as_slice())
        );
        assert_eq!(
            old.get("ks", slot, key).await.unwrap().as_deref(),
            Some(b"v1".as_slice())
        );
        let new = cell.current();
        let scan = new.scan("ks").unwrap();
        assert_ne!(scan.cursor_version(cursor), version);
        assert_eq!(
            scan.resume_cursor(cursor, version),
            crate::KeyspaceScanCursor::START
        );
        assert!(fixture.path("ks", &v1.slot_groups[0].base[0]).exists());
        drop(old);
        refresh.await.unwrap();
        store.gc_store().unwrap();
        assert!(!fixture.path("ks", &v1.slot_groups[0].base[0]).exists());
        cell.release_prepared("ks");
    });
}

#[tokio::test]
async fn progressive_opt_in_keeps_disabled_and_startup_updates_atomic() {
    for (enabled, phase) in [(false, Phase::SteadyState), (true, Phase::Startup)] {
        let fixture = Fixture::new(enabled, 1000);
        let v1 = fixture.version("ks", "v1", 2);
        let v2 = fixture.version("ks", "v2", 2);
        let store = fixture.load("ks", &v1).await;
        let before = store.published_snapshot().unwrap().snapshot_identifier;
        let result = fixture
            .coordinator
            .execute_plan(&update("ks", v2.clone()), phase)
            .await;
        assert!(!result.had_failed_action);
        assert_eq!(
            store.published_snapshot().unwrap().snapshot_identifier,
            before.next()
        );
        assert_eq!(
            values(
                &store.published_snapshot().unwrap().engine_snapshot,
                "ks",
                &v2
            )
            .await,
            vec![Some(b"v2".to_vec()), Some(b"v2".to_vec())]
        );
        assert!(fixture
            .coordinator
            .next_activation
            .lock()
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn progressive_pacing_carries_across_keyspaces_and_batches() {
    let fixture = Fixture::new(true, 1000);
    let a = fixture.version("a", "v1", 1);
    let b = fixture.version("b", "v1", 1);
    fixture.load("a", &a).await;
    let b_store = fixture.load("b", &b).await;
    // Empty targets avoid background file I/O while advancing the test clock.
    tokio::time::pause();
    let first = fixture
        .coordinator
        .execute_plan(
            &update("a", VersionedFileSet::new("v2".into())),
            Phase::SteadyState,
        )
        .await;
    assert!(!first.had_failed_action);
    let deadline = fixture.coordinator.next_activation.lock().unwrap().unwrap();
    let coordinator = fixture.coordinator.clone();
    let task = tokio::spawn(async move {
        coordinator
            .execute_plan(
                &update("b", VersionedFileSet::new("v2".into())),
                Phase::SteadyState,
            )
            .await
    });
    while b_store.update_phase() != UpdatePhase::Activating {
        tokio::task::yield_now().await;
    }
    assert_eq!(b_store.current_version().as_deref(), Some("v1"));
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    tokio::time::advance(remaining - Duration::from_millis(1)).await;
    assert!(!task.is_finished());
    tokio::time::advance(Duration::from_millis(1)).await;
    assert!(!task.await.unwrap().had_failed_action);
    assert_eq!(b_store.current_version().as_deref(), Some("v2"));
}

#[tokio::test]
async fn progressive_worker_preparation_failure_keeps_original_view() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    let before = store.published_snapshot().unwrap().snapshot_identifier;
    fixture.coordinator.set_expected_access_workers(2);
    let mut workers = Vec::new();
    for worker_id in 0..2 {
        let mut reg = fixture.coordinator.register_access_worker(worker_id);
        reg.ready_tx.send(Ok(())).unwrap();
        workers.push(tokio::spawn(async move {
            match reg.cmd_rx.recv().await.unwrap() {
                KeyspaceAccessCommand::PrepareActivation { done, .. } => {
                    let result = if worker_id == 1 {
                        Err(EngineError::Engine("cannot open target".into()))
                    } else {
                        Ok(())
                    };
                    done.send(result).unwrap();
                }
                _ => panic!("all workers must prepare before any publication"),
            }
            assert!(
                reg.cmd_rx.recv().await.is_none(),
                "preparation failure must prevent activation"
            );
        }));
    }
    fixture
        .coordinator
        .await_access_workers_ready()
        .await
        .unwrap();
    let result = fixture
        .coordinator
        .execute_plan(&update("ks", v2.clone()), Phase::SteadyState)
        .await;
    assert!(result.fan_out_failed);
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        before
    );
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert!(v1
        .all_files()
        .iter()
        .chain(v2.all_files().iter())
        .all(|file| fixture.path("ks", file).exists()));
    drop(fixture);
    for worker in workers {
        worker.await.unwrap();
    }
}

#[tokio::test]
async fn progressive_restart_after_partial_gc_loads_complete_latest_manifest() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let v3 = fixture.version("ks", "v3", 2);
    let store = fixture.load("ks", &v1).await;
    let mut activation = store.prepare_activation(&v2).await.unwrap();
    store.activate_next_group(&mut activation).unwrap();
    store.acknowledge_activation(&mut activation);
    store.gc_store().unwrap();
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert!(!fixture.path("ks", &v1.slot_groups[0].base[0]).exists());
    drop(activation);
    drop(store);
    // On restart, v3 has superseded the partially activated v2.
    let manifests = fixture.source.join("manifests");
    std::fs::create_dir_all(&manifests).unwrap();
    let manifest = crate::manifest::KeyspaceManifest {
        keyspace: "ks".into(),
        version: v3.version.clone(),
        remove: false,
        num_slot_groups: 2,
        slot_groups: v3
            .slot_groups
            .iter()
            .map(|group| crate::manifest::SlotGroupSpec {
                start_slot: group.start_slot,
                end_slot: group.end_slot,
                base: group.base.clone(),
            })
            .collect(),
        stale_after_secs: None,
    };
    std::fs::write(manifests.join("ks.json"), manifest.to_json().unwrap()).unwrap();
    let restarted = Arc::new(Coordinator::new(StorageConfig {
        manifest_path: manifests.to_str().unwrap().into(),
        ..fixture.coordinator.config.clone()
    }));
    restarted.start().await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        restarted.wait_for_initial_reconcile(),
    )
    .await
    .unwrap();
    let loaded = restarted.get_store("ks").unwrap();
    assert_eq!(loaded.current_version().as_deref(), Some("v3"));
    assert_eq!(
        values(
            &loaded.published_snapshot().unwrap().engine_snapshot,
            "ks",
            &v3
        )
        .await,
        vec![Some(b"v3".to_vec()), Some(b"v3".to_vec())]
    );
    assert!(v2
        .all_files()
        .iter()
        .all(|file| !fixture.path("ks", file).exists()));
    assert!(
        restarted.next_activation.lock().unwrap().is_none(),
        "restart must use atomic startup"
    );
    restarted.stop_async().await;
}

#[tokio::test]
async fn progressive_rejects_unrepresentable_local_scan_layout_before_publication() {
    let fixture = Fixture::new(true, 1);
    let store = fixture.coordinator.create_store("ks".into()).unwrap();
    let files = VersionedFileSet::with_slot_groups(
        "v1".into(),
        256,
        crate::manifest::keyspace::get_slot_group_ranges(256)
            .into_iter()
            .map(|(start, end)| VersionedSlotGroup::new(start, end, Vec::new()))
            .collect(),
    );
    let error = store
        .update(&files, DownloadMode::Startup)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("128 local slot groups"));
    assert!(store.published_snapshot().is_none());
}

#[test]
fn progressive_worker_opens_atomic_updates_without_prepared_handles() {
    brr_testutil::uring::start(async {
        let fixture = Fixture::new(true, 1);
        let v1 = fixture.version("ks", "v1", 2);
        let store = fixture.load("ks", &v1).await;
        let cell =
            EngineKeyspaceAccessCell::open(0, fixture.coordinator.access_update_for_worker(0), 8)
                .await
                .unwrap();
        // A startup-phase re-plan remains atomic even after a worker exists.
        // Exercise both a matching layout and a smaller replacement layout.
        for (version, groups) in [("v2", 2), ("v3", 1)] {
            let target = fixture.version("ks", version, groups);
            store.update(&target, DownloadMode::Startup).await.unwrap();
            cell.refresh(fixture.coordinator.access_update_for_worker(0))
                .await
                .unwrap();
            for group in &target.slot_groups {
                let key = &keys("ks", group.start_slot, group.end_slot)[0];
                let slot = compute_slot(&[b"ks:", key.as_slice()].concat());
                assert_eq!(
                    cell.current()
                        .get("ks", slot, key)
                        .await
                        .unwrap()
                        .as_deref(),
                    Some(version.as_bytes())
                );
            }
        }
    });
}

#[test]
fn progressive_worker_rejects_publication_outside_its_prepared_target() {
    brr_testutil::uring::start(async {
        let fixture = Fixture::new(true, 1);
        let v1 = fixture.version("ks", "v1", 2);
        let v2 = fixture.version("ks", "v2", 2);
        let v3 = fixture.version("ks", "v3", 2);
        let store = fixture.load("ks", &v1).await;
        let cell =
            EngineKeyspaceAccessCell::open(0, fixture.coordinator.access_update_for_worker(0), 8)
                .await
                .unwrap();
        let prepared = store.prepare_activation(&v2).await.unwrap();
        cell.prepare_activation("ks".into(), prepared.snapshot.clone())
            .await
            .unwrap();
        // Publishing a different target while preparation is staged violates the
        // coordinator contract. Do not hide it by opening files during the swap.
        store.update(&v3, DownloadMode::Startup).await.unwrap();
        let error = cell
            .refresh(fixture.coordinator.access_update_for_worker(0))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("no prepared handle"));
        let key = &keys("ks", 0, 8191)[0];
        let slot = compute_slot(&[b"ks:", key.as_slice()].concat());
        assert_eq!(
            cell.current()
                .get("ks", slot, key)
                .await
                .unwrap()
                .as_deref(),
            Some(b"v1".as_slice())
        );
    });
}

#[tokio::test]
async fn progressive_activation_rejects_invalid_group_without_publication() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    let before = store.published_snapshot().unwrap();
    let mut prepared = store.prepare_activation(&v2).await.unwrap();
    assert!(before
        .engine_snapshot
        .activate_group(&prepared.snapshot, 2)
        .is_err());
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        before.snapshot_identifier
    );
    for _ in 0..prepared.total {
        store.activate_next_group(&mut prepared).unwrap();
    }
    let last = store.published_snapshot().unwrap().snapshot_identifier;
    assert!(store.activate_next_group(&mut prepared).is_err());
    assert_eq!(
        store.published_snapshot().unwrap().snapshot_identifier,
        last
    );
}

#[tokio::test]
async fn progressive_retirement_deadline_halts_without_gc() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 2);
    let v2 = fixture.version("ks", "v2", 2);
    let store = fixture.load("ks", &v1).await;
    fixture.coordinator.set_expected_access_workers(1);
    let mut reg = fixture.coordinator.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    fixture
        .coordinator
        .await_access_workers_ready()
        .await
        .unwrap();
    let coordinator = fixture.coordinator.clone();
    let plan = update("ks", v2.clone());
    let run =
        tokio::spawn(async move { coordinator.execute_plan(&plan, Phase::SteadyState).await });
    match reg.cmd_rx.recv().await.unwrap() {
        KeyspaceAccessCommand::PrepareActivation { done, .. } => done.send(Ok(())).unwrap(),
        _ => panic!("must prepare before publication"),
    }
    // A worker with a live old reader withholds its refresh ack until retirement.
    let KeyspaceAccessCommand::Refresh { done, .. } = reg.cmd_rx.recv().await.unwrap() else {
        panic!("expected publication");
    };
    tokio::time::pause();
    tokio::time::advance(ACCESS_REFRESH_TIMEOUT - Duration::from_secs(1)).await;
    assert!(!run.is_finished());
    tokio::time::advance(Duration::from_secs(1)).await;
    let result = run.await.unwrap();
    assert!(result.fan_out_failed);
    assert!(
        done.send(Ok(())).is_err(),
        "late retirement cannot resume reconciliation"
    );
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    assert_eq!(
        store.lifecycle_state(),
        crate::keyspace_store::KeyspaceLifecycleState::Degraded
    );
    assert!(v1
        .all_files()
        .iter()
        .chain(v2.all_files().iter())
        .all(|file| fixture.path("ks", file).exists()));
}

#[test]
fn progressive_records_cleanup_and_activation_duration_on_success_and_failure() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let fixture = Fixture::new(true, 1);
                let v1 = fixture.version("ks", "v1", 2);
                let v2 = fixture.version("ks", "v2", 2);
                let v3 = fixture.version("ks", "v3", 2);
                fixture.load("ks", &v1).await;
                let result = fixture
                    .coordinator
                    .execute_plan(&update("ks", v2), Phase::SteadyState)
                    .await;
                assert!(!result.had_failed_action);
                fixture.coordinator.set_expected_access_workers(1);
                let mut reg = fixture.coordinator.register_access_worker(0);
                reg.ready_tx.send(Ok(())).unwrap();
                fixture
                    .coordinator
                    .await_access_workers_ready()
                    .await
                    .unwrap();
                let fail_worker = async {
                    let KeyspaceAccessCommand::PrepareActivation { done, .. } =
                        reg.cmd_rx.recv().await.unwrap()
                    else {
                        panic!("expected preparation");
                    };
                    done.send(Err(EngineError::Engine(
                        "injected preparation failure".into(),
                    )))
                    .unwrap();
                };
                let plan = update("ks", v3);
                let (result, ()) = tokio::join!(
                    fixture.coordinator.execute_plan(&plan, Phase::SteadyState),
                    fail_worker
                );
                assert!(result.fan_out_failed);
            });
    });
    let mut phases = std::collections::HashMap::new();
    for (key, _, _, value) in snapshotter.snapshot().into_vec() {
        if key.key().name() != "keyspace.update.phase_duration_seconds" {
            continue;
        }
        if let DebugValue::Histogram(samples) = value {
            let phase = key
                .key()
                .labels()
                .find(|label| label.key() == "phase")
                .unwrap();
            phases.insert(phase.value().to_string(), samples.len());
        }
    }
    assert_eq!(
        phases["cleanup"], 3,
        "startup and both progressive attempts"
    );
    assert_eq!(phases["activating"], 2, "successful and failed activation");
}

#[tokio::test]
async fn progressive_warm_pass_runs_until_the_next_activation_deadline() {
    let fixture = Fixture::with_config(StorageConfig {
        progressive_activation_steady_state: true,
        // Long enough that the deadline is still ahead when the clock is paused.
        activation_interval_steady_state_ms: Some(60_000),
        warm_after_gc: true,
        ..StorageConfig::default()
    });
    let v1 = fixture.version("ks", "v1", 1);
    let v2 = fixture.version("ks", "v2", 1);
    let store = fixture.load("ks", &v1).await;
    store.mark_queried();
    store.flush_query_flag();
    store.assume_resident_for_gc();
    // With the gate taken, only its deadline can end the pass.
    let _gate = Arc::clone(&fixture.coordinator.warm_gate)
        .try_acquire_owned()
        .unwrap();

    let outcome = fixture
        .coordinator
        .execute_plan(&update("ks", v2), Phase::SteadyState)
        .await;
    assert!(!outcome.had_failed_action && !outcome.fan_out_failed);

    let pass = fixture.coordinator.warm_tasks.lock().unwrap().remove("ks");
    let pass = pass.expect("activating the group must start a warm pass");
    let deadline = fixture.coordinator.next_activation.lock().unwrap().unwrap();
    // A paused clock jumps straight to the next timer, so the pass ends at
    // exactly the time it was given.
    tokio::time::pause();
    assert!(tokio::time::Instant::now() < deadline);
    let summary = tokio::time::timeout_at(deadline + Duration::from_millis(10), pass)
        .await
        .expect("the pass must stop at the activation deadline")
        .unwrap();
    assert_eq!(summary, warm::WarmSummary::default());
    assert!(
        tokio::time::Instant::now() >= deadline,
        "the pass must be allowed to run until the deadline"
    );
}

#[tokio::test]
async fn progressive_halt_skips_the_remaining_actions() {
    let fixture = Fixture::new(true, 1);
    let mut plan = ReconciliationPlan::new();
    for name in ["a", "b"] {
        fixture.load(name, &fixture.version(name, "v1", 1)).await;
        plan.push_action(KeyspaceAction::Update {
            keyspace: name.into(),
            files: fixture.version(name, "v2", 1),
        });
    }
    // The worker is gone, so the first keyspace cannot be prepared on it.
    fixture.coordinator.set_expected_access_workers(1);
    let reg = fixture.coordinator.register_access_worker(0);
    reg.ready_tx.send(Ok(())).unwrap();
    let ready = fixture.coordinator.await_access_workers_ready().await;
    ready.unwrap();
    drop(reg.cmd_rx);

    let outcome = fixture
        .coordinator
        .execute_plan(&plan, Phase::SteadyState)
        .await;
    assert!(outcome.fan_out_failed);
    let skipped = "activation halted; action not started";
    let errors: Vec<_> = outcome
        .results
        .iter()
        .map(|r| (r.keyspace.as_str(), r.error.as_deref()))
        .collect();
    let skipped_count = errors.iter().filter(|(_, e)| *e == Some(skipped)).count();
    assert_eq!(skipped_count, 1, "{errors:?}");
    assert!(errors.iter().all(|(_, e)| e.is_some()), "{errors:?}");
    for name in ["a", "b"] {
        let store = fixture.coordinator.get_store(name).unwrap();
        assert_eq!(store.current_version().as_deref(), Some("v1"));
    }
}

#[tokio::test]
async fn progressive_activation_needs_a_positive_interval() {
    for interval in [None, Some(0)] {
        let fixture = Fixture::with_config(StorageConfig {
            progressive_activation_steady_state: true,
            activation_interval_steady_state_ms: interval,
            warm_after_gc: false,
            ..StorageConfig::default()
        });
        let store = fixture.load("ks", &fixture.version("ks", "v1", 1)).await;
        let outcome = fixture
            .coordinator
            .execute_plan(
                &update("ks", fixture.version("ks", "v2", 1)),
                Phase::SteadyState,
            )
            .await;
        assert!(outcome.fan_out_failed);
        assert_eq!(
            outcome.results[0].error.as_deref(),
            Some("engine error: progressive activation requires a positive activation interval")
        );
        assert_eq!(store.current_version().as_deref(), Some("v1"));
    }
}

/// With nothing being served there is no old version to replace step by step.
#[tokio::test]
async fn progressive_update_of_an_empty_store_is_atomic() {
    let fixture = Fixture::new(true, 1);
    let store = fixture.coordinator.create_store("ks".into()).unwrap();
    let v1 = fixture.version("ks", "v1", 2);
    let outcome = fixture
        .coordinator
        .execute_plan(&update("ks", v1.clone()), Phase::SteadyState)
        .await;
    assert!(!outcome.had_failed_action);
    assert_eq!(store.current_version().as_deref(), Some("v1"));
    let snapshot = store.published_snapshot().unwrap().engine_snapshot;
    assert_eq!(
        values(&snapshot, "ks", &v1).await,
        vec![Some(b"v1".to_vec()); 2]
    );
    let paced = *fixture.coordinator.next_activation.lock().unwrap();
    assert!(paced.is_none());
}

#[tokio::test]
async fn progressive_activation_requires_a_served_version() {
    let fixture = Fixture::new(true, 1);
    let v1 = fixture.version("ks", "v1", 1);
    let v2 = fixture.version("ks", "v2", 1);
    let empty = fixture.coordinator.create_store("empty".into()).unwrap();
    let Err(error) = empty.prepare_activation(&v2).await else {
        panic!("there is nothing to replace");
    };
    let expected = "progressive activation requires an existing version";
    assert!(error.to_string().contains(expected), "{error}");
    assert_eq!(empty.consecutive_failures(), 1);

    let store = fixture.load("ks", &v1).await;
    // As many local groups as before, but another start or end; then no local
    // group; then another total.
    let mut moved = v2.clone();
    moved.slot_groups[0].start_slot += 1;
    let mut shortened = v2.clone();
    shortened.slot_groups[0].end_slot -= 1;
    let mut emptied = v2.clone();
    emptied.slot_groups.clear();
    let mut regrouped = v2.clone();
    regrouped.num_slot_groups *= 2;
    for target in [moved, shortened, emptied, regrouped] {
        let Err(error) = store.prepare_activation(&target).await else {
            panic!("groups cannot be swapped one by one");
        };
        let expected = "requires unchanged slot-group count and local assignment";
        assert!(error.to_string().contains(expected), "{error}");
    }

    let mut activation = store.prepare_activation(&v2).await.unwrap();
    let error = empty.activate_next_group(&mut activation).unwrap_err();
    let expected = "engine error: prepared source is no longer published";
    assert_eq!(error.to_string(), expected);
    assert!(!activation.is_complete(), "the group must stay pending");
    assert!(empty.published_snapshot().is_none());
}
