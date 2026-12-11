//! Tests for the per-thread refresh and command-loop logic.
//!
//! Spec contract pinned by these tests (see
//! `docs/specs/coordinator.md` §"Access refresh delivery" and
//! §"Data-plane refresh failure"):
//!
//! - Reuse handle when `snapshot_identifier` is unchanged; open fresh
//!   handle when it changes.
//! - On refresh handle-open failure: keep the old handle so reads stay
//!   available, and report `Err` on the bundled acknowledgement sender.
//! - Multi-keyspace partial failure: a failure on one keyspace must not
//!   block refresh of the others.
//! - On initial registration handle-open failure, return `Err` from
//!   `create_thread_state` so the thread is never promoted.
//! - `command_loop` dispatches `Refresh` to `refresh()` and exits cleanly
//!   when the SPSC sender is dropped.
//!
//! Refresh failure & recovery on the *kept-stale* path is exercised here
//! to lock down the partial-failure invariant: stale reads, SCAN metadata,
//! and retry bookkeeping remain on the last committed snapshot until a
//! replacement handle is opened successfully.
//!
//! All tests run on a fresh `compio` runtime because
//! `KeyspaceAccess` materialization opens runtime-bound engine handles.
use super::*;
use brr_protocol::compute_slot;
use brr_storage::access::{KeyspaceAccess, KeyspaceAccessUpdate, KeyspaceScanner};
use brr_storage::coordinator::access_channel::{ack_channel, spsc_channel};
use brr_storage::test_support::no_poll_coordinator;
use brr_storage::{Coordinator, FileInfo, KeyspaceEngineSnapshot, Sha256Digest};
use bytes::Bytes;
use sha2::Digest;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// Test fixture: a real `Coordinator` rooted in a temp directory, with
/// helpers to load, mutate, and break keyspaces.
///
/// The fixture deliberately does not register an access worker or call
/// `await_access_workers_ready`. Tests drive `ThreadState::refresh` directly so
/// they exercise the per-thread refresh contract in isolation from the
/// coordinator's fan-out machinery.
struct Fixture {
    tmp: TempDir,
    coordinator: Arc<Coordinator>,
}

impl Fixture {
    fn new() -> Self {
        let tmp = TempDir::new().unwrap();
        let coordinator = Arc::new(no_poll_coordinator(tmp.path()));
        Self { tmp, coordinator }
    }

    /// Build an SST in the temp dir, register it with the keyspace, and
    /// run `update` to publish a fresh engine snapshot.
    ///
    /// Each call uses a unique source filename so concurrent versions
    /// can coexist on disk between snapshot capture and `update`.
    async fn load_keyspace(&self, name: &str, version: &str, entries: Vec<(Vec<u8>, Vec<u8>)>) {
        let sst_path = self.tmp.path().join(format!("{name}-{version}.sst"));
        let sst = brr_testutil::sst::create_sst_file(&sst_path, entries).unwrap();
        let content = std::fs::read(&sst).unwrap();
        let checksum = Sha256Digest::from_hash(sha2::Sha256::digest(&content));
        let abs = std::fs::canonicalize(&sst).unwrap();
        let url = format!("file://{}", abs.display());
        let fi = FileInfo::with_digest(&url, checksum, content.len() as u64).unwrap();
        let fileset =
            brr_storage::manifest::VersionedFileSet::single_group(version.to_string(), vec![fi]);
        let store = self
            .coordinator
            .get_store(name)
            .unwrap_or_else(|| self.coordinator.create_ready_store(name.to_string()));
        store
            .update(&fileset, brr_storage::keyspace_store::DownloadMode::Startup)
            .await
            .unwrap();
    }

    /// Capture the current access update — the same shape that
    /// `fan_out_refresh` would deliver.
    fn access_update(&self, worker_slot: usize) -> KeyspaceAccessUpdate<KeyspaceEngineSnapshot> {
        self.coordinator.access_update_for_worker(worker_slot)
    }

    /// Delete every on-disk SST file backing the keyspace's currently
    /// loaded version. A subsequent `open_handle()` will fail with an
    /// IO error, but already-open handles keep serving from their
    /// in-memory file descriptors (Linux unlink semantics).
    fn break_keyspace_files(&self, name: &str) {
        let store = self.coordinator.get_store(name).expect("keyspace loaded");
        let ks_dir: PathBuf = self.tmp.path().join("store").join(name);
        for (digest, _) in store.current_files() {
            let path = ks_dir.join(format!("{}.sst", digest.hex()));
            if path.exists() {
                std::fs::remove_file(path).unwrap();
            }
        }
    }
}

/// Read a value via the production storage access facade.
///
/// Slot is irrelevant for `single_group` SSTs (one group covers all
/// slots), but we compute it from the routing key for parity with the
/// production code path.
async fn get_via_thread(state: &ThreadState, keyspace: &str, key: &[u8]) -> Option<Bytes> {
    let routing_key = format!("{keyspace}:{}", std::str::from_utf8(key).unwrap());
    let slot = compute_slot(routing_key.as_bytes());
    state
        .keyspace_access()
        .get(keyspace, slot, key)
        .await
        .expect("read should not error in tests that expect a value")
}

async fn create_fixture_thread_state(
    fix: &Fixture,
) -> (ThreadState, SpscReceiver<KeyspaceAccessCommand>, usize) {
    let registration = fix.coordinator.register_access_worker(0);
    let worker_slot = registration.worker_slot;
    let (state, rx) = create_thread_state(0, registration, 128).await.unwrap();
    (state, rx, worker_slot)
}

/// Test 1 — C2: a refresh with a new `snapshot_identifier` swaps the
/// data the thread serves.
#[test]
fn refresh_swaps_in_new_snapshot() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;
        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v1".as_slice()),
        );

        // Publish a new snapshot with different content (different file
        // hash → different SnapshotIdentifier).
        fix.load_keyspace(
            "bench",
            "v2",
            vec![(b"key1".to_vec(), b"value_v2".to_vec())],
        )
        .await;

        state.refresh(fix.access_update(worker_slot)).await.unwrap();

        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v2".as_slice()),
            "after refresh, reads must serve from the new snapshot",
        );
    });
}

/// Test 2 — C1: refreshing with the same snapshot identifier is a
/// behavioral no-op. Diff-skip is observable as idempotency: the
/// function still returns `Ok` and reads still serve.
#[test]
fn refresh_is_idempotent_when_snapshot_unchanged() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;

        let snapshot = fix.access_update(worker_slot);
        state.refresh(snapshot.clone()).await.unwrap();
        state.refresh(snapshot).await.unwrap();

        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v1".as_slice()),
        );
    });
}

/// Test 3 — C7: a keyspace newly added to the coordinator becomes
/// readable after refresh.
#[test]
fn refresh_picks_up_added_keyspace() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;

        // Before refresh: only "bench" is in scan_entries.
        let before: Vec<String> = state
            .keyspace_access()
            .scan_entries_by_id()
            .into_iter()
            .map(|(_, name, _)| name)
            .collect();
        assert_eq!(before, vec!["bench"]);

        // Add a new keyspace and refresh.
        fix.load_keyspace(
            "users",
            "v1",
            vec![(b"alice".to_vec(), b"alice_data".to_vec())],
        )
        .await;
        state.refresh(fix.access_update(worker_slot)).await.unwrap();

        // The new keyspace is now readable AND listed in scan_entries.
        assert_eq!(
            get_via_thread(&state, "users", b"alice").await.as_deref(),
            Some(b"alice_data".as_slice()),
        );
        let mut after: Vec<String> = state
            .keyspace_access()
            .scan_entries_by_id()
            .into_iter()
            .map(|(_, name, _)| name)
            .collect();
        after.sort();
        assert_eq!(after, vec!["bench".to_string(), "users".to_string()]);
    });
}

/// Test 4 — C8: a keyspace removed from the coordinator becomes
/// unavailable after refresh.
#[test]
fn refresh_drops_removed_keyspace() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;
        fix.load_keyspace(
            "users",
            "v1",
            vec![(b"alice".to_vec(), b"alice_data".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;
        // Sanity: both readable initially.
        assert!(get_via_thread(&state, "users", b"alice").await.is_some());

        // Remove the keyspace and refresh with a snapshot that no longer
        // includes it.
        fix.coordinator.remove_store_for_test("users");
        state.refresh(fix.access_update(worker_slot)).await.unwrap();

        let value = state
            .keyspace_access()
            .get("users", 0, b"alice")
            .await
            .expect("removed keyspace reads as a miss");
        assert!(
            value.is_none(),
            "removed keyspace must return a miss, got {value:?}",
        );

        let after: Vec<String> = state
            .keyspace_access()
            .scan_entries_by_id()
            .into_iter()
            .map(|(_, name, _)| name)
            .collect();
        assert_eq!(after, vec!["bench"]);
    });
}

/// Test 5 — Gap A: when one keyspace fails to open during refresh,
/// other keyspaces still refresh successfully and the failure is
/// reported via the function return.
///
/// Spec implies this ("thread keeps serving stale handles for
/// availability") but does not state that other keyspaces in the same
/// refresh continue to make progress. A naive `?`-style refactor would
/// silently regress every healthy keyspace whenever one disk hiccups.
#[test]
fn refresh_preserves_other_keyspaces_when_one_fails() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;
        fix.load_keyspace(
            "users",
            "v1",
            vec![(b"alice".to_vec(), b"alice_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;

        // Update both keyspaces — both have new snapshot identifiers.
        fix.load_keyspace(
            "bench",
            "v2",
            vec![(b"key1".to_vec(), b"value_v2".to_vec())],
        )
        .await;
        fix.load_keyspace(
            "users",
            "v2",
            vec![(b"alice".to_vec(), b"alice_v2".to_vec())],
        )
        .await;

        // Break only "users" so its open_handle fails on refresh.
        fix.break_keyspace_files("users");

        let result = state.refresh(fix.access_update(worker_slot)).await;
        assert!(
            result.is_err(),
            "refresh must surface the open failure (got {result:?})",
        );

        // bench refreshed successfully — reads serve the NEW value.
        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v2".as_slice()),
            "healthy keyspace must refresh even when another fails",
        );
        // users kept its stale handle — reads still serve the OLD value.
        assert_eq!(
            get_via_thread(&state, "users", b"alice").await.as_deref(),
            Some(b"alice_v1".as_slice()),
            "failed keyspace must serve stale data, not error",
        );
    });
}

/// Test 6 — C3+C4: when `open_handle` fails for a single keyspace
/// during refresh, the thread keeps serving from the old handle and
/// the function returns `Err`.
#[test]
fn refresh_keeps_stale_handle_on_open_failure() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;
        let old_scan_state = state.keyspace_access().scan("bench").unwrap().scan_state();

        fix.load_keyspace(
            "bench",
            "v2",
            vec![(b"key1".to_vec(), b"value_v2".to_vec())],
        )
        .await;
        fix.break_keyspace_files("bench");

        let result = state.refresh(fix.access_update(worker_slot)).await;
        assert!(result.is_err(), "open failure must surface as Err");

        // The Linux unlinked file is still readable via the old fd held
        // by the kept-stale handle.
        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v1".as_slice()),
            "stale handle must keep serving old data after open failure",
        );
        assert_eq!(
            state
                .keyspace_access()
                .scan("bench")
                .map(|scanner| scanner.scan_state()),
            Some(old_scan_state),
            "failed refresh must not advance SCAN metadata past the kept handle",
        );
    });
}

/// Test 7 — Gap B: after a failed refresh leaves stale state in place,
/// a subsequent refresh with a healthy snapshot recovers and serves
/// the new data.
///
/// Catches a regression where bad committed-snapshot tracking persists across
/// refreshes and prevents the next healthy snapshot from being applied.
#[test]
fn refresh_recovers_after_open_failure() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _rx, worker_slot) = create_fixture_thread_state(&fix).await;

        // First refresh: snapshot is broken, refresh fails.
        fix.load_keyspace(
            "bench",
            "v2",
            vec![(b"key1".to_vec(), b"value_v2".to_vec())],
        )
        .await;
        fix.break_keyspace_files("bench");
        assert!(state.refresh(fix.access_update(worker_slot)).await.is_err());

        // Second refresh: a fresh, healthy snapshot with a *new*
        // snapshot_identifier (different content → different hash).
        fix.load_keyspace(
            "bench",
            "v3",
            vec![(b"key1".to_vec(), b"value_v3".to_vec())],
        )
        .await;
        state
            .refresh(fix.access_update(worker_slot))
            .await
            .expect("recovery refresh must succeed");

        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v3".as_slice()),
            "after recovery, reads must serve the latest snapshot",
        );
    });
}

/// Test 8 — C5: when an initial handle open fails during
/// `create_thread_state`, the function returns `Err` so the server
/// startup path can surface it.
#[test]
fn create_thread_state_propagates_initial_open_failure() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;
        // Break the only keyspace before the thread tries to open it.
        fix.break_keyspace_files("bench");

        let registration = fix.coordinator.register_access_worker(0);
        let result = create_thread_state(0, registration, 128).await;
        assert!(
            result.is_err(),
            "create_thread_state must propagate initial open failure",
        );
    });
}

/// Test 9 — C6: `command_loop` dispatches a `Refresh` command to
/// `refresh()` and exits cleanly when the SPSC sender is dropped.
///
/// Uses a test-owned SPSC pair via `spsc_channel` (the receiver
/// returned by `create_thread_state` corresponds to a sender held
/// inside the coordinator's pending registry, which is not externally
/// reachable). `command_loop` only cares about the receiver it's
/// handed — this lets the test drive refreshes without invoking the
/// coordinator's fan-out machinery.
#[test]
fn command_loop_dispatches_refresh_and_exits_on_close() {
    brr_testutil::uring::start(async {
        let fix = Fixture::new();
        fix.load_keyspace(
            "bench",
            "v1",
            vec![(b"key1".to_vec(), b"value_v1".to_vec())],
        )
        .await;

        let (state, _coord_rx, worker_slot) = create_fixture_thread_state(&fix).await;
        let state = Rc::new(state);

        let (cmd_tx, cmd_rx) = spsc_channel::<KeyspaceAccessCommand>(1);
        let task =
            brr_testutil::uring::spawn_catch_unwind(command_loop(Rc::clone(&state), cmd_rx, 0));

        // Bump the snapshot so refresh has work to do.
        fix.load_keyspace(
            "bench",
            "v2",
            vec![(b"key1".to_vec(), b"value_v2".to_vec())],
        )
        .await;
        let (done_tx, done_rx) = ack_channel::<Result<(), brr_storage::EngineError>>();
        cmd_tx
            .send(KeyspaceAccessCommand::Refresh {
                update: fix.access_update(worker_slot),
                done: done_tx,
            })
            .await
            .unwrap();

        compio::time::timeout(Duration::from_secs(2), done_rx)
            .await
            .expect("command_loop must respond within 2s")
            .expect("done sender must not be dropped")
            .expect("refresh must succeed");
        assert_eq!(
            get_via_thread(&state, "bench", b"key1").await.as_deref(),
            Some(b"value_v2".as_slice()),
            "command_loop must invoke refresh on the thread state",
        );

        // Drop the sender — command_loop must exit cleanly.
        drop(cmd_tx);
        let outcome = compio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("command_loop must exit within 2s of channel close");
        brr_testutil::uring::resume_unwind_on_err(outcome);
    });
}
