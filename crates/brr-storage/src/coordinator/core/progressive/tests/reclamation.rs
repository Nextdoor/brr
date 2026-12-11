//! Cross-runtime integration coverage: real coordinator, SSTs and compio workers.

use super::*;
use std::rc::Rc;

enum Probe {
    ReadNew(crate::access::AckSender<()>),
    ReleaseOld(crate::access::AckSender<()>),
    Stop,
}

struct Worker {
    probes: flume::Sender<Probe>,
    refreshed: flume::Receiver<()>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl Worker {
    fn start(coordinator: &Coordinator, id: usize, key: Vec<u8>, slot: u16) -> Self {
        let registration = coordinator.register_access_worker(id);
        let (probes, requests) = flume::unbounded();
        let (completed, refreshed) = flume::unbounded();
        let join = std::thread::spawn(move || {
            brr_testutil::uring::start_compio(async move {
                let cell = Rc::new(
                    EngineKeyspaceAccessCell::open(id, registration.initial_update, 8)
                        .await
                        .unwrap(),
                );
                let mut old = Some(cell.current());
                registration.ready_tx.send(Ok(())).unwrap();
                let command_cell = cell.clone();
                let mut commands = registration.cmd_rx;
                // The real server also processes refreshes in a separate local
                // task, allowing connection tasks to keep serving while it waits.
                let commands = compio::runtime::spawn(async move {
                    while let Some(command) = commands.recv().await {
                        match command {
                            KeyspaceAccessCommand::PrepareActivation {
                                keyspace,
                                target,
                                done,
                            } => {
                                done.send(command_cell.prepare_activation(keyspace, target).await)
                                    .unwrap();
                            }
                            KeyspaceAccessCommand::Refresh { update, done } => {
                                let result = command_cell.refresh(update).await;
                                assert!(result.is_ok(), "refresh failed: {result:?}");
                                done.send(result).unwrap();
                                completed.send(()).unwrap();
                            }
                            KeyspaceAccessCommand::ReleasePrepared { keyspace, done } => {
                                command_cell.release_prepared(&keyspace);
                                done.send(Ok(())).unwrap();
                            }
                        }
                    }
                });
                while let Ok(probe) = requests.recv_async().await {
                    match probe {
                        Probe::ReadNew(done) => {
                            compio::time::timeout(Duration::from_secs(10), async {
                                loop {
                                    if cell
                                        .current()
                                        .get("ks", slot, &key)
                                        .await
                                        .unwrap()
                                        .as_deref()
                                        == Some(b"v2".as_slice())
                                    {
                                        break;
                                    }
                                    compio::time::sleep(Duration::from_millis(1)).await;
                                }
                            })
                            .await
                            .expect("new view was not published while retirement waited");
                            done.send(()).unwrap();
                        }
                        Probe::ReleaseOld(done) => {
                            let previous = old.take().unwrap();
                            assert_eq!(
                                previous.get("ks", slot, &key).await.unwrap().as_deref(),
                                Some(b"v1".as_slice())
                            );
                            drop(previous);
                            done.send(()).unwrap();
                        }
                        Probe::Stop => break,
                    }
                }
                drop(commands);
            });
        });
        Self {
            probes,
            refreshed,
            join: Some(join),
        }
    }

    async fn probe(&self, command: fn(crate::access::AckSender<()>) -> Probe) {
        let (done, result) = crate::access::ack_channel();
        self.probes.send(command(done)).unwrap();
        tokio::time::timeout(Duration::from_secs(15), result)
            .await
            .unwrap()
            .unwrap();
    }

    async fn wait_refreshed(&self) {
        tokio::time::timeout(Duration::from_secs(15), self.refreshed.recv_async())
            .await
            .unwrap()
            .unwrap();
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.probes.send(Probe::Stop);
        if let Some(join) = self.join.take() {
            if let Err(panic) = join.join() {
                if !std::thread::panicking() {
                    std::panic::resume_unwind(panic);
                }
            }
        }
    }
}

fn mapping_count(path: &std::path::Path) -> usize {
    std::fs::read_to_string("/proc/self/maps")
        .unwrap()
        .lines()
        .filter(|line| line.contains(path.to_str().unwrap()))
        .count()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_reads_continue_while_two_workers_retire_before_gc() {
    for progressive in [false, true] {
        for enable_mmap in [false, true] {
            let fixture = Fixture::with_mmap(progressive, 1, enable_mmap);
            let v1 = fixture.version("ks", "v1", 1);
            let v2 = fixture.version("ks", "v2", 1);
            fixture.load("ks", &v1).await;
            let coordinator = fixture.coordinator.clone();
            coordinator.set_expected_access_workers(2);
            let key = keys("ks", 0, 16383).remove(0);
            let slot = compute_slot(&[b"ks:", key.as_slice()].concat());
            let workers: Vec<_> = (0..2)
                .map(|id| Worker::start(&coordinator, id, key.clone(), slot))
                .collect();
            coordinator.await_access_workers_ready().await.unwrap();
            let old_path = fixture.path("ks", &v1.slot_groups[0].base[0]);
            assert_eq!(mapping_count(&old_path), if enable_mmap { 2 } else { 0 });

            let c = coordinator.clone();
            let run =
                tokio::spawn(
                    async move { c.execute_plan(&update("ks", v2), Phase::SteadyState).await },
                );
            for worker in &workers {
                worker.probe(Probe::ReadNew).await;
            }
            assert!(
                !run.is_finished(),
                "serving must switch before retirement completes"
            );
            assert!(old_path.exists(), "GC must wait for old readers");
            workers[0].probe(Probe::ReleaseOld).await;
            workers[0].wait_refreshed().await;
            assert_eq!(mapping_count(&old_path), usize::from(enable_mmap));
            assert!(
                !run.is_finished(),
                "one worker cannot release the all-worker GC barrier"
            );
            assert!(old_path.exists());
            workers[1].probe(Probe::ReadNew).await;
            workers[1].probe(Probe::ReleaseOld).await;
            let outcome = tokio::time::timeout(Duration::from_secs(15), run)
                .await
                .unwrap()
                .unwrap();
            assert!(!outcome.fan_out_failed && !outcome.had_failed_action);
            assert_eq!(
                mapping_count(&old_path),
                0,
                "ack must follow actual unmapping"
            );
            assert!(
                !old_path.exists(),
                "GC runs after every worker and unmap completes"
            );
            for worker in &workers {
                worker.probe(Probe::ReadNew).await;
            }
        }
    }
}

#[test]
fn removal_publishes_before_retirement_and_unchanged_refresh_does_not_wait() {
    brr_testutil::uring::start(async {
        let fixture = Fixture::with_mmap(false, 1, true);
        let v1 = fixture.version("ks", "v1", 1);
        fixture.load("ks", &v1).await;
        let cell =
            EngineKeyspaceAccessCell::open(0, fixture.coordinator.access_update_for_worker(0), 8)
                .await
                .unwrap();
        let old = cell.current();
        // A retained old view must not deadlock an unchanged refresh.
        compio::time::timeout(
            Duration::from_secs(5),
            cell.refresh(fixture.coordinator.access_update_for_worker(0)),
        )
        .await
        .unwrap()
        .unwrap();
        let mut removed = fixture.coordinator.access_update_for_worker(0);
        removed.keyspaces.clear();
        let mut refresh = Box::pin(cell.refresh(removed));
        assert!(poll!(refresh.as_mut()).is_pending());
        assert!(cell.current().scan("ks").is_none());
        let path = fixture.path("ks", &v1.slot_groups[0].base[0]);
        assert_eq!(mapping_count(&path), 1);
        drop(old);
        compio::time::timeout(Duration::from_secs(5), refresh)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mapping_count(&path), 0);
    });
}

#[test]
fn partial_preparation_failure_reclaims_opened_mappings_and_keeps_old_view() {
    brr_testutil::uring::start(async {
        let fixture = Fixture::with_mmap(true, 1, true);
        let v1 = fixture.version("ks", "v1", 2);
        let v2 = fixture.version("ks", "v2", 2);
        let store = fixture.load("ks", &v1).await;
        let cell =
            EngineKeyspaceAccessCell::open(0, fixture.coordinator.access_update_for_worker(0), 8)
                .await
                .unwrap();
        let prepared = store.prepare_activation(&v2).await.unwrap();
        std::fs::remove_file(fixture.path("ks", &v2.slot_groups[1].base[0])).unwrap();
        assert!(cell
            .prepare_activation("ks".into(), prepared.snapshot.clone())
            .await
            .is_err());
        brr_sstfile::MmapReclaimer::shared()
            .unwrap()
            .drain()
            .await
            .unwrap();
        assert_eq!(
            mapping_count(&fixture.path("ks", &v2.slot_groups[0].base[0])),
            0
        );
        for group in &v1.slot_groups {
            let key = &keys("ks", group.start_slot, group.end_slot)[0];
            let slot = compute_slot(&[b"ks:", key.as_slice()].concat());
            assert_eq!(
                cell.current()
                    .get("ks", slot, key)
                    .await
                    .unwrap()
                    .as_deref(),
                Some(b"v1".as_slice())
            );
            assert_eq!(mapping_count(&fixture.path("ks", &group.base[0])), 1);
        }
    });
}
