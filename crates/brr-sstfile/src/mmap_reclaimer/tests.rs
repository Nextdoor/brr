use super::*;

use std::future::Future;
use std::io::Write;
use std::path::Path;
use std::time::Duration;

fn fixture() -> (tempfile::NamedTempFile, Mmap) {
    filled_fixture(0)
}

fn filled_fixture(value: u8) -> (tempfile::NamedTempFile, Mmap) {
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(&[value; 8192]).unwrap();
    // SAFETY: this fixture is never changed or truncated while mapped.
    #[allow(unsafe_code)]
    let mapping = unsafe { memmap2::MmapOptions::new().map(file.as_file()).unwrap() };
    (file, mapping)
}

fn is_mapped(path: &Path) -> bool {
    std::fs::read_to_string("/proc/self/maps")
        .unwrap()
        .contains(path.to_str().unwrap())
}

fn paused() -> (MmapReclaimer, mpsc::Receiver<Work>) {
    let (sender, receiver) = mpsc::channel();
    (MmapReclaimer(Arc::new(Inner { sender })), receiver)
}

#[tokio::test]
async fn handoff_does_not_unmap_and_fence_waits_for_background_cleanup() {
    let (file, mapping) = fixture();
    let (reclaimer, receiver) = paused();
    reclaimer.retire(mapping, 0);
    assert!(
        is_mapped(file.path()),
        "handoff must not unmap on the caller"
    );

    let mut fence = Box::pin(reclaimer.drain());
    assert!(
        std::future::poll_fn(|cx| { std::task::Poll::Ready(fence.as_mut().poll(cx).is_pending()) })
            .await
    );

    // A separate thread owns both destruction and completion. The paused
    // receiver above makes this a deterministic ordering test, not a timing test.
    let worker = std::thread::spawn(move || reclaim(receiver));
    tokio::time::timeout(Duration::from_secs(5), fence)
        .await
        .unwrap()
        .unwrap();
    assert!(
        !is_mapped(file.path()),
        "fence must follow the actual unmap"
    );
    drop(reclaimer);
    worker.join().unwrap();
}

#[test]
fn queued_work_keeps_reclaimer_alive_and_drains_after_last_owner() {
    let (file, mapping) = fixture();
    let (reclaimer, receiver) = paused();
    let weak = Arc::downgrade(&reclaimer.0);
    reclaimer.retire(mapping, 0);
    drop(reclaimer);
    assert!(
        weak.upgrade().is_some(),
        "pending work must retain the owner"
    );

    std::thread::spawn(move || reclaim(receiver))
        .join()
        .unwrap();
    assert!(!is_mapped(file.path()));
    assert!(
        weak.upgrade().is_none(),
        "drained reclaimer must release its owner"
    );
}

#[tokio::test]
async fn cancelling_a_fence_does_not_cancel_cleanup() {
    let (file, mapping) = fixture();
    let (reclaimer, receiver) = paused();
    reclaimer.retire(mapping, 0);
    let mut fence = Box::pin(reclaimer.drain());
    std::future::poll_fn(|cx| {
        assert!(fence.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    drop(fence);
    let worker = std::thread::spawn(move || reclaim(receiver));
    tokio::time::timeout(Duration::from_secs(5), reclaimer.drain())
        .await
        .unwrap()
        .unwrap();
    assert!(!is_mapped(file.path()));
    drop(reclaimer);
    worker.join().unwrap();
}

#[tokio::test]
async fn stopped_reclaimer_fails_retirement() {
    let (reclaimer, receiver) = paused();
    drop(receiver);
    assert!(reclaimer.drain().await.is_err());
}

#[tokio::test]
async fn reclaimer_that_stops_during_a_fence_fails_the_fence() {
    let (reclaimer, receiver) = paused();
    let mut fence = Box::pin(reclaimer.drain());
    std::future::poll_fn(|cx| {
        assert!(fence.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    // The fence is queued. Stopping now discards it unanswered.
    drop(receiver);
    let err = tokio::time::timeout(Duration::from_secs(5), fence)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(err.to_string(), "mmap reclaimer stopped during retirement");
}

#[tokio::test]
async fn stopped_reclaimer_never_falls_back_to_unmapping_on_the_caller() {
    let (file, mapping) = fixture();
    let address = mapping.as_ptr();
    let len = mapping.len();
    let (reclaimer, receiver) = paused();
    drop(receiver);
    reclaimer.retire(mapping, 0);
    assert!(is_mapped(file.path()));
    assert!(reclaimer.drain().await.is_err());
    // SAFETY: retire deliberately retained this exact range after the injected
    // receiver failure. No reader owns or accesses it; release it once here so
    // the failure-path test does not leak a mapping into the rest of the suite.
    #[allow(unsafe_code)]
    let result = unsafe { libc::munmap(address.cast_mut().cast(), len) };
    assert_eq!(result, 0);
    assert!(!is_mapped(file.path()));
}

#[test]
fn shared_reclaimer_reuses_live_instance() {
    let first = MmapReclaimer::shared().unwrap();
    let second = MmapReclaimer::shared().unwrap();
    assert!(Arc::ptr_eq(&first.0, &second.0));
}

/// Runs explicitly under TSan in CI: several workers hand off mappings and
/// await independent fences while reading a still-live replacement mapping.
#[test]
fn concurrent_retirement_preserves_live_reads_and_drains_after_last_owner() {
    const WORKERS: usize = 4;
    const GENERATIONS: usize = 32;
    let timeout = Duration::from_secs(15);
    // Finish fallible fixture setup before starting barrier participants.
    let fixtures: Vec<_> = (0..WORKERS)
        .map(|_| {
            let current = filled_fixture(0x42);
            let retiring: Vec<_> = (0..GENERATIONS).map(|_| filled_fixture(0xa5)).collect();
            (current, retiring)
        })
        .collect();
    let (reclaimer, receiver) = paused();
    let weak = Arc::downgrade(&reclaimer.0);
    let (stopped, completed) = mpsc::channel();
    // The production reclaim loop runs independently of every producer.
    let cleanup = std::thread::spawn(move || {
        reclaim(receiver);
        stopped.send(()).unwrap();
    });
    let start = std::sync::Barrier::new(WORKERS);
    std::thread::scope(|scope| {
        for ((current_file, current), retiring) in fixtures {
            let reclaimer = reclaimer.clone();
            let start = &start;
            scope.spawn(move || {
                // No fallible worker setup or assertions precede this barrier.
                start.wait();
                brr_testutil::uring::start_compio(async {
                    for (file, mapping) in retiring {
                        for offset in [0, 4096, 8191] {
                            assert_eq!(mapping[offset], 0xa5);
                        }
                        reclaimer.retire(mapping, 0);
                        let mut fence = Box::pin(reclaimer.drain());
                        compio::time::timeout(
                            timeout,
                            std::future::poll_fn(|cx| {
                                // These loads can overlap other workers' handoffs
                                // and destruction on the reclamation thread.
                                for offset in [0, 4096, 8191] {
                                    assert_eq!(current[offset], 0x42);
                                }
                                fence.as_mut().poll(cx)
                            }),
                        )
                        .await
                        .unwrap()
                        .unwrap();
                        assert!(!is_mapped(file.path()), "fence preceded unmapping");
                        assert!(is_mapped(current_file.path()), "live mapping retired");
                    }
                    reclaimer.retire(current, 0);
                    compio::time::timeout(timeout, reclaimer.drain())
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(!is_mapped(current_file.path()));
                });
            });
        }
        // Only the workers and queued work now own the reclaimer. No control
        // owner or final control-thread fence may be needed to keep it alive.
        drop(reclaimer);
    });
    completed.recv_timeout(timeout).unwrap();
    cleanup.join().unwrap();
    assert!(
        weak.upgrade().is_none(),
        "last queued owner was not released"
    );
}

#[test]
fn worker_reader_hands_off_mapping_and_closes_local_descriptor() {
    let (file, initial_mapping) = fixture();
    drop(initial_mapping);
    let (reclaimer, receiver) = paused();
    brr_testutil::uring::start_compio(async {
        let reader = crate::UringBlockReader::open_with_reclaimer(
            file.path(),
            42,
            false,
            true,
            reclaimer.clone(),
        )
        .await
        .unwrap();
        assert!(is_mapped(file.path()));
        drop(reader);
        assert!(
            is_mapped(file.path()),
            "worker drop must only transfer ownership"
        );
    });
    // Exactly one mapping was transferred; its descriptor is not part of Work.
    let work = receiver.try_recv().unwrap();
    assert!(work.mapping.is_some());
    assert!(receiver.try_recv().is_err());
    let open_fds = std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target == file.path())
        .count();
    assert_eq!(
        open_fds, 1,
        "only the fixture's own file descriptor may remain"
    );
    std::thread::spawn(move || drop(work)).join().unwrap();
    assert!(!is_mapped(file.path()));
}

#[test]
fn disabled_direct_io_and_empty_readers_do_not_enqueue_unmaps() {
    let (file, initial_mapping) = fixture();
    drop(initial_mapping);
    let (reclaimer, receiver) = paused();
    brr_testutil::uring::start_compio(async {
        for (direct_io, enable_mmap) in [(false, false), (true, true)] {
            let reader = crate::UringBlockReader::open_with_reclaimer(
                file.path(),
                42,
                direct_io,
                enable_mmap,
                reclaimer.clone(),
            )
            .await
            .unwrap();
            drop(reader);
        }
        file.as_file().set_len(0).unwrap();
        let reader = crate::UringBlockReader::open_with_reclaimer(
            file.path(),
            42,
            false,
            true,
            reclaimer.clone(),
        )
        .await
        .unwrap();
        drop(reader);
    });
    assert!(!is_mapped(file.path()));
    assert!(receiver.try_recv().is_err());
}
