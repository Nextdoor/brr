//! Unit tests for the paced warm pass.
//!
//! Ordinary tests assert what the pass controls — how many bytes it advises,
//! that it stops at its budget, and that it yields to shutdown.
//! `posix_fadvise(WILLNEED)` is advisory and asynchronous, and some filesystems
//! never report residency at all. The ignored proof below checks actual cache
//! coverage on a measurable filesystem with enough free memory, independently
//! of the advised-byte accounting.
//!
//! Tests that depend on residency inject the probe, so they run the same
//! everywhere. The two that check the real probe need an observably cold file
//! and create it with `O_DIRECT`, the state a freshly downloaded SST is in in
//! production: never page-cache-resident.

use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::time::Duration;

use super::*;

/// Alignment for `O_DIRECT` writes: one page covers every practical logical
/// block size.
const DIRECT_ALIGN: usize = 4096;

/// Write `len` bytes to `dir/name` with `O_DIRECT`, mirroring a production
/// download: the resulting file has no pages in the cache, so a warm pass's
/// residency probe sees it cold and advises it.
///
/// Returns `None` when the environment cannot produce an observably cold file:
/// the filesystem rejects `O_DIRECT` (tmpfs) *and* `cachestat(2)` works there,
/// meaning a buffered fallback would look resident and the pass would skip it.
/// Callers skip the test — the behavior under test is unobservable. When
/// cachestat is unavailable the buffered fallback is fine: the probe returns
/// `None` for every chunk and the pass advises regardless.
fn temp_cold_sst(dir: &tempfile::TempDir, name: &str, len: usize) -> Option<(PathBuf, u64)> {
    let path = dir.path().join(name);
    let direct = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .custom_flags(libc::O_DIRECT)
        .open(&path);
    let file = match direct {
        Ok(mut f) => {
            // O_DIRECT needs an aligned buffer and a block-multiple length;
            // write whole blocks, then trim to the requested size. (The trim
            // itself dirties the final partial page — the kernel zeroes the
            // block tail in-cache — which the eviction below drops again.)
            let blocks = len.div_ceil(DIRECT_ALIGN) * DIRECT_ALIGN;
            let buf = vec![0x11u8; blocks + DIRECT_ALIGN];
            let off = buf.as_ptr().align_offset(DIRECT_ALIGN);
            f.write_all(&buf[off..off + blocks]).unwrap();
            f.set_len(len as u64).unwrap();
            f
        }
        Err(_) => {
            let mut f = std::fs::File::create(&path).unwrap();
            f.write_all(&vec![0x11u8; len]).unwrap();
            f
        }
    };
    // Whatever pages the write path left behind, flush and drop them. Clean
    // pages are invalidated synchronously; on filesystems where eviction is
    // impossible (tmpfs — the pages *are* the file) the check below bails.
    file.sync_all().unwrap();
    #[allow(unsafe_code)]
    unsafe {
        use std::os::unix::io::AsRawFd;
        libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
    }
    if brr_sstfile::pagecache::resident_bytes(&file, len as u64).unwrap_or(0) > 0 {
        // Measurably resident despite eviction: the pass would skip every
        // chunk, so the behavior under test is unobservable here.
        return None;
    }
    Some((path, len as u64))
}

/// Buffered-write variant for files whose residency the test does not depend
/// on (or wants: the carried-over file in the budget test).
fn temp_sst(dir: &tempfile::TempDir, name: &str, len: usize) -> (PathBuf, u64) {
    let path = dir.path().join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(&vec![0x11u8; len]).unwrap();
    f.flush().unwrap();
    (path, len as u64)
}

fn request(files: Vec<(PathBuf, u64)>, budget_bytes: u64, rate: u64) -> WarmRequest {
    WarmRequest {
        keyspace: "test_ns".to_string(),
        files,
        budget_bytes,
        rate_bytes_per_sec: rate,
        metrics: KeyspaceWarmMetrics::new("test_ns"),
    }
}

fn stat(nr_cache: u64, len: u64) -> Option<CacheStat> {
    let nr_pages = len.div_ceil(brr_sstfile::pagecache::page_size() as u64);
    Some(CacheStat {
        nr_cache: nr_cache.min(nr_pages),
        nr_recently_evicted: 0,
        nr_pages,
    })
}

/// Run a pass that sees every file as cold.
async fn run_cold(
    request: WarmRequest,
    gate: Arc<Semaphore>,
    shutdown_rx: Option<watch::Receiver<bool>>,
) -> WarmSummary {
    run_with_probe(
        request,
        gate,
        shutdown_rx,
        Arc::new(|_, _, _, len| stat(0, len)),
    )
    .await
}

/// A very high rate so pacing never dominates test wall time.
const FAST: u64 = 1 << 40;

/// Check that a full warm pass leaves no holes between readahead hints.
///
/// Linux may cap each WILLNEED request below the requested length. Advancing
/// by that larger length silently skips pages even though advised_bytes reaches
/// the budget. Exercise the production loop and measure every file afterward.
///
/// Run on a disk-backed filesystem with working cachestat and enough cache for
/// 64 MiB. For example, from the repository root:
/// `direnv exec . env TMPDIR=/scratch cargo test -p brr-storage proof_warm_pass_populates_all_files -- --ignored --nocapture`
#[cfg(target_os = "linux")]
#[tokio::test]
#[ignore = "requires measurable disk-backed page cache and 64 MiB of free memory; set TMPDIR"]
async fn proof_warm_pass_populates_all_files() {
    let dir = tempfile::TempDir::new().unwrap();
    assert!(
        brr_sstfile::pagecache::probe_cachestat_in(dir.path()),
        "TMPDIR must support page-cache residency measurement"
    );
    let files: Vec<_> = ["a.sst", "b.sst", "c.sst", "d.sst"]
        .into_iter()
        .map(|name| {
            temp_cold_sst(&dir, name, 16 * 1024 * 1024)
                .expect("the proof requires observably cold files")
        })
        .collect();
    let budget: u64 = files.iter().map(|(_, size)| size).sum();
    let summary = run(
        request(files.clone(), budget, 200 * 1024 * 1024),
        Arc::new(Semaphore::new(1)),
        None,
    )
    .await;
    assert_eq!(summary.advised_bytes, budget);
    assert_eq!(summary.files_warmed, files.len());

    // Hints are asynchronous. Wait for residency without reading the files,
    // which would populate the very gaps this proof needs to detect.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let resident: Vec<_> = files
            .iter()
            .map(|(path, size)| {
                let file = std::fs::File::open(path).unwrap();
                brr_sstfile::pagecache::resident_bytes(&file, *size)
                    .expect("residency measurement must remain available")
            })
            .collect();
        let complete = resident
            .iter()
            .zip(&files)
            .all(|(resident, (_, size))| resident == size);
        if complete || Instant::now() >= deadline {
            println!(
                "hint_bytes={CHUNK_BYTES} advised_bytes={} resident_bytes_by_file={resident:?}",
                summary.advised_bytes,
            );
            assert!(complete, "the warm pass left cold pages between hints");
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn test_warm_pass_advises_up_to_the_budget() {
    let dir = tempfile::TempDir::new().unwrap();
    // Three cold files of 4 MiB each; budget covers only the first 6 MiB.
    let files = ["a.sst", "b.sst", "c.sst"]
        .map(|name| temp_sst(&dir, name, 4 * 1024 * 1024))
        .to_vec();
    let budget = 6 * 1024 * 1024;

    let gate = Arc::new(Semaphore::new(1));
    let summary = run_cold(request(files, budget, FAST), gate, None).await;

    // Exactly the budget, not the 12 MiB the version contains.
    assert_eq!(summary.advised_bytes, budget);
    // 6 MiB spans the first file entirely and part of the second; the third is
    // never opened.
    assert_eq!(summary.files_touched, 2);
    assert!(!summary.stopped_for_shutdown);
}

/// A pass waits after every chunk but the last, so that it holds its rate
/// without delaying the next keyspace's pass.
#[tokio::test(start_paused = true)]
async fn test_warm_pass_paces_between_chunks() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![temp_sst(&dir, "a.sst", 4 * CHUNK_BYTES as usize)];
    let (_tx, rx) = watch::channel(false);
    for shutdown_rx in [None, Some(rx)] {
        let started = tokio::time::Instant::now();
        // One chunk per ten seconds.
        let request = request(files.clone(), 3 * CHUNK_BYTES, CHUNK_BYTES / 10);
        let summary = run_cold(request, Arc::new(Semaphore::new(1)), shutdown_rx).await;
        assert_eq!(summary.advised_bytes, 3 * CHUNK_BYTES);
        assert_eq!(started.elapsed().as_secs(), 20);
    }
}

#[tokio::test]
async fn test_warm_pass_handles_a_budget_larger_than_the_version() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![temp_sst(&dir, "small.sst", 1024)];
    // Budget far exceeds the only file; the pass must terminate at EOF rather
    // than spinning trying to spend the rest.
    let gate = Arc::new(Semaphore::new(1));
    let summary = run_cold(request(files, 64 * 1024 * 1024, FAST), gate, None).await;

    assert_eq!(summary.advised_bytes, 1024, "must stop at end of file");
    assert_eq!(summary.files_touched, 1);
}

#[tokio::test]
async fn test_warm_pass_skips_missing_files_without_failing() {
    let dir = tempfile::TempDir::new().unwrap();
    let present = temp_sst(&dir, "present.sst", 64 * 1024);
    // A path that was GC'd out from under us must be skipped, not fatal.
    let missing = (dir.path().join("gone.sst"), 64 * 1024);

    let gate = Arc::new(Semaphore::new(1));
    let summary = run_cold(
        request(vec![missing, present], 128 * 1024, FAST),
        gate,
        None,
    )
    .await;

    // The missing file contributes nothing but does not abort the pass; the
    // present one is still warmed.
    assert_eq!(summary.files_touched, 1);
    assert_eq!(summary.advised_bytes, 64 * 1024);
}

#[tokio::test]
async fn test_warm_pass_returns_immediately_when_already_shutting_down() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![temp_sst(&dir, "a.sst", 8 * 1024 * 1024)];
    let (tx, rx) = watch::channel(true); // already signalled

    let gate = Arc::new(Semaphore::new(1));
    // A slow rate would make a full pass take a long time; shutdown must
    // short-circuit before any pacing happens.
    let summary = tokio::time::timeout(
        Duration::from_secs(5),
        run(request(files, 8 * 1024 * 1024, 1), gate, Some(rx)),
    )
    .await
    .expect("a pass that starts shut down must return promptly");

    assert!(summary.stopped_for_shutdown);
    assert_eq!(summary.advised_bytes, 0, "must not advise anything");
    drop(tx);
}

#[tokio::test]
async fn test_warm_pass_stops_mid_run_on_shutdown() {
    let dir = tempfile::TempDir::new().unwrap();
    let len = 4 * CHUNK_BYTES;
    let files = vec![temp_sst(&dir, "big.sst", len as usize)];
    let (tx, rx) = watch::channel(false);

    // Shutdown arrives while the first chunk is being handled. At 1 byte/s the
    // pause after it would last days, so only the signal can end the pass.
    let probe = move |_: &Path, _: &std::fs::File, _, len| {
        tx.send(true).unwrap();
        stat(0, len)
    };
    let (recorder, request) = counted_request(files, len, 1);
    let summary = tokio::time::timeout(
        Duration::from_secs(10),
        run_with_probe(
            request,
            Arc::new(Semaphore::new(1)),
            Some(rx),
            Arc::new(probe),
        ),
    )
    .await
    .expect("shutdown must interrupt pacing");

    assert!(summary.stopped_for_shutdown);
    assert_eq!(
        summary.advised_bytes, CHUNK_BYTES,
        "the chunk in progress finishes and no other starts"
    );
    assert_one_shutdown_skip(&recorder);
}

#[tokio::test]
async fn test_warm_gate_serializes_passes() {
    let dir = tempfile::TempDir::new().unwrap();
    let files_a = vec![temp_sst(&dir, "a.sst", 1024 * 1024)];
    let files_b = vec![temp_sst(&dir, "b.sst", 1024 * 1024)];

    // One permit shared by both passes: the second cannot start until the first
    // releases. This is what keeps the configured rate a global ceiling when
    // sibling keyspaces update together.
    let gate = Arc::new(Semaphore::new(1));
    let held = Arc::clone(&gate).acquire_owned().await.unwrap();

    let a = tokio::spawn(run(
        request(files_a, 1024 * 1024, FAST),
        Arc::clone(&gate),
        None,
    ));
    let b = tokio::spawn(run(request(files_b, 1024 * 1024, FAST), gate, None));

    // Neither can proceed while we hold the only permit.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!a.is_finished(), "pass ran without acquiring the gate");
    assert!(!b.is_finished(), "pass ran without acquiring the gate");

    drop(held);
    tokio::time::timeout(Duration::from_secs(10), async {
        a.await.unwrap();
        b.await.unwrap();
    })
    .await
    .expect("both passes must complete once the gate is released");
}

/// A pass holds the only permit until it is done, not just while it starts.
#[tokio::test]
async fn test_warm_pass_holds_the_gate_while_it_runs() {
    use std::sync::Mutex;

    let dir = tempfile::TempDir::new().unwrap();
    let len = 3 * CHUNK_BYTES;
    let files = vec![temp_sst(&dir, "a.sst", len as usize)];
    let gate = Arc::new(Semaphore::new(1));
    let permits_during_pass = Arc::new(Mutex::new(Vec::new()));

    let probe = {
        let gate = Arc::clone(&gate);
        let seen = Arc::clone(&permits_during_pass);
        move |_: &Path, _: &std::fs::File, _, len| {
            seen.lock().unwrap().push(gate.available_permits());
            stat(0, len)
        }
    };
    let summary = run_with_probe(
        request(files, len, FAST),
        Arc::clone(&gate),
        None,
        Arc::new(probe),
    )
    .await;

    assert_eq!(summary.advised_bytes, len);
    assert_eq!(
        *permits_during_pass.lock().unwrap(),
        [0, 0, 0],
        "another pass could have started while this one was running"
    );
    assert_eq!(gate.available_permits(), 1, "the permit must be returned");
}

/// Resident chunks are skipped without spending budget; a chunk with any page
/// missing is still advised.
#[tokio::test]
async fn test_only_fully_resident_chunks_are_skipped() {
    let dir = tempfile::TempDir::new().unwrap();
    let size = 3 * CHUNK_BYTES;
    // The resident file comes first and is as large as the whole budget, so
    // charging for it would stop the pass before the other file is opened.
    let files = ["resident.sst", "mixed.sst"]
        .map(|name| temp_sst(&dir, name, size as usize))
        .to_vec();

    // The mixed file's chunks are partly resident, resident, and cold.
    let probed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let probe = {
        let probed = Arc::clone(&probed);
        move |path: &Path, _: &std::fs::File, offset, len| {
            let name = path.file_name().unwrap().to_str().unwrap().to_string();
            let resident_file = name == "resident.sst";
            probed.lock().unwrap().push((name, offset, len));
            match offset / CHUNK_BYTES {
                _ if resident_file => stat(u64::MAX, len),
                0 => stat(1, len),
                1 => stat(u64::MAX, len),
                _ => stat(0, len),
            }
        }
    };
    let summary = run_with_probe(
        request(files, size, FAST),
        Arc::new(Semaphore::new(1)),
        None,
        Arc::new(probe),
    )
    .await;

    assert_eq!(
        summary,
        WarmSummary {
            advised_bytes: 2 * CHUNK_BYTES,
            files_touched: 2,
            files_warmed: 1,
            stopped_for_shutdown: false,
        }
    );
    let expected: Vec<_> = ["resident.sst", "mixed.sst"]
        .into_iter()
        .flat_map(|name| {
            (0..3).map(move |chunk| (name.to_string(), chunk * CHUNK_BYTES, CHUNK_BYTES))
        })
        .collect();
    assert_eq!(*probed.lock().unwrap(), expected);
}

#[test]
fn test_pace_delay_tracks_the_configured_rate() {
    // 8 MiB at 8 MiB/s is one second.
    assert_eq!(
        pace_delay(8 * 1024 * 1024, 8 * 1024 * 1024),
        Duration::from_secs(1)
    );
    // Half the rate, twice the wait.
    assert_eq!(
        pace_delay(8 * 1024 * 1024, 4 * 1024 * 1024),
        Duration::from_secs(2)
    );
    // A zero rate must not divide by zero; treat it as unpaced.
    assert_eq!(pace_delay(1024, 0), Duration::ZERO);
    assert_eq!(pace_delay(0, 1024), Duration::ZERO);
}

/// Already-resident chunks must not be charged against the budget.
///
/// The version being warmed is not all new: the content store dedups by
/// SHA-256, so files carried over from the previous version were never
/// collected and are still warm — and are not part of the hole the budget
/// measures. If they consumed budget, a few carried-over files early in the
/// manifest could exhaust it and the genuinely cold new files would never be
/// warmed.
///
/// The same check against the real probe; `test_only_fully_resident_chunks_are_skipped`
/// covers the logic everywhere.
///
/// Skipped where the filesystem does not report residency (some sandbox and
/// overlay mounts return zero for freshly written files), since then nothing
/// looks resident and there is nothing to skip.
#[tokio::test]
async fn test_resident_chunks_do_not_consume_budget() {
    let dir = tempfile::TempDir::new().unwrap();
    let (carried_path, carried_size) = temp_sst(&dir, "carried.sst", 8 * 1024 * 1024);

    // Read the carried-over file back so its pages are cache-resident, then
    // confirm the filesystem actually reports that; otherwise this test has
    // nothing to observe.
    let _ = std::fs::read(&carried_path).unwrap();
    let probe = {
        let f = std::fs::File::open(&carried_path).unwrap();
        brr_sstfile::pagecache::resident_bytes(&f, carried_size)
    };
    if probe.unwrap_or(0) == 0 {
        eprintln!("SKIPPED: the temp directory does not report cached pages");
        return;
    }

    let Some((fresh_path, fresh_size)) = temp_cold_sst(&dir, "fresh.sst", 4 * 1024 * 1024) else {
        eprintln!("SKIPPED: the temp directory cannot hold an uncached file");
        return;
    };

    // Budget covers only the fresh file. With the carried-over file first in
    // manifest order, a pass that charged for resident bytes would spend the
    // whole budget on it and never reach the fresh one.
    let summary = run(
        request(
            vec![(carried_path, carried_size), (fresh_path, fresh_size)],
            fresh_size,
            FAST,
        ),
        Arc::new(Semaphore::new(1)),
        None,
    )
    .await;

    // Charging for the first file would have spent the budget before the second
    // one was opened.
    assert_eq!(summary.files_touched, 2);
    assert_eq!(
        summary.files_warmed, 1,
        "only the non-resident file should have been advised"
    );
    assert!(
        summary.advised_bytes <= fresh_size,
        "resident bytes must not be charged, advised {}",
        summary.advised_bytes
    );
}

/// A request whose metrics go to the returned recorder: the request resolves
/// its counters when it is built.
fn counted_request(
    files: Vec<(PathBuf, u64)>,
    budget: u64,
    rate: u64,
) -> (metrics_util::debugging::DebuggingRecorder, WarmRequest) {
    let recorder = metrics_util::debugging::DebuggingRecorder::new();
    let request = metrics::with_local_recorder(&recorder, || request(files, budget, rate));
    (recorder, request)
}

fn assert_one_shutdown_skip(recorder: &metrics_util::debugging::DebuggingRecorder) {
    let counted = recorder.snapshotter().snapshot().into_vec();
    let skips: Vec<_> = counted
        .iter()
        .filter(|(key, _, _, value)| {
            key.key().name() == "keyspace.warm.skipped_total"
                && *value != metrics_util::debugging::DebugValue::Counter(0)
        })
        .collect();
    let [(key, _, _, value)] = skips[..] else {
        panic!("{skips:?}");
    };
    assert!(key.key().labels().any(|l| l.value() == "shutdown"));
    assert_eq!(*value, metrics_util::debugging::DebugValue::Counter(1));
}

#[tokio::test]
async fn test_a_closed_gate_counts_as_shutdown() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![temp_sst(&dir, "a.sst", 1024)];
    let gate = Arc::new(Semaphore::new(1));
    gate.close();

    let (recorder, request) = counted_request(files, 1024, FAST);
    let summary = run_cold(request, gate, None).await;
    let stopped = WarmSummary {
        stopped_for_shutdown: true,
        ..WarmSummary::default()
    };
    assert_eq!(summary, stopped);
    assert_one_shutdown_skip(&recorder);
}

/// A pass can wait for its turn until after the shutdown.
#[tokio::test]
async fn test_a_pass_that_gets_its_turn_after_shutdown_does_nothing() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![temp_sst(&dir, "a.sst", 1024)];
    let gate = Arc::new(Semaphore::new(1));
    let turn = Arc::clone(&gate).acquire_owned().await.unwrap();
    let (tx, rx) = watch::channel(false);

    let (recorder, request) = counted_request(files, 1024, FAST);
    let mut pass = std::pin::pin!(run_cold(request, gate, Some(rx)));
    assert!(futures::poll!(&mut pass).is_pending());
    tx.send(true).unwrap();
    drop(turn);
    let stopped = WarmSummary {
        stopped_for_shutdown: true,
        ..WarmSummary::default()
    };
    assert_eq!(pass.await, stopped, "no file may be opened");
    assert_one_shutdown_skip(&recorder);
}

/// Resident chunks are skipped without a pause, so shutdown has to be noticed
/// between them too.
#[tokio::test]
async fn test_shutdown_stops_a_pass_over_resident_chunks() {
    let dir = tempfile::TempDir::new().unwrap();
    let len = 3 * CHUNK_BYTES;
    let files = vec![temp_sst(&dir, "warm.sst", len as usize)];
    let (tx, rx) = watch::channel(false);
    let probes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let probe = {
        let probes = Arc::clone(&probes);
        move |_: &Path, _: &std::fs::File, _, len| {
            probes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tx.send(true).unwrap();
            stat(u64::MAX, len)
        }
    };

    let (recorder, request) = counted_request(files, len, FAST);
    let summary = run_with_probe(
        request,
        Arc::new(Semaphore::new(1)),
        Some(rx),
        Arc::new(probe),
    )
    .await;
    assert!(summary.stopped_for_shutdown);
    assert_one_shutdown_skip(&recorder);
    assert_eq!(summary.advised_bytes, 0);
    assert_eq!(probes.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[tokio::test]
async fn test_a_file_that_cannot_be_opened_does_not_end_the_pass() {
    let dir = tempfile::TempDir::new().unwrap();
    let files = vec![
        temp_sst(&dir, "a.sst", 1000),
        (dir.path().join("gone.sst"), 1000),
        temp_sst(&dir, "b.sst", 500),
    ];
    let request = request(files, 1200, FAST);
    let summary = run_cold(request, Arc::new(Semaphore::new(1)), None).await;
    assert_eq!(summary.files_touched, 2);
    // The missing file uses up none of the budget.
    assert_eq!(summary.advised_bytes, 1200);
}
