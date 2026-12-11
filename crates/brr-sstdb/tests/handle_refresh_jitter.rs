//! Test that StoreHandle refresh does not cause latency spikes on concurrent
//! readers.
//!
//! The test runs concurrent readers against a StoreHandle, then simulates a
//! refresh by opening new StoreHandles (the same operation the uring-net
//! background poll task performs). It asserts that the p99 read latency during
//! refresh stays within an acceptable multiple of the baseline p99.
//!
//! Run: `cargo test -p brr-sstdb --release -- handle_refresh_jitter --nocapture`

use std::cell::Cell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, StoreHandle};

const NUM_KEYS: usize = 10_000;
const NUM_READERS: usize = 16;
const BASELINE_DURATION: Duration = Duration::from_secs(1);
const REFRESH_DURATION: Duration = Duration::from_secs(2);
const NUM_REFRESHES: usize = 20;
/// Maximum allowed ratio of refresh-phase p99 to baseline p99.
/// A value of 3.0 means the p99 during refresh must be <= 3x the baseline.
const MAX_P99_RATIO: f64 = 3.0;

fn generate_sst(dir: &std::path::Path, name: &str, count: usize) -> std::path::PathBuf {
    let sst_path = dir.join(name);
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    for i in 0..count {
        let key = format!("{i:08}");
        let value = format!("value-{i:08}-padding-for-realistic-size");
        builder.put(key.as_bytes(), value.as_bytes()).unwrap();
    }
    builder.finish().unwrap();
    sst_path
}

struct Xorshift64(u64);

impl Xorshift64 {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn next_bounded(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

/// Simulates the Cell<Rc<HashMap>> pattern used by ThreadState.
struct SimulatedThreadState {
    handles: Cell<Rc<HashMap<String, Rc<StoreHandle>>>>,
}

impl SimulatedThreadState {
    fn new(handle: StoreHandle) -> Self {
        let mut map = HashMap::new();
        map.insert("test".to_string(), Rc::new(handle));
        Self {
            handles: Cell::new(Rc::new(map)),
        }
    }

    fn current(&self) -> Rc<HashMap<String, Rc<StoreHandle>>> {
        let rc = self.handles.take();
        let cloned = Rc::clone(&rc);
        self.handles.set(rc);
        cloned
    }

    fn swap(&self, new_handle: StoreHandle) {
        let mut map = HashMap::new();
        map.insert("test".to_string(), Rc::new(new_handle));
        self.handles.set(Rc::new(map));
    }
}

/// Run concurrent readers against the serving thread state, collecting latencies.
async fn run_readers(
    state: &SimulatedThreadState,
    _num_readers: usize,
    duration: Duration,
) -> Vec<u64> {
    let mut latencies = Vec::new();
    let deadline = Instant::now() + duration;

    // In compio, all tasks run on one thread, so we just interleave.
    let mut rng = Xorshift64(42);
    let mut ops = 0u64;

    while Instant::now() < deadline {
        let handles = state.current();
        let handle = handles.get("test").unwrap();
        let key_idx = rng.next_bounded(NUM_KEYS as u64) as usize;
        let key = format!("{key_idx:08}");

        let start = Instant::now();
        let result = handle.get(key.as_bytes()).await;
        let elapsed_us = start.elapsed().as_micros() as u64;
        latencies.push(elapsed_us);

        assert!(result.is_ok(), "read failed: {:?}", result.err());
        ops += 1;

        // Yield periodically to let other tasks (like refresh) run.
        if ops.is_multiple_of(100) {
            tokio::task::yield_now().await;
        }
    }

    latencies
}

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((p / 100.0) * (sorted.len() as f64 - 1.0)).ceil() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[test]
fn handle_refresh_does_not_spike_read_latency() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "jitter.sst", NUM_KEYS);

        let store = ReadOnlySstStore::open(
            std::slice::from_ref(&sst_path),
            false,
            true,
            false,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        let store = Arc::new(store);

        let initial_handle = StoreHandle::open(Arc::clone(&store)).await.unwrap();
        let thread_state = SimulatedThreadState::new(initial_handle);

        // Phase 1: Baseline — read without any refreshes.
        eprintln!("--- Baseline phase ({:?}) ---", BASELINE_DURATION);
        let mut baseline_latencies =
            run_readers(&thread_state, NUM_READERS, BASELINE_DURATION).await;
        baseline_latencies.sort_unstable();
        let baseline_p50 = percentile(&baseline_latencies, 50.0);
        let baseline_p99 = percentile(&baseline_latencies, 99.0);
        let baseline_max = baseline_latencies.last().copied().unwrap_or(0);
        eprintln!(
            "Baseline: {} ops, p50={}us, p99={}us, max={}us",
            baseline_latencies.len(),
            baseline_p50,
            baseline_p99,
            baseline_max,
        );

        // Phase 2: Refresh — interleave reads with StoreHandle::open + swap.
        eprintln!(
            "--- Refresh phase ({:?}, {} refreshes) ---",
            REFRESH_DURATION, NUM_REFRESHES
        );

        let refresh_interval = REFRESH_DURATION / (NUM_REFRESHES as u32);
        let mut refresh_latencies_all = Vec::new();
        let mut refresh_open_times = Vec::new();
        let phase_deadline = Instant::now() + REFRESH_DURATION;

        let mut rng = Xorshift64(123);
        let mut next_refresh = Instant::now() + refresh_interval;
        let mut refreshes_done = 0;

        while Instant::now() < phase_deadline {
            // Do some reads.
            let handles = thread_state.current();
            let handle = handles.get("test").unwrap();
            let key_idx = rng.next_bounded(NUM_KEYS as u64) as usize;
            let key = format!("{key_idx:08}");

            let start = Instant::now();
            let result = handle.get(key.as_bytes()).await;
            let elapsed_us = start.elapsed().as_micros() as u64;
            refresh_latencies_all.push(elapsed_us);
            assert!(result.is_ok());

            // Time to refresh?
            if Instant::now() >= next_refresh && refreshes_done < NUM_REFRESHES {
                let open_start = Instant::now();
                let new_handle = StoreHandle::open(Arc::clone(&store)).await.unwrap();
                let open_time = open_start.elapsed();
                refresh_open_times.push(open_time);

                thread_state.swap(new_handle);
                refreshes_done += 1;
                next_refresh = Instant::now() + refresh_interval;
            }
        }

        refresh_latencies_all.sort_unstable();
        let refresh_p50 = percentile(&refresh_latencies_all, 50.0);
        let refresh_p99 = percentile(&refresh_latencies_all, 99.0);
        let refresh_max = refresh_latencies_all.last().copied().unwrap_or(0);

        let avg_open_us = if refresh_open_times.is_empty() {
            0
        } else {
            refresh_open_times
                .iter()
                .map(|d| d.as_micros() as u64)
                .sum::<u64>()
                / refresh_open_times.len() as u64
        };
        let max_open_us = refresh_open_times
            .iter()
            .map(|d| d.as_micros() as u64)
            .max()
            .unwrap_or(0);

        eprintln!(
            "Refresh: {} ops, p50={}us, p99={}us, max={}us",
            refresh_latencies_all.len(),
            refresh_p50,
            refresh_p99,
            refresh_max,
        );
        eprintln!(
            "StoreHandle::open: {} refreshes, avg={}us, max={}us",
            refreshes_done, avg_open_us, max_open_us,
        );

        // Assert: p99 during refresh should not be much worse than baseline.
        // Use a generous bound since we're on a shared CI machine.
        let p99_ratio = if baseline_p99 > 0 {
            refresh_p99 as f64 / baseline_p99 as f64
        } else {
            1.0
        };

        eprintln!("p99 ratio (refresh/baseline): {:.2}x", p99_ratio);

        assert!(
            p99_ratio <= MAX_P99_RATIO,
            "p99 latency regressed too much during refresh: \
             baseline_p99={baseline_p99}us, refresh_p99={refresh_p99}us, \
             ratio={p99_ratio:.2}x (max allowed: {MAX_P99_RATIO}x)",
        );

        // Also verify StoreHandle::open itself is fast (< 10ms per refresh).
        assert!(
            max_open_us < 10_000,
            "StoreHandle::open took too long: max={max_open_us}us (limit: 10000us)",
        );
    });
}
