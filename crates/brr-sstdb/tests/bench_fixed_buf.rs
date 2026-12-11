//! Uring read path stress test.
//!
//! Runs a random GET workload against SST files using the uring block reader
//! with alloc-per-read buffers.
//!
//! Run:
//!   cargo test -p brr-sstdb --release -- bench_uring_reads --ignored --nocapture

use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, StoreHandle};
use brr_testutil::SstBuilder;
use hdrhistogram::Histogram;

const NUM_KEYS: usize = 100_000;
const VALUE_SIZE: usize = 128;
const TARGET_SST_SIZE: usize = 4 * 1024 * 1024;
const CACHE_SIZE: u64 = 64 * 1024; // 64 KB — force ~99% cache miss
const WARMUP: Duration = Duration::from_secs(1);
const MEASURE: Duration = Duration::from_secs(3);
const CONCURRENCY: usize = 64;
const NUM_ROUNDS: usize = 3;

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

fn generate_test_ssts(dir: &Path) -> Vec<PathBuf> {
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(rocksdb::DBCompressionType::None);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);

    let value = vec![b'v'; VALUE_SIZE];
    let mut sst_paths = Vec::new();
    let mut current_size = 0usize;
    let mut file_idx = 0usize;
    let mut builder = SstBuilder::new(dir.join(format!("sst_{file_idx:04}.sst")), &opts).unwrap();

    for i in 0..NUM_KEYS {
        let key = format!("k{i:08}");
        builder.put(key.as_bytes(), &value).unwrap();
        current_size += key.len() + VALUE_SIZE;
        if current_size >= TARGET_SST_SIZE {
            sst_paths.push(builder.finish().unwrap());
            current_size = 0;
            file_idx += 1;
            builder = SstBuilder::new(dir.join(format!("sst_{file_idx:04}.sst")), &opts).unwrap();
        }
    }
    if current_size > 0 {
        sst_paths.push(builder.finish().unwrap());
    }
    sst_paths
}

async fn run_connections(
    handle: Rc<StoreHandle>,
    keys: Rc<Vec<Vec<u8>>>,
    concurrency: usize,
    warmup: Duration,
    measure: Duration,
) -> Histogram<u64> {
    let mut join_handles = Vec::with_capacity(concurrency);
    for i in 0..concurrency {
        let seed = 0xdeadbeef_u64.wrapping_add(i as u64);
        let s = Rc::clone(&handle);
        let k = Rc::clone(&keys);
        join_handles.push(compio::runtime::spawn(async move {
            let mut rng = Xorshift64(seed);
            let mut hist = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
            let start = Instant::now();
            let warmup_end = start + warmup;
            let deadline = warmup_end + measure;
            loop {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let measuring = now >= warmup_end;
                let idx = rng.next_bounded(k.len() as u64) as usize;
                let t = Instant::now();
                std::hint::black_box(s.get(&k[idx]).await.unwrap());
                if measuring {
                    let _ = hist.record(t.elapsed().as_micros() as u64);
                }
            }
            hist
        }));
    }
    let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
    for h in join_handles {
        use std::ops::AddAssign;
        merged.add_assign(h.await.expect("connection task panicked or cancelled"));
    }
    merged
}

fn process_read_bytes() -> Option<u64> {
    let io = std::fs::read_to_string("/proc/self/io").ok()?;
    for line in io.lines() {
        if let Some(value) = line.strip_prefix("read_bytes:") {
            return value.trim().parse().ok();
        }
    }
    None
}

fn format_us(us: u64) -> String {
    if us < 1_000 {
        format!("{us}us")
    } else {
        format!("{:.1}ms", us as f64 / 1_000.0)
    }
}

#[test]
#[ignore]
fn bench_uring_reads() {
    let tmpdir = tempfile::Builder::new()
        .prefix("bench_uring_")
        .tempdir()
        .unwrap();

    eprintln!();
    eprintln!("=== Uring read path stress test ===");
    eprintln!(
        "{NUM_KEYS} keys, {VALUE_SIZE}B values, {}KB cache, concurrency={CONCURRENCY}",
        CACHE_SIZE / 1024
    );
    eprintln!(
        "Warmup: {}s, Measure: {}s, Rounds: {NUM_ROUNDS}",
        WARMUP.as_secs(),
        MEASURE.as_secs()
    );

    eprintln!("Generating SST files...");
    let sst_paths = generate_test_ssts(tmpdir.path());
    eprintln!("Generated {} SST files", sst_paths.len());

    let keys: Vec<Vec<u8>> = (0..NUM_KEYS)
        .map(|i| format!("k{i:08}").into_bytes())
        .collect();

    eprintln!();
    eprintln!(
        "{:<8} {:>10} {:>8} {:>8} {:>8} {:>8} {:>10}",
        "round", "ops/sec", "p50", "p99", "p999", "max", "disk_rds"
    );
    eprintln!("{}", "-".repeat(68));

    for round in 0..NUM_ROUNDS {
        let result = std::thread::Builder::new()
            .name("uring-bench".into())
            .spawn({
                let sst_paths = sst_paths.clone();
                let keys = keys.clone();
                move || {
                    brr_testutil::uring::start(async move {
                        let store = ReadOnlySstStore::open(
                            &sst_paths,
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
                        let handle = StoreHandle::open(store).await.unwrap();
                        let handle = Rc::new(handle);
                        let keys = Rc::new(keys);

                        let before = process_read_bytes();
                        let hist =
                            run_connections(handle, keys, CONCURRENCY, WARMUP, MEASURE).await;
                        let after = process_read_bytes();
                        let disk_reads = match (before, after) {
                            (Some(b), Some(a)) => a.saturating_sub(b) / 4096,
                            _ => 0,
                        };

                        (hist, disk_reads)
                    })
                }
            })
            .unwrap()
            .join()
            .unwrap();

        let (hist, disk_reads) = result;
        let ops_per_sec = hist.len() as f64 / MEASURE.as_secs_f64();
        eprintln!(
            "{:<8} {:>10.0} {:>8} {:>8} {:>8} {:>8} {:>10}",
            format!("R{round}"),
            ops_per_sec,
            format_us(hist.value_at_quantile(0.50)),
            format_us(hist.value_at_quantile(0.99)),
            format_us(hist.value_at_quantile(0.999)),
            format_us(hist.max()),
            disk_reads,
        );
    }
}
