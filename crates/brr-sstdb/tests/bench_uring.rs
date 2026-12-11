//! io_uring SSTable reader NVME benchmark.
//!
//! Exercises brr-sstfile ReadOnlySstStore (io_uring) vs RocksDB under
//! realistic server-like workloads: many concurrent "connections" each doing
//! sequential single-key GETs against SST storage with a tiny block cache to
//! force real disk I/O.
//!
//! Run: `cargo test -p brr-sstfile --release -- bench_uring_on_nvme --nocapture`

use std::ops::AddAssign;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use brr_sstdb::{ReadOnlySstStore, StoreHandle};
use brr_testutil::SstBuilder;
use hdrhistogram::Histogram;

// ─── Constants ────────────────────────────────────────────────────────────

const NUM_KEYS: usize = 500_000;
const VALUE_SIZE: usize = 128;
const TARGET_SST_SIZE: usize = 4 * 1024 * 1024; // 4 MB
const CACHE_SIZE: u64 = 64 * 1024; // 64 KB — forces ~99% cache miss

const WARMUP: Duration = Duration::from_secs(2);
const MEASURE: Duration = Duration::from_secs(5);

const CONCURRENCY_LEVELS: &[usize] = &[1, 16, 64, 256, 1024];
const URING_THREADS_DEFAULT: usize = 4;
const THREAD_SCALING: &[usize] = &[1, 2, 4, 8];
const THREAD_SCALING_CONCURRENCY: usize = 256;

// ─── Xorshift64 PRNG ─────────────────────────────────────────────────────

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

// ─── SST generation ───────────────────────────────────────────────────────

fn make_sst_options() -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(rocksdb::DBCompressionType::None);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);
    opts
}

fn generate_test_ssts(dir: &Path) -> Vec<PathBuf> {
    let opts = make_sst_options();
    let value = vec![b'v'; VALUE_SIZE];

    let mut sst_paths = Vec::new();
    let mut current_size = 0usize;
    let mut file_idx = 0usize;

    let mut builder = SstBuilder::new(dir.join(format!("sst_{file_idx:04}.sst")), &opts).unwrap();

    for i in 0..NUM_KEYS {
        let key = format!("k{i:08}");
        let entry_size = key.len() + VALUE_SIZE;

        builder.put(key.as_bytes(), &value).unwrap();
        current_size += entry_size;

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

fn generate_keys() -> Vec<Vec<u8>> {
    (0..NUM_KEYS)
        .map(|i| format!("k{i:08}").into_bytes())
        .collect()
}

// ─── Connection runners ───────────────────────────────────────────────────

async fn run_uring_connection(
    store: std::rc::Rc<StoreHandle>,
    keys: std::rc::Rc<Vec<Vec<u8>>>,
    seed: u64,
    warmup: Duration,
    measure: Duration,
) -> Histogram<u64> {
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

        let idx = rng.next_bounded(keys.len() as u64) as usize;
        let t = Instant::now();
        std::hint::black_box(store.get(&keys[idx]).await.unwrap());
        if measuring {
            let _ = hist.record(t.elapsed().as_micros() as u64);
        }
    }
    hist
}

async fn run_rocksdb_connection(
    db: Arc<rocksdb::DB>,
    keys: Arc<Vec<Vec<u8>>>,
    seed: u64,
    warmup: Duration,
    measure: Duration,
) -> Histogram<u64> {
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

        let idx = rng.next_bounded(keys.len() as u64) as usize;
        let t = Instant::now();
        // RocksDB get is synchronous; in the uring runtime there's no
        // spawn_blocking, so we just call it directly.
        std::hint::black_box(db.get(&keys[idx]).unwrap());
        if measuring {
            let _ = hist.record(t.elapsed().as_micros() as u64);
        }
    }
    hist
}

// ─── Scenario runners ─────────────────────────────────────────────────────

struct ScenarioResult {
    ops: u64,
    hist: Histogram<u64>,
}

/// Run uring scenario on `num_threads` separate uring threads, each with
/// `concurrency / num_threads` connections.
fn run_uring_scenario(
    sst_paths: &[PathBuf],
    keys: &[Vec<u8>],
    concurrency: usize,
    num_threads: usize,
) -> ScenarioResult {
    let per_thread = concurrency.max(num_threads) / num_threads;
    let handles: Vec<_> = (0..num_threads)
        .map(|thread_id| {
            let sst_paths = sst_paths.to_owned();
            let keys = keys.to_owned();
            std::thread::Builder::new()
                .name(format!("uring-bench-{thread_id}"))
                .spawn(move || {
                    brr_testutil::uring::start(async move {
                        let store = std::rc::Rc::new(
                            ReadOnlySstStore::open_with_handle(&sst_paths, false, true)
                                .await
                                .unwrap(),
                        );
                        let keys = std::rc::Rc::new(keys);
                        let mut join_handles = Vec::with_capacity(per_thread);
                        for i in 0..per_thread {
                            let seed =
                                0xdeadbeef_u64.wrapping_add((thread_id * per_thread + i) as u64);
                            let s = std::rc::Rc::clone(&store);
                            let k = std::rc::Rc::clone(&keys);
                            join_handles.push(compio::runtime::spawn(async move {
                                run_uring_connection(s, k, seed, WARMUP, MEASURE).await
                            }));
                        }
                        let mut merged =
                            Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
                        for h in join_handles {
                            merged.add_assign(
                                h.await.expect("connection task panicked or cancelled"),
                            );
                        }
                        merged
                    })
                })
                .unwrap()
        })
        .collect();

    let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
    for h in handles {
        merged.add_assign(h.join().unwrap());
    }

    ScenarioResult {
        ops: merged.len(),
        hist: merged,
    }
}

fn run_rocksdb_scenario(
    sst_paths: &[PathBuf],
    keys: &[Vec<u8>],
    concurrency: usize,
    db_dir: &Path,
) -> ScenarioResult {
    // RocksDB scenario runs on a tokio multi-threaded runtime.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        opts.set_use_direct_reads(true);
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_block_cache(&rocksdb::Cache::new_lru_cache(CACHE_SIZE as usize));
        opts.set_block_based_table_factory(&block_opts);
        let db = rocksdb::DB::open(&opts, db_dir).unwrap();
        let mut ingest_opts = rocksdb::IngestExternalFileOptions::default();
        ingest_opts.set_move_files(false);
        db.ingest_external_file_opts(
            &ingest_opts,
            sst_paths.iter().map(PathBuf::as_path).collect::<Vec<_>>(),
        )
        .unwrap();
        let db = Arc::new(db);
        let keys = Arc::new(keys.to_vec());

        let mut handles = Vec::with_capacity(concurrency);
        for i in 0..concurrency {
            let seed = 0xdeadbeef_u64.wrapping_add(i as u64);
            handles.push(tokio::spawn(run_rocksdb_connection(
                Arc::clone(&db),
                Arc::clone(&keys),
                seed,
                WARMUP,
                MEASURE,
            )));
        }

        let mut merged = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
        for h in handles {
            merged.add_assign(h.await.unwrap());
        }

        ScenarioResult {
            ops: merged.len(),
            hist: merged,
        }
    })
}

// ─── Display helpers ──────────────────────────────────────────────────────

fn format_us(us: u64) -> String {
    if us < 1_000 {
        format!("{us}us")
    } else if us < 1_000_000 {
        format!("{:.1}ms", us as f64 / 1_000.0)
    } else {
        format!("{:.2}s", us as f64 / 1_000_000.0)
    }
}

fn format_ops(ops_per_sec: f64) -> String {
    if ops_per_sec >= 1_000_000.0 {
        format!("{:.2}M", ops_per_sec / 1_000_000.0)
    } else if ops_per_sec >= 1_000.0 {
        format!("{:.1}K", ops_per_sec / 1_000.0)
    } else {
        format!("{:.0}", ops_per_sec)
    }
}

fn result_cells(r: &ScenarioResult) -> String {
    let ops_per_sec = r.ops as f64 / MEASURE.as_secs_f64();
    format!(
        "{:>9} {:>8} {:>8} {:>8} {:>8}",
        format_ops(ops_per_sec),
        format_us(r.hist.value_at_quantile(0.50)),
        format_us(r.hist.value_at_quantile(0.99)),
        format_us(r.hist.value_at_quantile(0.999)),
        format_us(r.hist.max()),
    )
}

// ─── Main benchmark ───────────────────────────────────────────────────────

#[test]
#[ignore] // Multi-minute NVME benchmark; run explicitly with: cargo test -p brr-sstdb --release -- bench_uring_on_nvme --ignored --nocapture
fn bench_uring_on_nvme() {
    let tmpdir = if Path::new("/run/docker/tmp").is_dir() {
        tempfile::Builder::new()
            .prefix("bench_uring_")
            .tempdir_in("/run/docker/tmp")
            .unwrap()
    } else {
        tempfile::Builder::new()
            .prefix("bench_uring_")
            .tempdir()
            .unwrap()
    };

    eprintln!();
    eprintln!("brr-sstfile io_uring NVME benchmark");
    eprintln!(
        "{NUM_KEYS} keys, {VALUE_SIZE}B values, {}KB cache, O_DIRECT",
        CACHE_SIZE / 1024
    );

    eprintln!("Generating SST files...");
    let sst_paths = generate_test_ssts(tmpdir.path());
    eprintln!(
        "SST files: {} on {}",
        sst_paths.len(),
        tmpdir.path().display()
    );
    eprintln!(
        "Warmup: {}s, Measurement: {}s",
        WARMUP.as_secs(),
        MEASURE.as_secs()
    );

    let keys = generate_keys();

    // ── Sweep 1: Backend comparison ───────────────────────────────────────
    eprintln!();
    eprintln!("=== Backend comparison ({URING_THREADS_DEFAULT} uring threads) ===");

    let col = "ops/s      p50      p99     p999      max";
    eprintln!(
        "  {:>4} | {:>41} | {:>41}",
        "conc",
        format!("uring {col}"),
        format!("rocks-dir {col}"),
    );
    eprintln!("{}", "-".repeat(100));

    for &conc in CONCURRENCY_LEVELS {
        let uring = run_uring_scenario(&sst_paths, &keys, conc, URING_THREADS_DEFAULT);

        let rocks_dir = tmpdir.path().join(format!("rocks_c{conc}"));
        let rocks = run_rocksdb_scenario(&sst_paths, &keys, conc, &rocks_dir);

        eprintln!(
            "  {:>4} | {} | {}",
            conc,
            result_cells(&uring),
            result_cells(&rocks),
        );
    }

    // ── Sweep 2: Uring thread scaling ─────────────────────────────────────
    eprintln!();
    eprintln!("=== Uring thread scaling (concurrency={THREAD_SCALING_CONCURRENCY}) ===");
    eprintln!(
        "{:>7} | {:>9} {:>8} {:>8} {:>8} {:>8}",
        "threads", "ops/sec", "p50", "p99", "p999", "max"
    );
    eprintln!("{}", "-".repeat(58));

    for &threads in THREAD_SCALING {
        let r = run_uring_scenario(&sst_paths, &keys, THREAD_SCALING_CONCURRENCY, threads);
        let ops_per_sec = r.ops as f64 / MEASURE.as_secs_f64();
        eprintln!(
            "{:>7} | {:>9} {:>8} {:>8} {:>8} {:>8}",
            threads,
            format_ops(ops_per_sec),
            format_us(r.hist.value_at_quantile(0.50)),
            format_us(r.hist.value_at_quantile(0.99)),
            format_us(r.hist.value_at_quantile(0.999)),
            format_us(r.hist.max()),
        );
    }

    eprintln!();
}
