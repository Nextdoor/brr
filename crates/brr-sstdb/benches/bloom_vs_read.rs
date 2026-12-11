//! Micro-benchmark: bloom probe cost vs the resident (page-cache) SST read.
//!
//! Today the read path only probes the bloom filter after the in-memory
//! sources (block cache, resident mmap) miss, so a resident lookup pays the
//! cachestat(2) residency probe + block search even for keys the bloom could
//! have rejected. Moving the bloom before the in-memory check would add a
//! probe to every resident hit and save the whole resident read on bloom
//! negatives. This bench measures the pieces of that trade:
//!
//!   1. `bloom probe (present)` — cost added to every hit if bloom goes first
//!   2. `bloom probe (absent)`  — cost paid before saving work on a negative
//!   3. `cachestat probe`       — the residency syscall a negative would skip
//!   4. `resident lookup`       — residency probe + borrow + checksum +
//!      decompress + parse + in-block search (the current in-memory hit path)
//!   5. `store.get() warm`      — end-to-end resident GET for context
//!
//! Values are per-op means over 256-op batches (percentiles are of batch
//! means, not single ops — cheap ops can't be timed individually).
//!
//! The fixture must live on a filesystem where cachestat(2) works — NOT
//! overlayfs, where it reports zero residency and the resident path never
//! triggers. Set BRR_BENCH_DIR (defaults to /scratch when present).
//!
//! Run with:
//!   BRR_BENCH_DIR=/scratch cargo bench -p brr-sstdb --bench bloom_vs_read

use std::os::unix::io::AsRawFd;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

use brr_sstdb::{ReadOnlySstStore, StoreHandle};
use brr_sstfile::pagecache;
use brr_sstfile::{
    get_in_block, try_read_resident_block, BlockHandle, BlockMeta, DecompressContext,
    EntrySizeLimits, GetResult, SstReader, UringBlockReader,
};
use brr_testutil::sst::SstBuilder;
use hdrhistogram::Histogram;
use tempfile::TempDir;

// ─── CPU pinning ──────────────────────────────────────────────────────────

/// Pin the calling thread to a specific CPU core for stable benchmarks.
#[cfg(target_os = "linux")]
fn pin_to_cpu(cpu: usize) -> bool {
    #[allow(unsafe_code)]
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_SET(cpu, &mut set);
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set) == 0
    }
}

#[cfg(not(target_os = "linux"))]
fn pin_to_cpu(_cpu: usize) -> bool {
    false
}

/// Default core for the benchmark thread (override with BRR_BENCH_CPU).
const DEFAULT_BENCH_CPU: usize = 2;

// ─── Constants ────────────────────────────────────────────────────────────

const NUM_KEYS: usize = 1_000_000;
const VALUE_SIZE: usize = 128;

/// Ops per timing batch. Percentiles below are of batch means.
const BATCH: usize = 256;
/// Precomputed per-op inputs, indexed by `n & (PRECOMP - 1)`.
const PRECOMP: usize = 1 << 16;

// ─── PRNG ─────────────────────────────────────────────────────────────────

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

// ─── Histogram helpers ────────────────────────────────────────────────────

fn new_hist() -> Histogram<u64> {
    Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap()
}

fn format_ns(ns: u64) -> String {
    if ns < 1_000 {
        format!("{ns}ns")
    } else if ns < 1_000_000 {
        format!("{:.1}us", ns as f64 / 1_000.0)
    } else {
        format!("{:.2}ms", ns as f64 / 1_000_000.0)
    }
}

fn print_hist(label: &str, hist: &Histogram<u64>) {
    eprintln!(
        "  {:<42} {:>8} {:>8} {:>8} {:>8}  (mean={:.0}ns)",
        label,
        format_ns(hist.value_at_quantile(0.50)),
        format_ns(hist.value_at_quantile(0.95)),
        format_ns(hist.value_at_quantile(0.99)),
        format_ns(hist.max()),
        hist.mean(),
    );
}

/// Time `op` in batches of [`BATCH`], recording the per-op mean of each
/// measured batch. `op` receives a monotonically increasing op counter.
fn run_batched(warmup_batches: usize, batches: usize, mut op: impl FnMut(usize)) -> Histogram<u64> {
    let mut hist = new_hist();
    let mut n = 0usize;
    for s in 0..warmup_batches + batches {
        let start = Instant::now();
        for _ in 0..BATCH {
            op(n);
            n += 1;
        }
        let per_op = (start.elapsed().as_nanos() as u64 / BATCH as u64).max(1);
        if s >= warmup_batches {
            hist.record(per_op).unwrap();
        }
    }
    hist
}

// ─── Fixture ──────────────────────────────────────────────────────────────

struct CompressionConfig {
    name: &'static str,
    compression: rocksdb::DBCompressionType,
    max_dict_bytes: i32,
    zstd_train_bytes: i32,
}

const CONFIGS: &[CompressionConfig] = &[
    CompressionConfig {
        name: "none",
        compression: rocksdb::DBCompressionType::None,
        max_dict_bytes: 0,
        zstd_train_bytes: 0,
    },
    CompressionConfig {
        name: "zstd+dict",
        compression: rocksdb::DBCompressionType::Zstd,
        max_dict_bytes: 16384,
        zstd_train_bytes: 1_048_576,
    },
];

fn make_sst_options(config: &CompressionConfig) -> rocksdb::Options {
    let mut opts = rocksdb::Options::default();
    opts.set_compression_type(config.compression);
    if config.max_dict_bytes > 0 {
        opts.set_compression_options(-14, 6, 0, config.max_dict_bytes);
        opts.set_zstd_max_train_bytes(config.zstd_train_bytes);
    }
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);
    opts
}

fn present_key(i: usize) -> Vec<u8> {
    format!("bench:key{i:07}").into_bytes()
}

/// Absent key that sorts adjacent to a present key, so lookups distribute
/// uniformly across index blocks and bloom partitions (a shared prefix or
/// suffix outside the key range would hammer one partition).
fn absent_key(i: usize) -> Vec<u8> {
    format!("bench:key{i:07}x").into_bytes()
}

/// Half-compressible value: JSON-ish header + key echo + random tail.
fn make_value(rng: &mut Xorshift64, key: &[u8], i: usize) -> Vec<u8> {
    let mut val = format!("{{\"id\":{i},\"type\":\"record\",\"ver\":1}}").into_bytes();
    while val.len() < VALUE_SIZE / 2 {
        val.extend_from_slice(key);
    }
    val.truncate(VALUE_SIZE / 2);
    while val.len() < VALUE_SIZE {
        val.extend_from_slice(&rng.next().to_le_bytes());
    }
    val.truncate(VALUE_SIZE);
    val
}

fn fixture_dir() -> TempDir {
    if let Ok(dir) = std::env::var("BRR_BENCH_DIR") {
        return TempDir::new_in(dir).unwrap();
    }
    // /tmp is often overlayfs (cachestat reports zero residency there), so
    // prefer /scratch when the host has one.
    if std::path::Path::new("/scratch").is_dir() {
        return TempDir::new_in("/scratch").unwrap();
    }
    TempDir::new().unwrap()
}

fn build_fixture(config: &CompressionConfig) -> (TempDir, PathBuf) {
    let dir = fixture_dir();
    assert!(
        pagecache::probe_cachestat_in(dir.path()),
        "cachestat(2) unusable in {} — the resident path would never trigger. \
         Set BRR_BENCH_DIR to a non-overlayfs filesystem.",
        dir.path().display()
    );

    let path = dir.path().join("bench.sst");
    let opts = make_sst_options(config);
    let mut builder = SstBuilder::new(&path, &opts).unwrap();
    let mut rng = Xorshift64(0xfeedface);
    for i in 0..NUM_KEYS {
        let key = present_key(i);
        let value = make_value(&mut rng, &key, i);
        builder.put(&key, &value).unwrap();
    }
    builder.finish().unwrap();

    let disk_mb = std::fs::metadata(&path).unwrap().len() as f64 / (1024.0 * 1024.0);
    eprintln!(
        "  Fixture: {NUM_KEYS} keys x {VALUE_SIZE}B, {disk_mb:.1} MB on disk ({}) at {}",
        config.name,
        path.display()
    );
    (dir, path)
}

// ─── Benchmark body (runs on the pinned uring thread) ─────────────────────

async fn run_benchmarks(config: &CompressionConfig, path: &PathBuf) {
    // Warm the page cache: one buffered sweep of the whole file.
    std::fs::read(path).unwrap();

    let reader = UringBlockReader::open(path, false, true).await.unwrap();
    let mut sst = SstReader::open_with_filters(reader, true).await.unwrap();
    let entries: Vec<(Vec<u8>, BlockHandle)> = sst.take_data_block_entries().unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("fixture must carry a bloom filter");
    let dict = sst.take_prepared_dict();
    let footer = sst.footer();
    let reader = sst.reader();
    let limits = EntrySizeLimits::default();
    let file = std::fs::File::open(path).unwrap();
    let fd = file.as_raw_fd();

    eprintln!(
        "  Data blocks: {}, bloom heap: {:.1} KB",
        entries.len(),
        bloom.heap_size() as f64 / 1024.0
    );

    // Resolve a key to its data block the same way the index does: first
    // separator >= key.
    let resolve = |key: &[u8]| -> BlockHandle {
        let idx = entries
            .partition_point(|(sep, _)| sep.as_slice() < key)
            .min(entries.len() - 1);
        entries[idx].1
    };

    // Precomputed per-op inputs: uniform random present/absent keys and their
    // block handles, so key formatting and index resolution stay out of the
    // timed region (in production the index resolve happens before the bloom
    // in either ordering, so it cancels out of the comparison).
    let mut rng = Xorshift64(0xdeadbeef);
    let mut lookups: Vec<(Vec<u8>, BlockHandle)> = Vec::with_capacity(PRECOMP);
    let mut absents: Vec<Vec<u8>> = Vec::with_capacity(PRECOMP);
    for _ in 0..PRECOMP {
        let i = rng.next_bounded(NUM_KEYS as u64) as usize;
        let key = present_key(i);
        let handle = resolve(&key);
        lookups.push((key, handle));
        absents.push(absent_key(i));
    }

    // Sanity: the resident path must actually trigger, or every number below
    // is a lie. Checked on a sample of real block handles post-warmup.
    for (_, handle) in lookups.iter().take(64) {
        assert!(
            try_read_resident_block(reader, footer, *handle, true).is_some(),
            "warmed block not resident — is the fixture on overlayfs or under memory pressure?"
        );
    }

    let mut ctx = DecompressContext::new().unwrap();

    // Full resident lookup: residency probe + borrow + (checksum) + decompress
    // + trailer parse + in-block search. Mirrors try_use_resident_data_block.
    let mut resident_get = |key: &[u8], handle: BlockHandle, verify: bool| -> GetResult {
        let (body, compression) = try_read_resident_block(reader, footer, handle, verify)
            .expect("block fell out of the page cache mid-benchmark")
            .unwrap();
        let data = ctx
            .decompress_into_buf(body, compression, dict.as_ref())
            .unwrap();
        let meta = BlockMeta::parse(data, false, false).unwrap();
        get_in_block(data, &meta, key, &limits).unwrap()
    };

    // Sanity: lookups actually find their keys.
    for (key, handle) in lookups.iter().take(64) {
        assert!(matches!(
            resident_get(key, *handle, true),
            GetResult::Found(_)
        ));
    }

    eprintln!(
        "\n  {:<42} {:>8} {:>8} {:>8} {:>8}",
        "per-op mean over 256-op batches", "p50", "p95", "p99", "max"
    );

    // 1. Bloom probe, present key (the cost added to every resident hit).
    let hist = run_batched(200, 4000, |n| {
        let (key, _) = &lookups[n & (PRECOMP - 1)];
        assert!(std::hint::black_box(bloom.may_contain(key)));
    });
    print_hist("bloom probe (present key)", &hist);
    let bloom_mean = hist.mean();

    // 2. Bloom probe, absent key. Also measures the realized FP rate.
    let mut fp = 0u64;
    let mut probes = 0u64;
    let hist = run_batched(200, 4000, |n| {
        let key = &absents[n & (PRECOMP - 1)];
        if std::hint::black_box(bloom.may_contain(key)) {
            fp += 1;
        }
        probes += 1;
    });
    print_hist("bloom probe (absent key)", &hist);
    eprintln!(
        "  {:<42} {:.2}% of {} absent-key probes passed",
        "  bloom false-positive rate", // 10 bits/key => ~1% expected
        fp as f64 * 100.0 / probes as f64,
        probes
    );

    // 3. The cachestat(2) residency probe alone — what a bloom negative skips
    //    before the block search even starts. Span matches block_read_len
    //    (body + 5-byte trailer).
    let hist = run_batched(200, 4000, |n| {
        let (_, handle) = &lookups[n & (PRECOMP - 1)];
        let stat = pagecache::cachestat_unchecked(fd, handle.offset, handle.size + 5).unwrap();
        assert!(std::hint::black_box(stat.fully_resident()));
    });
    print_hist("cachestat residency probe", &hist);

    // 4. Full resident lookup, with and without checksum verification.
    let hist = run_batched(100, 2000, |n| {
        let (key, handle) = &lookups[n & (PRECOMP - 1)];
        std::hint::black_box(resident_get(key, *handle, true));
    });
    print_hist("resident lookup (verify checksums)", &hist);
    let resident_mean = hist.mean();

    let hist = run_batched(100, 2000, |n| {
        let (key, handle) = &lookups[n & (PRECOMP - 1)];
        std::hint::black_box(resident_get(key, *handle, false));
    });
    print_hist("resident lookup (skip checksums)", &hist);

    // 5. End-to-end warm GET through the store for context (index resolve +
    //    resident path + value copy), under both bloom orderings. No block
    //    cache, so every warm GET takes the resident path — the scenario the
    //    reordering affects. Present keys show the probe added by
    //    bloom-first; absent keys show what a bloom negative saves.
    let mut get_mean = 0.0;
    for bloom_first in [false, true] {
        let mut store = ReadOnlySstStore::open(
            std::slice::from_ref(path),
            false,
            true,
            true,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        store.set_bloom_filters_first(bloom_first);
        let handle = StoreHandle::open(Arc::new(store)).await.unwrap();
        let ordering = if bloom_first {
            "bloom-first"
        } else {
            "default"
        };

        for (kind, expect_found) in [("present", true), ("absent", false)] {
            let mut hist = new_hist();
            let mut n = 0usize;
            for s in 0..100 + 2000 {
                let start = Instant::now();
                for _ in 0..BATCH {
                    let idx = n & (PRECOMP - 1);
                    let key: &[u8] = if expect_found {
                        &lookups[idx].0
                    } else {
                        &absents[idx]
                    };
                    let found = std::hint::black_box(handle.get(key).await.unwrap()).is_some();
                    // Absent keys leak through as bloom false positives ~1%
                    // of the time but must still come back NotFound.
                    assert_eq!(found, expect_found);
                    n += 1;
                }
                let per_op = (start.elapsed().as_nanos() as u64 / BATCH as u64).max(1);
                if s >= 100 {
                    hist.record(per_op).unwrap();
                }
            }
            print_hist(&format!("store.get() warm, {kind} key ({ordering})"), &hist);
            if !bloom_first && expect_found {
                get_mean = hist.mean();
            }
        }
    }

    eprintln!(
        "\n  [{}] bloom-first overhead on a resident hit: +{:.0}ns on a {:.0}ns resident \
         lookup ({:.1}%), {:.1}% of a {:.0}ns warm GET",
        config.name,
        bloom_mean,
        resident_mean,
        bloom_mean * 100.0 / resident_mean,
        bloom_mean * 100.0 / get_mean,
        get_mean,
    );
}

fn main() {
    let bench_cpu: usize = std::env::var("BRR_BENCH_CPU")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_BENCH_CPU);

    for config in CONFIGS {
        let sep = "=".repeat(72);
        eprintln!("\n{sep}\n  Compression: {}\n{sep}", config.name);
        let (dir, path) = build_fixture(config);

        std::thread::Builder::new()
            .name("brr-bloom-bench".to_string())
            .spawn(move || {
                if pin_to_cpu(bench_cpu) {
                    eprintln!("  Pinned benchmark thread to CPU {bench_cpu}");
                }
                brr_testutil::uring::start(async move {
                    run_benchmarks(config, &path).await;
                });
            })
            .unwrap()
            .join()
            .unwrap();

        drop(dir);
    }
}
