//! CPU profiling benchmark for the SST read path.
//!
//! Runs entirely on a single uring thread — no pool, no channels, no separate
//! client threads. This isolates the uring thread's CPU work for profiling.
//!
//! Tests five compression modes with realistic (pseudo-random) values:
//! - none
//! - lz4 (no dictionary)
//! - lz4 + dictionary
//! - zstd (no dictionary)
//! - zstd + dictionary
//!
//! Run with:
//!   cargo bench -p brr-sstdb --bench cpu_profile

use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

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

/// Default core for the uring benchmark thread (override with BRR_BENCH_CPU).
const DEFAULT_BENCH_CPU: usize = 2;

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, StoreHandle};
use brr_testutil::sst::SstBuilder;
use tempfile::TempDir;

// ─── Constants ────────────────────────────────────────────────────────────

const NUM_KEYS: usize = 100_000;
const VALUE_SIZE: usize = 1024;
const TARGET_SST_SIZE: usize = 4 * 1024 * 1024;

const WARMUP_OPS: usize = 5_000;
const MEASURE_OPS: usize = 50_000;
const CONCURRENT_TASKS: usize = 32;

// ─── Compression configs ─────────────────────────────────────────────────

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
        name: "lz4",
        compression: rocksdb::DBCompressionType::Lz4,
        max_dict_bytes: 0,
        zstd_train_bytes: 0,
    },
    CompressionConfig {
        name: "lz4+dict",
        compression: rocksdb::DBCompressionType::Lz4,
        max_dict_bytes: 16384,
        zstd_train_bytes: 1_048_576,
    },
    CompressionConfig {
        name: "zstd",
        compression: rocksdb::DBCompressionType::Zstd,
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

// ─── Dataset ──────────────────────────────────────────────────────────────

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

/// Generate a value with realistic structure that compresses ~2-3x with zstd.
///
/// Layout (1024 bytes):
/// - 64B: JSON-like header with repeated field names (very compressible)
/// - 256B: counter-derived bytes with low entropy (compressible)
/// - 192B: key-echo padding (compressible across similar keys)
/// - 512B: pseudo-random bytes (incompressible)
///
/// This mix produces data that behaves like real database values.
fn make_value(rng: &mut Xorshift64, key: &[u8], i: usize) -> Vec<u8> {
    let mut val = Vec::with_capacity(VALUE_SIZE);

    // Structured header (~64 bytes, very compressible)
    let header = format!(
        "{{\"id\":{i},\"type\":\"record\",\"ver\":1,\"ts\":{},\"flags\":0}}",
        1700000000 + i
    );
    let header_bytes = header.as_bytes();
    val.extend_from_slice(&header_bytes[..header_bytes.len().min(64)]);
    while val.len() < 64 {
        val.push(b' ');
    }

    // Counter-derived bytes (~256 bytes, moderate entropy)
    for j in 0..256 {
        val.push(((i.wrapping_mul(7).wrapping_add(j)) & 0xFF) as u8);
    }

    // Key-echo padding (~192 bytes, compressible across keys)
    while val.len() < 512 {
        for &b in key {
            if val.len() >= 512 {
                break;
            }
            val.push(b);
        }
    }

    // Random tail (~512 bytes, incompressible)
    while val.len() < VALUE_SIZE {
        let r = rng.next();
        let bytes = r.to_le_bytes();
        let remaining = VALUE_SIZE - val.len();
        val.extend_from_slice(&bytes[..remaining.min(8)]);
    }
    val.truncate(VALUE_SIZE);
    val
}

fn build_dataset(config: &CompressionConfig) -> (TempDir, Vec<PathBuf>) {
    let tmpdir = match std::env::var("BRR_BENCH_DIR") {
        Ok(dir) => TempDir::new_in(dir).unwrap(),
        Err(_) => TempDir::new().unwrap(),
    };

    let opts = make_sst_options(config);
    let mut rng = Xorshift64(0xfeedface);
    let mut sst_paths = Vec::new();
    let mut current_size = 0usize;
    let mut file_idx = 0usize;

    let mut builder = SstBuilder::new(
        tmpdir.path().join(format!("bench_{file_idx:04}.sst")),
        &opts,
    )
    .unwrap();

    for i in 0..NUM_KEYS {
        let key = format!("bench:key{i:06}");
        let value = make_value(&mut rng, key.as_bytes(), i);
        let entry_size = key.len() + VALUE_SIZE;
        builder.put(key.as_bytes(), &value).unwrap();
        current_size += entry_size;
        if current_size >= TARGET_SST_SIZE {
            sst_paths.push(builder.finish().unwrap());
            current_size = 0;
            file_idx += 1;
            builder = SstBuilder::new(
                tmpdir.path().join(format!("bench_{file_idx:04}.sst")),
                &opts,
            )
            .unwrap();
        }
    }
    if current_size > 0 {
        sst_paths.push(builder.finish().unwrap());
    }
    let total_bytes: u64 = sst_paths
        .iter()
        .map(|p| std::fs::metadata(p).map_or(0, |m| m.len()))
        .sum();
    let raw_bytes = NUM_KEYS * (16 + VALUE_SIZE); // approximate
    eprintln!(
        "Built {} SST files ({:.1} MB on disk, {:.1}x ratio, {}) in {}",
        sst_paths.len(),
        total_bytes as f64 / (1024.0 * 1024.0),
        raw_bytes as f64 / total_bytes as f64,
        config.name,
        tmpdir.path().display()
    );
    (tmpdir, sst_paths)
}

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

// ─── Sequential profiling ─────────────────────────────────────────────────

async fn run_sequential(handle: &StoreHandle, label: &str) {
    let mut rng = Xorshift64(0xdeadbeef);

    for _ in 0..WARMUP_OPS {
        let idx = rng.next_bounded(NUM_KEYS as u64);
        let key = format!("bench:key{idx:06}");
        let _ = handle.get(key.as_bytes()).await.unwrap();
    }

    let start = Instant::now();
    for _ in 0..MEASURE_OPS {
        let idx = rng.next_bounded(NUM_KEYS as u64);
        let key = format!("bench:key{idx:06}");
        let _ = handle.get(key.as_bytes()).await.unwrap();
    }
    let elapsed = start.elapsed();

    let ops_per_sec = MEASURE_OPS as f64 / elapsed.as_secs_f64();
    let avg_ns = elapsed.as_nanos() as f64 / MEASURE_OPS as f64;
    eprintln!(
        "\n{label} (sequential c=1): {:.1}K ops/sec, avg {:.0} ns/op",
        ops_per_sec / 1000.0,
        avg_ns,
    );
}

// ─── Concurrent profiling ─────────────────────────────────────────────────

async fn run_concurrent(handle: Rc<StoreHandle>, label: &str) {
    let total_ops = MEASURE_OPS / CONCURRENT_TASKS * CONCURRENT_TASKS;

    // Warmup
    let mut warmup_handles = Vec::new();
    for task_id in 0..CONCURRENT_TASKS {
        let h = Rc::clone(&handle);
        warmup_handles.push(compio::runtime::spawn(async move {
            let mut rng = Xorshift64(0xdeadbeef ^ (task_id as u64 * 0x123456789));
            for _ in 0..(WARMUP_OPS / CONCURRENT_TASKS) {
                let idx = rng.next_bounded(NUM_KEYS as u64);
                let key = format!("bench:key{idx:06}");
                let _ = h.get(key.as_bytes()).await.unwrap();
            }
        }));
    }
    for h in warmup_handles {
        h.await.expect("warmup task panicked or cancelled");
    }

    // Measure
    let wall_start = Instant::now();
    let mut task_handles = Vec::new();
    for task_id in 0..CONCURRENT_TASKS {
        let h = Rc::clone(&handle);
        task_handles.push(compio::runtime::spawn(async move {
            let mut rng = Xorshift64(0xcafebabe ^ (task_id as u64 * 0x987654321));
            for _ in 0..(total_ops / CONCURRENT_TASKS) {
                let idx = rng.next_bounded(NUM_KEYS as u64);
                let key = format!("bench:key{idx:06}");
                let _ = h.get(key.as_bytes()).await.unwrap();
            }
        }));
    }
    for h in task_handles {
        h.await.expect("measure task panicked or cancelled");
    }
    let wall_secs = wall_start.elapsed().as_secs_f64();

    eprintln!(
        "{label} (concurrent c={CONCURRENT_TASKS}): {:.1}K ops/sec ({total_ops} ops in {wall_secs:.2}s)",
        total_ops as f64 / wall_secs / 1000.0
    );
}

// ─── Main ─────────────────────────────────────────────────────────────────

fn main() {
    for config in CONFIGS {
        let sep = "=".repeat(60);
        eprintln!("\n{sep}");
        eprintln!("  Compression: {}", config.name);
        eprintln!("{sep}");

        let (tmpdir, sst_paths) = build_dataset(config);

        let base_paths = sst_paths;
        let label = format!("GET/{}", config.name);
        let bench_cpu: usize = std::env::var("BRR_BENCH_CPU")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(DEFAULT_BENCH_CPU);
        std::thread::Builder::new()
            .name("brr-uring-profile".to_string())
            .spawn({
                let label = label.clone();
                let base_paths = base_paths.clone();
                move || {
                    if pin_to_cpu(bench_cpu) {
                        eprintln!("  Pinned uring thread to CPU {bench_cpu}");
                    }
                    brr_testutil::uring::start(async move {
                        let store = ReadOnlySstStore::open(
                            &base_paths,
                            true,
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

                        run_sequential(&handle, &label).await;
                        run_concurrent(Rc::clone(&handle), &label).await;
                    });
                }
            })
            .unwrap()
            .join()
            .unwrap();

        drop(tmpdir);
    }
}
