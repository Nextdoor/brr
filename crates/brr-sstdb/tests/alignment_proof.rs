//! Proof: O_DIRECT alignment overhead comparison.
//!
//! Generates SST files with YCSB-like mixed value sizes, then reads random
//! keys with O_DIRECT and measures actual bytes read via /proc/self/io.
//!
//! Run:
//!   cargo test -p brr-sstdb --release -- alignment_proof --ignored --nocapture

use std::path::{Path, PathBuf};

use brr_sstdb::ReadOnlySstStore;
use brr_testutil::SstBuilder;

const NUM_KEYS: usize = 50_000;
const TARGET_SST_SIZE: usize = 4 * 1024 * 1024;
const NUM_LOOKUPS: usize = 20_000;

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

/// Generate a YCSB-style value: 50% small (100-200B), 35% medium (500-2000B), 15% large (5000-10000B).
fn ycsb_value(rng: &mut Xorshift64) -> Vec<u8> {
    let roll = rng.next_bounded(100);
    let size = if roll < 50 {
        100 + rng.next_bounded(100) as usize
    } else if roll < 85 {
        500 + rng.next_bounded(1500) as usize
    } else {
        5000 + rng.next_bounded(5000) as usize
    };
    vec![b'x'; size]
}

fn generate_test_ssts(dir: &Path) -> (Vec<PathBuf>, Vec<Vec<u8>>) {
    let opts = {
        let mut o = rocksdb::Options::default();
        let mut bo = rocksdb::BlockBasedOptions::default();
        bo.set_bloom_filter(10.0, false);
        bo.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
        o.set_block_based_table_factory(&bo);
        o.set_compression_type(rocksdb::DBCompressionType::None);
        o
    };

    let mut rng = Xorshift64(42);
    let mut paths = Vec::new();
    let mut keys = Vec::new();
    let mut file_idx = 0;
    let mut cumulative = 0usize;

    let sst_path = dir.join(format!("data_{file_idx:04}.sst"));
    let mut builder = SstBuilder::new(&sst_path, &opts).unwrap();

    for i in 0..NUM_KEYS {
        let key = format!("k{i:08}").into_bytes();
        let value = ycsb_value(&mut rng);
        cumulative += key.len() + value.len();
        builder.put(&key, &value).unwrap();
        keys.push(key);

        if cumulative >= TARGET_SST_SIZE {
            paths.push(builder.finish().unwrap());
            file_idx += 1;
            cumulative = 0;
            let next_path = dir.join(format!("data_{file_idx:04}.sst"));
            builder = SstBuilder::new(&next_path, &opts).unwrap();
        }
    }
    paths.push(builder.finish().unwrap());

    (paths, keys)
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

/// Drop page cache for the given files so we measure real disk reads.
#[allow(unsafe_code)]
fn drop_caches(paths: &[PathBuf]) {
    for p in paths {
        // posix_fadvise DONTNEED
        if let Ok(f) = std::fs::File::open(p) {
            use std::os::unix::io::AsRawFd;
            unsafe {
                libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
            }
        }
    }
    // Also try global drop_caches (may fail without root, that's fine)
    let _ = std::fs::write("/proc/sys/vm/drop_caches", "1");
}

#[test]
#[ignore]
fn alignment_proof() {
    let tmpdir = tempfile::Builder::new()
        .prefix("align_proof_")
        .tempdir()
        .unwrap();

    eprintln!();
    eprintln!("=== O_DIRECT alignment overhead proof ===");
    eprintln!("Generating {NUM_KEYS} keys with YCSB value distribution...");

    let (sst_paths, keys) = generate_test_ssts(tmpdir.path());
    eprintln!("Generated {} SST files", sst_paths.len());

    // Compute total SST bytes for context
    let total_sst_bytes: u64 = sst_paths
        .iter()
        .map(|p| std::fs::metadata(p).unwrap().len())
        .sum();
    eprintln!("Total SST data: {:.1} MB", total_sst_bytes as f64 / 1e6);

    // Build a deterministic lookup sequence
    let mut rng = Xorshift64(99);
    let lookup_indices: Vec<usize> = (0..NUM_LOOKUPS)
        .map(|_| rng.next_bounded(keys.len() as u64) as usize)
        .collect();

    // --- Test with current alignment (512) using O_DIRECT ---
    eprintln!();
    eprintln!("--- O_DIRECT reads (align=512, current code) ---");
    drop_caches(&sst_paths);

    let bytes_4k = brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(&sst_paths, true, true)
            .await
            .unwrap();

        // Warmup: read a few keys to stabilize
        for i in 0..100 {
            let _ = store.get(&keys[i % keys.len()]).await;
        }
        drop_caches(&sst_paths);

        let before = process_read_bytes().unwrap_or(0);
        for &idx in &lookup_indices {
            let _ = store.get(&keys[idx]).await.unwrap();
        }
        let after = process_read_bytes().unwrap_or(0);
        after - before
    });

    let bytes_per_op_4k = bytes_4k as f64 / NUM_LOOKUPS as f64;
    eprintln!(
        "  Total read_bytes: {} ({:.1} MB)",
        bytes_4k,
        bytes_4k as f64 / 1e6
    );
    eprintln!("  Bytes per op: {:.0}", bytes_per_op_4k);
    eprintln!("  Ratio (vs 8192): {:.3}", bytes_per_op_4k / 8192.0);

    // --- Test WITHOUT O_DIRECT (buffered I/O via page cache) ---
    // This shows what the "true" read cost is without alignment overhead.
    eprintln!();
    eprintln!("--- Buffered I/O reads (no O_DIRECT, page cache) ---");
    drop_caches(&sst_paths);

    let bytes_buffered = brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(&sst_paths, false, true)
            .await
            .unwrap();

        // Warmup
        for i in 0..100 {
            let _ = store.get(&keys[i % keys.len()]).await;
        }
        drop_caches(&sst_paths);

        let before = process_read_bytes().unwrap_or(0);
        for &idx in &lookup_indices {
            let _ = store.get(&keys[idx]).await.unwrap();
        }
        let after = process_read_bytes().unwrap_or(0);
        after - before
    });

    let bytes_per_op_buf = bytes_buffered as f64 / NUM_LOOKUPS as f64;
    eprintln!(
        "  Total read_bytes: {} ({:.1} MB)",
        bytes_buffered,
        bytes_buffered as f64 / 1e6
    );
    eprintln!("  Bytes per op: {:.0}", bytes_per_op_buf);
    eprintln!("  Ratio (vs 8192): {:.3}", bytes_per_op_buf / 8192.0);

    // --- Summary ---
    eprintln!();
    eprintln!("=== SUMMARY ===");
    eprintln!(
        "  O_DIRECT (align=512): {:.0} bytes/op  (ratio {:.3})",
        bytes_per_op_4k,
        bytes_per_op_4k / 8192.0
    );
    eprintln!(
        "  Buffered I/O:         {:.0} bytes/op  (ratio {:.3})",
        bytes_per_op_buf,
        bytes_per_op_buf / 8192.0
    );
    eprintln!(
        "  Overhead from alignment: {:.0} extra bytes/op ({:.1}%)",
        bytes_per_op_4k - bytes_per_op_buf,
        (bytes_per_op_4k / bytes_per_op_buf - 1.0) * 100.0
    );
    eprintln!();
    eprintln!("CI benchmark comparison:");
    eprintln!("  Main (RocksDB, 512): 7,386 bytes/op  (ratio 0.902)");
    eprintln!("  PR before fix (4K): 10,966 bytes/op  (ratio 1.339)");

    // The test "passes" — it's just for measurement
    assert!(
        bytes_per_op_4k > bytes_per_op_buf,
        "O_DIRECT should read more bytes than buffered due to alignment padding"
    );
}
