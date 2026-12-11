//! Measure the cost of dictionary decompression on the cache-hit path.
//!
//! Compares Zstd+dict vs LZ4+dict decompression — the two viable
//! dictionary-aware codecs for RocksDB SST blocks. Measures:
//!
//!   1. Single-threaded decompression latency at various block sizes
//!   2. LZ4+dict vs Zstd+dict head-to-head comparison
//!   3. Compression ratio and speed comparison
//!   4. Multi-threaded throughput saturation
//!   5. Full cache-hit path: decompress + Block::new + get
//!
//! Uses realistic SST block data: key-value entries with common prefixes,
//! trained dictionary, RocksDB-style varint size prefix.
//!
//! Run with:
//!   cargo bench -p brr-sstfile --bench decompress_cost

use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Instant;

use hdrhistogram::Histogram;

const WARMUP_OPS: usize = 50_000;
const MEASURE_OPS: usize = 500_000;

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
        "  {:<55} {:>8} {:>8} {:>8} {:>8}  (mean={:.0}ns)",
        label,
        format_ns(hist.value_at_quantile(0.50)),
        format_ns(hist.value_at_quantile(0.95)),
        format_ns(hist.value_at_quantile(0.99)),
        format_ns(hist.max()),
        hist.mean(),
    );
}

/// Encode a varint32 the same way RocksDB does (for the size prefix).
fn encode_varint32(buf: &mut Vec<u8>, mut val: u32) {
    loop {
        if val < 0x80 {
            buf.push(val as u8);
            return;
        }
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
}

/// Generate realistic SST block data at the given approximate size.
///
/// Produces key-value entries similar to what RocksDB writes: sorted keys
/// with a common prefix, values of mixed sizes.
fn generate_block_data(approx_size: usize, seed: u64) -> Vec<u8> {
    let mut rng = Xorshift64(seed);
    let mut data = Vec::with_capacity(approx_size + 1024);

    let value_sizes = [64, 128, 256, 512];
    let mut key_counter = 0u64;

    while data.len() < approx_size {
        // Key: common prefix + counter (simulates sorted SST keys)
        let key = format!("user:profile:region-us-west-2:shard-042:k{key_counter:012}");
        key_counter += 1;

        // Value: pseudo-random bytes with some structure (like JSON or protobuf)
        let vsize = value_sizes[rng.next_bounded(value_sizes.len() as u64) as usize];
        let mut value = Vec::with_capacity(vsize);
        for _ in 0..vsize {
            value.push((rng.next() & 0xFF) as u8);
        }
        // Add some compressible structure: repeated field names
        if value.len() > 20 {
            value[0..8].copy_from_slice(b"field_id");
            value[10..18].copy_from_slice(b"field_id");
        }

        data.extend_from_slice(key.as_bytes());
        data.extend_from_slice(&value);
    }

    data.truncate(approx_size);
    data
}

/// Train a zstd dictionary on multiple sample blocks.
///
/// RocksDB uses ZDICT_trainFromBuffer for all compression algorithms —
/// the same dictionary bytes are used by both Zstd and LZ4.
fn train_dictionary(block_sizes: &[usize], num_samples: usize) -> Vec<u8> {
    let mut samples = Vec::new();
    let mut sample_sizes = Vec::new();

    for i in 0..num_samples {
        let size = block_sizes[i % block_sizes.len()];
        let block = generate_block_data(size, 0x12345678 + i as u64);
        sample_sizes.push(block.len());
        samples.extend_from_slice(&block);
    }

    zstd::dict::from_continuous(&samples, &sample_sizes, 32 * 1024).unwrap()
}

/// Compress a block with zstd + dictionary, adding RocksDB varint size prefix.
fn compress_zstd_dict(data: &[u8], dict: &[u8]) -> Vec<u8> {
    let encoder_dict = zstd::dict::EncoderDictionary::copy(dict, 3);
    let compressed = zstd::bulk::Compressor::with_prepared_dictionary(&encoder_dict)
        .unwrap()
        .compress(data)
        .unwrap();

    let mut result = Vec::new();
    encode_varint32(&mut result, data.len() as u32);
    result.extend_from_slice(&compressed);
    result
}

/// Compress a block with zstd (no dictionary), adding RocksDB varint size prefix.
fn compress_zstd_no_dict(data: &[u8]) -> Vec<u8> {
    let compressed = zstd::encode_all(std::io::Cursor::new(data), 3).unwrap();
    let mut result = Vec::new();
    encode_varint32(&mut result, data.len() as u32);
    result.extend_from_slice(&compressed);
    result
}

/// Compress a block with LZ4 + dictionary, adding RocksDB varint size prefix.
///
/// Uses lz4_flex's pure-Rust LZ4 fast compressor with external dictionary.
fn compress_lz4_dict(data: &[u8], dict: &[u8]) -> Vec<u8> {
    let compressed = lz4_flex::block::compress_with_dict(data, dict);
    let mut result = Vec::new();
    encode_varint32(&mut result, data.len() as u32);
    result.extend_from_slice(&compressed);
    result
}

/// Compress a block with LZ4 (no dictionary), adding RocksDB varint size prefix.
fn compress_lz4_no_dict(data: &[u8]) -> Vec<u8> {
    let compressed = lz4_flex::compress(data);
    let mut result = Vec::new();
    encode_varint32(&mut result, data.len() as u32);
    result.extend_from_slice(&compressed);
    result
}

struct TestBlock {
    label: String,
    original: Vec<u8>,
    zstd_dict: Vec<u8>,
    zstd_plain: Vec<u8>,
    lz4_dict: Vec<u8>,
    lz4_plain: Vec<u8>,
}

fn main() {
    let block_sizes = [4096, 8192, 16384];
    let dict_raw = train_dictionary(&block_sizes, 200);
    let prepared_dict = brr_sstfile::PreparedDict::new(&dict_raw);

    let sep = "=".repeat(110);
    eprintln!("{sep}");
    eprintln!("  Decompression Cost Benchmark: Zstd+dict vs LZ4+dict");
    eprintln!("  Dictionary size: {} bytes", dict_raw.len());
    eprintln!("{sep}\n");
    eprintln!(
        "  {:<55} {:>8} {:>8} {:>8} {:>8}",
        "test", "p50", "p95", "p99", "max"
    );
    eprintln!("  {}", "-".repeat(105));

    // ── Build test data at various block sizes ──────────────────────────
    let test_blocks: Vec<TestBlock> = block_sizes
        .iter()
        .map(|&size| {
            let original = generate_block_data(size, 0xdeadbeef);
            let zstd_dict = compress_zstd_dict(&original, &dict_raw);
            let zstd_plain = compress_zstd_no_dict(&original);
            let lz4_dict = compress_lz4_dict(&original, &dict_raw);
            let lz4_plain = compress_lz4_no_dict(&original);

            eprintln!(
                "  Block {:.1}KB ({} bytes):",
                size as f64 / 1024.0,
                original.len()
            );
            eprintln!(
                "    zstd+dict: {:>5} bytes ({:.0}%)   zstd plain: {:>5} bytes ({:.0}%)",
                zstd_dict.len(),
                zstd_dict.len() as f64 / original.len() as f64 * 100.0,
                zstd_plain.len(),
                zstd_plain.len() as f64 / original.len() as f64 * 100.0,
            );
            eprintln!(
                "    lz4+dict:  {:>5} bytes ({:.0}%)   lz4 plain:  {:>5} bytes ({:.0}%)",
                lz4_dict.len(),
                lz4_dict.len() as f64 / original.len() as f64 * 100.0,
                lz4_plain.len(),
                lz4_plain.len() as f64 / original.len() as f64 * 100.0,
            );

            TestBlock {
                label: format!("{:.0}KB", size as f64 / 1024.0),
                original,
                zstd_dict,
                zstd_plain,
                lz4_dict,
                lz4_plain,
            }
        })
        .collect();
    eprintln!();

    // ── Test 1: Single-threaded decompression latency ───────────────────
    for tb in &test_blocks {
        // Zstd with dictionary
        {
            for _ in 0..WARMUP_OPS {
                let _ = brr_sstfile::decompress(
                    &tb.zstd_dict,
                    brr_sstfile::CompressionType::Zstd,
                    Some(&prepared_dict),
                );
            }

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let result = brr_sstfile::decompress(
                    &tb.zstd_dict,
                    brr_sstfile::CompressionType::Zstd,
                    Some(&prepared_dict),
                );
                let _ = hist.record(start.elapsed().as_nanos() as u64);
                std::hint::black_box(result.unwrap());
            }
            print_hist(
                &format!("1a. zstd+dict decompress {} (1 thread)", tb.label),
                &hist,
            );
        }

        // Zstd without dictionary
        {
            for _ in 0..WARMUP_OPS {
                let _ = brr_sstfile::decompress(
                    &tb.zstd_plain,
                    brr_sstfile::CompressionType::Zstd,
                    None,
                );
            }

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let result = brr_sstfile::decompress(
                    &tb.zstd_plain,
                    brr_sstfile::CompressionType::Zstd,
                    None,
                );
                let _ = hist.record(start.elapsed().as_nanos() as u64);
                std::hint::black_box(result.unwrap());
            }
            print_hist(
                &format!("    zstd no-dict decompress {} (1 thread)", tb.label),
                &hist,
            );
        }

        // LZ4 with dictionary
        {
            for _ in 0..WARMUP_OPS {
                let _ = brr_sstfile::decompress(
                    &tb.lz4_dict,
                    brr_sstfile::CompressionType::Lz4,
                    Some(&prepared_dict),
                );
            }

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let result = brr_sstfile::decompress(
                    &tb.lz4_dict,
                    brr_sstfile::CompressionType::Lz4,
                    Some(&prepared_dict),
                );
                let _ = hist.record(start.elapsed().as_nanos() as u64);
                std::hint::black_box(result.unwrap());
            }
            print_hist(
                &format!("1b. lz4+dict decompress {} (1 thread)", tb.label),
                &hist,
            );
        }

        // LZ4 without dictionary
        {
            for _ in 0..WARMUP_OPS {
                let _ =
                    brr_sstfile::decompress(&tb.lz4_plain, brr_sstfile::CompressionType::Lz4, None);
            }

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let result =
                    brr_sstfile::decompress(&tb.lz4_plain, brr_sstfile::CompressionType::Lz4, None);
                let _ = hist.record(start.elapsed().as_nanos() as u64);
                std::hint::black_box(result.unwrap());
            }
            print_hist(
                &format!("    lz4 no-dict decompress {} (1 thread)", tb.label),
                &hist,
            );
        }
        eprintln!();
    }

    // ── Test 2: Decompressor init cost ───────────────────────────────────
    {
        let mut hist = new_hist();
        for _ in 0..MEASURE_OPS {
            let start = Instant::now();
            let d = zstd::bulk::Decompressor::with_prepared_dictionary(
                prepared_dict
                    .decoder_dict()
                    .expect("benchmark dict is valid"),
            )
            .unwrap();
            let _ = hist.record(start.elapsed().as_nanos() as u64);
            std::hint::black_box(d);
        }
        print_hist("2. zstd Decompressor::with_prepared_dictionary init", &hist);
        eprintln!("     (LZ4 dict decompression has no init cost — raw bytes passed directly)");
    }

    // ── Test 3: Block::new() parse cost (post-decompression) ────────────
    {
        let block_data = build_parseable_block(50);

        for _ in 0..WARMUP_OPS {
            let _ = brr_sstfile::Block::new(Bytes::from(block_data.clone()));
        }

        let mut hist = new_hist();
        for _ in 0..MEASURE_OPS {
            let start = Instant::now();
            let b = brr_sstfile::Block::new(Bytes::from(block_data.clone()));
            let _ = hist.record(start.elapsed().as_nanos() as u64);
            let _ = std::hint::black_box(b);
        }
        print_hist("3. Block::new() parse (post-decompress)", &hist);
    }

    // ── Test 4: Full cache-hit path comparison ──────────────────────────
    //
    // Compare:
    //   A. Pre-parsed block: Arc::clone + get (current cache behavior)
    //   B. Zstd+dict: decompress + Block::new + get
    //   C. LZ4+dict: decompress + Block::new + get
    {
        let block_data = build_parseable_block(50);
        let block = Arc::new(brr_sstfile::Block::new(Bytes::from(block_data.clone())).unwrap());

        // A: Pre-parsed block (current cache behavior)
        {
            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let b = Arc::clone(&block);
                let start = Instant::now();
                let _ =
                    b.get_with_context(b"key000025", &brr_sstfile::EntrySizeLimits::unlimited());
                let _ = hist.record(start.elapsed().as_nanos() as u64);
            }
            print_hist("4a. cache hit: pre-parsed block.get()", &hist);
        }

        // B: Zstd+dict → decompress → parse → get
        {
            let compressed = compress_zstd_dict(&block_data, &dict_raw);

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let decompressed = brr_sstfile::decompress(
                    &compressed,
                    brr_sstfile::CompressionType::Zstd,
                    Some(&prepared_dict),
                )
                .unwrap();
                let parsed = brr_sstfile::Block::new(Bytes::from(decompressed)).unwrap();
                let _ = parsed
                    .get_with_context(b"key000025", &brr_sstfile::EntrySizeLimits::unlimited());
                let _ = hist.record(start.elapsed().as_nanos() as u64);
            }
            print_hist("4b. cache hit: zstd+dict decompress+parse+get", &hist);
        }

        // C: LZ4+dict → decompress → parse → get
        {
            let compressed = compress_lz4_dict(&block_data, &dict_raw);

            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS {
                let start = Instant::now();
                let decompressed = brr_sstfile::decompress(
                    &compressed,
                    brr_sstfile::CompressionType::Lz4,
                    Some(&prepared_dict),
                )
                .unwrap();
                let parsed = brr_sstfile::Block::new(Bytes::from(decompressed)).unwrap();
                let _ = parsed
                    .get_with_context(b"key000025", &brr_sstfile::EntrySizeLimits::unlimited());
                let _ = hist.record(start.elapsed().as_nanos() as u64);
            }
            print_hist("4c. cache hit: lz4+dict decompress+parse+get", &hist);
        }
    }

    // ── Test 5: Compression speed comparison ────────────────────────────
    //
    // Only matters for the offline SST build path, but good to quantify.
    eprintln!();
    for tb in &test_blocks {
        // Zstd+dict compression
        {
            let encoder_dict = zstd::dict::EncoderDictionary::copy(&dict_raw, 3);
            for _ in 0..WARMUP_OPS / 10 {
                let mut c =
                    zstd::bulk::Compressor::with_prepared_dictionary(&encoder_dict).unwrap();
                std::hint::black_box(c.compress(&tb.original).unwrap());
            }
            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS / 10 {
                let start = Instant::now();
                let mut c =
                    zstd::bulk::Compressor::with_prepared_dictionary(&encoder_dict).unwrap();
                std::hint::black_box(c.compress(&tb.original).unwrap());
                let _ = hist.record(start.elapsed().as_nanos() as u64);
            }
            print_hist(
                &format!("5a. zstd+dict COMPRESS {} (1 thread)", tb.label),
                &hist,
            );
        }

        // LZ4+dict compression
        {
            for _ in 0..WARMUP_OPS / 10 {
                std::hint::black_box(lz4_flex::block::compress_with_dict(&tb.original, &dict_raw));
            }
            let mut hist = new_hist();
            for _ in 0..MEASURE_OPS / 10 {
                let start = Instant::now();
                std::hint::black_box(lz4_flex::block::compress_with_dict(&tb.original, &dict_raw));
                let _ = hist.record(start.elapsed().as_nanos() as u64);
            }
            print_hist(
                &format!("5b. lz4+dict COMPRESS {} (1 thread)", tb.label),
                &hist,
            );
        }
        eprintln!();
    }

    // ── Test 6: Multi-threaded decompression: Zstd+dict vs LZ4+dict ────
    let tb_4k = &test_blocks[0]; // 4KB block

    for num_threads in [1, 2, 4, 8, 16] {
        // Zstd+dict
        {
            let barrier = Arc::new(Barrier::new(num_threads));
            let stop = Arc::new(AtomicBool::new(false));
            let compressed = Arc::new(tb_4k.zstd_dict.clone());
            let dict_raw_shared = Arc::new(dict_raw.clone());

            let handles: Vec<_> = (0..num_threads)
                .map(|_tid| {
                    let barrier = Arc::clone(&barrier);
                    let stop = Arc::clone(&stop);
                    let compressed = Arc::clone(&compressed);
                    let dict_raw_shared = Arc::clone(&dict_raw_shared);
                    std::thread::spawn(move || {
                        let local_dict = brr_sstfile::PreparedDict::new(&dict_raw_shared);

                        for _ in 0..WARMUP_OPS / num_threads {
                            let _ = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Zstd,
                                Some(&local_dict),
                            );
                        }

                        barrier.wait();

                        let mut hist = new_hist();
                        let ops = MEASURE_OPS / num_threads;
                        for _ in 0..ops {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let start = Instant::now();
                            let r = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Zstd,
                                Some(&local_dict),
                            );
                            let _ = hist.record(start.elapsed().as_nanos() as u64);
                            std::hint::black_box(r.unwrap());
                        }
                        hist
                    })
                })
                .collect();

            let mut merged = new_hist();
            for h in handles {
                let hist = h.join().unwrap();
                merged.add(&hist).unwrap();
            }

            print_hist(
                &format!("6a. zstd+dict 4KB ({num_threads} threads)"),
                &merged,
            );
        }

        // LZ4+dict
        {
            let barrier = Arc::new(Barrier::new(num_threads));
            let stop = Arc::new(AtomicBool::new(false));
            let compressed = Arc::new(tb_4k.lz4_dict.clone());
            let dict_raw_shared = Arc::new(dict_raw.clone());

            let handles: Vec<_> = (0..num_threads)
                .map(|_tid| {
                    let barrier = Arc::clone(&barrier);
                    let stop = Arc::clone(&stop);
                    let compressed = Arc::clone(&compressed);
                    let dict_raw_shared = Arc::clone(&dict_raw_shared);
                    std::thread::spawn(move || {
                        let local_dict = brr_sstfile::PreparedDict::new(&dict_raw_shared);

                        for _ in 0..WARMUP_OPS / num_threads {
                            let _ = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Lz4,
                                Some(&local_dict),
                            );
                        }

                        barrier.wait();

                        let mut hist = new_hist();
                        let ops = MEASURE_OPS / num_threads;
                        for _ in 0..ops {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let start = Instant::now();
                            let r = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Lz4,
                                Some(&local_dict),
                            );
                            let _ = hist.record(start.elapsed().as_nanos() as u64);
                            std::hint::black_box(r.unwrap());
                        }
                        hist
                    })
                })
                .collect();

            let mut merged = new_hist();
            for h in handles {
                let hist = h.join().unwrap();
                merged.add(&hist).unwrap();
            }

            print_hist(
                &format!("6b. lz4+dict 4KB ({num_threads} threads)"),
                &merged,
            );
        }
        eprintln!();
    }

    // ── Test 7: Shared dict across threads (Zstd vs LZ4) ───────────────
    eprintln!("  --- Shared dict contention test ---");
    for num_threads in [4, 8, 16] {
        // Zstd shared dict
        {
            let barrier = Arc::new(Barrier::new(num_threads));
            let stop = Arc::new(AtomicBool::new(false));
            let compressed = Arc::new(tb_4k.zstd_dict.clone());
            let shared_dict = Arc::new(brr_sstfile::PreparedDict::new(&dict_raw));

            let handles: Vec<_> = (0..num_threads)
                .map(|_tid| {
                    let barrier = Arc::clone(&barrier);
                    let stop = Arc::clone(&stop);
                    let compressed = Arc::clone(&compressed);
                    let shared_dict = Arc::clone(&shared_dict);
                    std::thread::spawn(move || {
                        for _ in 0..WARMUP_OPS / num_threads {
                            let _ = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Zstd,
                                Some(&shared_dict),
                            );
                        }

                        barrier.wait();

                        let mut hist = new_hist();
                        let ops = MEASURE_OPS / num_threads;
                        for _ in 0..ops {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let start = Instant::now();
                            let r = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Zstd,
                                Some(&shared_dict),
                            );
                            let _ = hist.record(start.elapsed().as_nanos() as u64);
                            std::hint::black_box(r.unwrap());
                        }
                        hist
                    })
                })
                .collect();

            let mut merged = new_hist();
            for h in handles {
                let hist = h.join().unwrap();
                merged.add(&hist).unwrap();
            }

            print_hist(
                &format!("7a. zstd+dict 4KB ({num_threads} threads, SHARED dict)"),
                &merged,
            );
        }

        // LZ4 shared dict
        {
            let barrier = Arc::new(Barrier::new(num_threads));
            let stop = Arc::new(AtomicBool::new(false));
            let compressed = Arc::new(tb_4k.lz4_dict.clone());
            let shared_dict = Arc::new(brr_sstfile::PreparedDict::new(&dict_raw));

            let handles: Vec<_> = (0..num_threads)
                .map(|_tid| {
                    let barrier = Arc::clone(&barrier);
                    let stop = Arc::clone(&stop);
                    let compressed = Arc::clone(&compressed);
                    let shared_dict = Arc::clone(&shared_dict);
                    std::thread::spawn(move || {
                        for _ in 0..WARMUP_OPS / num_threads {
                            let _ = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Lz4,
                                Some(&shared_dict),
                            );
                        }

                        barrier.wait();

                        let mut hist = new_hist();
                        let ops = MEASURE_OPS / num_threads;
                        for _ in 0..ops {
                            if stop.load(Ordering::Relaxed) {
                                break;
                            }
                            let start = Instant::now();
                            let r = brr_sstfile::decompress(
                                &compressed,
                                brr_sstfile::CompressionType::Lz4,
                                Some(&shared_dict),
                            );
                            let _ = hist.record(start.elapsed().as_nanos() as u64);
                            std::hint::black_box(r.unwrap());
                        }
                        hist
                    })
                })
                .collect();

            let mut merged = new_hist();
            for h in handles {
                let hist = h.join().unwrap();
                merged.add(&hist).unwrap();
            }

            print_hist(
                &format!("7b. lz4+dict 4KB ({num_threads} threads, SHARED dict)"),
                &merged,
            );
        }
        eprintln!();
    }

    eprintln!("{sep}");
}

/// Build a block that brr_sstfile::Block::new() can parse.
///
/// RocksDB block format: sequence of entries + restart array + num_restarts.
fn build_parseable_block(num_entries: usize) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let restart_interval = 16;

    for i in 0..num_entries {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
        }

        let key = format!("key{i:06}").into_bytes();
        let value = format!("val{i:06}-{}", "x".repeat(100)).into_bytes();

        // For simplicity, use no prefix compression (shared=0).
        data.push(0); // shared prefix length (varint)
        data.push(key.len() as u8); // non-shared key length (varint)
                                    // value length as varint
        let vlen = value.len();
        if vlen < 128 {
            data.push(vlen as u8);
        } else {
            data.push((vlen as u8) | 0x80);
            data.push((vlen >> 7) as u8);
        }
        data.extend_from_slice(&key);
        data.extend_from_slice(&value);
    }

    // Restart array
    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    // num_restarts
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());

    data
}
