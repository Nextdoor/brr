//! Parametric differential tests: verify brr-sstfile against RocksDB across
//! all supported format variations.

use brr_sstdb::{EngineScanCursor, ReadOnlySstStore};
use rocksdb::{BlockBasedOptions, DBCompressionType, Options};

/// Index type for test configuration (mirrors rocksdb::BlockBasedIndexType).
#[derive(Clone, Copy)]
enum IndexType {
    BinarySearch,
    TwoLevelIndexSearch,
}

/// Checksum type for test configuration (mirrors rocksdb::ChecksumType).
#[derive(Clone, Copy)]
#[allow(clippy::enum_variant_names)]
enum Checksum {
    NoChecksum,
    CRC32c,
    XXHash,
    XXHash64,
    XXH3,
}

/// Configuration for a single differential test run.
struct SstConfig {
    name: &'static str,
    format_version: i32,
    index_type: IndexType,
    compression: DBCompressionType,
    checksum: Checksum,
    bloom_bits_per_key: f64,
    partition_filters: bool,
    metadata_block_size: usize,
    block_size: usize,
    index_block_restart_interval: i32,
    num_entries: usize,
    value_size_bytes: Option<usize>,
    /// Zstd dictionary bytes (0 = disabled).
    zstd_dict_bytes: i32,
    /// Zstd training buffer size (0 = disabled).
    zstd_train_bytes: i32,
    /// Enable RocksDB data-block hash index (BinaryAndHash mode) for O(1) key lookup
    /// within a block. Exercises the MurmurHash1 hash-slot code path in block.rs.
    data_block_hash_index: bool,
}

impl Default for SstConfig {
    fn default() -> Self {
        Self {
            name: "default",
            format_version: 5,
            index_type: IndexType::TwoLevelIndexSearch,
            compression: DBCompressionType::None,
            checksum: Checksum::CRC32c,
            bloom_bits_per_key: 10.0,
            partition_filters: true,
            metadata_block_size: 4096,
            block_size: 4096,
            index_block_restart_interval: 1,
            num_entries: 200,
            value_size_bytes: None,
            zstd_dict_bytes: 0,
            zstd_train_bytes: 0,
            data_block_hash_index: false,
        }
    }
}

/// Generate a deterministic key for index `i`.
fn test_key(i: usize) -> Vec<u8> {
    format!("k{i:08}").into_bytes()
}

/// Generate a deterministic value for index `i`.
fn test_value(i: usize) -> Vec<u8> {
    format!("v{i:08}-{}", "x".repeat(i % 50 + 1)).into_bytes()
}

fn test_value_with_size(i: usize, value_size_bytes: Option<usize>) -> Vec<u8> {
    if let Some(target_size) = value_size_bytes {
        let mut value = format!("v{i:08}-").into_bytes();
        value.resize(target_size.max(value.len()), b'x');
        value
    } else {
        test_value(i)
    }
}

/// Run a single differential test: build an SST with the given config,
/// ingest into RocksDB as oracle, then compare against our reader.
async fn run_differential_test(config: &SstConfig) {
    let dir = tempfile::tempdir().unwrap();
    let sst_path = dir.path().join(format!("{}.sst", config.name));
    let db_dir = dir.path().join("rocksdb");

    // Build RocksDB options from config
    let mut opts = Options::default();
    let mut block_opts = BlockBasedOptions::default();
    match config.index_type {
        IndexType::BinarySearch => {
            block_opts.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
        }
        IndexType::TwoLevelIndexSearch => {
            block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        }
    }
    block_opts.set_bloom_filter(config.bloom_bits_per_key, false);
    block_opts.set_format_version(config.format_version);
    block_opts.set_index_block_restart_interval(config.index_block_restart_interval);
    if config.data_block_hash_index {
        block_opts.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
        block_opts.set_data_block_hash_ratio(0.75);
    }
    match config.checksum {
        Checksum::NoChecksum => block_opts.set_checksum_type(rocksdb::ChecksumType::NoChecksum),
        Checksum::CRC32c => block_opts.set_checksum_type(rocksdb::ChecksumType::CRC32c),
        Checksum::XXHash => block_opts.set_checksum_type(rocksdb::ChecksumType::XXHash),
        Checksum::XXHash64 => block_opts.set_checksum_type(rocksdb::ChecksumType::XXHash64),
        Checksum::XXH3 => block_opts.set_checksum_type(rocksdb::ChecksumType::XXH3),
    }
    block_opts.set_block_size(config.block_size);
    if config.partition_filters {
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(config.metadata_block_size);
    }
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(config.compression);
    if config.zstd_dict_bytes > 0 {
        opts.set_compression_options(
            -14, // window_bits (default)
            6,   // level
            0,   // strategy
            config.zstd_dict_bytes,
        );
        opts.set_zstd_max_train_bytes(config.zstd_train_bytes);
    }

    // Build SST file with deterministic entries
    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    let mut all_keys: Vec<Vec<u8>> = Vec::with_capacity(config.num_entries);

    for i in 0..config.num_entries {
        let key = test_key(i);
        let value = test_value_with_size(i, config.value_size_bytes);
        builder.put(&key, &value).unwrap();
        all_keys.push(key);
    }
    builder.finish().unwrap();

    // Ingest into RocksDB as oracle
    let mut rocks_opts = Options::default();
    rocks_opts.create_if_missing(true);
    let db = rocksdb::DB::open(&rocks_opts, &db_dir).unwrap();
    let mut ingest_opts = rocksdb::IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    db.ingest_external_file_opts(&ingest_opts, vec![sst_path.as_path()])
        .unwrap();

    // Open with our reader.
    let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
        .await
        .unwrap();

    // Compare results for all keys
    for key in &all_keys {
        let rocks_result = db.get(key).unwrap();
        let our_result = store.get(key).await.unwrap_or_else(|err| {
            panic!(
                "[{}] get errored for key {:?}: {err:?}",
                config.name,
                String::from_utf8_lossy(key)
            )
        });
        assert_eq!(
            rocks_result.as_deref(),
            our_result.as_deref(),
            "[{}] mismatch for key {:?}",
            config.name,
            String::from_utf8_lossy(key)
        );
    }

    // Negative lookups
    let negative_keys: Vec<Vec<u8>> = vec![
        b"aaa".to_vec(),
        b"zzz".to_vec(),
        b"k99999999".to_vec(),
        b"".to_vec(),
    ];
    for key in &negative_keys {
        let rocks_result = db.get(key).unwrap();
        let our_result = store.get(key).await.unwrap_or_else(|err| {
            panic!(
                "[{}] negative get errored for key {:?}: {err:?}",
                config.name,
                String::from_utf8_lossy(key)
            )
        });
        assert_eq!(
            rocks_result.as_deref(),
            our_result.as_deref(),
            "[{}] negative mismatch for key {:?}",
            config.name,
            String::from_utf8_lossy(key)
        );
    }

    let rocks_scan: Vec<(Vec<u8>, Vec<u8>)> = db
        .iterator(rocksdb::IteratorMode::Start)
        .map(|item| {
            let (key, value) = item.unwrap();
            (key.to_vec(), value.to_vec())
        })
        .collect();
    let our_scan = store
        .scan(b"", &[0xFF], usize::MAX)
        .await
        .unwrap_or_else(|err| panic!("[{}] full scan errored: {err:?}", config.name));
    let our_scan: Vec<(Vec<u8>, Vec<u8>)> = our_scan
        .into_iter()
        .map(|(key, value)| (key, value.to_vec()))
        .collect();
    assert_eq!(rocks_scan, our_scan, "[{}] full scan mismatch", config.name);

    let limit = 7;
    let mut cursor = EngineScanCursor::START;
    let mut pages = rocks_scan.chunks(limit);
    loop {
        let page = store.scan_positioned(cursor, limit).await.unwrap();
        // `limit` is not a hard cap: a page grows past it when a block holds
        // more entries than the cursor has positions for. No block here is
        // that large, so each page is exactly the next `limit` keys.
        let expected: Vec<&[u8]> = pages
            .next()
            .unwrap_or_default()
            .iter()
            .map(|(key, _)| key.as_slice())
            .collect();
        assert_eq!(expected, page.keys, "[{}] page mismatch", config.name);
        assert_eq!(
            pages.len() == 0,
            page.next.is_none(),
            "[{}] scan must end with the last key",
            config.name
        );
        let Some(next) = page.next else { break };
        cursor = next;
    }
}

// ── Format × index sweep ──────────────────────────────────────────────

#[test]
fn compat_v5_binary_search() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v5_binary_search",
        format_version: 5,
        index_type: IndexType::BinarySearch,
        partition_filters: false,
        ..Default::default()
    }));
}

#[test]
fn compat_v5_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v5_partitioned",
        format_version: 5,
        index_type: IndexType::TwoLevelIndexSearch,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_binary_search() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_binary_search",
        format_version: 6,
        index_type: IndexType::BinarySearch,
        partition_filters: false,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_partitioned",
        format_version: 6,
        index_type: IndexType::TwoLevelIndexSearch,
        ..Default::default()
    }));
}

// ── Compression sweep ─────────────────────────────────────────────────

#[test]
fn compat_no_compression() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "no_compression",
        compression: DBCompressionType::None,
        ..Default::default()
    }));
}

#[test]
fn compat_snappy() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "snappy",
        compression: DBCompressionType::Snappy,
        ..Default::default()
    }));
}

#[test]
fn compat_zstd() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "zstd",
        compression: DBCompressionType::Zstd,
        ..Default::default()
    }));
}

#[test]
fn compat_zstd_with_dict() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "zstd_with_dict",
        compression: DBCompressionType::Zstd,
        zstd_dict_bytes: 16384,
        zstd_train_bytes: 65536,
        num_entries: 1000,
        ..Default::default()
    }));
}

#[test]
fn compat_lz4() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "lz4",
        compression: DBCompressionType::Lz4,
        ..Default::default()
    }));
}

#[test]
fn compat_lz4hc() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "lz4hc",
        compression: DBCompressionType::Lz4hc,
        ..Default::default()
    }));
}

#[test]
fn compat_v5_lz4_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v5_lz4_partitioned",
        format_version: 5,
        compression: DBCompressionType::Lz4,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_lz4_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_lz4_partitioned",
        format_version: 6,
        compression: DBCompressionType::Lz4,
        ..Default::default()
    }));
}

// ── Checksum sweep ────────────────────────────────────────────────────

#[test]
fn compat_crc32c() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "crc32c",
        checksum: Checksum::CRC32c,
        ..Default::default()
    }));
}

#[test]
fn compat_no_checksum() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "no_checksum",
        checksum: Checksum::NoChecksum,
        ..Default::default()
    }));
}

#[test]
fn compat_xxhash() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "xxhash",
        checksum: Checksum::XXHash,
        ..Default::default()
    }));
}

#[test]
fn compat_xxhash64() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "xxhash64",
        checksum: Checksum::XXHash64,
        ..Default::default()
    }));
}

#[test]
fn compat_xxh3() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "xxh3",
        checksum: Checksum::XXH3,
        ..Default::default()
    }));
}

// ── Data variety ──────────────────────────────────────────────────────

#[test]
fn compat_small_values() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "small_values",
        num_entries: 500,
        ..Default::default()
    }));
}

#[test]
fn compat_large_values() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "large_values",
        num_entries: 100,
        ..Default::default()
    }));
}

#[test]
fn compat_shared_prefix_keys() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "shared_prefix_keys",
        num_entries: 500,
        ..Default::default()
    }));
}

#[test]
fn compat_single_entry() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "single_entry",
        num_entries: 1,
        ..Default::default()
    }));
}

#[test]
fn compat_many_entries() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "many_entries",
        num_entries: 10_000,
        ..Default::default()
    }));
}

// ── Block size sweep ──────────────────────────────────────────────────

#[test]
fn compat_block_size_1kb() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "block_size_1kb",
        block_size: 1024,
        num_entries: 500,
        ..Default::default()
    }));
}

#[test]
fn compat_block_size_64kb() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "block_size_64kb",
        block_size: 64 * 1024,
        num_entries: 500,
        ..Default::default()
    }));
}

#[test]
fn compat_index_block_restart_interval_sweep() {
    brr_testutil::uring::start(async {
        for (name, format_version, index_block_restart_interval) in [
            ("index_restart_v5_i1", 5, 1),
            ("index_restart_v5_i4", 5, 4),
            ("index_restart_v5_i16", 5, 16),
            ("index_restart_v7_i4", 7, 4),
            ("index_restart_v7_i16", 7, 16),
        ] {
            run_differential_test(&SstConfig {
                name,
                format_version,
                index_type: IndexType::BinarySearch,
                partition_filters: false,
                block_size: 64,
                index_block_restart_interval,
                num_entries: 5_000,
                ..Default::default()
            })
            .await;
        }
    });
}

#[test]
fn compat_single_large_entry_value() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "single_large_entry_value",
        num_entries: 1,
        block_size: 1024,
        value_size_bytes: Some(4096),
        ..Default::default()
    }));
}

// ── Combined format × compression ─────────────────────────────────────

#[test]
fn compat_v5_snappy_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v5_snappy_partitioned",
        format_version: 5,
        compression: DBCompressionType::Snappy,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_zstd_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_zstd_partitioned",
        format_version: 6,
        compression: DBCompressionType::Zstd,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_zstd_dict_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_zstd_dict_partitioned",
        format_version: 6,
        compression: DBCompressionType::Zstd,
        zstd_dict_bytes: 16384,
        zstd_train_bytes: 65536,
        num_entries: 1000,
        ..Default::default()
    }));
}

// ── Format version 7 sweep ────────────────────────────────────────────
//
// v7 uses the same extended footer layout as v6 but bumps the version
// field. Keep these in the deterministic sweep so format-specific
// regressions are caught even if broader property tests still pass.

#[test]
fn compat_v7_binary_search() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_binary_search",
        format_version: 7,
        index_type: IndexType::BinarySearch,
        partition_filters: false,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_partitioned",
        format_version: 7,
        index_type: IndexType::TwoLevelIndexSearch,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_snappy_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_snappy_partitioned",
        format_version: 7,
        compression: DBCompressionType::Snappy,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_lz4_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_lz4_partitioned",
        format_version: 7,
        compression: DBCompressionType::Lz4,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_zstd_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_zstd_partitioned",
        format_version: 7,
        compression: DBCompressionType::Zstd,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_zstd_dict_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_zstd_dict_partitioned",
        format_version: 7,
        compression: DBCompressionType::Zstd,
        zstd_dict_bytes: 16384,
        zstd_train_bytes: 65536,
        num_entries: 1000,
        ..Default::default()
    }));
}

// ── Context-checksum combinations (format_version >= 6) ──────────────
//
// The context checksum modifier (checksum_modifier_for_context) only fires
// when format_version >= 6 AND base_context_checksum != 0. The existing
// tests for XXH3 use v5 (no modifier) and the v6 tests use CRC32c.
// These cases exercise the modifier with non-CRC hash families.

#[test]
fn compat_v6_xxh3_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_xxh3_partitioned",
        format_version: 6,
        checksum: Checksum::XXH3,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_xxh3_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_xxh3_partitioned",
        format_version: 7,
        checksum: Checksum::XXH3,
        ..Default::default()
    }));
}

#[test]
fn compat_v6_xxhash64_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v6_xxhash64_partitioned",
        format_version: 6,
        checksum: Checksum::XXHash64,
        ..Default::default()
    }));
}

#[test]
fn compat_v7_xxhash_binary_search() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "v7_xxhash_binary_search",
        format_version: 7,
        checksum: Checksum::XXHash,
        index_type: IndexType::BinarySearch,
        partition_filters: false,
        ..Default::default()
    }));
}

// ── Data-block hash index ─────────────────────────────────────────────
//
// RocksDB's DataBlockIndexType::BinaryAndHash embeds a MurmurHash1 hash
// table at the end of each data block for O(1) point-lookup within a
// block (falling back to binary search on collision). This exercises the
// DATA_BLOCK_HASH_INDEX_BIT branch in block.rs.

#[test]
fn compat_data_block_hash_index_flat() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "data_block_hash_index_flat",
        index_type: IndexType::BinarySearch,
        partition_filters: false,
        data_block_hash_index: true,
        num_entries: 300,
        ..Default::default()
    }));
}

#[test]
fn compat_data_block_hash_index_partitioned() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "data_block_hash_index_partitioned",
        index_type: IndexType::TwoLevelIndexSearch,
        data_block_hash_index: true,
        num_entries: 300,
        ..Default::default()
    }));
}

#[test]
fn compat_data_block_hash_index_v6_lz4() {
    brr_testutil::uring::start(run_differential_test(&SstConfig {
        name: "data_block_hash_index_v6_lz4",
        format_version: 6,
        compression: DBCompressionType::Lz4,
        data_block_hash_index: true,
        num_entries: 300,
        ..Default::default()
    }));
}
