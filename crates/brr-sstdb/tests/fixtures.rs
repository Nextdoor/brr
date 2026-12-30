//! Committed fixture tests: verify brr-sstdb against pre-generated golden
//! SST files with known expected outputs.
//!
//! Each fixture is an SST file + a JSON manifest listing expected key→value pairs.
//! The `generate_fixtures` test (marked `#[ignore]`) regenerates all fixtures.

use brr_sstdb::ReadOnlySstStore;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Expected results for a fixture SST.
#[derive(Debug, Serialize, Deserialize)]
struct FixtureManifest {
    /// Description of the fixture.
    description: String,
    /// Expected key→value pairs. `null` value means the key should return `None`
    /// (tombstone or missing). Keys/values are hex-encoded.
    entries: BTreeMap<String, Option<String>>,
}

/// Checksum type (mirrors rocksdb::ChecksumType, which doesn't impl Copy).
#[derive(Clone, Copy)]
enum Checksum {
    CRC32c,
}

/// Fixture configuration for generation.
struct FixtureConfig {
    name: &'static str,
    description: &'static str,
    format_version: i32,
    compression: rocksdb::DBCompressionType,
    checksum: Checksum,
    /// Dictionary size in bytes (0 = disabled). Works with both Zstd and LZ4.
    dict_bytes: i32,
    /// Training data size for dictionary trainer (0 = disabled).
    dict_train_bytes: i32,
    /// Indices to delete instead of put.
    deletes: Vec<usize>,
    index_type: rocksdb::BlockBasedIndexType,
}

fn fixtures_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

/// Generate deterministic entries for fixtures (100 entries each).
fn fixture_entries(num: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..num)
        .map(|i| {
            let key = format!("fk{i:06}").into_bytes();
            let value = format!("fv{i:06}-{}", "d".repeat(i % 30 + 1)).into_bytes();
            (key, value)
        })
        .collect()
}

fn hex_encode(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}

fn hex_decode(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn all_fixture_configs() -> Vec<FixtureConfig> {
    vec![
        FixtureConfig {
            name: "v5_crc32c_none",
            description: "Format v5, CRC32c checksum, no compression",
            format_version: 5,
            compression: rocksdb::DBCompressionType::None,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v5_crc32c_snappy",
            description: "Format v5, CRC32c checksum, Snappy compression",
            format_version: 5,
            compression: rocksdb::DBCompressionType::Snappy,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v5_crc32c_zstd",
            description: "Format v5, CRC32c checksum, Zstd compression",
            format_version: 5,
            compression: rocksdb::DBCompressionType::Zstd,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v6_crc32c_none",
            description: "Format v6, CRC32c checksum, no compression",
            format_version: 6,
            compression: rocksdb::DBCompressionType::None,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v6_crc32c_zstd",
            description: "Format v6, CRC32c checksum, Zstd compression",
            format_version: 6,
            compression: rocksdb::DBCompressionType::Zstd,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v6_crc32c_zstd_dict",
            description: "Format v6, CRC32c checksum, Zstd+dict compression",
            format_version: 6,
            compression: rocksdb::DBCompressionType::Zstd,
            checksum: Checksum::CRC32c,
            dict_bytes: 16384,
            // These entries are too few to train a dictionary, and RocksDB then
            // writes none. Without training it uses the entries themselves.
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v5_with_deletes",
            description: "Format v5 with tombstones (every 4th entry deleted)",
            format_version: 5,
            compression: rocksdb::DBCompressionType::None,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: (0..100).filter(|i| i % 4 == 0).collect(),
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v6_flat_index",
            description: "Format v6, BinarySearch (flat) index, no compression",
            format_version: 6,
            compression: rocksdb::DBCompressionType::None,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::BinarySearch,
        },
        FixtureConfig {
            name: "v5_flat_index_zstd",
            description: "Format v5, BinarySearch (flat) index, Zstd compression",
            format_version: 5,
            compression: rocksdb::DBCompressionType::Zstd,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::BinarySearch,
        },
        FixtureConfig {
            name: "v6_crc32c_lz4",
            description: "Format v6, CRC32c checksum, LZ4 compression (no dict)",
            format_version: 6,
            compression: rocksdb::DBCompressionType::Lz4,
            checksum: Checksum::CRC32c,
            dict_bytes: 0,
            dict_train_bytes: 0,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
        FixtureConfig {
            name: "v6_crc32c_lz4_dict",
            description: "Format v6, CRC32c checksum, LZ4+dict compression",
            format_version: 6,
            compression: rocksdb::DBCompressionType::Lz4,
            checksum: Checksum::CRC32c,
            dict_bytes: 16384,
            dict_train_bytes: 65536,
            deletes: vec![],
            index_type: rocksdb::BlockBasedIndexType::TwoLevelIndexSearch,
        },
    ]
}

/// Without its dictionary, a dictionary fixture tests nothing extra.
fn assert_dictionary_matches_config(config: &FixtureConfig, sst_path: &Path) {
    let name = b"rocksdb.compression_dict";
    let sst = std::fs::read(sst_path).unwrap();
    let has_dictionary = sst.windows(name.len()).any(|window| window == name);
    assert_eq!(has_dictionary, config.dict_bytes > 0, "{}", config.name);
}

/// Generate a single fixture SST + JSON manifest.
fn generate_fixture(config: &FixtureConfig) {
    let dir = fixtures_dir();
    let sst_path = dir.join(format!("{}.sst", config.name));
    let json_path = dir.join(format!("{}.json", config.name));

    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, false);
    let is_partitioned = matches!(
        config.index_type,
        rocksdb::BlockBasedIndexType::TwoLevelIndexSearch
    );
    if is_partitioned {
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
    } else {
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
        block_opts.set_partition_filters(false);
    }
    block_opts.set_format_version(config.format_version);
    match config.checksum {
        Checksum::CRC32c => block_opts.set_checksum_type(rocksdb::ChecksumType::CRC32c),
    }
    opts.set_block_based_table_factory(&block_opts);
    opts.set_compression_type(config.compression);
    if config.dict_bytes > 0 {
        opts.set_compression_options(-14, 6, 0, config.dict_bytes);
        // Only Zstd trains a dictionary. LZ4 uses the entries themselves.
        opts.set_zstd_max_train_bytes(config.dict_train_bytes);
    }

    let entries = fixture_entries(100);
    let delete_set: std::collections::HashSet<usize> = config.deletes.iter().copied().collect();

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    let mut manifest_entries = BTreeMap::new();

    for (i, (key, value)) in entries.iter().enumerate() {
        if delete_set.contains(&i) {
            builder.delete(key).unwrap();
            manifest_entries.insert(hex_encode(key), None);
        } else {
            builder.put(key, value).unwrap();
            manifest_entries.insert(hex_encode(key), Some(hex_encode(value)));
        }
    }
    builder.finish().unwrap();
    assert_dictionary_matches_config(config, &sst_path);

    // Also add some negative lookups to the manifest
    for neg_key in &[b"aaa".as_ref(), b"zzz".as_ref(), b"fk999999".as_ref()] {
        manifest_entries.insert(hex_encode(neg_key), None);
    }

    let manifest = FixtureManifest {
        description: config.description.to_string(),
        entries: manifest_entries,
    };
    let json = serde_json::to_string_pretty(&manifest).unwrap();
    std::fs::write(json_path, json).unwrap();
}

/// Regenerate all fixture files. Run with:
/// `cargo test -p brr-sstdb --test fixtures -- --ignored generate_fixtures`
#[test]
#[ignore]
fn generate_fixtures() {
    for config in &all_fixture_configs() {
        generate_fixture(config);
    }
}

/// Verify a single fixture against its JSON manifest.
async fn verify_fixture(name: &str) {
    let dir = fixtures_dir();
    let sst_path = dir.join(format!("{name}.sst"));
    let json_path = dir.join(format!("{name}.json"));

    assert!(
        sst_path.exists(),
        "fixture SST missing: {sst_path:?} (run `cargo test -p brr-sstdb --test fixtures -- --ignored generate_fixtures` to generate)"
    );

    let configs = all_fixture_configs();
    let config = configs.iter().find(|config| config.name == name).unwrap();
    assert_dictionary_matches_config(config, &sst_path);

    let manifest: FixtureManifest =
        serde_json::from_str(&std::fs::read_to_string(&json_path).unwrap()).unwrap();

    let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
        .await
        .unwrap();

    for (hex_key, expected_hex_value) in &manifest.entries {
        let key = hex_decode(hex_key);
        let result = store.get(&key).await.unwrap();
        let expected = expected_hex_value.as_ref().map(|v| hex_decode(v));
        assert_eq!(
            result.as_deref(),
            expected.as_deref(),
            "[{name}] mismatch for key {:?}",
            String::from_utf8_lossy(&key)
        );
    }
}

#[test]
fn fixture_v5_crc32c_none() {
    brr_testutil::uring::start(verify_fixture("v5_crc32c_none"));
}

#[test]
fn fixture_v5_crc32c_snappy() {
    brr_testutil::uring::start(verify_fixture("v5_crc32c_snappy"));
}

#[test]
fn fixture_v5_crc32c_zstd() {
    brr_testutil::uring::start(verify_fixture("v5_crc32c_zstd"));
}

#[test]
fn fixture_v6_crc32c_none() {
    brr_testutil::uring::start(verify_fixture("v6_crc32c_none"));
}

#[test]
fn fixture_v6_crc32c_zstd() {
    brr_testutil::uring::start(verify_fixture("v6_crc32c_zstd"));
}

#[test]
fn fixture_v6_crc32c_zstd_dict() {
    brr_testutil::uring::start(verify_fixture("v6_crc32c_zstd_dict"));
}

/// Snapshots are complete, so an SST containing tombstones must be rejected
/// at open time rather than served.
#[test]
fn fixture_v5_with_deletes_rejected() {
    brr_testutil::uring::start(async {
        let sst_path = fixtures_dir().join("v5_with_deletes.sst");
        assert!(
            sst_path.exists(),
            "fixture SST missing: {sst_path:?} (run `cargo test -p brr-sstdb --test fixtures -- --ignored generate_fixtures` to generate)"
        );
        let err = match ReadOnlySstStore::open_with_handle(&[sst_path], false, true).await {
            Err(err) => err,
            Ok(_) => panic!("expected tombstone-bearing SST to be rejected at open"),
        };
        assert!(
            err.to_string().contains("tombstones"),
            "unexpected error: {err}"
        );
    });
}

#[test]
fn fixture_v6_flat_index() {
    brr_testutil::uring::start(verify_fixture("v6_flat_index"));
}

#[test]
fn fixture_v5_flat_index_zstd() {
    brr_testutil::uring::start(verify_fixture("v5_flat_index_zstd"));
}

#[test]
fn fixture_v6_crc32c_lz4() {
    brr_testutil::uring::start(verify_fixture("v6_crc32c_lz4"));
}

#[test]
fn fixture_v6_crc32c_lz4_dict() {
    brr_testutil::uring::start(verify_fixture("v6_crc32c_lz4_dict"));
}

/// Multi-version fixture: two versions of `"a"` (the older pinned by a
/// snapshot across the flush) force RocksDB to store index separators as full
/// internal keys (`rocksdb.index.key.is.user.key` = 0). brr's read paths
/// compare index separators bytewise against bare user keys, so such files
/// must be rejected at open instead of silently mis-routing lookups.
/// `SstBuilder` cannot produce this file — `SstFileWriter` forbids duplicate
/// user keys — so it is written through a real RocksDB database flush.
const MULTIVERSION_FIXTURE: &str = "v6_multiversion_internal_key_index";

/// Regenerate the multi-version rejection fixture. Run with:
/// `cargo test -p brr-sstdb --test fixtures -- --ignored generate_multiversion_fixture`
#[test]
#[ignore]
fn generate_multiversion_fixture() {
    let dir = fixtures_dir();
    let tmp = tempfile::tempdir().unwrap();
    let db_path = tmp.path().join("multiversion.db");

    let mut opts = rocksdb::Options::default();
    opts.create_if_missing(true);
    opts.set_disable_auto_compactions(true);
    opts.set_compression_type(rocksdb::DBCompressionType::None);
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_partition_filters(true);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_metadata_block_size(128);
    block_opts.set_block_size(64);
    block_opts.set_format_version(6);
    block_opts.set_checksum_type(rocksdb::ChecksumType::CRC32c);
    opts.set_block_based_table_factory(&block_opts);

    let db = rocksdb::DB::open(&opts, &db_path).unwrap();
    let value = vec![b'v'; 128];
    db.put(b"a", &value).unwrap();
    let snapshot = db.snapshot();
    db.put(b"a", &value).unwrap();
    db.put(b"a\x00", &value).unwrap();
    db.put(b"a\x00\x00", &value).unwrap();
    let mut flush_opts = rocksdb::FlushOptions::default();
    flush_opts.set_wait(true);
    db.flush_opt(&flush_opts).unwrap();
    drop(snapshot);
    let live_files = db.live_files().unwrap();
    assert_eq!(live_files.len(), 1, "expected a single flushed SST");
    let src = db_path.join(live_files[0].name.trim_start_matches('/'));
    std::fs::copy(&src, dir.join(format!("{MULTIVERSION_FIXTURE}.sst"))).unwrap();
    drop(db);

    let manifest = FixtureManifest {
        description: "Multi-version SST with internal-key index separators \
                      (rocksdb.index.key.is.user.key = 0); brr must reject it at open"
            .to_string(),
        entries: BTreeMap::new(),
    };
    std::fs::write(
        dir.join(format!("{MULTIVERSION_FIXTURE}.json")),
        serde_json::to_string_pretty(&manifest).unwrap(),
    )
    .unwrap();
}

#[test]
fn fixture_multiversion_internal_key_index_rejected() {
    brr_testutil::uring::start(async {
        let sst_path = fixtures_dir().join(format!("{MULTIVERSION_FIXTURE}.sst"));
        assert!(
            sst_path.exists(),
            "fixture SST missing: {sst_path:?} (run `cargo test -p brr-sstdb --test fixtures -- --ignored generate_multiversion_fixture` to generate)"
        );
        let err = match ReadOnlySstStore::open_with_handle(&[sst_path], false, true).await {
            Err(err) => err,
            Ok(_) => panic!("expected multi-version SST to be rejected at open"),
        };
        assert!(
            err.to_string()
                .contains("multi-version SSTs are not supported"),
            "unexpected error: {err}"
        );
    });
}
