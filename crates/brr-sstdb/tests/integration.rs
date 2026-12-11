//! Integration tests: read real RocksDB-generated SST files with our reader.

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore, SstCache};
use bytes::Bytes;

/// Create SST with partitioned index (matching brr-testgen options) and read with our reader.
#[test]
fn test_read_partitioned_sst() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("partitioned.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();

        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..1000 {
            let key = format!("{:08}", i);
            let value = format!("value-{:08}", i);
            builder.put(key.as_bytes(), value.as_bytes()).unwrap();
            expected.push((key.into_bytes(), value.into_bytes()));
        }

        builder.finish().unwrap();

        // Open with our reader via ReadOnlySstStore
        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // Look up every key we inserted
        for (key, value) in &expected {
            let result = store.get(key).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(value.as_slice()),
                "mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }

        // Negative lookups
        assert_eq!(store.get(b"nonexistent").await.unwrap(), None);
        assert_eq!(store.get(b"zzzzzzz").await.unwrap(), None);
        assert_eq!(store.get(b"").await.unwrap(), None);
    });
}

/// Differential test: compare our reader against RocksDB for the same SST file.
#[test]
fn test_differential_rocksdb_vs_sstable() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("diff.sst");
        let db_dir = dir.path().join("rocksdb");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();

        let mut keys: Vec<Vec<u8>> = Vec::new();
        for i in 0..500 {
            let key = format!("k{:06}", i);
            let value = format!("v{:06}-{}", i, "x".repeat(i % 100));
            builder.put(key.as_bytes(), value.as_bytes()).unwrap();
            keys.push(key.into_bytes());
        }
        builder.finish().unwrap();

        // Open with RocksDB
        let mut rocks_opts = rocksdb::Options::default();
        rocks_opts.create_if_missing(true);
        let db = rocksdb::DB::open(&rocks_opts, &db_dir).unwrap();
        let mut ingest_opts = rocksdb::IngestExternalFileOptions::default();
        ingest_opts.set_move_files(false);
        db.ingest_external_file_opts(&ingest_opts, vec![sst_path.as_path()])
            .unwrap();

        // Open with our reader
        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // Compare results for all keys + some negative keys
        for key in &keys {
            let rocks_result = db.get(key).unwrap();
            let our_result = store.get(key).await.unwrap();
            assert_eq!(
                rocks_result.as_deref(),
                our_result.as_deref(),
                "mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }

        // Negative lookups
        let negative_keys = vec![b"aaa".to_vec(), b"zzz".to_vec(), b"k000000_extra".to_vec()];
        for key in &negative_keys {
            let rocks_result = db.get(key).unwrap();
            let our_result = store.get(key).await.unwrap();
            assert_eq!(
                rocks_result.as_deref(),
                our_result.as_deref(),
                "negative mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }
    });
}

/// A single flushed SST can contain multiple versions of the same user key
/// across different data blocks. Point lookup and scan must still expose only
/// the newest visible version, matching RocksDB.
#[test]
fn test_single_sst_duplicate_user_key_across_blocks_matches_rocksdb() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let db_dir = dir.path().join("rocksdb-dup-blocks");

        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(true);
        opts.set_disable_auto_compactions(true);

        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
        block_opts.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
        block_opts.set_data_block_hash_ratio(0.75);
        block_opts.set_block_size(4096);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let db = rocksdb::DB::open(&opts, &db_dir).unwrap();

        // Large values force separate data blocks while keeping the same user
        // key present in the flushed SST with multiple sequence numbers.
        db.put(b"aab", vec![b'1'; 4100]).unwrap();
        db.put(b"axy", vec![b'2'; 4100]).unwrap();
        db.put(b"axy", vec![b'3'; 4100]).unwrap();
        db.flush().unwrap();

        let live_files = db.live_files().unwrap();
        assert_eq!(live_files.len(), 1, "expected one flushed SST");
        let sst_path = db_dir.join(live_files[0].name.trim_start_matches('/'));

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        let get_keys: [&[u8]; 4] = [b"aab", b"axy", b"azz", b"zzz"];
        for key in get_keys {
            let rocks_result = db.get(key).unwrap();
            let our_result = store.get(key).await.unwrap();
            assert_eq!(
                rocks_result.as_deref(),
                our_result.as_deref(),
                "get mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }

        let mut rocks_scan = Vec::new();
        let iter = db.iterator(rocksdb::IteratorMode::From(
            b"aaa",
            rocksdb::Direction::Forward,
        ));
        for item in iter {
            let (key, value) = item.unwrap();
            if key.as_ref() >= &b"azz"[..] {
                break;
            }
            rocks_scan.push((key.to_vec(), value.to_vec()));
        }

        let our_scan = store.scan(b"aaa", b"azz", 10).await.unwrap();
        let our_scan: Vec<(Vec<u8>, Vec<u8>)> = our_scan
            .into_iter()
            .map(|(key, value)| (key, value.to_vec()))
            .collect();

        assert_eq!(
            our_scan, rocks_scan,
            "scan mismatch across duplicate blocks"
        );
    });
}

/// Test with Zstd-compressed SST.
#[test]
fn test_read_zstd_compressed_sst() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("zstd.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);
        opts.set_compression_type(rocksdb::DBCompressionType::Zstd);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();

        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..500 {
            let key = format!("{:08}", i);
            let value = format!("compressed-value-{:08}", i);
            builder.put(key.as_bytes(), value.as_bytes()).unwrap();
            expected.push((key.into_bytes(), value.into_bytes()));
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        for (key, value) in &expected {
            let result = store.get(key).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(value.as_slice()),
                "mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }
    });
}

/// Edge case: single-entry SST.
#[test]
fn test_single_entry_sst() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("single.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        builder.put(b"only-key", b"only-value").unwrap();
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        assert_eq!(
            store.get(b"only-key").await.unwrap(),
            Some(Bytes::from_static(b"only-value"))
        );
        assert_eq!(store.get(b"other").await.unwrap(), None);
        assert_eq!(store.get(b"").await.unwrap(), None);
    });
}

/// Edge case: boundary keys (first and last).
#[test]
fn test_boundary_keys() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("boundary.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        for i in 0..100 {
            builder.put(format!("{:04}", i).as_bytes(), b"val").unwrap();
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // First key
        assert_eq!(
            store.get(b"0000").await.unwrap(),
            Some(Bytes::from_static(b"val"))
        );
        // Last key
        assert_eq!(
            store.get(b"0099").await.unwrap(),
            Some(Bytes::from_static(b"val"))
        );
        // Before first
        assert_eq!(store.get(b"").await.unwrap(), None);
        // After last
        assert_eq!(store.get(b"0100").await.unwrap(), None);
    });
}

/// Various key/value sizes.
#[test]
fn test_various_sizes() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("sizes.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();

        let entries: Vec<(Vec<u8>, Vec<u8>)> = vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"medium-key-here".to_vec(), vec![b'x'; 100]),
            (b"prefix_aaa".to_vec(), b"val_a".to_vec()),
            (b"prefix_aab".to_vec(), b"val_b".to_vec()),
            (b"prefix_aac".to_vec(), b"val_c".to_vec()),
            (b"z-large".to_vec(), vec![b'L'; 10000]),
        ];

        for (k, v) in &entries {
            builder.put(k, v).unwrap();
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        for (key, value) in &entries {
            let result = store.get(key).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(value.as_slice()),
                "mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }
    });
}

/// Helper: build a simple SST with CRC32c checksums and return its bytes.
fn build_simple_sst_bytes() -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let sst_path = dir.path().join("base.sst");

    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    for i in 0..100 {
        builder
            .put(
                format!("{:04}", i).as_bytes(),
                format!("val{:04}", i).as_bytes(),
            )
            .unwrap();
    }
    builder.finish().unwrap();
    std::fs::read(&sst_path).unwrap()
}

/// Corruption detection: flipped checksum bits should produce errors.
#[test]
fn test_corrupted_footer() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("corrupt.sst");

        let opts = rocksdb::Options::default();
        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        builder.put(b"key1", b"value1").unwrap();
        builder.finish().unwrap();

        // Corrupt the magic number in the footer
        let mut data = std::fs::read(&sst_path).unwrap();
        let len = data.len();
        data[len - 1] ^= 0xFF;
        let corrupt_path = dir.path().join("corrupt_magic.sst");
        std::fs::write(&corrupt_path, &data).unwrap();

        let result = ReadOnlySstStore::open_with_handle(&[corrupt_path], false, true).await;
        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error for corrupted magic"),
        };
        assert!(err.contains("magic"), "expected magic error, got: {err}");
    });
}

/// Corruption detection: truncated file.
#[test]
fn test_truncated_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("trunc.sst");

        let opts = rocksdb::Options::default();
        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        builder.put(b"key1", b"value1").unwrap();
        builder.finish().unwrap();

        // Truncate to less than footer size
        let truncated = dir.path().join("truncated.sst");
        std::fs::write(&truncated, [0u8; 20]).unwrap();

        let result = ReadOnlySstStore::open_with_handle(&[truncated], false, true).await;
        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error for truncated file"),
        };
        assert!(err.contains("too small"), "expected size error, got: {err}");
    });
}

/// Corruption: flip bits in a data block → checksum error on read.
#[test]
fn test_corrupted_data_block() {
    brr_testutil::uring::start(async {
        let data = build_simple_sst_bytes();

        // Flip bits in the first data block (starts near offset 0)
        let mut corrupted = data.clone();
        corrupted[10] ^= 0xFF;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt_data.sst");
        std::fs::write(&path, &corrupted).unwrap();

        // Opening might succeed (only reads footer + index blocks),
        // but reading a corrupted data block should fail.
        match ReadOnlySstStore::open_with_handle(&[path], false, true).await {
            Ok(store) => {
                let result = store.get(b"0000").await;
                assert!(
                    result.is_err(),
                    "expected checksum error on corrupted data block"
                );
                let err = result.unwrap_err().to_string();
                assert!(
                    err.contains("checksum")
                        || err.contains("format")
                        || err.contains("decompress"),
                    "expected corruption error, got: {err}"
                );
            }
            Err(_) => {
                // Corruption in the first block may also affect index parsing — acceptable
            }
        }
    });
}

/// Corruption: flip bits in the index block → error during open.
#[test]
fn test_corrupted_index_block() {
    brr_testutil::uring::start(async {
        let data = build_simple_sst_bytes();
        let len = data.len();

        let mut corrupted = data.clone();
        let target = len - 60;
        corrupted[target] ^= 0xFF;
        corrupted[target + 1] ^= 0xFF;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt_index.sst");
        std::fs::write(&path, &corrupted).unwrap();

        let result = ReadOnlySstStore::open_with_handle(&[path], false, true).await;
        match result {
            Err(_) => {}
            Ok(_) => panic!("expected error when opening SST with corrupted index"),
        }
    });
}

/// Corruption: zero out the magic number.
#[test]
fn test_zeroed_magic() {
    brr_testutil::uring::start(async {
        let data = build_simple_sst_bytes();
        let len = data.len();

        let mut corrupted = data.clone();
        for b in &mut corrupted[len - 8..] {
            *b = 0;
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zeroed_magic.sst");
        std::fs::write(&path, &corrupted).unwrap();

        let result = ReadOnlySstStore::open_with_handle(&[path], false, true).await;
        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error for zeroed magic"),
        };
        assert!(err.contains("magic"), "expected magic error, got: {err}");
    });
}

/// Corruption: truncate at various offsets.
#[test]
fn test_truncated_at_various_offsets() {
    brr_testutil::uring::start(async {
        let data = build_simple_sst_bytes();
        let dir = tempfile::tempdir().unwrap();

        for &trunc_len in &[0, 10, 52, 53, 100, data.len() / 2] {
            let path = dir.path().join(format!("trunc_{trunc_len}.sst"));
            std::fs::write(&path, &data[..trunc_len.min(data.len())]).unwrap();

            let result = ReadOnlySstStore::open_with_handle(&[path], false, true).await;
            match result {
                Err(_) => {}
                Ok(_) => panic!("expected error for truncation at {trunc_len} bytes"),
            }
        }
    });
}

/// Verify unsupported entry type (Merge) returns proper error.
#[test]
fn test_unsupported_merge_type() {
    let err = brr_sstdb::Error::UnsupportedEntryType(0x2);
    assert!(err.to_string().contains("0x02"));
}

/// Verify range deletions error variant.
#[test]
fn test_range_deletions_error() {
    let err = brr_sstdb::Error::RangeDeletionsNotSupported;
    assert!(err.to_string().contains("range deletions"));
}

/// Multi-file ReadOnlySstStore: 3 SSTs with disjoint key ranges.
#[test]
fn test_store_multi_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let prefixes = [
            ("a", "a_file.sst"),
            ("b", "b_file.sst"),
            ("c", "c_file.sst"),
        ];
        let mut sst_paths = Vec::new();

        for (prefix, filename) in &prefixes {
            let sst_path = dir.path().join(filename);
            let mut opts = rocksdb::Options::default();
            let mut block_opts = rocksdb::BlockBasedOptions::default();
            block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
            block_opts.set_bloom_filter(10.0, false);
            block_opts.set_partition_filters(true);
            block_opts.set_metadata_block_size(4096);
            opts.set_block_based_table_factory(&block_opts);

            let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
            for i in 0..100 {
                let key = format!("{prefix}{i:03}");
                let value = format!("val-{prefix}{i:03}");
                builder.put(key.as_bytes(), value.as_bytes()).unwrap();
            }
            builder.finish().unwrap();
            sst_paths.push(sst_path);
        }

        let store = ReadOnlySstStore::open_with_handle(&sst_paths, false, true)
            .await
            .unwrap();

        // get() finds keys from all files
        for (prefix, _) in &prefixes {
            for i in [0, 42, 99] {
                let key = format!("{prefix}{i:03}");
                let expected = format!("val-{prefix}{i:03}");
                let result = store.get(key.as_bytes()).await.unwrap();
                assert_eq!(
                    result.as_deref(),
                    Some(expected.as_bytes()),
                    "mismatch for key {key}"
                );
            }
        }

        // multi_get across files
        let keys: Vec<&[u8]> = vec![b"a000", b"b050", b"c099", b"missing"];
        let results = store.multi_get(&keys).await.unwrap();
        assert_eq!(results[0], Some(Bytes::from_static(b"val-a000")));
        assert_eq!(results[1], Some(Bytes::from_static(b"val-b050")));
        assert_eq!(results[2], Some(Bytes::from_static(b"val-c099")));
        assert_eq!(results[3], None);

        // Missing keys
        assert_eq!(store.get(b"d000").await.unwrap(), None);
        assert_eq!(store.get(b"z999").await.unwrap(), None);
    });
}

/// multi_get with only nonexistent keys returns all None.
#[test]
fn test_store_multi_get_all_missing() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("some.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        for i in 0..50 {
            builder.put(format!("{i:04}").as_bytes(), b"val").unwrap();
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        let keys: Vec<&[u8]> = vec![b"missing1", b"missing2", b"missing3"];
        let results = store.multi_get(&keys).await.unwrap();
        assert!(results.iter().all(Option::is_none));
    });
}

/// Second lookup for the same key exercises the block cache hit path.
#[test]
fn test_cache_hit_path() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("cache_hit.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        for i in 0..100 {
            builder
                .put(format!("{i:04}").as_bytes(), format!("v{i:04}").as_bytes())
                .unwrap();
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // First lookup — populates cache
        let result1 = store.get(b"0042").await.unwrap();
        assert_eq!(result1, Some(Bytes::from_static(b"v0042")));

        // Second lookup — should hit cache
        let result2 = store.get(b"0042").await.unwrap();
        assert_eq!(result2, Some(Bytes::from_static(b"v0042")));

        // Different key in the same data block — also a cache hit
        let result3 = store.get(b"0043").await.unwrap();
        assert_eq!(result3, Some(Bytes::from_static(b"v0043")));
    });
}

/// Format version 7 SST (highest supported).
#[test]
fn test_format_v7_sst() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("v7.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        block_opts.set_format_version(7);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..200 {
            let key = format!("{i:06}");
            let value = format!("v7-value-{i:06}");
            builder.put(key.as_bytes(), value.as_bytes()).unwrap();
            expected.push((key.into_bytes(), value.into_bytes()));
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        for (key, value) in &expected {
            let result = store.get(key).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(value.as_slice()),
                "mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }

        assert_eq!(store.get(b"nonexistent").await.unwrap(), None);
        assert_eq!(store.get(b"zzzzzzz").await.unwrap(), None);
    });
}

/// Test ReadOnlySstStore wrapper.
#[test]
fn test_read_only_sst_store() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("storage.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        for i in 0..100 {
            builder
                .put(
                    format!("{:04}", i).as_bytes(),
                    format!("v{:04}", i).as_bytes(),
                )
                .unwrap();
        }
        builder.finish().unwrap();

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        // Single get
        assert_eq!(
            store.get(b"0042").await.unwrap(),
            Some(Bytes::from_static(b"v0042"))
        );
        assert_eq!(store.get(b"missing").await.unwrap(), None);

        // Multi-get
        let keys: Vec<&[u8]> = vec![b"0001", b"missing", b"0099"];
        let results = store.multi_get(&keys).await.unwrap();
        assert_eq!(results[0], Some(Bytes::from_static(b"v0001")));
        assert_eq!(results[1], None);
        assert_eq!(results[2], Some(Bytes::from_static(b"v0099")));

        // Exists
        assert!(store.exists(b"0050").await.unwrap());
        assert!(!store.exists(b"nope").await.unwrap());
    });
}

/// Verify that reads succeed with checksum verification disabled.
#[test]
fn test_skip_checksum_verification() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("no_cksum.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        for i in 0..100 {
            builder
                .put(format!("{i:04}").as_bytes(), format!("v{i:04}").as_bytes())
                .unwrap();
        }
        builder.finish().unwrap();

        // Open with verify_checksums = false
        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, false)
            .await
            .unwrap();

        // Point lookups still return correct data
        assert_eq!(
            store.get(b"0000").await.unwrap(),
            Some(Bytes::from_static(b"v0000"))
        );
        assert_eq!(
            store.get(b"0042").await.unwrap(),
            Some(Bytes::from_static(b"v0042"))
        );
        assert_eq!(
            store.get(b"0099").await.unwrap(),
            Some(Bytes::from_static(b"v0099"))
        );
        assert_eq!(store.get(b"missing").await.unwrap(), None);

        // Multi-get
        let keys: Vec<&[u8]> = vec![b"0001", b"missing", b"0050"];
        let results = store.multi_get(&keys).await.unwrap();
        assert_eq!(results[0], Some(Bytes::from_static(b"v0001")));
        assert_eq!(results[1], None);
        assert_eq!(results[2], Some(Bytes::from_static(b"v0050")));
    });
}

/// Helper: generate an SST with disjoint key range [prefix000..prefix{count-1}].
fn generate_sst(
    dir: &std::path::Path,
    name: &str,
    prefix: &str,
    count: usize,
) -> std::path::PathBuf {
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
        let key = format!("{prefix}{i:03}");
        let value = format!("val-{prefix}{i:03}");
        builder.put(key.as_bytes(), value.as_bytes()).unwrap();
    }
    builder.finish().unwrap();
    sst_path
}

/// Helper: generate an SST with custom key-value pairs.
fn generate_sst_with_entries(
    dir: &std::path::Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> std::path::PathBuf {
    let sst_path = dir.join(name);
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_opts.set_bloom_filter(10.0, false);
    block_opts.set_partition_filters(true);
    block_opts.set_metadata_block_size(4096);
    opts.set_block_based_table_factory(&block_opts);

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    sst_path
}

fn generate_sst_with_entries_no_bloom(
    dir: &std::path::Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> std::path::PathBuf {
    let sst_path = dir.join(name);
    let mut opts = rocksdb::Options::default();
    let block_opts = rocksdb::BlockBasedOptions::default();
    opts.set_block_based_table_factory(&block_opts);

    let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    sst_path
}

/// Negative lookups don't scan all files.
#[test]
fn test_negative_lookup_efficiency() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let mut base_paths = Vec::new();
        for prefix in &["a", "b", "c", "d", "e"] {
            base_paths.push(generate_sst(
                dir.path(),
                &format!("{prefix}.sst"),
                prefix,
                100,
            ));
        }

        let store = ReadOnlySstStore::open_with_handle(&base_paths, false, true)
            .await
            .unwrap();

        assert_eq!(store.get(b"z999").await.unwrap(), None);
        assert_eq!(store.get(b"aaa_nonexistent").await.unwrap(), None);
        assert_eq!(store.get(b"").await.unwrap(), None);
    });
}

/// A snapshot SST containing tombstones is rejected at open time — snapshots
/// are complete, so there is nothing beneath them for a tombstone to delete.
#[test]
fn test_rejects_sst_with_tombstones() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let sst = dir.path().join("snapshot.sst");
        let opts = rocksdb::Options::default();
        let mut builder = brr_testutil::sst::SstBuilder::new(&sst, &opts).unwrap();
        builder.put(b"a", b"val").unwrap();
        builder.delete(b"b").unwrap();
        builder.finish().unwrap();

        let result = ReadOnlySstStore::open(
            &[sst],
            false,
            true,
            false,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await;
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("snapshot SST with tombstones should be rejected"),
        };
        let msg = err.to_string();
        assert!(
            msg.contains("tombstones"),
            "error should mention tombstones: {msg}"
        );
    });
}

/// Lookups must still route correctly when bloom filters are absent.
#[test]
fn test_get_and_multi_get_without_bloom_filters() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let sst = generate_sst_with_entries_no_bloom(
            dir.path(),
            "no-bloom.sst",
            &[(b"a", b"val_a"), (b"b", b"val_b"), (b"c", b"val_c")],
        );

        let store = ReadOnlySstStore::open_with_handle(&[sst], false, true)
            .await
            .unwrap();

        assert_eq!(
            store.get(b"a").await.unwrap(),
            Some(Bytes::from_static(b"val_a"))
        );
        assert_eq!(store.get(b"ghost").await.unwrap(), None);

        let keys: Vec<&[u8]> = vec![b"a", b"b", b"c", b"ghost", b"b"];
        let results = store.multi_get(&keys).await.unwrap();

        assert_eq!(results[0], Some(Bytes::from_static(b"val_a")));
        assert_eq!(results[1], Some(Bytes::from_static(b"val_b")));
        assert_eq!(results[2], Some(Bytes::from_static(b"val_c")));
        assert_eq!(
            results[3], None,
            "missing key should stay missing without bloom"
        );
        assert_eq!(
            results[4],
            Some(Bytes::from_static(b"val_b")),
            "duplicate slot should be preserved without bloom"
        );
    });
}

/// Overlapping SST files must be rejected at open time.
#[test]
fn test_rejects_overlapping_ssts() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let base_a = generate_sst(dir.path(), "base-a.sst", "k", 128);
        let base_b = generate_sst(dir.path(), "base-b.sst", "k", 128);

        let err = match ReadOnlySstStore::open_with_handle(&[base_a, base_b], false, true).await {
            Ok(_) => panic!("overlapping SST files should be rejected"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("overlapping SST files in snapshot"),
            "unexpected error: {err}"
        );
    });
}

/// multi_get should handle a mix of hits and likely bloom-pruned misses that
/// resolve to the same file without returning spurious values.
#[test]
fn test_multi_get_with_present_and_same_block_missing_keys() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let base_sst = generate_sst_with_entries(
            dir.path(),
            "base.sst",
            &[
                (b"alpha", b"v-alpha"),
                (b"bravo", b"v-bravo"),
                (b"charlie", b"v-charlie"),
            ],
        );

        let store = ReadOnlySstStore::open_with_handle(&[base_sst], false, true)
            .await
            .unwrap();

        let keys: Vec<&[u8]> = vec![
            b"alpha",
            b"alphaz",
            b"bravo",
            b"bravoz",
            b"charlie",
            b"charliez",
        ];
        let results = store.multi_get(&keys).await.unwrap();

        assert_eq!(results[0], Some(Bytes::from_static(b"v-alpha")));
        assert_eq!(results[1], None);
        assert_eq!(results[2], Some(Bytes::from_static(b"v-bravo")));
        assert_eq!(results[3], None);
        assert_eq!(results[4], Some(Bytes::from_static(b"v-charlie")));
        assert_eq!(results[5], None);
    });
}

/// Empty store: no files at all, so every API should behave as an
/// empty read-only dataset.
#[test]
fn test_empty_store() {
    brr_testutil::uring::start(async {
        let store = ReadOnlySstStore::open_with_handle(&[], false, true)
            .await
            .unwrap();

        assert_eq!(store.get(b"missing").await.unwrap(), None);
        assert!(!store.exists(b"missing").await.unwrap());

        let keys: Vec<&[u8]> = vec![b"a", b"b", b"a"];
        let results = store.multi_get(&keys).await.unwrap();
        assert_eq!(results, vec![None, None, None]);

        let scan = store.scan(b"a", b"z", usize::MAX).await.unwrap();
        assert!(scan.is_empty());
    });
}

// ── Range scan tests ─────────────────────────────────────────────────

/// Basic range scan over a single SST file.
#[test]
fn test_scan_single_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst(dir.path(), "base.sst", "k", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst], false, true)
            .await
            .unwrap();

        let results = store.scan(b"k010", b"k015", usize::MAX).await.unwrap();
        assert_eq!(results.len(), 5);
        assert_eq!(
            results[0],
            (b"k010".to_vec(), Bytes::from_static(b"val-k010"))
        );
        assert_eq!(
            results[4],
            (b"k014".to_vec(), Bytes::from_static(b"val-k014"))
        );
    });
}

/// Scan across multiple SST files.
#[test]
fn test_scan_multi_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let base_a = generate_sst(dir.path(), "a.sst", "a", 50);
        let base_b = generate_sst(dir.path(), "b.sst", "b", 50);

        let store = ReadOnlySstStore::open_with_handle(&[base_a, base_b], false, true)
            .await
            .unwrap();

        // Scan that spans both files: a048..b002
        let results = store.scan(b"a048", b"b003", usize::MAX).await.unwrap();
        let keys: Vec<&[u8]> = results.iter().map(|(k, _)| k.as_slice()).collect();
        assert_eq!(
            keys,
            vec![b"a048" as &[u8], b"a049", b"b000", b"b001", b"b002",]
        );
    });
}

/// Scan with empty result (range has no keys).
#[test]
fn test_scan_empty_result() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst(dir.path(), "base.sst", "k", 10);

        let store = ReadOnlySstStore::open_with_handle(&[sst], false, true)
            .await
            .unwrap();

        // Range before all keys
        assert!(store
            .scan(b"a000", b"a999", usize::MAX)
            .await
            .unwrap()
            .is_empty());
        // Range after all keys
        assert!(store
            .scan(b"z000", b"z999", usize::MAX)
            .await
            .unwrap()
            .is_empty());
        // Empty range (start >= end)
        assert!(store
            .scan(b"k005", b"k005", usize::MAX)
            .await
            .unwrap()
            .is_empty());
    });
}

/// Scan over entire store contents.
#[test]
fn test_scan_full_range() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst(dir.path(), "base.sst", "k", 20);

        let store = ReadOnlySstStore::open_with_handle(&[sst], false, true)
            .await
            .unwrap();

        // Wide range that covers all keys
        let results = store.scan(b"\x00", b"\xff", usize::MAX).await.unwrap();
        assert_eq!(results.len(), 20);
        // Verify sorted order
        for i in 0..results.len() - 1 {
            assert!(results[i].0 < results[i + 1].0);
        }
    });
}

/// Differential test: scan matches point lookups for the same range.
#[test]
fn test_scan_matches_point_lookups() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let base_a = generate_sst(dir.path(), "a.sst", "a", 50);
        let base_b = generate_sst(dir.path(), "b.sst", "b", 50);

        let store = ReadOnlySstStore::open_with_handle(&[base_a, base_b], false, true)
            .await
            .unwrap();

        let scan_results = store.scan(b"a010", b"a030", usize::MAX).await.unwrap();

        // Verify each scan result matches a point lookup
        for (key, value) in &scan_results {
            let point = store.get(key).await.unwrap();
            assert_eq!(
                point.as_deref(),
                Some(value.as_ref()),
                "scan/get mismatch for key {:?}",
                String::from_utf8_lossy(key)
            );
        }

        // Verify no keys in the range were missed
        for i in 10..30 {
            let key = format!("a{i:03}");
            let point = store.get(key.as_bytes()).await.unwrap();
            if let Some(val) = point {
                assert!(
                    scan_results
                        .iter()
                        .any(|(k, v)| k == key.as_bytes() && v == &val),
                    "point lookup found key {:?} but scan missed it",
                    key
                );
            }
        }
    });
}

/// Bounded scan: limit restricts number of returned entries.
#[test]
fn test_scan_with_limit() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst(dir.path(), "base.sst", "k", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst], false, true)
            .await
            .unwrap();

        // Unbounded scan returns all 100 keys in range.
        let all = store.scan(b"k", b"l", usize::MAX).await.unwrap();
        assert_eq!(all.len(), 100);

        // Bounded scan returns exactly `limit` entries.
        let limited = store.scan(b"k", b"l", 10).await.unwrap();
        assert_eq!(limited.len(), 10);

        // The limited results must be a prefix of the full results.
        assert_eq!(limited, all[..10]);

        // Limit of 1 returns exactly one entry.
        let one = store.scan(b"k", b"l", 1).await.unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0], all[0]);

        // Limit larger than result set returns all results.
        let over = store.scan(b"k010", b"k015", 1000).await.unwrap();
        assert_eq!(over.len(), 5);
    });
}

/// Multi-get and exists should route correctly even with many tiny SSTs.
#[test]
fn test_many_small_files_multi_get_and_exists() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let mut base_paths = Vec::new();
        for prefix in ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l"] {
            base_paths.push(generate_sst(
                dir.path(),
                &format!("{prefix}.sst"),
                prefix,
                8,
            ));
        }

        let store = ReadOnlySstStore::open_with_handle(&base_paths, false, true)
            .await
            .unwrap();

        let keys: Vec<&[u8]> = vec![b"a000", b"c007", b"f003", b"f003", b"l007", b"zzz"];
        let results = store.multi_get(&keys).await.unwrap();

        assert_eq!(results[0], Some(Bytes::from_static(b"val-a000")));
        assert_eq!(results[1], Some(Bytes::from_static(b"val-c007")));
        assert_eq!(results[2], Some(Bytes::from_static(b"val-f003")));
        assert_eq!(results[3], Some(Bytes::from_static(b"val-f003")));
        assert_eq!(results[4], Some(Bytes::from_static(b"val-l007")));
        assert_eq!(results[5], None);

        assert!(store.exists(b"a000").await.unwrap());
        assert!(store.exists(b"l007").await.unwrap());
        assert!(!store.exists(b"m000").await.unwrap());
    });
}

/// Boundary-aligned bounded scan must span file boundaries correctly.
#[test]
fn test_scan_many_small_files_with_limit() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();

        let base_a = generate_sst(dir.path(), "a.sst", "a", 4);
        let base_b = generate_sst(dir.path(), "b.sst", "b", 4);
        let base_c = generate_sst(dir.path(), "c.sst", "c", 4);
        let base_d = generate_sst(dir.path(), "d.sst", "d", 4);

        let store =
            ReadOnlySstStore::open_with_handle(&[base_a, base_b, base_c, base_d], false, true)
                .await
                .unwrap();

        let results = store.scan(b"a003", b"d001", 6).await.unwrap();
        assert_eq!(
            results,
            vec![
                (b"a003".to_vec(), Bytes::from_static(b"val-a003")),
                (b"b000".to_vec(), Bytes::from_static(b"val-b000")),
                (b"b001".to_vec(), Bytes::from_static(b"val-b001")),
                (b"b002".to_vec(), Bytes::from_static(b"val-b002")),
                (b"b003".to_vec(), Bytes::from_static(b"val-b003")),
                (b"c000".to_vec(), Bytes::from_static(b"val-c000")),
            ]
        );
    });
}

/// Block cache: first read is a miss + insert, second read is a hit.
#[test]
fn test_block_cache_hit_after_miss() {
    brr_testutil::uring::start(async {
        let bg_handle = tokio::runtime::Handle::current();
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst_with_entries(
            dir.path(),
            "cached.sst",
            &[(b"alpha", b"one"), (b"beta", b"two"), (b"gamma", b"three")],
        );

        let cache = SstCache::new(64 * 1024 * 1024);
        cache.spawn_background_core(&bg_handle);

        let store = std::sync::Arc::new(
            ReadOnlySstStore::open(
                &[sst_path],
                false,
                true,
                false,
                true,
                Some(cache.clone()),
                EntrySizeLimits::default(),
            )
            .await
            .unwrap(),
        );
        let sh = brr_sstdb::StoreHandle::open(store).await.unwrap();

        // First read — cache miss, populates the cache.
        assert_eq!(
            sh.get(b"alpha").await.unwrap().as_deref(),
            Some(b"one".as_slice())
        );
        assert_eq!(
            sh.get(b"beta").await.unwrap().as_deref(),
            Some(b"two".as_slice())
        );

        // Let the background core process inserts.
        compio::time::sleep(std::time::Duration::from_millis(50)).await;

        let (hits_before, _) = cache.stats();

        // Second read — should be a cache hit.
        assert_eq!(
            sh.get(b"alpha").await.unwrap().as_deref(),
            Some(b"one".as_slice())
        );
        assert_eq!(
            sh.get(b"beta").await.unwrap().as_deref(),
            Some(b"two".as_slice())
        );

        let (hits_after, _) = cache.stats();
        assert!(
            hits_after > hits_before,
            "expected cache hits on second read"
        );

        // Negative lookup should still work.
        assert_eq!(sh.get(b"nonexistent").await.unwrap(), None);
    });
}

/// Block cache: multi-get and scan work correctly with the cache.
#[test]
fn test_block_cache_multi_get_and_scan() {
    brr_testutil::uring::start(async {
        let bg_handle = tokio::runtime::Handle::current();
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst_with_entries(
            dir.path(),
            "cached_multi.sst",
            &[(b"a", b"1"), (b"b", b"2"), (b"c", b"3"), (b"d", b"4")],
        );

        let cache = SstCache::new(64 * 1024 * 1024);
        cache.spawn_background_core(&bg_handle);

        let store = std::sync::Arc::new(
            ReadOnlySstStore::open(
                &[sst_path],
                false,
                true,
                false,
                true,
                Some(cache.clone()),
                EntrySizeLimits::default(),
            )
            .await
            .unwrap(),
        );
        let sh = brr_sstdb::StoreHandle::open(store).await.unwrap();

        // Multi-get
        let keys: Vec<&[u8]> = vec![b"a", b"c", b"missing"];
        let results = sh.multi_get(&keys).await.unwrap();
        assert_eq!(results[0].as_deref(), Some(b"1".as_slice()));
        assert_eq!(results[1].as_deref(), Some(b"3".as_slice()));
        assert_eq!(results[2], None);

        // Let background core process.
        compio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Scan
        let scan_results = sh.scan(b"b", b"d", 10).await.unwrap();
        assert_eq!(scan_results.len(), 2);
        assert_eq!(scan_results[0].0, b"b");
        assert_eq!(scan_results[1].0, b"c");

        // Verify cache has entries.
        assert!(cache.weighted_size() > 0, "cache should contain blocks");
    });
}

/// Block cache: reservation tracks memory overhead correctly.
#[test]
fn test_block_cache_reservation_on_store_open() {
    brr_testutil::uring::start(async {
        let bg_handle = tokio::runtime::Handle::current();
        let dir = tempfile::tempdir().unwrap();
        let sst_path =
            generate_sst_with_entries(dir.path(), "reservation.sst", &[(b"key", b"val")]);

        let cache = SstCache::new(64 * 1024 * 1024);
        cache.spawn_background_core(&bg_handle);

        assert_eq!(cache.committed_overhead(), 0);

        let store = std::sync::Arc::new(
            ReadOnlySstStore::open(
                &[sst_path],
                false,
                true,
                false,
                true,
                Some(cache.clone()),
                EntrySizeLimits::default(),
            )
            .await
            .unwrap(),
        );

        // Store should have reserved index/bloom overhead.
        let overhead = cache.committed_overhead();
        assert!(overhead > 0, "store should reserve some overhead");

        // Drop the store — overhead should be released.
        drop(store);
        assert_eq!(
            cache.committed_overhead(),
            0,
            "overhead should be released on drop"
        );
    });
}

// ---------------------------------------------------------------------------
// Per-entry size limits — full read-path tests
// ---------------------------------------------------------------------------
//
// Build a normal SST and open the store with a tight cap so the rejection
// fires against ordinary fixture data. This avoids producing oversize SSTs
// just to exercise the enforcement and lets the test pin the contract through
// the production `StoreHandle::get` / `multi_get` / `scan` entry points
// (which is where serving threads actually call in).

async fn open_with_limits(
    sst_path: std::path::PathBuf,
    limits: EntrySizeLimits,
) -> brr_sstdb::StoreHandle {
    let store = std::sync::Arc::new(
        ReadOnlySstStore::open(&[sst_path], false, true, false, true, None, limits)
            .await
            .unwrap(),
    );
    brr_sstdb::StoreHandle::open(store).await.unwrap()
}

#[test]
fn test_get_returns_value_too_large_for_oversize_value() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst_with_entries(
            dir.path(),
            "limit.sst",
            &[(b"k", b"thirteen-byte")], // value length = 13
        );
        let handle = open_with_limits(sst, EntrySizeLimits::new(usize::MAX, 4)).await;

        let err = handle.get(b"k").await.unwrap_err();
        assert!(
            matches!(err, brr_sstdb::Error::ValueTooLarge { size: 13, limit: 4 }),
            "expected ValueTooLarge {{ size: 13, limit: 4 }}, got {err:?}",
        );
    });
}

#[test]
fn test_get_returns_key_too_large_for_oversize_user_key() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        // User key "long-key" is 8 bytes; cap at 4.
        let sst = generate_sst_with_entries(dir.path(), "limit.sst", &[(b"long-key", b"v")]);
        let handle = open_with_limits(sst, EntrySizeLimits::new(4, usize::MAX)).await;

        let err = handle.get(b"long-key").await.unwrap_err();
        assert!(
            matches!(err, brr_sstdb::Error::KeyTooLarge { size: 8, limit: 4 }),
            "expected KeyTooLarge {{ size: 8, limit: 4 }}, got {err:?}",
        );
    });
}

#[test]
fn test_get_fails_when_walking_past_oversize_entry() {
    // The cap fires on every entry walked, not only the matched entry: a
    // lookup for "zzz" walks past "long-middle-key" and trips KeyTooLarge
    // before it ever finds (or fails to find) the target.
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst_with_entries_no_bloom(
            dir.path(),
            "limit.sst",
            &[(b"aaa", b"1"), (b"long-middle-key", b"2"), (b"zzz", b"3")],
        );
        let handle = open_with_limits(sst, EntrySizeLimits::new(8, usize::MAX)).await;

        let err = handle.get(b"zzz").await.unwrap_err();
        assert!(
            matches!(err, brr_sstdb::Error::KeyTooLarge { limit: 8, .. }),
            "expected KeyTooLarge {{ limit: 8, .. }}, got {err:?}",
        );
    });
}

#[test]
fn test_multi_get_propagates_size_limit_error() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst_with_entries(
            dir.path(),
            "limit.sst",
            &[(b"alpha", b"thirteen-byte"), (b"beta", b"short")],
        );
        let handle = open_with_limits(sst, EntrySizeLimits::new(usize::MAX, 4)).await;

        let err = handle
            .multi_get(&[b"alpha".as_slice(), b"beta".as_slice()])
            .await
            .unwrap_err();
        assert!(
            matches!(err, brr_sstdb::Error::ValueTooLarge { limit: 4, .. }),
            "expected ValueTooLarge from multi_get, got {err:?}",
        );
    });
}

#[test]
fn test_scan_propagates_size_limit_error() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst = generate_sst_with_entries(
            dir.path(),
            "limit.sst",
            &[(b"alpha", b"thirteen-byte"), (b"beta", b"short")],
        );
        let handle = open_with_limits(sst, EntrySizeLimits::new(usize::MAX, 4)).await;

        let err = handle.scan(b"a", b"z", 10).await.unwrap_err();
        assert!(
            matches!(err, brr_sstdb::Error::ValueTooLarge { limit: 4, .. }),
            "expected ValueTooLarge from scan, got {err:?}",
        );
    });
}

/// `use_bloom_filters = false`: the store opens without loading filter
/// blocks (zero bloom memory) and lookups still return correct results for
/// present and absent keys.
#[test]
fn test_bloom_filters_disabled_store_serves_with_zero_bloom_overhead() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst_with_entries(
            dir.path(),
            "no-bloom-flag.sst",
            &[(b"alpha", b"one"), (b"beta", b"two"), (b"gamma", b"three")],
        );

        // Control: the same file pins bloom bytes when filters are enabled.
        let store_on = ReadOnlySstStore::open(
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
        assert!(store_on.memory_usage().bloom_filter_bytes > 0);

        let store_off = std::sync::Arc::new(
            ReadOnlySstStore::open(
                &[sst_path],
                false,
                true,
                false,
                false,
                None,
                EntrySizeLimits::default(),
            )
            .await
            .unwrap(),
        );
        assert_eq!(store_off.memory_usage().bloom_filter_bytes, 0);

        let sh = brr_sstdb::StoreHandle::open(store_off).await.unwrap();
        assert_eq!(
            sh.get(b"alpha").await.unwrap().as_deref(),
            Some(b"one".as_slice())
        );
        assert_eq!(sh.get(b"delta").await.unwrap(), None);

        let results = sh
            .multi_get(&[b"beta".as_slice(), b"nope".as_slice(), b"gamma".as_slice()])
            .await
            .unwrap();
        assert_eq!(results[0].as_deref(), Some(b"two".as_slice()));
        assert_eq!(results[1], None);
        assert_eq!(results[2].as_deref(), Some(b"three".as_slice()));
    });
}

/// With filters enabled, a cold absent-key lookup is answered by the bloom
/// and never reads (or caches) the data block; with filters disabled the
/// block is read and cached. The cache is the observable proxy for "did the
/// read path consult the bloom".
#[test]
fn test_bloom_filters_disabled_absent_key_reads_and_caches_block() {
    brr_testutil::uring::start(async {
        let bg_handle = tokio::runtime::Handle::current();
        let dir = tempfile::tempdir().unwrap();
        let entries: &[(&[u8], &[u8])] = &[(b"alpha", b"one"), (b"omega", b"last")];

        for (use_blooms, expect_cached) in [(true, false), (false, true)] {
            let sst_path = generate_sst_with_entries(
                dir.path(),
                &format!("absent-key-bloom-{use_blooms}.sst"),
                entries,
            );
            let cache = SstCache::new(64 * 1024 * 1024);
            cache.spawn_background_core(&bg_handle);
            let store = std::sync::Arc::new(
                ReadOnlySstStore::open(
                    &[sst_path],
                    false,
                    true,
                    false,
                    use_blooms,
                    Some(cache.clone()),
                    EntrySizeLimits::default(),
                )
                .await
                .unwrap(),
            );
            let sh = brr_sstdb::StoreHandle::open(store).await.unwrap();

            // Absent key between the two present keys: resolves to a block,
            // misses the cache, then either bloom-rejects or reads the block.
            assert_eq!(sh.get(b"middle").await.unwrap(), None);
            compio::time::sleep(std::time::Duration::from_millis(50)).await;

            let (hits_before, _) = cache.stats();
            assert_eq!(sh.get(b"middle").await.unwrap(), None);
            let (hits_after, _) = cache.stats();
            assert_eq!(
                hits_after > hits_before,
                expect_cached,
                "use_bloom_filters={use_blooms}: absent-key read should{} have cached the block",
                if expect_cached { "" } else { " not" }
            );
        }
    });
}

/// `bloom_filters_first = true` probes the bloom before the in-memory
/// sources: an absent-key lookup returns without touching the block cache
/// even when the block is already cached. The cache hit counter is the
/// observable — under the default ordering the cached block is searched (a
/// hit), under bloom-first the probe rejects before the cache lookup.
#[test]
fn test_bloom_first_absent_key_skips_cached_block() {
    brr_testutil::uring::start(async {
        let bg_handle = tokio::runtime::Handle::current();
        let dir = tempfile::tempdir().unwrap();
        let entries: &[(&[u8], &[u8])] = &[(b"alpha", b"one"), (b"omega", b"last")];

        for (bloom_first, expect_cache_hit) in [(false, true), (true, false)] {
            let sst_path = generate_sst_with_entries(
                dir.path(),
                &format!("bloom-first-{bloom_first}.sst"),
                entries,
            );
            let cache = SstCache::new(64 * 1024 * 1024);
            cache.spawn_background_core(&bg_handle);
            let mut store = ReadOnlySstStore::open(
                &[sst_path],
                false,
                true,
                false,
                true,
                Some(cache.clone()),
                EntrySizeLimits::default(),
            )
            .await
            .unwrap();
            store.set_bloom_filters_first(bloom_first);
            let sh = brr_sstdb::StoreHandle::open(std::sync::Arc::new(store))
                .await
                .unwrap();

            // Warm the block into the cache via a present key, then wait for
            // the background insert core to pick it up.
            assert_eq!(
                sh.get(b"alpha").await.unwrap().as_deref(),
                Some(b"one".as_slice())
            );
            compio::time::sleep(std::time::Duration::from_millis(50)).await;

            // Absent key resolving to the cached block: default ordering
            // searches the cached bytes (a cache hit), bloom-first rejects
            // before the cache lookup.
            let (hits_before, _) = cache.stats();
            assert_eq!(sh.get(b"middle").await.unwrap(), None);
            let (hits_after, _) = cache.stats();
            assert_eq!(
                hits_after > hits_before,
                expect_cache_hit,
                "bloom_filters_first={bloom_first}: absent-key lookup should{} have hit the cache",
                if expect_cache_hit { "" } else { " not" }
            );

            // Present keys still hit the cache under either ordering.
            let (hits_before, _) = cache.stats();
            assert_eq!(
                sh.get(b"alpha").await.unwrap().as_deref(),
                Some(b"one".as_slice())
            );
            let (hits_after, _) = cache.stats();
            assert!(
                hits_after > hits_before,
                "bloom_filters_first={bloom_first}: present-key lookup should hit the cache"
            );
        }
    });
}

/// Bloom-first returns byte-identical results to the default ordering —
/// present, absent, and batched lookups, across files with and without
/// filters (a filterless file simply falls through to the read).
#[test]
fn test_bloom_first_serves_correct_results() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let with_bloom = generate_sst_with_entries(
            dir.path(),
            "bloom-first-with-bloom.sst",
            &[(b"a1", b"val_a1"), (b"a2", b"val_a2")],
        );
        let no_bloom = generate_sst_with_entries_no_bloom(
            dir.path(),
            "bloom-first-no-bloom.sst",
            &[(b"m1", b"val_m1"), (b"m2", b"val_m2")],
        );

        let mut store = ReadOnlySstStore::open(
            &[with_bloom, no_bloom],
            false,
            true,
            false,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        store.set_bloom_filters_first(true);
        let sh = brr_sstdb::StoreHandle::open(std::sync::Arc::new(store))
            .await
            .unwrap();

        assert_eq!(
            sh.get(b"a1").await.unwrap().as_deref(),
            Some(b"val_a1".as_slice())
        );
        assert_eq!(
            sh.get(b"m1").await.unwrap().as_deref(),
            Some(b"val_m1".as_slice())
        );
        assert_eq!(sh.get(b"a1x").await.unwrap(), None);
        assert_eq!(sh.get(b"m1x").await.unwrap(), None);

        // Batched: mixed present/absent keys spanning both files, including
        // a block group whose keys are all bloom-rejected (a2's block probed
        // only by absent keys) and one mixing live and rejected keys.
        let keys: Vec<&[u8]> = vec![b"a2", b"m2", b"a1x", b"a2x", b"m1x"];
        let results = sh.multi_get(&keys).await.unwrap();
        assert_eq!(results[0].as_deref(), Some(b"val_a2".as_slice()));
        assert_eq!(results[1].as_deref(), Some(b"val_m2".as_slice()));
        assert_eq!(results[2], None);
        assert_eq!(results[3], None);
        assert_eq!(results[4], None);
    });
}

/// A snapshot mixing files with and without bloom filters serves correctly
/// from both: the bloom file keeps its filter (nonzero pinned bytes), the
/// bloom-less file degrades to always-read, and lookups — present, absent,
/// and batched across both files — stay correct.
#[test]
fn test_mixed_bloom_and_no_bloom_snapshot() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let with_bloom = generate_sst_with_entries(
            dir.path(),
            "mixed-with-bloom.sst",
            &[(b"a1", b"val_a1"), (b"a2", b"val_a2")],
        );
        let no_bloom = generate_sst_with_entries_no_bloom(
            dir.path(),
            "mixed-no-bloom.sst",
            &[(b"m1", b"val_m1"), (b"m2", b"val_m2")],
        );

        let store = std::sync::Arc::new(
            ReadOnlySstStore::open(
                &[with_bloom, no_bloom],
                false,
                true,
                false,
                true,
                None,
                EntrySizeLimits::default(),
            )
            .await
            .unwrap(),
        );
        // Only the bloom-carrying file contributes pinned filter bytes.
        assert!(store.memory_usage().bloom_filter_bytes > 0);

        let sh = brr_sstdb::StoreHandle::open(store).await.unwrap();
        assert_eq!(
            sh.get(b"a1").await.unwrap().as_deref(),
            Some(b"val_a1".as_slice())
        );
        assert_eq!(
            sh.get(b"m1").await.unwrap().as_deref(),
            Some(b"val_m1".as_slice())
        );
        // Absent keys inside each file's key range: the bloom file rejects
        // via its filter, the bloom-less file reads the block and misses.
        assert_eq!(sh.get(b"a1x").await.unwrap(), None);
        assert_eq!(sh.get(b"m1x").await.unwrap(), None);

        let keys: Vec<&[u8]> = vec![b"a2", b"m2", b"a1x", b"m1x"];
        let results = sh.multi_get(&keys).await.unwrap();
        assert_eq!(results[0].as_deref(), Some(b"val_a2".as_slice()));
        assert_eq!(results[1].as_deref(), Some(b"val_m2".as_slice()));
        assert_eq!(results[2], None);
        assert_eq!(results[3], None);
    });
}
