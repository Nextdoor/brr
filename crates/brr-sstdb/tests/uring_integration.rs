//! Integration tests for the io_uring read path via ReadOnlySstStore.

use brr_sstdb::{EntrySizeLimits, ReadOnlySstStore};
use bytes::Bytes;

// ── ReadOnlySstStore tests ────────────────────────────────────────────

/// Partitioned-index SST (1000 entries) read through uring.
#[test]
fn uring_read_partitioned_sst() {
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
            let key = format!("{i:08}");
            let value = format!("value-{i:08}");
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

        // Negative lookups
        assert_eq!(store.get(b"nonexistent").await.unwrap(), None);
        assert_eq!(store.get(b"zzzzzzz").await.unwrap(), None);
        assert_eq!(store.get(b"").await.unwrap(), None);
    });
}

/// Zstd-compressed SST read through uring.
#[test]
fn uring_read_compressed_sst() {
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
            let key = format!("{i:08}");
            let value = format!("compressed-value-{i:08}");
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

/// LZ4-compressed SST read through uring.
#[test]
fn uring_read_lz4_sst() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = dir.path().join("lz4.sst");

        let mut opts = rocksdb::Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(4096);
        opts.set_block_based_table_factory(&block_opts);
        opts.set_compression_type(rocksdb::DBCompressionType::Lz4);

        let mut builder = brr_testutil::sst::SstBuilder::new(&sst_path, &opts).unwrap();
        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0..500 {
            let key = format!("{i:08}");
            let value = format!("lz4-value-{i:08}");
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

/// Edge case: single-entry SST via uring path.
#[test]
fn uring_single_entry() {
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

/// Helper: generate an SST with a key range [prefix000..prefix{count-1}].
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

/// Single SST, 100 key lookups via ReadOnlySstStore.
#[test]
fn store_single_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "pool1.sst", "k", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        for i in 0..100 {
            let key = format!("k{i:03}");
            let expected = format!("val-k{i:03}");
            let result = store.get(key.as_bytes()).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(expected.as_bytes()),
                "mismatch for key {key}"
            );
        }

        assert_eq!(store.get(b"missing").await.unwrap(), None);
        assert_eq!(store.get(b"k999").await.unwrap(), None);
    });
}

/// 3 SST files with disjoint key ranges via ReadOnlySstStore.
#[test]
fn store_multi_file() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_a = generate_sst(dir.path(), "a.sst", "a", 100);
        let sst_b = generate_sst(dir.path(), "b.sst", "b", 100);
        let sst_c = generate_sst(dir.path(), "c.sst", "c", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst_a, sst_b, sst_c], false, true)
            .await
            .unwrap();

        for i in 0..100 {
            for prefix in &["a", "b", "c"] {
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

        assert_eq!(store.get(b"d000").await.unwrap(), None);
        assert_eq!(store.get(b"z999").await.unwrap(), None);
    });
}

/// Test get() and exists() through ReadOnlySstStore.
#[test]
fn store_get_and_exists() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "storage.sst", "s", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        assert_eq!(
            store.get(b"s042").await.unwrap(),
            Some(Bytes::from_static(b"val-s042"))
        );
        assert_eq!(store.get(b"missing").await.unwrap(), None);
        assert!(store.exists(b"s000").await.unwrap());
        assert!(store.exists(b"s099").await.unwrap());
        assert!(!store.exists(b"nope").await.unwrap());
    });
}

/// Test multi_get() through ReadOnlySstStore.
#[test]
fn store_multi_get() {
    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "multi.sst", "g", 100);

        let store = ReadOnlySstStore::open_with_handle(&[sst_path], false, true)
            .await
            .unwrap();

        let keys: Vec<&[u8]> = vec![b"g000", b"missing", b"g050", b"g099", b"zzz"];
        let results = store.multi_get(&keys).await.unwrap();

        assert_eq!(results[0], Some(Bytes::from_static(b"val-g000")));
        assert_eq!(results[1], None);
        assert_eq!(results[2], Some(Bytes::from_static(b"val-g050")));
        assert_eq!(results[3], Some(Bytes::from_static(b"val-g099")));
        assert_eq!(results[4], None);
    });
}

/// Mmap-enabled read path: opens SST with enable_mmap=true so
/// UringBlockReader uses the mmap residency-probe path for cached blocks.
#[test]
fn uring_read_with_mmap_enabled() {
    use brr_sstdb::StoreHandle;
    use std::sync::Arc;

    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "mmap.sst", "m", 200);

        // Open with enable_mmap=true (the 5th parameter)
        let store = ReadOnlySstStore::open(
            &[sst_path],
            false,
            true,
            true,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        let store = Arc::new(store);
        let handle = StoreHandle::open(store).await.unwrap();

        // Verify reads work through the mmap path
        for i in 0..200 {
            let key = format!("m{i:03}");
            let expected_val = format!("val-m{i:03}");
            let result = handle.get(key.as_bytes()).await.unwrap();
            assert_eq!(
                result.as_deref(),
                Some(expected_val.as_bytes()),
                "mmap read mismatch for key {key}"
            );
        }

        // Negative lookups
        assert_eq!(handle.get(b"nonexistent").await.unwrap(), None);
    });
}

/// Warm (page-cache-resident) read path: `get`'s borrowed-mmap fast
/// path is only taken when the residency probe reports the block's pages
/// resident, and a single read of a key may still miss (cold page cache). This
/// primes each key
/// with a first GET, then re-reads it: the second GET deterministically finds
/// the block resident and takes the zero-copy borrowed decode. Asserting the
/// value on the re-read guards that path end-to-end — a bug in the borrowed
/// `BlockMeta::parse`, the trailer-offset arithmetic, or the in-place
/// `get_in_block` would surface here as a wrong or missing value.
#[test]
fn uring_warm_reread_takes_borrowed_resident_path() {
    use brr_sstdb::StoreHandle;
    use std::sync::Arc;

    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let sst_path = generate_sst(dir.path(), "warm.sst", "w", 200);

        let store = ReadOnlySstStore::open(
            &[sst_path],
            false,
            true,
            true,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        let store = Arc::new(store);
        let handle = StoreHandle::open(store).await.unwrap();

        for i in 0..200 {
            let key = format!("w{i:03}");
            let expected = format!("val-w{i:03}");
            // Prime: the first GET populates the page cache for this block.
            let primed = handle.get(key.as_bytes()).await.unwrap();
            assert_eq!(primed.as_deref(), Some(expected.as_bytes()));
            // Re-read: the block is now resident, so this GET takes the borrowed
            // resident path. The value must still be correct.
            let warm = handle.get(key.as_bytes()).await.unwrap();
            assert_eq!(
                warm.as_deref(),
                Some(expected.as_bytes()),
                "warm re-read mismatch for key {key}"
            );
        }
    });
}
