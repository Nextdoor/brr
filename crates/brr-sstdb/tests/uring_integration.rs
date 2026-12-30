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

/// A second GET of each key, by then in the page cache, returns the same value.
///
/// This checks values only. That a cached block is borrowed instead of read is
/// checked by `resident_slice` tests in brr-sstfile and by the counting-reader
/// tests in `handle/tests.rs`.
#[test]
fn uring_warm_reread_returns_same_values() {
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
            let warm = handle.get(key.as_bytes()).await.unwrap();
            assert_eq!(
                warm.as_deref(),
                Some(expected.as_bytes()),
                "warm re-read mismatch for key {key}"
            );
        }
    });
}

/// Status flags of every descriptor this process has open on `path`.
fn open_flags(path: &std::path::Path) -> Vec<i32> {
    let target = std::fs::canonicalize(path).unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|entry| {
            // Other tests' descriptors can close during the walk.
            let fd = entry.unwrap().path();
            (std::fs::read_link(&fd).ok()? == target).then_some(fd)
        })
        .map(|fd| {
            let name = fd.file_name().unwrap().to_str().unwrap();
            let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{name}")).unwrap();
            let flags = info
                .lines()
                .find_map(|line| line.strip_prefix("flags:"))
                .unwrap();
            i32::from_str_radix(flags.trim(), 8).unwrap()
        })
        .collect()
}

/// A store's readers use `O_DIRECT` exactly when the store asks for it, and
/// return the same values either way. There is no fallback to buffered reads,
/// so this fails where the temp directory does not support `O_DIRECT`.
#[test]
fn store_passes_direct_io_to_its_readers() {
    use brr_sstdb::StoreHandle;
    use std::sync::Arc;

    brr_testutil::uring::start(async {
        for direct_io in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let sst_path = generate_sst(dir.path(), "direct.sst", "d", 200);
            let store = ReadOnlySstStore::open(
                std::slice::from_ref(&sst_path),
                direct_io,
                true,
                false,
                true,
                EntrySizeLimits::default(),
            )
            .await
            .unwrap();
            let handle = StoreHandle::open(Arc::new(store)).await.unwrap();

            let direct: Vec<bool> = open_flags(&sst_path)
                .into_iter()
                .map(|flags| flags & libc::O_DIRECT != 0)
                .collect();
            assert_eq!(direct, [direct_io]);

            for i in 0..200 {
                let value = handle.get(format!("d{i:03}").as_bytes()).await.unwrap();
                let expected = format!("val-d{i:03}");
                assert_eq!(value.as_deref(), Some(expected.as_bytes()));
            }
            assert_eq!(handle.get(b"d0005").await.unwrap(), None);
        }
    });
}

/// Handles expose the store they were opened from. The store describes its
/// blocks and files, in key order whatever the order of the paths.
#[test]
fn handles_share_the_store_they_were_opened_from() {
    use brr_sstdb::{FileBounds, StoreHandle, TokioStoreHandle};
    use std::sync::Arc;

    brr_testutil::uring::start(async {
        let dir = tempfile::tempdir().unwrap();
        let b = generate_sst(dir.path(), "b.sst", "b", 10);
        let a = generate_sst(dir.path(), "a.sst", "a", 10);
        let store = ReadOnlySstStore::open(
            &[b, a],
            false,
            true,
            false,
            true,
            EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        // Ten small entries fit in one block.
        assert_eq!(store.num_blocks(), 2);
        let bounds = store.file_bounds();
        // File IDs are assigned in open order.
        let (a_id, b_id) = (bounds[0].file_id, bounds[1].file_id);
        assert!(b_id < a_id);
        assert_eq!(
            bounds,
            [
                FileBounds {
                    file_id: a_id,
                    min_user_key: b"a000",
                    max_user_key: b"a009",
                },
                FileBounds {
                    file_id: b_id,
                    min_user_key: b"b000",
                    max_user_key: b"b009",
                },
            ]
        );

        let store = Arc::new(store);
        let uring = StoreHandle::open(Arc::clone(&store)).await.unwrap();
        let tokio = TokioStoreHandle::open(Arc::clone(&store)).await.unwrap();
        assert!(Arc::ptr_eq(uring.store(), &store));
        assert!(Arc::ptr_eq(tokio.store(), &store));
    });
}

/// Handles map their files only when the store asks for mmap without direct I/O,
/// and only then is there a reclaimer for the mappings.
#[test]
fn files_are_mapped_only_with_mmap_and_buffered_io() {
    use brr_sstdb::StoreHandle;
    use std::sync::Arc;

    brr_testutil::uring::start(async {
        for (direct_io, enable_mmap, mapped) in [
            (false, false, false),
            (false, true, true),
            (true, false, false),
            (true, true, false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = generate_sst(dir.path(), "mapped.sst", "k", 10);
            let store = ReadOnlySstStore::open(
                std::slice::from_ref(&path),
                direct_io,
                true,
                enable_mmap,
                true,
                EntrySizeLimits::default(),
            )
            .await
            .unwrap();
            let handle = StoreHandle::open(Arc::new(store)).await.unwrap();
            let case = format!("direct_io={direct_io} enable_mmap={enable_mmap}");
            assert_eq!(handle.mmap_reclaimer().is_some(), mapped, "{case}");
            let path = std::fs::canonicalize(&path).unwrap();
            let maps = std::fs::read_to_string("/proc/self/maps").unwrap();
            assert_eq!(maps.contains(path.to_str().unwrap()), mapped, "{case}");
            assert_eq!(
                handle.get(b"k005").await.unwrap(),
                Some(Bytes::from_static(b"val-k005")),
                "{case}"
            );
            if let Some(reclaimer) = handle.mmap_reclaimer().cloned() {
                drop(handle);
                reclaimer.drain().await.unwrap();
            }
        }
    });
}

/// A missing file is an I/O error, both when the store opens it and when a
/// handle opens it again later.
#[test]
fn missing_file_is_an_io_error() {
    use brr_sstdb::{Error, StoreHandle, TokioStoreHandle};
    use std::sync::Arc;

    fn assert_not_found<T>(op: &str, result: &Result<T, Error>) {
        assert!(
            matches!(result, Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::NotFound),
            "{op}: {:?}",
            result.as_ref().err()
        );
    }

    brr_testutil::uring::start(async {
        for enable_mmap in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let kept = generate_sst(dir.path(), "kept.sst", "a", 10);
            let removed = generate_sst(dir.path(), "removed.sst", "b", 10);
            let paths = [kept, removed];
            let open = || {
                ReadOnlySstStore::open(
                    &paths,
                    false,
                    true,
                    enable_mmap,
                    true,
                    EntrySizeLimits::default(),
                )
            };
            let store = Arc::new(open().await.unwrap());
            std::fs::remove_file(&paths[1]).unwrap();

            assert_not_found("store", &open().await);
            let uring = StoreHandle::open(Arc::clone(&store)).await;
            assert_not_found("uring handle", &uring);
            let tokio = TokioStoreHandle::open(store).await;
            assert_not_found("tokio handle", &tokio);
        }
    });
}
