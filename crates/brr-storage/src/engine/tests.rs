use super::*;

async fn open_snapshot(groups: Vec<Option<SlotGroupPaths>>) -> KeyspaceEngineSnapshot {
    KeyspaceEngineSnapshot::open_sstdb_grouped(
        "test_ks".to_string(),
        groups.len() as u32,
        groups,
        &SnapshotOpenOptions {
            direct_io: false,
            verify_checksums: false,
            enable_mmap: false,
            use_bloom_filters: true,
            bloom_filters_first: false,
            size_limits: brr_sstdb::EntrySizeLimits::default(),
        },
    )
    .await
    .unwrap()
}

/// Create a snapshot where all groups are None (no SST data).
async fn empty_snapshot(num_groups: u32) -> KeyspaceEngineSnapshot {
    open_snapshot((0..num_groups).map(|_| None).collect()).await
}

#[tokio::test]
async fn memory_usage_sums_every_group() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut table = rocksdb::BlockBasedOptions::default();
    table.set_bloom_filter(10.0, false);
    let mut opts = rocksdb::Options::default();
    opts.set_block_based_table_factory(&table);
    opts.set_compression_type(rocksdb::DBCompressionType::Zstd);
    opts.set_compression_options(-14, 3, 0, 4096);
    opts.set_zstd_max_train_bytes(64 * 1024);
    let group = |name: &str, keys: usize| {
        let path = dir.path().join(name);
        let mut writer = brr_testutil::sst::SstBuilder::new(path, &opts).unwrap();
        for i in 0..keys {
            let value = format!("user:{i:08}:name:{:08}:city:{:08}", i * 7919, i * 104_729);
            writer
                .put(format!("{i:08}").as_bytes(), value.as_bytes())
                .unwrap();
        }
        Some(SlotGroupPaths {
            base_paths: vec![writer.finish().unwrap()],
        })
    };
    let small = open_snapshot(vec![group("a.sst", 2_000)])
        .await
        .memory_usage();
    let large = open_snapshot(vec![group("b.sst", 5_000)])
        .await
        .memory_usage();
    for usage in [&small, &large] {
        assert!(usage.index_bytes > 0);
        assert!(usage.bloom_filter_bytes > 0);
        assert!(usage.compression_dict_bytes > 0);
    }

    let both = open_snapshot(vec![group("c.sst", 2_000), None, group("d.sst", 5_000)])
        .await
        .memory_usage();
    assert_eq!(both.index_bytes, small.index_bytes + large.index_bytes);
    assert_eq!(
        both.bloom_filter_bytes,
        small.bloom_filter_bytes + large.bloom_filter_bytes
    );
    assert_eq!(
        both.compression_dict_bytes,
        small.compression_dict_bytes + large.compression_dict_bytes
    );
}

#[tokio::test]
async fn memory_usage_is_zero_for_all_empty_groups() {
    // A snapshot whose slot groups are all empty pins nothing; the aggregate
    // across zero live stores is zero, not a panic on an empty fold.
    let snapshot = empty_snapshot(3).await;
    let usage = snapshot.memory_usage();
    assert_eq!(usage.index_bytes, 0);
    assert_eq!(usage.bloom_filter_bytes, 0);
    assert_eq!(usage.compression_dict_bytes, 0);
    assert_eq!(usage.total(), 0);
}

#[tokio::test]
async fn test_compat_handle_none_group_get() {
    let snapshot = empty_snapshot(2).await;
    let handle = snapshot.open_compat_handle().await.unwrap();
    assert_eq!(handle.get(0, b"key").await.unwrap(), None);
    assert_eq!(handle.get(1000, b"key").await.unwrap(), None);
}

#[tokio::test]
async fn test_compat_handle_none_group_multi_get() {
    let snapshot = empty_snapshot(2).await;
    let handle = snapshot.open_compat_handle().await.unwrap();
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c"];
    let results = handle.multi_get(0, &keys).await.unwrap();
    assert_eq!(results, vec![None, None, None]);
}

#[tokio::test]
async fn test_compat_handle_none_group_exists() {
    let snapshot = empty_snapshot(2).await;
    let handle = snapshot.open_compat_handle().await.unwrap();
    assert!(!handle.exists(0, b"key").await.unwrap());
}

#[tokio::test]
async fn test_compat_handle_none_group_scan() {
    let snapshot = empty_snapshot(2).await;
    let handle = snapshot.open_compat_handle().await.unwrap();
    let results = handle.scan(b"a", b"z", 100).await.unwrap();
    assert!(results.is_empty());
}

#[test]
fn test_keyspace_scan_cursor_roundtrip() {
    let engine_cursor = ContractEngineScanCursor::from_raw(0x12345);
    let cursor = KeyspaceScanCursor::from_parts(17, engine_cursor);
    let (local_slot_group, decoded_engine_cursor) = cursor.into_parts();
    assert_eq!(local_slot_group, 17);
    assert_eq!(decoded_engine_cursor, engine_cursor);
    assert_eq!(KeyspaceScanCursor::from_raw(cursor.to_raw()), Some(cursor));
}

#[test]
fn test_keyspace_scan_cursor_rejects_out_of_range_payload() {
    assert!(KeyspaceScanCursor::from_raw(1u64 << 43).is_none());
}

#[test]
fn test_engine_error_from_sstdb() {
    let io_err = brr_sstdb::Error::Io(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "file not found",
    ));
    let eng_err = engine_error_from_sstdb(io_err);
    assert!(matches!(eng_err, EngineError::Io(_)));

    let other_err = brr_sstdb::Error::Format("bad format".into());
    let eng_err = engine_error_from_sstdb(other_err);
    assert!(matches!(eng_err, EngineError::Engine(_)));
}

#[test]
fn test_engine_error_from_sstdb_preserves_size_limit_details() {
    // Oversize keys and values are not I/O errors and must surface as the
    // `Engine` variant so callers can distinguish them from disk failures.
    // The serialized string must carry both the offending size and the
    // configured limit so operators can debug from the error alone.
    let key_err = brr_sstdb::Error::KeyTooLarge {
        size: 4096,
        limit: 1024,
    };
    match engine_error_from_sstdb(key_err) {
        EngineError::Engine(msg) => {
            assert!(msg.contains("4096"), "missing offending size: {msg}");
            assert!(msg.contains("1024"), "missing configured limit: {msg}");
        }
        other => panic!("expected Engine variant, got {other:?}"),
    }

    let value_err = brr_sstdb::Error::ValueTooLarge {
        size: 8192,
        limit: 2048,
    };
    match engine_error_from_sstdb(value_err) {
        EngineError::Engine(msg) => {
            assert!(msg.contains("8192"), "missing offending size: {msg}");
            assert!(msg.contains("2048"), "missing configured limit: {msg}");
        }
        other => panic!("expected Engine variant, got {other:?}"),
    }
}
