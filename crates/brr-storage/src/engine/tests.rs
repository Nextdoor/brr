use super::*;

pub(super) async fn open_snapshot(groups: Vec<Option<SlotGroupPaths>>) -> KeyspaceEngineSnapshot {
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

// ---------------------------------------------------------------------------
// Production handle and progressive composition
// ---------------------------------------------------------------------------

/// One slot group whose keys are `prefix0`, `prefix1`, ... with the key as value.
pub(super) fn sst_group(
    dir: &tempfile::TempDir,
    prefix: &str,
    keys: usize,
) -> Option<SlotGroupPaths> {
    let path = dir.path().join(format!("{prefix}.sst"));
    let entries = (0..keys)
        .map(|i| format!("{prefix}{i}").into_bytes())
        .map(|key| (key.clone(), key))
        .collect();
    Some(SlotGroupPaths {
        base_paths: vec![brr_testutil::sst::create_sst_file(path, entries).unwrap()],
    })
}

/// A file set of `groups` canonical empty slot groups, for the scan layout.
fn layout(groups: u32) -> crate::manifest::VersionedFileSet {
    let ranges = crate::manifest::keyspace::get_slot_group_ranges(groups);
    crate::manifest::VersionedFileSet::with_slot_groups(
        "v1".into(),
        groups,
        ranges
            .into_iter()
            .map(|(start, end)| crate::manifest::VersionedSlotGroup::new(start, end, vec![]))
            .collect(),
    )
}

/// First slot of `group` out of four.
fn slot_of(group: u16) -> u16 {
    group * 4096
}

#[test]
fn production_handle_routes_each_slot_to_its_group() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let groups = vec![
            sst_group(&dir, "b", 3),
            None,
            sst_group(&dir, "a", 3),
            sst_group(&dir, "c", 3),
        ];
        let handle = open_snapshot(groups).await.open_handle().await.unwrap();
        assert_eq!(handle.num_slot_groups(), 4);

        let keys: [&[u8]; 3] = [b"b0", b"a1", b"c2"];
        for (group, own) in [(0, 0), (2, 1), (3, 2)] {
            // The last slot of the group routes like the first.
            for slot in [slot_of(group), slot_of(group) + 4095] {
                let values = handle.multi_get(slot, &keys).await.unwrap();
                for (i, key) in keys.iter().enumerate() {
                    let expected = (i == own).then(|| Bytes::copy_from_slice(key));
                    assert_eq!(handle.get(slot, key).await.unwrap(), expected);
                    assert_eq!(handle.exists(slot, key).await.unwrap(), expected.is_some());
                    assert_eq!(values[i], expected);
                }
            }
        }
        // Group 1 has no files.
        let empty = slot_of(1);
        assert_eq!(handle.get(empty, b"b0").await.unwrap(), None);
        assert!(!handle.exists(empty, b"b0").await.unwrap());
        let values = handle.multi_get(empty, &keys).await.unwrap();
        assert_eq!(values, [None, None, None]);
    });
}

#[test]
fn production_scan_merges_groups_in_key_order_up_to_the_limit() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let groups = vec![sst_group(&dir, "b", 3), sst_group(&dir, "a", 3)];
        let handle = open_snapshot(groups).await.open_handle().await.unwrap();
        for (start, end, limit, expected) in [
            ("a", "z", 0, &[][..]),
            ("a", "z", 4, &["a0", "a1", "a2", "b0"][..]),
            ("a", "z", 6, &["a0", "a1", "a2", "b0", "b1", "b2"][..]),
            ("a", "z", 100, &["a0", "a1", "a2", "b0", "b1", "b2"][..]),
            // The end is left out, the start is not.
            ("a1", "b1", 100, &["a1", "a2", "b0"][..]),
        ] {
            let found = handle
                .scan(start.as_bytes(), end.as_bytes(), limit)
                .await
                .unwrap();
            let keys: Vec<_> = found
                .iter()
                .map(|(key, value)| {
                    assert_eq!(key, value);
                    std::str::from_utf8(key).unwrap()
                })
                .collect();
            assert_eq!(keys, expected, "{start}..{end}, limit {limit}");
        }
    });
}

/// Every page of a scan with `limit`, with the group and position it ends at.
async fn scan_pages(
    handle: &KeyspaceEngineHandle,
    limit: usize,
) -> (Vec<Vec<Vec<u8>>>, Vec<(u8, u64)>) {
    let mut pages = Vec::new();
    let mut ends = Vec::new();
    let mut cursor = KeyspaceScanCursor::START;
    loop {
        let page = handle.scan_positioned(cursor, limit).await.unwrap();
        pages.push(page.keys);
        let Some(next) = page.next else {
            return (pages, ends);
        };
        assert!(next.to_raw() > cursor.to_raw(), "scan did not advance");
        let (group, position) = next.into_parts();
        ends.push((group, position.to_raw()));
        cursor = next;
    }
}

#[test]
fn positioned_scan_crosses_groups_and_skips_empty_ones() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let groups = || vec![None, sst_group(&dir, "a", 3), None, sst_group(&dir, "b", 3)];
        let expected: Vec<_> = ["a0", "a1", "a2", "b0", "b1", "b2"]
            .map(|key| key.as_bytes().to_vec())
            .into();

        // Atomic snapshots number only the groups with files; progressive ones
        // number every group, so the scan meets empty groups on the way.
        let atomic = open_snapshot(groups()).await;
        let mut progressive = open_snapshot(groups()).await;
        progressive.enable_progressive_scan(&layout(4)).unwrap();
        for (snapshot, ordinals, [a, b]) in [(atomic, 2, [0, 1]), (progressive, 4, [1, 3])] {
            let handle = snapshot.open_handle().await.unwrap();
            // Each group is a single block, so pages are exactly full. One that
            // ends with its group goes on at the start of the group after it.
            for (limit, expected_ends) in [
                (1, &[(a, 1), (a, 2), (a + 1, 0), (b, 1), (b, 2)][..]),
                (2, &[(a, 2), (b, 1)]),
                (3, &[(a + 1, 0)]),
                (4, &[(b, 1)]),
                (6, &[]),
                (100, &[]),
            ] {
                let (pages, ends) = scan_pages(&handle, limit).await;
                let expected_pages: Vec<_> = expected.chunks(limit).collect();
                assert_eq!(pages, expected_pages, "limit {limit}");
                assert_eq!(ends, expected_ends, "limit {limit}");
            }

            let at = |group| KeyspaceScanCursor::from_parts(group, ContractEngineScanCursor::START);
            // Empty groups do not cut a page short.
            let whole = handle.scan_positioned(at(0), 100).await.unwrap();
            assert_eq!(whole.keys, expected);
            assert_eq!(whole.next, None);

            let last = handle.scan_positioned(at(ordinals - 1), 100).await.unwrap();
            assert_eq!(last.keys, expected[3..]);
            assert_eq!(last.next, None);
            let error = handle.scan_positioned(at(ordinals), 100).await.err();
            assert!(
                matches!(&error, Some(EngineError::Engine(message)) if message == "invalid cursor"),
                "{error:?}"
            );

            let none = handle.scan_positioned(at(1), 0).await.unwrap();
            assert!(none.keys.is_empty());
            assert_eq!(none.next, Some(at(1)), "a zero limit makes no progress");
        }

        let handle = empty_snapshot(4).await.open_handle().await.unwrap();
        let none = handle
            .scan_positioned(KeyspaceScanCursor::START, 100)
            .await
            .unwrap();
        assert!(none.keys.is_empty());
        assert_eq!(none.next, None);
    });
}

fn engine_message<T>(result: EngineResult<T>) -> String {
    match result {
        Err(EngineError::Engine(message)) => message,
        Err(other) => panic!("expected an engine error, got {other:?}"),
        Ok(_) => panic!("expected an engine error"),
    }
}

#[tokio::test]
async fn progressive_scan_supports_128_local_groups_and_no_more() {
    let mut snapshot = empty_snapshot(256).await;
    assert!(!snapshot.is_progressive());
    let mut files = layout(256);
    files.slot_groups.truncate(129);
    let message = engine_message(snapshot.enable_progressive_scan(&files));
    assert!(message.contains("at most 128"), "{message}");
    assert!(!snapshot.is_progressive());

    files.slot_groups.truncate(128);
    snapshot.enable_progressive_scan(&files).unwrap();
    assert!(snapshot.is_progressive());
}

#[tokio::test]
async fn a_progressive_target_must_keep_the_source_layout() {
    let dir = tempfile::tempdir().unwrap();
    let progressive = |mut snapshot: KeyspaceEngineSnapshot, files| {
        snapshot.enable_progressive_scan(&files).unwrap();
        snapshot
    };
    let mut one_local = layout(2);
    one_local.slot_groups.truncate(1);

    let atomic = empty_snapshot(2).await;
    let source = progressive(empty_snapshot(2).await, layout(2));
    let mut target = progressive(empty_snapshot(2).await, layout(2));

    let message = engine_message(target.prepare_progressive_target(&atomic, &[0]));
    assert!(message.contains("no progressive scan layout"), "{message}");
    let fewer_local = progressive(empty_snapshot(2).await, one_local);
    // Two of four groups are local, so only the total differs from `target`.
    let mut half = layout(4);
    half.slot_groups.truncate(2);
    let more_groups = progressive(empty_snapshot(4).await, half);
    for other in [&fewer_local, &more_groups] {
        let message = engine_message(target.prepare_progressive_target(other, &[0]));
        assert!(message.contains("unchanged slot-group layout"), "{message}");
        let message = engine_message(source.activate_group(other, 0));
        assert!(message.contains("matching prepared layouts"), "{message}");
    }
    for (from, to, group) in [
        (&atomic, &target, 0),
        (&source, &atomic, 0),
        (&source, &target, 2),
    ] {
        let message = engine_message(from.activate_group(to, group));
        assert!(message.contains("matching prepared layouts"), "{message}");
    }

    // Only the changed group takes the target's files and a new generation.
    let filled = progressive(
        open_snapshot(vec![sst_group(&dir, "a", 1), sst_group(&dir, "b", 1)]).await,
        layout(2),
    );
    target.prepare_progressive_target(&filled, &[1]).unwrap();
    assert!(same_store_at(&target, &filled, 0));
    assert!(target.groups[1].is_none());
    let generation = |snapshot: &KeyspaceEngineSnapshot, group| {
        let scan = snapshot.progressive_scan.as_deref();
        progressive::group_version(
            scan,
            KeyspaceScanCursor::from_parts(group, ContractEngineScanCursor::START),
        )
    };
    assert_eq!(generation(&target, 0), Some(1));
    assert_eq!(generation(&target, 1), Some(2));
    assert_eq!(generation(&target, 2), Some(0), "outside the layout");
    assert_eq!(generation(&atomic, 0), None);
    // Cursors carry five bits of the generation.
    let mut latest = target.clone();
    for expected in (3..=31).chain([0, 1]) {
        let mut next = progressive(empty_snapshot(2).await, layout(2));
        next.prepare_progressive_target(&latest, &[1]).unwrap();
        assert_eq!(generation(&next, 1), Some(expected));
        latest = next;
    }

    let activated = filled.activate_group(&target, 1).unwrap();
    assert!(same_store_at(&activated, &filled, 0));
    assert!(activated.groups[1].is_none());
    assert_eq!(generation(&activated, 1), Some(2));
}

fn same_store_at(a: &KeyspaceEngineSnapshot, b: &KeyspaceEngineSnapshot, group: usize) -> bool {
    match (&a.groups[group], &b.groups[group]) {
        (Some(a), Some(b)) => a.same_store(b),
        _ => false,
    }
}

#[test]
fn preparing_and_composing_reuse_the_handles_of_unchanged_groups() {
    let dir = tempfile::tempdir().unwrap();
    brr_testutil::uring::start(async {
        let group = |name: &str| sst_group(&dir, name, 1);
        let mut source = open_snapshot(vec![group("a"), group("b"), None, None]).await;
        source.enable_progressive_scan(&layout(4)).unwrap();
        // Group 1 is replaced, group 2 gains files, group 3 stays empty.
        let mut target = open_snapshot(vec![None, group("c"), group("d"), None]).await;
        target.enable_progressive_scan(&layout(4)).unwrap();
        target.prepare_progressive_target(&source, &[1, 2]).unwrap();

        let old = source.open_handle().await.unwrap();
        let prepared = target.prepare_handle(Some(&old)).await.unwrap();
        let shares = |a: &KeyspaceEngineHandle, b: &KeyspaceEngineHandle, group: usize| match (
            &a.groups[group],
            &b.groups[group],
        ) {
            (Some(a), Some(b)) => Rc::ptr_eq(a, b),
            _ => false,
        };
        assert!(shares(&prepared, &old, 0));
        assert!(!shares(&prepared, &old, 1));
        assert!(prepared.groups[2].is_some());
        assert!(prepared.groups[3].is_none());

        // With only group 1 switched, group 2 is still empty.
        let step = source.activate_group(&target, 1).unwrap();
        let composed = step.compose_handle(Some(&old), Some(&prepared)).unwrap();
        assert!(shares(&composed, &old, 0));
        assert!(shares(&composed, &prepared, 1));
        assert!(composed.groups[2].is_none());
        let slot = slot_of(1);
        assert_eq!(
            composed.get(slot, b"c0").await.unwrap().as_deref(),
            Some(&b"c0"[..])
        );
        assert_eq!(composed.get(slot, b"b0").await.unwrap(), None);

        let message = engine_message(step.compose_handle(Some(&old), None));
        assert_eq!(message, "slot group 1 has no prepared handle");

        // Only the replaced group retires, and only once its last user is gone.
        let mut retired = old.retire_replaced(Some(&composed));
        assert_eq!(retired.len(), 1);
        let mut retired = retired.remove(0);
        assert!(futures::poll!(&mut retired).is_pending());
        drop(old);
        retired.await.unwrap();
    });
}
