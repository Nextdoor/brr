use super::*;
use crate::block_reader::BlockReader;
use bytes::Bytes;
use rocksdb::{BlockBasedOptions, DBCompressionType, FlushOptions, Options, DB};
use std::collections::HashMap;
use std::io;
use tempfile::tempdir;

/// In-memory block reader for testing.
struct MemBlockReader {
    data: Vec<u8>,
    file_id: u64,
}

impl BlockReader for MemBlockReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let start = offset as usize;
        let end = start + len;
        if end > self.data.len() {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "read past end",
            ));
        }
        Ok(Bytes::from(self.data[start..end].to_vec()))
    }

    fn file_size(&self) -> u64 {
        self.data.len() as u64
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }
}

fn encode_varint64(dst: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        dst.push((value as u8) | 0x80);
        value >>= 7;
    }
    dst.push(value as u8);
}

fn encode_varsignedint64(dst: &mut Vec<u8>, value: i64) {
    let zigzag = ((value << 1) ^ (value >> 63)) as u64;
    encode_varint64(dst, zigzag);
}

fn empty_index_block() -> Block {
    Block::new_index(Bytes::from(vec![0, 0, 0, 0, 1, 0, 0, 0]), true).unwrap()
}

fn single_entry_index_block(handle: BlockHandle) -> Block {
    let mut data = Vec::new();
    encode_varint64(&mut data, 0);
    encode_varint64(&mut data, 1);
    data.push(b'k');
    encode_varint64(&mut data, handle.offset);
    encode_varint64(&mut data, handle.size);
    data.extend_from_slice(&0_u32.to_le_bytes());
    data.extend_from_slice(&1_u32.to_le_bytes());
    Block::new_index(Bytes::from(data), true).unwrap()
}

fn build_properties_block(entries: &[(&[u8], &[u8])]) -> Block {
    let mut sorted_entries = entries.to_vec();
    sorted_entries.sort_by_key(|(left, _)| *left);
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    for (key, value) in sorted_entries {
        restarts.push(data.len() as u32);
        encode_varint64(&mut data, 0);
        encode_varint64(&mut data, key.len() as u64);
        encode_varint64(&mut data, value.len() as u64);
        data.extend_from_slice(key);
        data.extend_from_slice(value);
    }
    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    Block::new(Bytes::from(data)).unwrap()
}

fn multi_entry_index_block(entries: &[(&[u8], BlockHandle)]) -> Block {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    for (key, handle) in entries {
        restarts.push(data.len() as u32);
        encode_varint64(&mut data, 0);
        encode_varint64(&mut data, key.len() as u64);
        data.extend_from_slice(key);
        encode_varint64(&mut data, handle.offset);
        encode_varint64(&mut data, handle.size);
    }
    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    Block::new_index(Bytes::from(data), true).unwrap()
}

fn multi_entry_index_block_with_first_keys(entries: &[(&[u8], BlockHandle, &[u8])]) -> Block {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();
    let mut prev_handle: Option<BlockHandle> = None;

    for (i, (key, handle, first_key)) in entries.iter().enumerate() {
        if i == 0 {
            restarts.push(data.len() as u32);
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            data.extend_from_slice(key);
            encode_varint64(&mut data, handle.offset);
            encode_varint64(&mut data, handle.size);
        } else {
            let shared = prev_key
                .iter()
                .zip(key.iter())
                .take_while(|(a, b)| a == b)
                .count();
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            data.extend_from_slice(&key[shared..]);
            let prev = prev_handle.expect("previous handle for delta entry");
            encode_varsignedint64(&mut data, handle.size as i64 - prev.size as i64);
        }
        encode_varint64(&mut data, first_key.len() as u64);
        data.extend_from_slice(first_key);
        prev_key = key.to_vec();
        prev_handle = Some(*handle);
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    Block::new_index_with_first_key(Bytes::from(data), true).unwrap()
}

fn dummy_reader() -> MemBlockReader {
    MemBlockReader {
        data: Vec::new(),
        file_id: 7,
    }
}

fn dummy_footer() -> Footer {
    Footer {
        checksum_type: crate::format::ChecksumType::NoChecksum,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 6,
        base_context_checksum: 0,
    }
}

fn raw_block_bytes(
    payload: &[u8],
    compression: CompressionType,
    checksum_type: crate::format::ChecksumType,
    offset: u64,
    base_context_checksum: u32,
) -> Vec<u8> {
    let mut out = payload.to_vec();
    out.push(compression as u8);
    let checksum = crate::checksum::compute_checksum(&out, checksum_type)
        .unwrap_or(0)
        .wrapping_add(crate::checksum::checksum_modifier_for_context(
            base_context_checksum,
            offset,
        ));
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

#[test]
fn test_footer_too_small() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let reader = MemBlockReader {
            data: vec![0; 10],
            file_id: 1,
        };
        let result = SstReader::open(reader).await;
        let err = match result {
            Err(e) => e.to_string(),
            Ok(_) => panic!("expected error for tiny file"),
        };
        assert!(err.contains("too small"), "got: {err}");
    });
}

#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_key_range_uses_exact_data_block_bounds() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("exact-bounds.sst");

        let mut opts = Options::default();
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
        block_opts.set_block_size(128);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
        for i in 0..64 {
            let key = format!("k{i:03}");
            let value = vec![b'x'; 64];
            builder.put(key.as_bytes(), &value).unwrap();
        }
        builder.finish().unwrap();

        let reader = crate::TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();

        let (min_key, max_key) = sst.key_range();
        assert_eq!(min_key, b"k000");
        assert_eq!(max_key, b"k063");
    });
}

#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_key_range_uses_exact_bounds_for_partitioned_index() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("exact-bounds-partitioned.sst");

        let mut opts = Options::default();
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(128);
        block_opts.set_block_size(128);
        opts.set_block_based_table_factory(&block_opts);

        let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
        for i in 0..96 {
            let key = format!("k{i:03}");
            let value = vec![b'y'; 64];
            builder.put(key.as_bytes(), &value).unwrap();
        }
        builder.finish().unwrap();

        let reader = crate::TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();

        let (min_key, max_key) = sst.key_range();
        assert_eq!(min_key, b"k000");
        assert_eq!(max_key, b"k095");
    });
}

#[test]
#[cfg_attr(miri, ignore = "drives the Tokio runtime and builds a RocksDB fixture")]
fn test_open_rejects_internal_key_index_separators() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("internal-key-separators.db");

        let mut opts = Options::default();
        opts.create_if_missing(true);
        opts.set_disable_auto_compactions(true);
        opts.set_compression_type(DBCompressionType::None);
        let mut block_opts = BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        block_opts.set_bloom_filter(10.0, false);
        block_opts.set_partition_filters(true);
        block_opts.set_metadata_block_size(128);
        block_opts.set_block_size(64);
        opts.set_block_based_table_factory(&block_opts);

        // Two versions of "a" survive the flush because the snapshot pins the
        // older one; with one entry per data block they span a block boundary,
        // which forces RocksDB to store index (and filter-partition)
        // separators as full internal keys: rocksdb.index.key.is.user.key = 0.
        // brr's read paths compare index separators bytewise against bare user
        // keys, so such files mis-route lookups (a key like "a\x00" would
        // silently come back absent) and must be rejected at open. If a future
        // RocksDB stops producing this layout for the fixture, the open below
        // succeeds and the test fails loudly rather than losing coverage.
        let db = DB::open(&opts, &db_path).unwrap();
        let value = vec![b'v'; 128];
        db.put(b"a", &value).unwrap();
        let snapshot = db.snapshot();
        db.put(b"a", &value).unwrap();
        db.put(b"a\x00", &value).unwrap();
        db.put(b"a\x00\x00", &value).unwrap();
        let mut flush_opts = FlushOptions::default();
        flush_opts.set_wait(true);
        db.flush_opt(&flush_opts).unwrap();
        drop(snapshot);
        let live_files = db.live_files().unwrap();
        assert_eq!(live_files.len(), 1, "expected one flushed SST");
        let sst_path = db_path.join(live_files[0].name.trim_start_matches('/'));
        drop(db);

        let reader = crate::TokioBlockReader::open(&sst_path).await.unwrap();
        let err = match SstReader::open(reader).await {
            Err(err) => err,
            Ok(_) => panic!("expected multi-version SST with internal-key index separators to be rejected"),
        };
        assert!(
            matches!(err, Error::Format(ref message) if message.contains("multi-version SSTs are not supported")),
            "expected internal-key index rejection, got {err:?}"
        );
    });
}

#[test]
fn test_first_and_last_data_block_handles_rejects_empty_flat_index() {
    let top_index = empty_index_block();
    let err = first_and_last_data_block_handles(&top_index, &HashMap::new()).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("SST has no data blocks")),
        "expected empty flat index error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_rejects_missing_partition_block() {
    let top_index = single_entry_index_block(BlockHandle {
        offset: 123,
        size: 17,
    });
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(999, empty_index_block());

    let err = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("partition at offset 123 not pinned")),
        "expected missing partition error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_rejects_empty_partitioned_top_index() {
    let top_index = empty_index_block();
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        100,
        multi_entry_index_block(&[(b"a", BlockHandle { offset: 1, size: 1 })]),
    );

    let err = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("no partition index blocks")),
        "expected empty partitioned top-index error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_rejects_empty_partition_block() {
    let top_index = single_entry_index_block(BlockHandle {
        offset: 321,
        size: 19,
    });
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(321, empty_index_block());

    let err = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("partition index has no data blocks")),
        "expected empty partition error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_rejects_missing_last_partition_block() {
    let top_index = multi_entry_index_block(&[
        (
            b"p0",
            BlockHandle {
                offset: 100,
                size: 7,
            },
        ),
        (
            b"p1",
            BlockHandle {
                offset: 200,
                size: 7,
            },
        ),
    ]);
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        100,
        multi_entry_index_block(&[(b"a", BlockHandle { offset: 1, size: 1 })]),
    );

    let err = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("partition at offset 200 not pinned")),
        "expected missing last-partition error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_rejects_empty_last_partition_block() {
    let top_index = multi_entry_index_block(&[
        (
            b"p0",
            BlockHandle {
                offset: 100,
                size: 7,
            },
        ),
        (
            b"p1",
            BlockHandle {
                offset: 200,
                size: 7,
            },
        ),
    ]);
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        100,
        multi_entry_index_block(&[(b"a", BlockHandle { offset: 1, size: 1 })]),
    );
    partition_indexes.insert(200, empty_index_block());

    let err = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("partition index has no data blocks")),
        "expected empty last-partition error, got {err:?}"
    );
}

#[test]
fn test_first_and_last_data_block_handles_returns_flat_first_and_last() {
    let top_index = multi_entry_index_block(&[
        (
            b"a",
            BlockHandle {
                offset: 10,
                size: 1,
            },
        ),
        (
            b"m",
            BlockHandle {
                offset: 20,
                size: 2,
            },
        ),
        (
            b"z",
            BlockHandle {
                offset: 30,
                size: 3,
            },
        ),
    ]);

    let (first, last) = first_and_last_data_block_handles(&top_index, &HashMap::new()).unwrap();
    assert_eq!(first.offset, 10);
    assert_eq!(last.offset, 30);
}

#[test]
fn test_first_and_last_data_block_handles_returns_partitioned_first_and_last() {
    let top_index = multi_entry_index_block(&[
        (
            b"p0",
            BlockHandle {
                offset: 100,
                size: 7,
            },
        ),
        (
            b"p1",
            BlockHandle {
                offset: 200,
                size: 7,
            },
        ),
    ]);
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        100,
        multi_entry_index_block(&[
            (b"a", BlockHandle { offset: 1, size: 1 }),
            (b"b", BlockHandle { offset: 2, size: 1 }),
        ]),
    );
    partition_indexes.insert(
        200,
        multi_entry_index_block(&[
            (b"y", BlockHandle { offset: 9, size: 2 }),
            (
                b"z",
                BlockHandle {
                    offset: 10,
                    size: 2,
                },
            ),
        ]),
    );

    let (first, last) = first_and_last_data_block_handles(&top_index, &partition_indexes).unwrap();
    assert_eq!(first.offset, 1);
    assert_eq!(last.offset, 10);
}

#[test]
fn test_first_and_last_data_block_handles_returns_flat_first_and_last_with_first_keys() {
    let top_index = multi_entry_index_block_with_first_keys(&[
        (
            b"ma",
            BlockHandle {
                offset: 10,
                size: 1,
            },
            b"ma",
        ),
        (
            b"mb",
            BlockHandle {
                offset: 16,
                size: 2,
            },
            b"mb0",
        ),
        (
            b"mc",
            BlockHandle {
                offset: 23,
                size: 3,
            },
            b"mc0",
        ),
    ]);

    let (first, last) = first_and_last_data_block_handles(&top_index, &HashMap::new()).unwrap();
    assert_eq!(first.offset, 10);
    assert_eq!(last.offset, 23);
}

#[test]
fn test_take_data_block_entries_returns_flat_index_entries() {
    let top_index = multi_entry_index_block(&[
        (
            b"a",
            BlockHandle {
                offset: 10,
                size: 1,
            },
        ),
        (
            b"b",
            BlockHandle {
                offset: 20,
                size: 2,
            },
        ),
    ]);
    let mut sst = SstReader {
        reader: dummy_reader(),
        footer: dummy_footer(),
        top_index,
        partition_indexes: HashMap::new(),
        prepared_dict: None,
        bloom_filter: None,
        has_tombstones: false,
        index_value_is_delta_encoded: true,
        min_user_key: Vec::new(),
        max_user_key: Vec::new(),
    };

    let entries = sst.take_data_block_entries().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, b"a");
    assert_eq!(entries[0].1.offset, 10);
    assert_eq!(entries[1].0, b"b");
    assert_eq!(entries[1].1.offset, 20);
}

#[test]
fn test_take_data_block_entries_rejects_missing_partition() {
    let top_index = multi_entry_index_block(&[(
        b"p",
        BlockHandle {
            offset: 123,
            size: 7,
        },
    )]);
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        999,
        multi_entry_index_block(&[(b"x", BlockHandle { offset: 1, size: 1 })]),
    );
    let mut sst = SstReader {
        reader: dummy_reader(),
        footer: dummy_footer(),
        top_index,
        partition_indexes,
        prepared_dict: None,
        bloom_filter: None,
        has_tombstones: false,
        index_value_is_delta_encoded: true,
        min_user_key: Vec::new(),
        max_user_key: Vec::new(),
    };

    let err = sst.take_data_block_entries().unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("partition at offset 123 not pinned")),
        "expected missing pinned partition error, got {err:?}"
    );
}

#[test]
fn test_take_data_block_entries_flattens_partitioned_index_in_order() {
    let top_index = multi_entry_index_block(&[
        (
            b"p0",
            BlockHandle {
                offset: 100,
                size: 7,
            },
        ),
        (
            b"p1",
            BlockHandle {
                offset: 200,
                size: 7,
            },
        ),
    ]);
    let mut partition_indexes = HashMap::new();
    partition_indexes.insert(
        100,
        multi_entry_index_block(&[(b"a", BlockHandle { offset: 1, size: 1 })]),
    );
    partition_indexes.insert(
        200,
        multi_entry_index_block(&[(b"z", BlockHandle { offset: 9, size: 2 })]),
    );
    let mut sst = SstReader {
        reader: dummy_reader(),
        footer: dummy_footer(),
        top_index,
        partition_indexes,
        prepared_dict: None,
        bloom_filter: None,
        has_tombstones: false,
        index_value_is_delta_encoded: true,
        min_user_key: Vec::new(),
        max_user_key: Vec::new(),
    };

    let entries = sst.take_data_block_entries().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, b"a");
    assert_eq!(entries[0].1.offset, 1);
    assert_eq!(entries[1].0, b"z");
    assert_eq!(entries[1].1.offset, 9);
}

#[test]
fn test_take_data_block_entries_returns_flat_index_entries_with_first_keys() {
    let top_index = multi_entry_index_block_with_first_keys(&[
        (
            b"ba",
            BlockHandle {
                offset: 10,
                size: 1,
            },
            b"ba",
        ),
        (
            b"bb",
            BlockHandle {
                offset: 16,
                size: 2,
            },
            b"ba",
        ),
    ]);
    let mut sst = SstReader {
        reader: dummy_reader(),
        footer: dummy_footer(),
        top_index,
        partition_indexes: HashMap::new(),
        prepared_dict: None,
        bloom_filter: None,
        has_tombstones: false,
        index_value_is_delta_encoded: true,
        min_user_key: Vec::new(),
        max_user_key: Vec::new(),
    };

    let entries = sst.take_data_block_entries().unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, b"ba");
    assert_eq!(entries[0].1.offset, 10);
    assert_eq!(entries[1].0, b"bb");
    assert_eq!(entries[1].1.offset, 16);
}

#[test]
fn test_parse_properties_block_sets_tombstones_and_partitioned_index() {
    let props_block = build_properties_block(&[
        (b"rocksdb.deleted.keys", &[1]),
        (INDEX_TYPE_PROPERTY, &INDEX_TYPE_TWO_LEVEL.to_le_bytes()),
    ]);

    let props = parse_properties_block(&props_block).unwrap();
    assert!(props.has_tombstones);
    assert!(props.is_partitioned_index);
    assert!(!props.index_values_include_first_key);
}

#[test]
fn test_parse_properties_block_accepts_binary_search_with_first_key() {
    let props_block = build_properties_block(&[(INDEX_TYPE_PROPERTY, &3_u32.to_le_bytes())]);

    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.is_partitioned_index);
    assert!(props.index_values_include_first_key);
}

#[test]
fn test_parse_properties_block_index_key_is_user_key() {
    // Absent: RocksDB semantics say index keys are internal keys.
    let props_block = build_properties_block(&[(b"rocksdb.deleted.keys", &[0][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.index_key_is_user_key);

    let props_block = build_properties_block(&[(b"rocksdb.index.key.is.user.key", &[1][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(props.index_key_is_user_key);

    let props_block = build_properties_block(&[(b"rocksdb.index.key.is.user.key", &[0][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.index_key_is_user_key);
}

#[test]
fn test_parse_properties_block_rejects_truncated_index_key_is_user_key() {
    let props_block = build_properties_block(&[(b"rocksdb.index.key.is.user.key", &[0x80][..])]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("varint")),
        "expected malformed index-key flag varint error, got {err:?}"
    );
}

#[test]
fn test_parse_properties_block_index_value_is_delta_encoded() {
    // Absent: not delta-encoded, matching RocksDB's `TableProperties`
    // default (and block_align files, which never delta-encode).
    let props_block = build_properties_block(&[(b"rocksdb.deleted.keys", &[0][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.index_value_is_delta_encoded);

    let props_block =
        build_properties_block(&[(b"rocksdb.index.value.is.delta.encoded", &[1][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(props.index_value_is_delta_encoded);

    let props_block =
        build_properties_block(&[(b"rocksdb.index.value.is.delta.encoded", &[0][..])]);
    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.index_value_is_delta_encoded);
}

#[test]
fn test_parse_properties_block_rejects_truncated_index_value_is_delta_encoded() {
    let props_block =
        build_properties_block(&[(b"rocksdb.index.value.is.delta.encoded", &[0x80][..])]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("varint")),
        "expected malformed index-value flag varint error, got {err:?}"
    );
}

#[test]
fn test_parse_properties_block_rejects_hash_search_index_type() {
    let props_block = build_properties_block(&[(INDEX_TYPE_PROPERTY, &1_u32.to_le_bytes())]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("HashSearch")),
        "expected HashSearch rejection, got {err:?}"
    );
}

#[test]
fn test_parse_properties_block_rejects_unsupported_comparator() {
    let props_block = build_properties_block(&[(b"rocksdb.comparator", b"foo.Comparator")]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unsupported comparator")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_properties_block_ignores_empty_deleted_keys() {
    let props_block = build_properties_block(&[(b"rocksdb.deleted.keys", b"")]);

    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.has_tombstones);
}

#[test]
fn test_parse_properties_block_ignores_zero_deleted_keys_varint() {
    let props_block = build_properties_block(&[(b"rocksdb.deleted.keys", &[0])]);

    let props = parse_properties_block(&props_block).unwrap();
    assert!(!props.has_tombstones);
}

#[test]
fn test_parse_properties_block_rejects_short_index_type() {
    let props_block = build_properties_block(&[(INDEX_TYPE_PROPERTY, &[2])]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("malformed index type property")),
        "expected malformed index type error, got {err:?}"
    );
}

#[test]
fn test_parse_properties_block_rejects_malformed_deleted_keys_varint() {
    let props_block = build_properties_block(&[(b"rocksdb.deleted.keys", &[0x80])]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("varint")),
        "expected malformed deleted-keys varint error, got {err:?}"
    );
}

#[test]
fn test_parse_properties_block_rejects_unknown_index_type() {
    let props_block = build_properties_block(&[(INDEX_TYPE_PROPERTY, &99_u32.to_le_bytes())]);

    let err = parse_properties_block(&props_block).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unsupported index type: 99")),
        "expected unknown index type error, got {err:?}"
    );
}

#[test]
fn test_validate_filter_properties_rejects_prefix_only_bloom_filtering() {
    let props_block = build_properties_block(&[
        (b"rocksdb.prefix.extractor.name", b"rocksdb.FixedPrefix.1"),
        (b"rocksdb.block.based.table.whole.key.filtering", b"0"),
    ]);
    let props = parse_properties_block(&props_block).unwrap();
    let err = validate_filter_properties(
        props.prefix_extractor_name.as_deref(),
        props.whole_key_filtering,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unsupported prefix-only bloom filter configuration")),
        "expected prefix-only bloom rejection, got {err:?}"
    );
}

#[test]
fn test_validate_filter_properties_allows_disabled_whole_key_filtering_without_prefix_extractor() {
    let props_block =
        build_properties_block(&[(b"rocksdb.block.based.table.whole.key.filtering", b"0")]);

    let props = parse_properties_block(&props_block).unwrap();
    validate_filter_properties(
        props.prefix_extractor_name.as_deref(),
        props.whole_key_filtering,
    )
    .unwrap();
    assert!(!props.has_tombstones);
    assert!(!props.is_partitioned_index);
    assert!(!props.index_values_include_first_key);
}

/// RocksDB names a missing prefix extractor "nullptr". A no-op extractor adds
/// whole keys, so its filter is usable too.
#[test]
fn test_validate_filter_properties_rejects_only_real_prefix_extractors() {
    for (extractor, supported) in [
        (None, true),
        (Some("nullptr"), true),
        (Some("rocksdb.Noop"), true),
        (Some("rocksdb.FixedPrefix.1"), false),
        (Some("custom"), false),
    ] {
        let result = validate_filter_properties(extractor, false);
        assert_eq!(result.is_ok(), supported, "{extractor:?}: {result:?}");
        validate_filter_properties(extractor, true).unwrap();
    }
}

#[test]
fn test_parse_properties_block_ignores_filter_policy_name() {
    let props_block = build_properties_block(&[(b"rocksdb.filter.policy", b"customfiltx")]);

    let props = parse_properties_block(&props_block).unwrap();
    assert_eq!(props.filter_policy_name.as_deref(), Some("customfiltx"));
}

#[test]
fn test_parse_properties_block_captures_ribbon_filter_policy_name() {
    let props_block = build_properties_block(&[(b"rocksdb.filter.policy", b"ribbonfilter:10")]);

    let props = parse_properties_block(&props_block).unwrap();
    assert_eq!(props.filter_policy_name.as_deref(), Some("ribbonfilter:10"));
}

#[test]
fn test_is_ribbon_filter_policy_name_matches_supported_forms() {
    assert!(is_ribbon_filter_policy_name("ribbonfilter:10"));
    assert!(is_ribbon_filter_policy_name("rocksdb.RibbonFilter:6.789:5"));
    assert!(is_ribbon_filter_policy_name(
        "rocksdb.internal.Standard128RibbonFilter:1.234"
    ));
    assert!(!is_ribbon_filter_policy_name("bloomfilter:10"));
    assert!(!is_ribbon_filter_policy_name("customfiltx"));
}

#[test]
fn test_read_raw_block_validates_checksum_and_context() {
    let handle = BlockHandle { offset: 0, size: 4 };
    let footer = Footer {
        checksum_type: crate::format::ChecksumType::Crc32c,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 6,
        base_context_checksum: 0x1234_5678,
    };
    let payload = b"data";
    let raw = raw_block_bytes(
        payload,
        CompressionType::None,
        footer.checksum_type,
        handle.offset,
        footer.base_context_checksum,
    );
    let reader = MemBlockReader {
        data: raw,
        file_id: 42,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let block = read_raw_block(&reader, &footer, handle, true)
            .await
            .unwrap();
        assert_eq!(&block.data[..], payload);
        assert_eq!(block.compression, CompressionType::None);
    });
}

#[test]
fn test_read_raw_block_rejects_checksum_mismatch() {
    let handle = BlockHandle { offset: 0, size: 4 };
    let footer = Footer {
        checksum_type: crate::format::ChecksumType::Crc32c,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 6,
        base_context_checksum: 0,
    };
    let mut raw = raw_block_bytes(
        b"data",
        CompressionType::None,
        footer.checksum_type,
        handle.offset,
        footer.base_context_checksum,
    );
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    let reader = MemBlockReader {
        data: raw,
        file_id: 1,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let err = match read_raw_block(&reader, &footer, handle, true).await {
            Ok(_) => panic!("expected checksum mismatch"),
            Err(err) => err,
        };
        assert!(
            matches!(err, Error::Checksum { .. }),
            "unexpected error: {err:?}"
        );
    });
}

#[test]
fn test_read_raw_block_skips_checksum_when_disabled() {
    let handle = BlockHandle { offset: 0, size: 4 };
    let footer = Footer {
        checksum_type: crate::format::ChecksumType::Crc32c,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 6,
        base_context_checksum: 0,
    };
    let mut raw = raw_block_bytes(
        b"data",
        CompressionType::None,
        footer.checksum_type,
        handle.offset,
        footer.base_context_checksum,
    );
    let last = raw.len() - 1;
    raw[last] ^= 0x01;
    let reader = MemBlockReader {
        data: raw,
        file_id: 1,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let block = read_raw_block(&reader, &footer, handle, false)
            .await
            .unwrap();
        assert_eq!(&block.data[..], b"data");
        assert_eq!(block.compression, CompressionType::None);
    });
}

#[test]
fn test_read_raw_block_rejects_unsupported_compression_byte() {
    let handle = BlockHandle { offset: 0, size: 4 };
    let footer = Footer {
        checksum_type: crate::format::ChecksumType::NoChecksum,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 6,
        base_context_checksum: 0,
    };
    let mut raw = b"data".to_vec();
    raw.push(0x99);
    raw.extend_from_slice(&0_u32.to_le_bytes());
    let reader = MemBlockReader {
        data: raw,
        file_id: 1,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let err = match read_raw_block(&reader, &footer, handle, false).await {
            Ok(_) => panic!("unsupported compression byte should be rejected"),
            Err(err) => err,
        };
        assert!(
            matches!(err, Error::UnsupportedCompression(0x99)),
            "unexpected error: {err:?}"
        );
    });
}

#[test]
fn test_read_raw_block_rejects_size_overflow() {
    // A block handle whose size is read from untrusted SST metadata must not
    // overflow `size + BLOCK_TRAILER_LEN`. Regression test for an
    // add-with-overflow panic found by the sst_open fuzz target.
    let footer = dummy_footer();
    let handle = BlockHandle {
        offset: 0,
        size: u64::MAX,
    };
    let reader = MemBlockReader {
        data: vec![0_u8; 64],
        file_id: 1,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        match read_raw_block(&reader, &footer, handle, false).await {
            Ok(_) => panic!("oversized block handle must be rejected, not overflow"),
            Err(err) => assert!(matches!(err, Error::Format(_)), "unexpected error: {err:?}"),
        }
    });
}

#[test]
fn test_read_raw_block_rejects_handle_past_eof() {
    // A handle whose body+trailer extends past the file must be rejected rather
    // than driving a wild oversized read.
    let footer = dummy_footer();
    let reader = MemBlockReader {
        data: vec![0_u8; 64],
        file_id: 1,
    };
    let handle = BlockHandle {
        offset: 60,
        size: 32,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        match read_raw_block(&reader, &footer, handle, false).await {
            Ok(_) => panic!("out-of-bounds block handle must be rejected"),
            Err(err) => assert!(matches!(err, Error::Format(_)), "unexpected error: {err:?}"),
        }
    });
}

#[test]
fn test_try_read_resident_block_rejects_size_overflow() {
    // The borrowed (resident) read path shares the same bounds check.
    let footer = dummy_footer();
    let reader = MemBlockReader {
        data: vec![0_u8; 64],
        file_id: 1,
    };
    let handle = BlockHandle {
        offset: 0,
        size: u64::MAX,
    };

    match try_read_resident_block(&reader, &footer, handle, false) {
        Some(Err(Error::Format(_))) => {}
        other => panic!("expected Some(Err(Format)), got {other:?}"),
    }
}
