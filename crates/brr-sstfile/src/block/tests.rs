use super::*;
use crate::error::Error;
use crate::format::{BlockHandle, BLOCK_TRAILER_LEN, DATA_BLOCK_HASH_INDEX_BIT};
use crate::internal_key::extract_user_key;
use bytes::Bytes;

/// Build a minimal block with the given key-value pairs.
/// Keys are stored as user keys (no internal key trailer) for simplicity.
fn build_test_block(entries: &[(&[u8], &[u8])], restart_interval: usize) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();

    for (i, (key, value)) in entries.iter().enumerate() {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            // At restart points, shared_len = 0
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(key);
            data.extend_from_slice(value);
        } else {
            // Compute shared prefix with previous key
            let shared = shared_prefix_len(&prev_key, key);
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(&key[shared..]);
            data.extend_from_slice(value);
        }
        prev_key = key.to_vec();
    }

    // Append restart offsets
    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    // Append num_restarts
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());

    data
}

fn encode_varint64(buf: &mut Vec<u8>, mut val: u64) {
    loop {
        if val < 0x80 {
            buf.push(val as u8);
            return;
        }
        buf.push((val as u8) | 0x80);
        val >>= 7;
    }
}

fn encode_varsignedint64(buf: &mut Vec<u8>, value: i64) {
    let zigzag = ((value << 1) ^ (value >> 63)) as u64;
    encode_varint64(buf, zigzag);
}

fn shared_prefix_len(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b.iter()).take_while(|(x, y)| x == y).count()
}

fn make_internal_key(user_key: &[u8], type_byte: u8, seqno: u64) -> Vec<u8> {
    let mut key = user_key.to_vec();
    let trailer = (seqno << 8) | type_byte as u64;
    key.extend_from_slice(&trailer.to_le_bytes());
    key
}

#[test]
fn test_get_with_context_found() {
    let data = build_test_block(
        &[
            (b"apple", b"red"),
            (b"banana", b"yellow"),
            (b"cherry", b"dark_red"),
        ],
        2,
    );
    let block = Block::new(Bytes::from(data)).unwrap();
    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"red"
    ));
    assert!(matches!(
        block.get_with_context(b"banana", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"yellow"
    ));
    assert!(matches!(
        block.get_with_context(b"cherry", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"dark_red"
    ));
}

#[test]
fn test_get_with_context_not_found() {
    let data = build_test_block(&[(b"apple", b"red"), (b"cherry", b"dark_red")], 2);
    let block = Block::new(Bytes::from(data)).unwrap();
    assert!(matches!(
        block
            .get_with_context(b"banana", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
    assert!(matches!(
        block
            .get_with_context(b"zzz", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
    assert!(matches!(
        block
            .get_with_context(b"aaa", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_get_with_context_single_entry() {
    let data = build_test_block(&[(b"only", b"one")], 1);
    let block = Block::new(Bytes::from(data)).unwrap();
    assert!(matches!(
        block.get_with_context(b"only", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"one"
    ));
    assert!(matches!(
        block
            .get_with_context(b"other", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_parse_rejects_truncated_hash_index_trailer() {
    let mut raw = vec![0_u8; 5];
    raw[1..].copy_from_slice(&(DATA_BLOCK_HASH_INDEX_BIT | 1).to_le_bytes());
    let err = match Block::new(Bytes::from(raw)) {
        Ok(_) => panic!("truncated hash-index trailer should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("hash index trailer")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_rejects_unsupported_footer_bits() {
    // Bit 28 separates keys from values, bit 29 marks uniform keys, and bit 30
    // is reserved.
    for bit in [28, 29, 30] {
        let mut raw = build_test_block(&[(b"apple", b"red")], 1);
        let footer_offset = raw.len() - 4;
        let mut footer = u32::from_le_bytes(raw[footer_offset..].try_into().unwrap());
        footer |= 1_u32 << bit;
        raw[footer_offset..].copy_from_slice(&footer.to_le_bytes());

        let Err(err) = Block::new(Bytes::from(raw)) else {
            panic!("footer bit {bit} should be rejected");
        };
        assert!(
            matches!(err, Error::Format(ref message) if message.contains("reserved bits set")),
            "unexpected error for bit {bit}: {err:?}"
        );
    }
}

#[test]
fn test_wide_column_entity_rejects_impossible_column_count() {
    let mut value = Vec::new();
    encode_varint64(&mut value, 0);
    encode_varint64(&mut value, u64::MAX);

    let key = make_internal_key(b"wide", 0x16, 42);
    let raw = build_test_block(&[(&key, &value)], 1);
    let block = Block::new(Bytes::from(raw)).unwrap();

    let get_err = match block.get_with_context(b"wide", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("wide-column value with impossible column count should fail"),
        Err(err) => err,
    };
    assert!(
        matches!(get_err, Error::Format(ref message) if message.contains("column count")),
        "unexpected get error: {get_err:?}"
    );

    let scan_err = match block.scan_entries(b"wide", b"widz", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("scan should reject impossible wide-column column count"),
        Err(err) => err,
    };
    assert!(
        matches!(scan_err, Error::Format(ref message) if message.contains("column count")),
        "unexpected scan error: {scan_err:?}"
    );
}

#[test]
fn test_decode_entry_rejects_out_of_bounds_offset() {
    let raw = build_test_block(&[(b"apple", b"red")], 1);
    let block = Block::new(Bytes::from(raw)).unwrap();
    let err = match block.decode_entry(block.entries_data().len()) {
        Ok(_) => panic!("out-of-bounds entry offset should fail"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("entry offset out of bounds")),
        "unexpected error: {err:?}"
    );
}

/// Build a delta-encoded index block (2-varint format, like format_version >= 4).
/// Each restart point has a full BlockHandle; non-restart entries have delta size only.
fn build_delta_index_block(entries: &[(&[u8], BlockHandle)], restart_interval: usize) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();
    let mut prev_handle: Option<BlockHandle> = None;

    for (i, (key, handle)) in entries.iter().enumerate() {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            // 2-varint header: shared=0, non_shared=key.len()
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            data.extend_from_slice(key);
            // Full BlockHandle as value
            encode_varint64(&mut data, handle.offset);
            encode_varint64(&mut data, handle.size);
        } else {
            let shared = shared_prefix_len(&prev_key, key);
            // 2-varint header: shared, non_shared
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            data.extend_from_slice(&key[shared..]);
            // Delta value: ZigZag-encoded signed delta from the previous size.
            let prev = prev_handle.unwrap();
            encode_varsignedint64(&mut data, handle.size as i64 - prev.size as i64);
        }
        prev_key = key.to_vec();
        prev_handle = Some(*handle);
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

fn build_delta_index_block_with_first_keys(
    entries: &[(&[u8], BlockHandle, &[u8])],
    restart_interval: usize,
) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();
    let mut prev_handle: Option<BlockHandle> = None;

    for (i, (key, handle, first_key)) in entries.iter().enumerate() {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            data.extend_from_slice(key);
            encode_varint64(&mut data, handle.offset);
            encode_varint64(&mut data, handle.size);
        } else {
            let shared = shared_prefix_len(&prev_key, key);
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            data.extend_from_slice(&key[shared..]);
            let prev = prev_handle.unwrap();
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
    data
}

fn build_single_delta_entry_block_with_first_key(
    key: &[u8],
    value_prefix: &[u8],
    first_key: &[u8],
) -> Vec<u8> {
    let mut data = Vec::new();
    encode_varint64(&mut data, 0);
    encode_varint64(&mut data, key.len() as u64);
    data.extend_from_slice(key);
    data.extend_from_slice(value_prefix);
    encode_varint64(&mut data, first_key.len() as u64);
    data.extend_from_slice(first_key);
    data.extend_from_slice(&0_u32.to_le_bytes());
    data.extend_from_slice(&1_u32.to_le_bytes());
    data
}

#[test]
fn test_all_keyed_block_handles_delta_encoded() {
    let entries: &[(&[u8], BlockHandle)] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
        ),
    ];
    let data = build_delta_index_block(entries, 1);
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    let handles = block.all_keyed_block_handles().unwrap();
    assert_eq!(handles.len(), 3);
    assert_eq!(handles[0].0, b"key1");
    assert_eq!(handles[0].1.offset, 0);
    assert_eq!(handles[0].1.size, 100);
    assert_eq!(handles[1].0, b"key3");
    assert_eq!(handles[1].1.offset, 105);
    assert_eq!(handles[1].1.size, 200);
    assert_eq!(handles[2].0, b"key5");
    assert_eq!(handles[2].1.offset, 310);
    assert_eq!(handles[2].1.size, 150);
}

#[test]
fn test_all_keyed_block_handles_delta_encoded_with_first_keys() {
    let entries: &[(&[u8], BlockHandle, &[u8])] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
            b"akey1\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
            b"akey3\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
            b"akey5\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
    ];
    let data = build_delta_index_block_with_first_keys(entries, 1);
    let block = Block::new_index_with_first_key(Bytes::from(data), true).unwrap();

    let handles = block.all_keyed_block_handles().unwrap();
    assert_eq!(handles.len(), 3);
    assert_eq!(handles[0].0, b"key1");
    assert_eq!(handles[0].1.offset, 0);
    assert_eq!(handles[0].1.size, 100);
    assert_eq!(handles[1].0, b"key3");
    assert_eq!(handles[1].1.offset, 105);
    assert_eq!(handles[1].1.size, 200);
    assert_eq!(handles[2].0, b"key5");
    assert_eq!(handles[2].1.offset, 310);
    assert_eq!(handles[2].1.size, 150);
}

#[test]
fn test_all_block_handles_delta_with_prefix_compression() {
    // restart_interval=2: entries 0,2 are restart points; 1,3 are delta-encoded
    let entries: &[(&[u8], BlockHandle)] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
        ), // delta
        (
            b"key5",
            BlockHandle {
                offset: 305,
                size: 150,
            },
        ),
        (
            b"key7",
            BlockHandle {
                offset: 305 + 150 + 5,
                size: 80,
            },
        ), // delta
    ];
    let data = build_delta_index_block(entries, 2);
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    let handles = block.all_block_handles().unwrap();
    assert_eq!(handles.len(), 4);
    assert_eq!(handles[0].offset, 0);
    assert_eq!(handles[0].size, 100);
    assert_eq!(handles[1].offset, 105);
    assert_eq!(handles[1].size, 200);
    assert_eq!(handles[2].offset, 305);
    assert_eq!(handles[2].size, 150);
    assert_eq!(handles[3].offset, 460);
    assert_eq!(handles[3].size, 80);
}

/// Build a data block with a correctly-populated hash index trailer.
///
/// Hashes each key with `rocksdb_hash` (matching RocksDB's `GetSliceHash`)
/// and populates buckets with restart point indices, collisions (0xFE),
/// or empty (0xFF).
fn build_test_block_with_hash_index(
    entries: &[(&[u8], &[u8])],
    restart_interval: usize,
) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();

    // Track (key, restart_index) for hash index construction.
    let mut key_restart_pairs: Vec<(&[u8], usize)> = Vec::new();

    for (i, (key, value)) in entries.iter().enumerate() {
        if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
        }
        let restart_idx = i / restart_interval;
        key_restart_pairs.push((key, restart_idx));

        if i % restart_interval == 0 {
            encode_varint64(&mut data, 0);
            encode_varint64(&mut data, key.len() as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(key);
            data.extend_from_slice(value);
        } else {
            let shared = shared_prefix_len(&prev_key, key);
            encode_varint64(&mut data, shared as u64);
            encode_varint64(&mut data, (key.len() - shared) as u64);
            encode_varint64(&mut data, value.len() as u64);
            data.extend_from_slice(&key[shared..]);
            data.extend_from_slice(value);
        }
        prev_key = key.to_vec();
    }

    // Append restart offsets
    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }

    // Build hash buckets (matching RocksDB DataBlockHashIndexBuilder).
    let num_buckets: u16 = (entries.len() as u16).max(1) * 2; // ~2x overprovisioned
    let mut buckets = vec![0xFF_u8; num_buckets as usize];
    for (key, restart_idx) in &key_restart_pairs {
        let hash = rocksdb_hash(extract_user_key(key));
        let bucket = (hash % num_buckets as u32) as usize;
        if buckets[bucket] == 0xFF {
            buckets[bucket] = *restart_idx as u8;
        } else if buckets[bucket] != *restart_idx as u8 {
            buckets[bucket] = 0xFE; // collision
        }
    }
    data.extend_from_slice(&buckets);
    data.extend_from_slice(&num_buckets.to_le_bytes());

    // Packed footer with bit 31 set.
    let packed_footer = (restarts.len() as u32) | DATA_BLOCK_HASH_INDEX_BIT;
    data.extend_from_slice(&packed_footer.to_le_bytes());

    data
}

#[test]
fn test_parse_block_with_hash_index() {
    let data = build_test_block_with_hash_index(
        &[
            (b"apple", b"red"),
            (b"banana", b"yellow"),
            (b"cherry", b"dark_red"),
        ],
        2,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    // Verify the hash index is detected.
    assert!(block.meta.hash_num_buckets > 0);

    // Verify entries are readable via hash-accelerated lookup.
    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"red"
    ));
    assert!(matches!(
        block.get_with_context(b"banana", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"yellow"
    ));
    assert!(matches!(
        block.get_with_context(b"cherry", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"dark_red"
    ));
    assert!(matches!(
        block
            .get_with_context(b"zzz", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_hash_index_direct_hit_skips_binary_search() {
    // Build a block with restart_interval=1 so each entry IS a restart point.
    // This ensures every hash probe can return a direct restart index.
    let entries: &[(&[u8], &[u8])] = &[
        (b"alpha", b"1"),
        (b"bravo", b"2"),
        (b"charlie", b"3"),
        (b"delta", b"4"),
        (b"echo", b"5"),
    ];
    let data = build_test_block_with_hash_index(entries, 1);
    let block = Block::new(Bytes::from(data)).unwrap();
    assert!(block.meta.hash_num_buckets > 0);

    for (key, expected_val) in entries {
        assert!(
            matches!(
                block.get_with_context(key, &EntrySizeLimits::unlimited()).unwrap(),
                GetResult::Found(v) if v == *expected_val
            ),
            "lookup failed for key {:?}",
            std::str::from_utf8(key)
        );
    }

    // Keys not in the block should return NotFound.
    assert!(matches!(
        block
            .get_with_context(b"foxtrot", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
    assert!(matches!(
        block
            .get_with_context(b"aaa", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_rocksdb_hash_known_values() {
    // Verify the hash function produces deterministic results.
    assert_eq!(rocksdb_hash(b""), 397);
    // Smoke: different keys produce different hashes.
    let h1 = rocksdb_hash(b"hello");
    let h2 = rocksdb_hash(b"world");
    assert_ne!(h1, h2);
    // 4-byte aligned key (exercises main loop only).
    let h3 = rocksdb_hash(b"test");
    let h4 = rocksdb_hash(b"test");
    assert_eq!(h3, h4);
}

#[test]
fn test_get_with_context_delta_encoded_index() {
    // Exercise the delta-encoded branch (lines 524-549) of get_with_context.
    // restart_interval=2: entries 0,2 are restart points; 1,3 are delta-encoded.
    let entries: &[(&[u8], BlockHandle)] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
        ),
        (
            b"key7",
            BlockHandle {
                offset: 465,
                size: 80,
            },
        ),
    ];
    let data = build_delta_index_block(entries, 2);
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    // Hit at restart point (shared_len=0, standard path)
    assert!(matches!(
        block
            .get_with_context(b"key1", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Found(_)
    ));
    // Hit at delta-encoded non-restart entry (shared_len!=0, delta path)
    assert!(matches!(
        block
            .get_with_context(b"key3", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Found(_)
    ));
    // Hit at second restart point
    assert!(matches!(
        block
            .get_with_context(b"key5", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Found(_)
    ));
    // Hit at second delta entry
    assert!(matches!(
        block
            .get_with_context(b"key7", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Found(_)
    ));
    // Miss — key between entries
    assert!(matches!(
        block
            .get_with_context(b"key2", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
    // Miss — key past all entries
    assert!(matches!(
        block
            .get_with_context(b"key9", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
    // Miss — key before all entries
    assert!(matches!(
        block
            .get_with_context(b"aaa", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_seek_block_handle_delta_encoded() {
    // Exercise seek_block_handle_with on a delta-encoded index block
    // with restart_interval=2 to cover lines 840-851.
    let entries: &[(&[u8], BlockHandle)] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
        ),
        (
            b"key7",
            BlockHandle {
                offset: 465,
                size: 80,
            },
        ),
    ];
    let data = build_delta_index_block(entries, 2);
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    // Seek to exact key at restart point
    let h = block.seek_block_handle_raw(b"key1").unwrap().unwrap();
    assert_eq!(h.offset, 0);
    assert_eq!(h.size, 100);

    // Seek to delta-encoded entry (shared_len != 0)
    let h = block.seek_block_handle_raw(b"key3").unwrap().unwrap();
    assert_eq!(h.offset, 105);
    assert_eq!(h.size, 200);

    // Raw seek requires exact key match and should not return the next entry.
    assert!(block.seek_block_handle_raw(b"key2").unwrap().is_none());

    // Seek past all entries
    assert!(block.seek_block_handle_raw(b"zzz").unwrap().is_none());
}

#[test]
fn test_all_keyed_block_handles_delta_with_prefix_compression() {
    // restart_interval=2: entries 1,3 are delta-encoded in all_keyed_block_handles.
    // Covers lines 785-796 (delta handle reconstruction).
    let entries: &[(&[u8], BlockHandle)] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
        ),
        (
            b"key7",
            BlockHandle {
                offset: 465,
                size: 80,
            },
        ),
    ];
    let data = build_delta_index_block(entries, 2);
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    let handles = block.all_keyed_block_handles().unwrap();
    assert_eq!(handles.len(), 4);
    assert_eq!(handles[0].0, b"key1");
    assert_eq!(handles[0].1.offset, 0);
    assert_eq!(handles[0].1.size, 100);
    // Delta-reconstructed: offset = prev.offset + prev.size + BLOCK_TRAILER_LEN(5)
    assert_eq!(handles[1].0, b"key3");
    assert_eq!(handles[1].1.offset, 105);
    assert_eq!(handles[1].1.size, 200);
    assert_eq!(handles[2].0, b"key5");
    assert_eq!(handles[2].1.offset, 310);
    assert_eq!(handles[2].1.size, 150);
    assert_eq!(handles[3].0, b"key7");
    assert_eq!(handles[3].1.offset, 465);
    assert_eq!(handles[3].1.size, 80);
}

#[test]
fn test_seek_block_handle_raw_delta_with_first_keys() {
    let entries: &[(&[u8], BlockHandle, &[u8])] = &[
        (
            b"key1",
            BlockHandle {
                offset: 0,
                size: 100,
            },
            b"key1\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
        (
            b"key3",
            BlockHandle {
                offset: 105,
                size: 200,
            },
            b"key3\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
        (
            b"key5",
            BlockHandle {
                offset: 310,
                size: 150,
            },
            b"key5\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
        (
            b"key7",
            BlockHandle {
                offset: 465,
                size: 80,
            },
            b"key7\x01\x00\x00\x00\x00\x00\x00\x00",
        ),
    ];
    let data = build_delta_index_block_with_first_keys(entries, 2);
    let block = Block::new_index_with_first_key(Bytes::from(data), true).unwrap();

    let h = block.seek_block_handle_raw(b"key1").unwrap().unwrap();
    assert_eq!(h.offset, 0);
    assert_eq!(h.size, 100);

    let h = block.seek_block_handle_raw(b"key3").unwrap().unwrap();
    assert_eq!(h.offset, 105);
    assert_eq!(h.size, 200);

    assert!(block.seek_block_handle_raw(b"key2").unwrap().is_none());
}

#[test]
fn test_delta_index_with_first_key_rejects_truncated_first_key() {
    let entries: &[(&[u8], BlockHandle, &[u8])] = &[(
        b"key1",
        BlockHandle {
            offset: 0,
            size: 100,
        },
        b"first-key",
    )];
    let mut data = build_delta_index_block_with_first_keys(entries, 1);
    // shared(1) + non_shared(1) + key(4) + offset(1) + size(1) = 8
    // Overwrite the length prefix of the appended first key so it claims
    // more bytes than remain in the block.
    data[8] = 50;
    let err = Block::new_index_with_first_key(Bytes::from(data), true)
        .unwrap()
        .all_block_handles()
        .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("first key extends beyond block")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_decode_entry_delta_rejects_key_extending_beyond_block() {
    let entries: &[(&[u8], BlockHandle)] = &[(
        b"key1",
        BlockHandle {
            offset: 0,
            size: 100,
        },
    )];
    let mut data = build_delta_index_block(entries, 1);
    data[1] = 100;
    let block = Block::new_index(Bytes::from(data), true).unwrap();

    let err = block.decode_entry(0).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("entry key extends beyond block")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_hash_collision_falls_back_to_binary_search() {
    // Force a hash collision by finding two keys that collide in a small bucket table.
    // With 2 buckets (num_buckets = max(1,1)*2 = 2), we just need keys with same hash%2.
    // Use single-entry restarts to make it easy.
    let data = build_test_block_with_hash_index(
        &[
            (b"a", b"v1"),
            (b"b", b"v2"),
            (b"c", b"v3"),
            (b"d", b"v4"),
            (b"e", b"v5"),
            (b"f", b"v6"),
            (b"g", b"v7"),
            (b"h", b"v8"),
        ],
        1,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    // With 16 buckets (8 entries * 2) and 8 single-letter keys, at least some
    // should collide. All lookups must still work regardless.
    for (key, val) in [
        ("a", "v1"),
        ("b", "v2"),
        ("c", "v3"),
        ("d", "v4"),
        ("e", "v5"),
        ("f", "v6"),
        ("g", "v7"),
        ("h", "v8"),
    ] {
        assert!(
            matches!(
                block.get_with_context(key.as_bytes(), &EntrySizeLimits::unlimited()).unwrap(),
                GetResult::Found(v) if v == val.as_bytes()
            ),
            "lookup failed for key {key}"
        );
    }
}

#[test]
fn test_hash_index_with_shared_prefix_keys() {
    let data = build_test_block_with_hash_index(
        &[
            (b"prefix_a1\x01\0\0\0\0\0\0\0", b"v1"),
            (b"prefix_a2\x01\0\0\0\0\0\0\0", b"v2"),
            (b"prefix_a3\x01\0\0\0\0\0\0\0", b"v3"),
            (b"prefix_b1\x01\0\0\0\0\0\0\0", b"v4"),
        ],
        2,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    assert!(matches!(
        block.get_with_context(b"prefix_a1", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v1"
    ));
    assert!(matches!(
        block.get_with_context(b"prefix_a2", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v2"
    ));
    assert!(matches!(
        block.get_with_context(b"prefix_a3", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v3"
    ));
    assert!(matches!(
        block.get_with_context(b"prefix_b1", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v4"
    ));
    assert!(matches!(
        block
            .get_with_context(b"prefix_a9", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::NotFound
    ));
}

#[test]
fn test_hash_index_duplicate_user_key_across_restart_points_returns_newest() {
    let apple_new = make_internal_key(b"apple", 0x1, 100);
    let apple_old = make_internal_key(b"apple", 0x1, 99);
    let banana = make_internal_key(b"banana", 0x1, 98);
    let data = build_test_block_with_hash_index(
        &[
            (apple_new.as_slice(), b"red"),
            (apple_old.as_slice(), b"stale"),
            (banana.as_slice(), b"yellow"),
        ],
        1,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"red"
    ));
}

#[test]
fn test_get_with_context_non_restart_entry() {
    // With restart_interval=4, entries 1-3 are non-restart entries that
    // go through the shared-prefix reconstruction path (lines 610-632).
    let data = build_test_block(
        &[
            (b"key_aaa", b"v1"),
            (b"key_bbb", b"v2"),
            (b"key_ccc", b"v3"),
            (b"key_ddd", b"v4"),
        ],
        4,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    // Non-restart entries (shared prefix with "key_aaa")
    assert!(matches!(
        block.get_with_context(b"key_bbb", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v2"
    ));
    assert!(matches!(
        block.get_with_context(b"key_ccc", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v3"
    ));
    assert!(matches!(
        block.get_with_context(b"key_ddd", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"v4"
    ));
}

#[test]
fn test_scan_entries_with_hash_index() {
    let data = build_test_block_with_hash_index(
        &[
            (b"apple", b"red"),
            (b"banana", b"yellow"),
            (b"cherry", b"dark_red"),
        ],
        1,
    );
    let block = Block::new(Bytes::from(data)).unwrap();

    let results = block
        .scan_entries(b"apple", b"cherry", &EntrySizeLimits::unlimited())
        .unwrap();
    assert_eq!(results.len(), 2); // apple, banana (cherry excluded)
    assert_eq!(results[0].0, b"apple");
    assert_eq!(results[1].0, b"banana");
}

#[test]
fn test_scan_entries_deduplicates_by_user_key_and_keeps_first_result() {
    let apple_value = make_internal_key(b"apple", 0x1, 100);
    let apple_older = make_internal_key(b"apple", 0x1, 99);
    let banana_tombstone = make_internal_key(b"banana", 0x0, 98);
    let banana_older = make_internal_key(b"banana", 0x1, 97);
    let cherry_value = make_internal_key(b"cherry", 0x1, 96);

    let entries = vec![
        (apple_value.as_slice(), b"red".as_slice()),
        (apple_older.as_slice(), b"stale".as_slice()),
        (banana_tombstone.as_slice(), b"ignored".as_slice()),
        (banana_older.as_slice(), b"yellow".as_slice()),
        (cherry_value.as_slice(), b"dark_red".as_slice()),
    ];
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    let results = block
        .scan_entries(b"apple", b"date", &EntrySizeLimits::unlimited())
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, b"apple");
    assert!(matches!(results[0].1, GetResult::Found(ref v) if v.as_ref() == b"red"));
    assert_eq!(results[1].0, b"banana");
    assert!(matches!(results[1].1, GetResult::Tombstone));
    assert_eq!(results[2].0, b"cherry");
    assert!(matches!(results[2].1, GetResult::Found(ref v) if v.as_ref() == b"dark_red"));
}

/// `scan_in_block(start, Some(end))` must equal a full `scan_in_block(b"", None)`
/// filtered to `[start_key, end_key)` — a cross-check of the range bounding
/// (start-skip + end-break) against the unbounded walk.
fn assert_scan_range_consistent_with_full_scan(
    entries: &[(&[u8], &[u8])],
    restart_interval: usize,
    start_key: &[u8],
    end_key: &[u8],
) {
    let data = Bytes::from(build_test_block(entries, restart_interval));
    let block = Block::new(data.clone()).unwrap();
    let meta = block.meta();
    let limits = EntrySizeLimits::unlimited();

    let range = super::walk::scan_in_block(&data, meta, start_key, Some(end_key), &limits).unwrap();
    let expected: Vec<_> = super::walk::scan_in_block(&data, meta, b"", None, &limits)
        .unwrap()
        .into_iter()
        .filter(|(k, _)| k.as_slice() >= start_key && k.as_slice() < end_key)
        .collect();

    assert_eq!(
        range.len(),
        expected.len(),
        "range scan vs filtered full scan length mismatch"
    );
    for (r, e) in range.iter().zip(expected.iter()) {
        assert_eq!(r.0, e.0, "scan key mismatch");
        match (&r.1, &e.1) {
            (GetResult::Found(rv), GetResult::Found(ev)) => assert_eq!(rv, ev),
            (GetResult::Tombstone, GetResult::Tombstone) => {}
            (GetResult::NotFound, GetResult::NotFound) => {}
            _ => panic!("scan result kind mismatch"),
        }
    }
}

#[test]
fn test_scan_range_consistent_with_full_scan_simple() {
    assert_scan_range_consistent_with_full_scan(
        &[
            (b"apple", b"red"),
            (b"banana", b"yellow"),
            (b"cherry", b"dark_red"),
            (b"date", b"brown"),
        ],
        1,
        b"apple",
        b"date",
    );
}

#[test]
fn test_scan_range_consistent_with_full_scan_multi_restart() {
    // restart_interval > 1 exercises shared-prefix reconstruction in both walks.
    assert_scan_range_consistent_with_full_scan(
        &[
            (b"key_aaa", b"1"),
            (b"key_aab", b"2"),
            (b"key_aac", b"3"),
            (b"key_bbb", b"4"),
            (b"key_bbc", b"5"),
        ],
        3,
        b"key_aab",
        b"key_bbc",
    );
}

#[test]
fn test_scan_range_consistent_with_full_scan_with_tombstones_and_dedup() {
    let apple_value = make_internal_key(b"apple", 0x1, 100);
    let apple_older = make_internal_key(b"apple", 0x1, 99);
    let banana_tombstone = make_internal_key(b"banana", 0x0, 98);
    let banana_older = make_internal_key(b"banana", 0x1, 97);
    let cherry_value = make_internal_key(b"cherry", 0x1, 96);

    let entries = [
        (apple_value.as_slice(), b"red".as_slice()),
        (apple_older.as_slice(), b"stale".as_slice()),
        (banana_tombstone.as_slice(), b"ignored".as_slice()),
        (banana_older.as_slice(), b"yellow".as_slice()),
        (cherry_value.as_slice(), b"dark_red".as_slice()),
    ];
    assert_scan_range_consistent_with_full_scan(&entries, 1, b"apple", b"date");
}

#[test]
fn test_get_with_context_duplicate_user_key_across_restart_points_returns_newest() {
    let apple_value = make_internal_key(b"apple", 0x1, 100);
    let apple_older = make_internal_key(b"apple", 0x1, 99);
    let banana_value = make_internal_key(b"banana", 0x1, 98);

    let entries = vec![
        (apple_value.as_slice(), b"red".as_slice()),
        (apple_older.as_slice(), b"stale".as_slice()),
        (banana_value.as_slice(), b"yellow".as_slice()),
    ];
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"red"
    ));
}

#[test]
fn test_parse_block_error_paths() {
    // Too short to read restart count footer.
    let err = match Block::new(Bytes::from_static(b"abc")) {
        Err(e) => e,
        Ok(_) => panic!("expected parse error"),
    };
    assert!(matches!(err, Error::Format(msg) if msg.contains("too short for restart count")));

    // Footer says zero restart points.
    let mut zero_restart = Vec::new();
    zero_restart.extend_from_slice(&0_u32.to_le_bytes());
    let err = match Block::new(Bytes::from(zero_restart)) {
        Err(e) => e,
        Ok(_) => panic!("expected parse error"),
    };
    assert!(matches!(err, Error::Format(msg) if msg.contains("zero restart")));

    // Footer says 2 restart points but only has room for one.
    let mut truncated_restarts = vec![0_u8; 8];
    truncated_restarts[4..8].copy_from_slice(&2_u32.to_le_bytes());
    let err = match Block::new(Bytes::from(truncated_restarts)) {
        Err(e) => e,
        Ok(_) => panic!("expected parse error"),
    };
    assert!(matches!(err, Error::Format(msg) if msg.contains("2 restart points")));
}

#[test]
fn test_first_key_rejects_restart_point_with_non_zero_shared_length() {
    let data = build_test_block(
        &[(b"apple", b"1"), (b"apricot", b"2"), (b"banana", b"3")],
        2,
    );
    let temp = Block::new(Bytes::from(data.clone())).unwrap();
    let (_, _, _, second_entry_offset) = temp.decode_entry(0).unwrap();

    let mut corrupted = data;
    let restart_array_offset = corrupted.len() - (2 * 4 + 4);
    corrupted[restart_array_offset + 4..restart_array_offset + 8]
        .copy_from_slice(&(second_entry_offset as u32).to_le_bytes());

    let block = Block::new(Bytes::from(corrupted)).unwrap();
    let err = block.key_at_restart(1).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("non-zero shared length")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_rejects_out_of_bounds_restart_offset() {
    let data = build_test_block(
        &[(b"apple", b"1"), (b"apricot", b"2"), (b"banana", b"3")],
        2,
    );
    let mut corrupted = data;
    let restart_array_offset = corrupted.len() - (2 * 4 + 4);
    let entries_end = restart_array_offset;
    corrupted[restart_array_offset + 4..restart_array_offset + 8]
        .copy_from_slice(&(entries_end as u32).to_le_bytes());

    // The error surfaces through get_with_context, which calls search_restart_point.
    let block = Block::new(Bytes::from(corrupted)).unwrap();
    let err = match block.get_with_context(b"z", &EntrySizeLimits::unlimited()) {
        Err(e) => e,
        Ok(_) => panic!("expected restart offset out of bounds error"),
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart offset out of bounds")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_rejects_restart_key_beyond_block() {
    let data = build_test_block(
        &[(b"apple", b"1"), (b"apricot", b"2"), (b"banana", b"3")],
        2,
    );
    let temp = Block::new(Bytes::from(data.clone())).unwrap();
    let third_restart_offset = temp.meta.restart_offset(&temp.data, 1).unwrap();

    let mut corrupted = data;
    let entries_end = corrupted.len() - (2 * 4 + 4);
    corrupted[third_restart_offset + 1] = (entries_end as u8).saturating_add(1);

    // The error surfaces through get_with_context, which calls search_restart_point.
    let block = Block::new(Bytes::from(corrupted)).unwrap();
    let err = match block.get_with_context(b"z", &EntrySizeLimits::unlimited()) {
        Err(e) => e,
        Ok(_) => panic!("expected restart key beyond block error"),
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart key extends beyond block")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_with_rejects_out_of_bounds_restart_offset() {
    let mut raw = build_test_block(&[(b"apple", b"red"), (b"banana", b"yellow")], 1);
    let entries_len = raw.len() - 8 - 4;
    let restarts_offset = entries_len;
    raw[restarts_offset..restarts_offset + 4]
        .copy_from_slice(&((entries_len as u32) + 100).to_le_bytes());
    let block = Block::new(Bytes::from(raw)).unwrap();

    let err = block
        .search_restart_point_with(b"banana", extract_user_key)
        .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart offset out of bounds")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_with_rejects_restart_key_beyond_block() {
    let mut raw = build_test_block(&[(b"apple", b"red"), (b"banana", b"yellow")], 1);
    let entries_len = raw.len() - 8 - 4;
    raw[0] = 0;
    raw[1] = 200;
    let block = Block::new(Bytes::from(raw[..entries_len + 12].to_vec())).unwrap();

    let err = block
        .search_restart_point_with(b"banana", extract_user_key)
        .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message)
            if message.contains("restart key extends beyond block")
                || message.contains("entry extends beyond block")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_get_with_context_internal_key_types() {
    let key_value = make_internal_key(b"apple", 0x1, 100);
    let key_del = make_internal_key(b"banana", 0x0, 99);
    let key_merge = make_internal_key(b"cherry", 0x2, 98);

    let entries = vec![
        (key_value.as_slice(), b"red".as_slice()),
        (key_del.as_slice(), b"ignored".as_slice()),
        (key_merge.as_slice(), b"ignored".as_slice()),
    ];
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"red"
    ));
    assert!(matches!(
        block
            .get_with_context(b"banana", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Tombstone
    ));
    match block.get_with_context(b"cherry", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x2)) => {}
        _ => panic!("expected unsupported merge type"),
    }
}

#[test]
fn test_get_with_context_standard_special_entry_types() {
    let key_value_preferred = make_internal_key(b"apple", 0x18, 100);
    let key_wide_column = make_internal_key(b"banana", 0x16, 99);
    let key_single_delete = make_internal_key(b"cherry", 0x7, 98);
    let key_blob = make_internal_key(b"date", 0x11, 97);
    let key_unknown = make_internal_key(b"elderberry", 0x7f, 96);

    let mut wide_default = Vec::new();
    encode_varint64(&mut wide_default, 1);
    encode_varint64(&mut wide_default, 1);
    encode_varint64(&mut wide_default, 0);
    encode_varint64(&mut wide_default, 5);
    wide_default.extend_from_slice(b"plain");

    let mut preferred = b"plain".to_vec();
    preferred.extend_from_slice(&42_u64.to_le_bytes());

    let entries = vec![
        (key_value_preferred.as_slice(), preferred.as_slice()),
        (key_wide_column.as_slice(), wide_default.as_slice()),
        (key_single_delete.as_slice(), b"ignored".as_slice()),
        (key_blob.as_slice(), b"blob".as_slice()),
        (key_unknown.as_slice(), b"unknown".as_slice()),
    ];
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    assert!(matches!(
        block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"plain"
    ));
    assert!(matches!(
        block.get_with_context(b"banana", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"plain"
    ));
    assert!(matches!(
        block
            .get_with_context(b"cherry", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Tombstone
    ));
    match block.get_with_context(b"date", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x11)) => {}
        Ok(GetResult::Found(value)) => {
            panic!("expected unsupported blob index, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected unsupported blob index, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected unsupported blob index, got not found"),
        Err(err) => panic!("expected unsupported blob index, got {err:?}"),
    }
    match block.get_with_context(b"elderberry", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x7f)) => {}
        Ok(GetResult::Found(value)) => {
            panic!("expected unsupported unknown type, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected unsupported unknown type, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected unsupported unknown type, got not found"),
        Err(err) => panic!("expected unsupported unknown type, got {err:?}"),
    }
}

#[test]
fn test_scan_entries_supports_special_value_and_tombstone_types() {
    let key_value_preferred = make_internal_key(b"apple", 0x18, 100);
    let key_wide_column = make_internal_key(b"banana", 0x16, 99);
    let key_single_delete = make_internal_key(b"cherry", 0x7, 98);

    let mut wide_default = Vec::new();
    encode_varint64(&mut wide_default, 1);
    encode_varint64(&mut wide_default, 1);
    encode_varint64(&mut wide_default, 0);
    encode_varint64(&mut wide_default, 5);
    wide_default.extend_from_slice(b"plain");

    let mut preferred = b"plain".to_vec();
    preferred.extend_from_slice(&42_u64.to_le_bytes());

    let entries = vec![
        (key_value_preferred.as_slice(), preferred.as_slice()),
        (key_wide_column.as_slice(), wide_default.as_slice()),
        (key_single_delete.as_slice(), b"ignored".as_slice()),
    ];
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    let results = block
        .scan_entries(b"apple", b"z", &EntrySizeLimits::unlimited())
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].0, b"apple");
    assert!(matches!(results[0].1, GetResult::Found(ref v) if v.as_ref() == b"plain"));
    assert_eq!(results[1].0, b"banana");
    assert!(matches!(results[1].1, GetResult::Found(ref v) if v.as_ref() == b"plain"));
    assert_eq!(results[2].0, b"cherry");
    assert!(matches!(results[2].1, GetResult::Tombstone));
}

#[test]
fn test_scan_entries_rejects_unsupported_entry_types() {
    let key_merge = make_internal_key(b"apple", 0x2, 100);
    let key_blob = make_internal_key(b"banana", 0x11, 99);
    let key_unknown = make_internal_key(b"cherry", 0x7f, 98);

    let merge_block = Block::new(Bytes::from(build_test_block(
        &[(key_merge.as_slice(), b"merge".as_slice())],
        1,
    )))
    .unwrap();
    match merge_block.scan_entries(b"a", b"z", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x2)) => {}
        Ok(results) => panic!(
            "expected unsupported merge type, got {} results",
            results.len()
        ),
        Err(err) => panic!("expected unsupported merge type, got {err:?}"),
    }

    let blob_block = Block::new(Bytes::from(build_test_block(
        &[(key_blob.as_slice(), b"blob".as_slice())],
        1,
    )))
    .unwrap();
    match blob_block.scan_entries(b"a", b"z", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x11)) => {}
        Ok(results) => panic!(
            "expected unsupported blob type, got {} results",
            results.len()
        ),
        Err(err) => panic!("expected unsupported blob type, got {err:?}"),
    }

    let unknown_block = Block::new(Bytes::from(build_test_block(
        &[(key_unknown.as_slice(), b"unknown".as_slice())],
        1,
    )))
    .unwrap();
    match unknown_block.scan_entries(b"a", b"z", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x7f)) => {}
        Ok(results) => panic!(
            "expected unsupported unknown type, got {} results",
            results.len()
        ),
        Err(err) => panic!("expected unsupported unknown type, got {err:?}"),
    }
}

#[test]
fn test_get_with_context_delta_encoded_special_entry_types() {
    let key_value_preferred = make_internal_key(b"apple", 0x18, 100);
    let key_wide_column = make_internal_key(b"banana", 0x16, 99);
    let key_single_delete = make_internal_key(b"cherry", 0x7, 98);
    let key_merge = make_internal_key(b"date", 0x2, 97);
    let key_blob = make_internal_key(b"elderberry", 0x11, 96);
    let key_unknown = make_internal_key(b"fig", 0x7f, 95);

    let preferred_block = Block::new_index_with_first_key(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_value_preferred,
            &[0, 0],
            &[b'p', b'l', b'a', b'i', b'n', 42, 0, 0, 0, 0, 0, 0, 0],
        )),
        true,
    )
    .unwrap();
    assert!(matches!(
        preferred_block.get_with_context(b"apple", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref() == b"\0\0\rplain"
    ));

    let wide_block = Block::new_index_with_first_key(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_wide_column,
            &[1, 0],
            b"ignored",
        )),
        true,
    )
    .unwrap();
    assert!(matches!(
        wide_block.get_with_context(b"banana", &EntrySizeLimits::unlimited()).unwrap(),
        GetResult::Found(v) if v.as_ref().is_empty()
    ));

    let tombstone_block = Block::new_index(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_single_delete,
            &[0, 0],
            &[],
        )),
        true,
    )
    .unwrap();
    assert!(matches!(
        tombstone_block
            .get_with_context(b"cherry", &EntrySizeLimits::unlimited())
            .unwrap(),
        GetResult::Tombstone
    ));

    let merge_block = Block::new_index(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_merge,
            &[0, 0],
            &[],
        )),
        true,
    )
    .unwrap();
    match merge_block.get_with_context(b"date", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x2)) => {}
        Ok(GetResult::Found(_)) => panic!("expected unsupported merge type, got value"),
        Ok(GetResult::Tombstone) => panic!("expected unsupported merge type, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected unsupported merge type, got not found"),
        Err(err) => panic!("expected unsupported merge type, got {err:?}"),
    }

    let blob_block = Block::new_index(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_blob,
            &[0, 0],
            &[],
        )),
        true,
    )
    .unwrap();
    match blob_block.get_with_context(b"elderberry", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x11)) => {}
        Ok(GetResult::Found(_)) => panic!("expected unsupported blob type, got value"),
        Ok(GetResult::Tombstone) => panic!("expected unsupported blob type, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected unsupported blob type, got not found"),
        Err(err) => panic!("expected unsupported blob type, got {err:?}"),
    }

    let unknown_block = Block::new_index(
        Bytes::from(build_single_delta_entry_block_with_first_key(
            &key_unknown,
            &[0, 0],
            &[],
        )),
        true,
    )
    .unwrap();
    match unknown_block.get_with_context(b"fig", &EntrySizeLimits::unlimited()) {
        Err(Error::UnsupportedEntryType(0x7f)) => {}
        Ok(GetResult::Found(_)) => panic!("expected unsupported unknown type, got value"),
        Ok(GetResult::Tombstone) => panic!("expected unsupported unknown type, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected unsupported unknown type, got not found"),
        Err(err) => panic!("expected unsupported unknown type, got {err:?}"),
    }
}

#[test]
fn test_get_with_context_rejects_entry_too_short_for_header() {
    let mut raw = vec![0_u8, 0_u8];
    raw.extend_from_slice(&0_u32.to_le_bytes());
    raw.extend_from_slice(&1_u32.to_le_bytes());
    let block = Block::new(Bytes::from(raw)).unwrap();
    let err = match block.get_with_context(b"any", &EntrySizeLimits::unlimited()) {
        Ok(GetResult::Found(value)) => {
            panic!("expected short-header error, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected short-header error, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected short-header error, got not found"),
        Err(err) => err,
    };
    assert!(matches!(err, Error::Format(_)), "unexpected error: {err:?}");
}

#[test]
fn test_get_with_context_hash_index_bad_restart_reference() {
    let mut data = build_test_block_with_hash_index(&[(b"apple", b"red")], 1);
    let block = Block::new(Bytes::from(data.clone())).unwrap();
    let bucket = (rocksdb_hash(b"apple") % block.meta.hash_num_buckets as u32) as usize;
    let buckets_start = block.meta.hash_buckets_offset as usize;

    // Point hash bucket to a restart index that doesn't exist.
    data[buckets_start + bucket] = 42;
    let bad_block = Block::new(Bytes::from(data)).unwrap();
    match bad_block.get_with_context(b"apple", &EntrySizeLimits::unlimited()) {
        Err(Error::Format(msg)) => assert!(msg.contains("beyond restart array")),
        _ => panic!("expected malformed hash index error"),
    }
}

#[test]
fn test_reconstruct_delta_encoded_handle_rejects_size_underflow() {
    let err = Block::reconstruct_delta_encoded_handle(
        BlockHandle {
            offset: 100,
            size: 5,
        },
        -6,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("size underflow")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_reconstruct_delta_encoded_handle_rejects_size_overflow() {
    let err = Block::reconstruct_delta_encoded_handle(
        BlockHandle {
            offset: 0,
            size: u64::MAX - BLOCK_TRAILER_LEN as u64,
        },
        1 + BLOCK_TRAILER_LEN as i64,
    )
    .unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("size overflow")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_all_block_handles_delta_without_base_handle_errors() {
    // Corrupted delta-encoded index block:
    // first entry is non-restart (shared > 0). With prefix validation,
    // this is rejected before handle reconstruction.
    let mut data = Vec::new();
    encode_varint64(&mut data, 1); // shared
    encode_varint64(&mut data, 1); // non_shared
    data.push(b'x'); // key delta
    encode_varint64(&mut data, 10); // delta size
    data.extend_from_slice(&0_u32.to_le_bytes()); // one restart at offset 0
    data.extend_from_slice(&1_u32.to_le_bytes()); // num_restarts=1

    let block = Block::new_index(Bytes::from(data), true).unwrap();
    match block.all_block_handles() {
        Err(Error::Format(msg)) => {
            assert!(msg.contains("shared prefix longer than previous key"));
        }
        _ => panic!("expected malformed shared-prefix error"),
    }
}

#[test]
fn test_all_keyed_block_handles_delta_offset_overflow_errors() {
    // Large base handle overflows when reconstructing the next delta handle offset.
    let base = BlockHandle {
        offset: u64::MAX - 2,
        size: 10,
    };
    let entries: &[(&[u8], BlockHandle)] = &[
        (b"key1", base),
        (
            b"key2",
            BlockHandle {
                offset: 0, // ignored for non-restart delta entries
                size: 5,
            },
        ),
    ];
    let block = Block::new_index(Bytes::from(build_delta_index_block(entries, 2)), true).unwrap();

    match block.all_keyed_block_handles() {
        Err(Error::Format(msg)) => assert!(msg.contains("block handle offset overflow")),
        _ => panic!("expected block handle offset overflow"),
    }
}

#[test]
fn test_last_key_rejects_block_with_no_entries() {
    let block = Block {
        // Empty entries region followed by a restart array whose single
        // entry points at offset 0 (and a zeroed footer word).
        data: Bytes::from(vec![0u8; 8]),
        meta: super::BlockMeta {
            num_restarts: 1,
            value_delta_encoded: false,
            entries_end: 0,
            hash_num_buckets: 0,
            hash_buckets_offset: 0,
            index_values_include_first_key: false,
        },
    };

    let err = block.last_key().unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("block has no entries")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_rejects_empty_restart_array() {
    let block = Block {
        data: Bytes::new(),
        meta: super::BlockMeta {
            num_restarts: 0,
            value_delta_encoded: false,
            entries_end: 0,
            hash_num_buckets: 0,
            hash_buckets_offset: 0,
            index_values_include_first_key: false,
        },
    };

    // The error surfaces through get_with_context, which calls search_restart_point.
    let err = match block.get_with_context(b"key", &EntrySizeLimits::unlimited()) {
        Err(e) => e,
        Ok(_) => panic!("expected no restart points error"),
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("no restart points")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_search_restart_point_with_rejects_empty_restart_array() {
    let block = Block {
        data: Bytes::new(),
        meta: super::BlockMeta {
            num_restarts: 0,
            value_delta_encoded: false,
            entries_end: 0,
            hash_num_buckets: 0,
            hash_buckets_offset: 0,
            index_values_include_first_key: false,
        },
    };

    let err = block.search_restart_point_with(b"key", |k| k).unwrap_err();
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("no restart points")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_get_with_context_finds_keys_with_multi_byte_lengths() {
    // Lengths are of the internal key, which adds 8 bytes. From 128 to 255 the
    // first varint byte equals the length, so misreading it only shifts the key
    // by one byte. From 256 the length is wrong too. Every key is a restart
    // point, and a misread one sends the search to the wrong entry.
    let lens = [119, 120, 130, 140, 247, 248, 300];
    let keys: Vec<Vec<u8>> = (b'a'..).zip(lens).map(|(c, len)| vec![c; len]).collect();
    let internal: Vec<Vec<u8>> = keys
        .iter()
        .map(|key| make_internal_key(key, 0x1, 100))
        .collect();
    let values: Vec<String> = lens.iter().map(|len| format!("value{len}")).collect();
    let entries: Vec<(&[u8], &[u8])> = internal
        .iter()
        .zip(&values)
        .map(|(key, value)| (key.as_slice(), value.as_bytes()))
        .collect();
    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();

    for (key, value) in keys.iter().zip(&values) {
        match block
            .get_with_context(key, &EntrySizeLimits::unlimited())
            .unwrap()
        {
            GetResult::Found(found) => assert_eq!(found, value.as_bytes()),
            GetResult::Tombstone => panic!("{value}: got tombstone"),
            GetResult::NotFound => panic!("{value}: not found"),
        }
    }
}

// ---------------------------------------------------------------------------
// EntrySizeLimits enforcement
// ---------------------------------------------------------------------------

#[test]
fn test_get_with_context_rejects_oversize_value() {
    let user_key = b"k";
    let internal_key = make_internal_key(user_key, 0x1, 100);
    let value = vec![0u8; 4096];
    let block = Block::new(Bytes::from(build_test_block(
        &[(internal_key.as_slice(), value.as_slice())],
        1,
    )))
    .unwrap();
    let limits = EntrySizeLimits::new(usize::MAX, 1024);
    let Err(err) = block.get_with_context(user_key, &limits) else {
        panic!("expected ValueTooLarge");
    };
    match err {
        Error::ValueTooLarge { size, limit } => {
            assert_eq!(size, 4096);
            assert_eq!(limit, 1024);
        }
        other => panic!("expected ValueTooLarge, got {other:?}"),
    }
}

#[test]
fn test_get_with_context_rejects_oversize_user_key() {
    let user_key = vec![b'k'; 2048];
    let internal_key = make_internal_key(&user_key, 0x1, 100);
    let block = Block::new(Bytes::from(build_test_block(
        &[(internal_key.as_slice(), b"v".as_slice())],
        1,
    )))
    .unwrap();
    let limits = EntrySizeLimits::new(1024, usize::MAX);
    let Err(err) = block.get_with_context(&user_key, &limits) else {
        panic!("expected KeyTooLarge");
    };
    match err {
        Error::KeyTooLarge { size, limit } => {
            assert_eq!(size, 2048);
            assert_eq!(limit, 1024);
        }
        other => panic!("expected KeyTooLarge, got {other:?}"),
    }
}

#[test]
fn test_get_with_context_passes_when_under_limits() {
    let user_key = b"smallkey";
    let internal_key = make_internal_key(user_key, 0x1, 100);
    let value = b"smallvalue";
    let block = Block::new(Bytes::from(build_test_block(
        &[(internal_key.as_slice(), value.as_slice())],
        1,
    )))
    .unwrap();
    let limits = EntrySizeLimits::new(1024, 1024);
    assert!(matches!(
        block.get_with_context(user_key, &limits).unwrap(),
        GetResult::Found(ref v) if v.as_ref() == value
    ));
}

#[test]
fn test_get_with_context_rejects_oversize_intermediate_entry() {
    // An oversize entry that is walked through (but not the matched key) still
    // fails the request — corruption-class errors halt the lookup.
    let small_key = make_internal_key(b"aaa", 0x1, 100);
    let big_user_key = vec![b'b'; 2048];
    let big_key = make_internal_key(&big_user_key, 0x1, 100);
    let block = Block::new(Bytes::from(build_test_block(
        &[
            (small_key.as_slice(), b"v1".as_slice()),
            (big_key.as_slice(), b"v2".as_slice()),
        ],
        // Force both entries into the same restart range so the search for
        // `ccc` walks past the oversize entry.
        4,
    )))
    .unwrap();
    let limits = EntrySizeLimits::new(1024, usize::MAX);
    let Err(err) = block.get_with_context(b"ccc", &limits) else {
        panic!("expected KeyTooLarge");
    };
    assert!(matches!(err, Error::KeyTooLarge { limit: 1024, .. }));
}

#[test]
fn test_scan_entries_rejects_oversize_value() {
    let user_key = b"k";
    let internal_key = make_internal_key(user_key, 0x1, 100);
    let value = vec![0u8; 4096];
    let block = Block::new(Bytes::from(build_test_block(
        &[(internal_key.as_slice(), value.as_slice())],
        1,
    )))
    .unwrap();
    let limits = EntrySizeLimits::new(usize::MAX, 1024);
    let Err(err) = block.scan_entries(b"a", b"z", &limits) else {
        panic!("expected ValueTooLarge");
    };
    assert!(matches!(
        err,
        Error::ValueTooLarge {
            size: 4096,
            limit: 1024
        }
    ));
}

#[test]
fn test_scan_entries_rejects_oversize_user_key() {
    let keys = [vec![b'a'; 1024], vec![b'b'; 1025]].map(|key| make_internal_key(&key, 0x1, 100));
    let entries = [&keys[0], &keys[1]].map(|key| (key.as_slice(), b"v".as_slice()));
    let limits = EntrySizeLimits::new(1024, usize::MAX);

    let at_limit = Block::new(Bytes::from(build_test_block(&entries[..1], 1))).unwrap();
    assert_eq!(at_limit.scan_entries(b"a", b"z", &limits).unwrap().len(), 1);

    let block = Block::new(Bytes::from(build_test_block(&entries, 1))).unwrap();
    let Err(err) = block.scan_entries(b"a", b"z", &limits) else {
        panic!("expected KeyTooLarge");
    };
    assert!(
        matches!(
            err,
            Error::KeyTooLarge {
                size: 1025,
                limit: 1024
            }
        ),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_entry_size_limits_default_is_one_mib() {
    let limits = EntrySizeLimits::default();
    assert_eq!(limits.max_user_key_size, 1 << 20);
    assert_eq!(limits.max_value_size, 1 << 20);
}

#[test]
fn test_check_internal_key_len_rejects_usize_overflow() {
    // A corrupt SST can encode `shared_len` near usize::MAX; adding it to
    // `non_shared_len` raw used to panic in debug builds. The check now
    // surfaces a Format error instead of overflowing.
    let limits = EntrySizeLimits::default();
    let err = limits
        .check_internal_key_len(usize::MAX, 1)
        .expect_err("expected overflow error");
    assert!(
        matches!(err, Error::Format(ref msg) if msg.contains("overflow")),
        "expected Format(overflow), got {err:?}"
    );
}

// ---- standard (non-delta) index blocks -------------------------------------
//
// Block-aligned SSTs set `rocksdb.index.value.is.delta.encoded = 0`: index
// entries use the standard 3-varint header and EVERY value carries a full
// BlockHandle — including entries with a shared key prefix, which in the
// delta format would carry a size-delta instead. These tests pin the
// full-handle decode paths that aligned files exercise in production.

/// One standard-format index entry: key, handle, optional first-key payload.
type StandardIndexEntry<'a> = (&'a [u8], BlockHandle, Option<&'a [u8]>);

/// Standard-format index block: 3-varint entry headers, each value a full
/// varint-encoded BlockHandle, optionally followed by a length-prefixed
/// first-key payload (the `BinarySearchWithFirstKey` layout).
fn build_standard_index_block(entries: &[StandardIndexEntry], restart_interval: usize) -> Vec<u8> {
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut prev_key: Vec<u8> = Vec::new();

    for (i, (key, handle, first_key)) in entries.iter().enumerate() {
        let mut value = Vec::new();
        encode_varint64(&mut value, handle.offset);
        encode_varint64(&mut value, handle.size);
        if let Some(first_key) = first_key {
            encode_varint64(&mut value, first_key.len() as u64);
            value.extend_from_slice(first_key);
        }

        let shared = if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            0
        } else {
            shared_prefix_len(&prev_key, key)
        };
        encode_varint64(&mut data, shared as u64);
        encode_varint64(&mut data, (key.len() - shared) as u64);
        encode_varint64(&mut data, value.len() as u64);
        data.extend_from_slice(&key[shared..]);
        data.extend_from_slice(&value);
        prev_key = key.to_vec();
    }

    for r in &restarts {
        data.extend_from_slice(&r.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    data
}

/// Non-delta blocks must decode a full handle from every entry — including
/// prefix-compressed entries (shared_len > 0), which the delta format would
/// instead treat as size-deltas. Handles here are deliberately
/// non-contiguous, as alignment padding makes them in real files: offset
/// inference from `prev.offset + prev.size + trailer` would get every entry
/// after the first wrong.
#[test]
fn test_standard_index_block_full_handles_with_prefix_compression() {
    let entries: &[StandardIndexEntry] = &[
        (
            b"part_a" as &[u8],
            BlockHandle {
                offset: 0,
                size: 3000,
            },
            None,
        ),
        // shared prefix with previous key AND a padding gap before its
        // offset: both delta-format assumptions violated at once.
        (
            b"part_b" as &[u8],
            BlockHandle {
                offset: 4096,
                size: 900,
            },
            None,
        ),
        (
            b"part_c" as &[u8],
            BlockHandle {
                offset: 8192,
                size: 4000,
            },
            None,
        ),
        (
            b"zebra" as &[u8],
            BlockHandle {
                offset: 16384,
                size: 42,
            },
            None,
        ),
    ];
    let data = build_standard_index_block(entries, 2);
    let block = Block::new_index(Bytes::from(data), false).unwrap();

    let handles = block.all_block_handles().unwrap();
    assert_eq!(
        handles,
        entries.iter().map(|(_, h, _)| *h).collect::<Vec<_>>()
    );

    let keyed = block.all_keyed_block_handles().unwrap();
    assert_eq!(keyed.len(), entries.len());
    for ((got_key, got_handle), (want_key, want_handle, _)) in keyed.iter().zip(entries) {
        assert_eq!(got_key.as_slice(), *want_key, "reconstructed key");
        assert_eq!(got_handle, want_handle);
    }

    for (key, handle, _) in entries {
        assert_eq!(
            block.seek_block_handle_raw(key).unwrap(),
            Some(*handle),
            "seek for {}",
            String::from_utf8_lossy(key)
        );
    }
    assert_eq!(block.seek_block_handle_raw(b"absent").unwrap(), None);
}

/// `BinarySearchWithFirstKey` + non-delta (what RocksDB writes for aligned
/// tables with index type 3): the explicit value_len spans the handle plus
/// the first-key payload, and the handle decode must ignore the payload.
#[test]
fn test_standard_index_block_with_first_keys() {
    let entries: &[StandardIndexEntry] = &[
        (
            b"k_aaa" as &[u8],
            BlockHandle {
                offset: 0,
                size: 4000,
            },
            Some(b"k_aaa\x01\x00\x00\x00\x00\x00\x00\x01" as &[u8]),
        ),
        (
            b"k_bbb" as &[u8],
            BlockHandle {
                offset: 8192,
                size: 100,
            },
            Some(b"k_bab\x01\x00\x00\x00\x00\x00\x00\x01" as &[u8]),
        ),
        (
            b"k_ccc" as &[u8],
            BlockHandle {
                offset: 12288,
                size: 4096,
            },
            Some(b"k_cab\x01\x00\x00\x00\x00\x00\x00\x01" as &[u8]),
        ),
    ];
    let data = build_standard_index_block(entries, 2);
    let block = Block::new_index_with_first_key(Bytes::from(data), false).unwrap();

    let handles = block.all_block_handles().unwrap();
    assert_eq!(
        handles,
        entries.iter().map(|(_, h, _)| *h).collect::<Vec<_>>()
    );

    let keyed = block.all_keyed_block_handles().unwrap();
    for ((got_key, got_handle), (want_key, want_handle, _)) in keyed.iter().zip(entries) {
        assert_eq!(got_key.as_slice(), *want_key);
        assert_eq!(got_handle, want_handle);
    }
}

/// A value_len pointing past the block body must error, not read out of
/// bounds or panic.
#[test]
fn test_standard_index_block_truncated_value_rejected() {
    let handle = BlockHandle {
        offset: 4096,
        size: 4096,
    };
    let mut data = build_standard_index_block(&[(b"key", handle, None)], 1);
    // Strip the restart trailer, inflate value_len beyond the remaining
    // bytes, and rebuild the trailer.
    data.truncate(data.len() - 8);
    // Entry layout: [0][3][value_len]["key"][value...]; bump value_len.
    data[2] = data[2].saturating_add(64);
    data.extend_from_slice(&0_u32.to_le_bytes());
    data.extend_from_slice(&1_u32.to_le_bytes());

    let block = Block::new_index(Bytes::from(data), false).unwrap();
    let err = block.all_block_handles().unwrap_err();
    assert!(
        matches!(err, Error::Format(ref msg) if msg.contains("beyond")),
        "expected out-of-bounds entry error, got {err:?}"
    );
}

/// A value too short to hold two handle varints must error at the handle
/// decode, not panic.
#[test]
fn test_standard_index_block_short_handle_rejected() {
    // Hand-build an entry whose value is a single unterminated varint byte.
    let mut data = Vec::new();
    encode_varint64(&mut data, 0); // shared
    encode_varint64(&mut data, 3); // non_shared
    encode_varint64(&mut data, 1); // value_len
    data.extend_from_slice(b"key");
    data.push(0x80); // unterminated varint continuation
    data.extend_from_slice(&0_u32.to_le_bytes());
    data.extend_from_slice(&1_u32.to_le_bytes());

    let block = Block::new_index(Bytes::from(data), false).unwrap();
    let err = block.all_block_handles().unwrap_err();
    assert!(
        matches!(err, Error::Format(_)),
        "expected Format error for short handle, got {err:?}"
    );
}
