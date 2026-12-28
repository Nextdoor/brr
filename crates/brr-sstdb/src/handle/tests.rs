use super::*;

fn found(v: &[u8]) -> GetResult {
    GetResult::Found(Bytes::copy_from_slice(v))
}

fn entry(k: &[u8], v: &[u8]) -> (Vec<u8>, GetResult) {
    (k.to_vec(), found(v))
}

// --- EngineScanCursor tests ---

#[test]
fn test_engine_scan_cursor_start_is_zero() {
    assert_eq!(EngineScanCursor::START.to_raw(), 0);
    assert!(EngineScanCursor::START.is_start());
}

#[test]
fn test_engine_scan_cursor_from_raw_masks_36_bits() {
    let all_ones = u64::MAX;
    let cursor = EngineScanCursor::from_raw(all_ones);
    assert_eq!(cursor.to_raw(), (1u64 << 36) - 1);
}

#[test]
fn test_engine_scan_cursor_roundtrip() {
    for raw in [0, 1, 42, (1u64 << 36) - 1, 1u64 << 35] {
        let cursor = EngineScanCursor::from_raw(raw);
        assert_eq!(cursor.to_raw(), raw & ((1u64 << 36) - 1));
    }
}

#[test]
fn test_engine_scan_cursor_nonzero_is_not_start() {
    assert!(!EngineScanCursor::from_raw(1).is_start());
    assert!(!EngineScanCursor::from_raw(1u64 << 35).is_start());
}

// --- block_idx_bits tests ---

#[test]
fn test_block_idx_bits_zero_blocks() {
    assert_eq!(block_idx_bits(0), 1);
}

#[test]
fn test_block_idx_bits_one_block() {
    assert_eq!(block_idx_bits(1), 1);
}

#[test]
fn test_block_idx_bits_two_blocks() {
    assert_eq!(block_idx_bits(2), 2);
}

#[test]
fn test_block_idx_bits_power_of_two() {
    assert_eq!(block_idx_bits(4), 3);
    assert_eq!(block_idx_bits(8), 4);
}

#[test]
fn test_block_idx_bits_non_power_of_two() {
    assert_eq!(block_idx_bits(3), 2);
    assert_eq!(block_idx_bits(5), 3);
    assert_eq!(block_idx_bits(100), 7);
    assert_eq!(block_idx_bits(1000), 10);
}

// --- encode/decode position roundtrip tests ---

#[test]
fn test_position_roundtrip() {
    let num_blocks = 100;
    let cursor = encode_position(42, 7, num_blocks);
    assert!(!cursor.is_start());

    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(decoded.block_idx, 42);
    assert_eq!(decoded.position_token, 7);
}

#[test]
fn test_position_roundtrip_edge_values() {
    let num_blocks = 100;
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;
    let max_entry = (1u64 << ent_bits) - 1;

    let cursor = encode_position(99, max_entry as u32, num_blocks);
    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(decoded.block_idx, 99);
    assert_eq!(decoded.position_token, max_entry as u32);
}

#[test]
fn test_position_zero_block_zero_entry_is_start() {
    let cursor = encode_position(0, 0, 100);
    assert!(cursor.is_start());
}

#[test]
fn test_position_token_truncated_to_available_bits() {
    let num_blocks = 1 << 20;
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;
    let max_entry = (1u64 << ent_bits) - 1;

    let cursor = encode_position(0, u32::MAX, num_blocks);
    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(
        decoded.position_token as u64,
        u64::from(u32::MAX) & max_entry
    );
}

#[test]
fn test_quantized_position_roundtrip_does_not_skip() {
    let num_blocks = 1 << 20;
    let entries_len = 10_000;

    for entry_idx in [0usize, 1, 17, 255, 1024, 4095, 9999] {
        let token = quantize_entry_idx_to_position_token(entry_idx, entries_len, num_blocks);
        let resumed = decode_position_token_to_entry_idx(token, entries_len, num_blocks);
        assert!(resumed <= entry_idx);
    }
}

#[test]
fn test_quantized_position_is_coarse_for_dense_block() {
    let num_blocks = u32::MAX;
    let entries_len = 10_000;

    let token_a = quantize_entry_idx_to_position_token(5000, entries_len, num_blocks);
    let token_b = quantize_entry_idx_to_position_token(5001, entries_len, num_blocks);

    assert_eq!(token_a, token_b);
}

/// Cursors minted before delta removal carry the old layer flag in bit 35.
/// Their position bits describe a store shape that no longer exists, so they
/// must restart the scan from the beginning — duplicates, never skips.
#[test]
fn test_legacy_delta_layer_cursor_restarts_from_beginning() {
    let legacy = EngineScanCursor::from_raw(LEGACY_DELTA_LAYER_BIT | 0x1234);
    let decoded = decode_position(legacy, 100);
    assert_eq!(decoded.block_idx, 0);
    assert_eq!(decoded.position_token, 0);
}

/// New cursors never set the reserved legacy bit.
#[test]
fn test_encoded_cursors_never_set_legacy_bit() {
    for num_blocks in [1u32, 7, 100, 1 << 20] {
        let cursor = encode_position(num_blocks - 1, u32::MAX, num_blocks);
        assert_eq!(cursor.to_raw() & LEGACY_DELTA_LAYER_BIT, 0);
    }
}

#[test]
fn test_decode_position_with_mismatched_block_counts_stays_in_bounds() {
    let encoded_blocks = 8;
    let decoded_blocks = 128;
    let cursor = encode_position(3, 17, encoded_blocks);

    let decoded = decode_position(cursor, decoded_blocks);
    assert!(decoded.block_idx < (1u32 << block_idx_bits(decoded_blocks)));

    let resumed = decode_position_token_to_entry_idx(decoded.position_token, 37, decoded_blocks);
    assert!(resumed <= 37);
}

#[test]
fn test_decode_position_with_mismatched_entry_shape_stays_in_bounds() {
    let num_blocks = 64;
    let encoded_entries_len = 4_096;
    let decoded_entries_len = 23;
    let token = quantize_entry_idx_to_position_token(4_095, encoded_entries_len, num_blocks);

    let resumed = decode_position_token_to_entry_idx(token, decoded_entries_len, num_blocks);
    assert!(resumed <= decoded_entries_len);
}

// --- encode_next_cursor tests ---

#[test]
fn test_encode_next_cursor_exhausted() {
    let state = ScanState {
        entries: vec![],
        entry_idx: 0,
        block_idx: 10,
        num_blocks: 10,
        exhausted: true,
    };
    assert_eq!(encode_next_cursor(&state, 10), None);
}

#[test]
fn test_encode_next_cursor_entries_remaining() {
    let state = ScanState {
        entries: vec![entry(b"foo", b"v")],
        entry_idx: 0,
        block_idx: 3,
        num_blocks: 10,
        exhausted: false,
    };
    let next = encode_next_cursor(&state, 10).unwrap();
    let decoded = decode_position(next, 10);
    assert_eq!(decoded.block_idx, 3);
    assert_eq!(decoded.position_token, 0);
}

#[test]
fn test_encode_next_cursor_consumed_entries_is_none() {
    let state = ScanState {
        entries: vec![entry(b"foo", b"v")],
        entry_idx: 1,
        block_idx: 3,
        num_blocks: 10,
        exhausted: false,
    };
    // `current()` is None once entries are consumed; the caller advances the
    // state via `ensure_scan_current` before encoding, so a `None` here means
    // exhaustion from the cursor's perspective.
    assert_eq!(encode_next_cursor(&state, 10), None);
}

// --- Bloom ordering vs the resident probe ---

/// In-memory `BlockReader` that serves a whole SST as "resident" and counts
/// `resident_slice` calls, so tests can observe whether a lookup probed
/// residency without a real mmap or a host residency syscall.
struct ResidentCountingReader {
    data: Bytes,
    file_id: u64,
    /// Whether every block is in the page cache, or none is.
    resident: bool,
    resident_probes: std::cell::Cell<usize>,
    reads: std::cell::Cell<usize>,
}

impl BlockReader for ResidentCountingReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> std::io::Result<Bytes> {
        self.reads.set(self.reads.get() + 1);
        let start = offset as usize;
        Ok(self.data.slice(start..start + len))
    }

    fn file_size(&self) -> u64 {
        self.data.len() as u64
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }

    fn resident_slice(&self, offset: u64, len: usize) -> Option<&[u8]> {
        self.resident_probes.set(self.resident_probes.get() + 1);
        let start = offset as usize;
        self.data.get(start..start + len).filter(|_| self.resident)
    }
}

/// Write a bloom-filtered SST holding `alpha` and `omega`.
fn write_filtered_sst(path: &std::path::Path) {
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, false);
    // Lets tests rewrite blocks without fixing up their checksums.
    block_opts.set_checksum_type(rocksdb::ChecksumType::NoChecksum);
    opts.set_block_based_table_factory(&block_opts);
    let mut builder = brr_testutil::sst::SstBuilder::new(path, &opts).unwrap();
    builder.put(b"alpha", b"one").unwrap();
    builder.put(b"omega", b"last").unwrap();
    builder.finish().unwrap();
}

/// Open `path` as a store whose single reader is a [`ResidentCountingReader`].
async fn open_counting_store(
    path: &std::path::Path,
    verify_checksums: bool,
    bloom_filters_first: bool,
    resident: bool,
) -> StoreHandleInner<ResidentCountingReader> {
    let mut store = ReadOnlySstStore::open(
        &[path.to_path_buf()],
        false,
        verify_checksums,
        false,
        true,
        brr_sstfile::EntrySizeLimits::default(),
    )
    .await
    .unwrap();
    store.set_bloom_filters_first(bloom_filters_first);
    let reader = ResidentCountingReader {
        data: Bytes::from(std::fs::read(path).unwrap()),
        file_id: store.metas[0].file_id,
        resident,
        resident_probes: std::cell::Cell::new(0),
        reads: std::cell::Cell::new(0),
    };
    StoreHandleInner::new(Arc::new(store), vec![reader]).unwrap()
}

/// Default ordering searches the resident block before the bloom, so an
/// absent key that resolves to a block still pays the residency probe.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_default_ordering_probes_residency_for_absent_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.sst");
    write_filtered_sst(&path);
    let inner = open_counting_store(&path, true, false, true).await;

    assert_eq!(inner.get(b"middle").await.unwrap(), None);
    assert_eq!(inner.readers[0].resident_probes.get(), 1);
}

/// Bloom-first rejects an absent key before the residency probe, while a
/// present key still takes the resident path.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_bloom_first_skips_residency_probe_for_absent_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.sst");
    write_filtered_sst(&path);
    let inner = open_counting_store(&path, true, true, true).await;

    assert_eq!(inner.get(b"middle").await.unwrap(), None);
    assert_eq!(
        inner.readers[0].resident_probes.get(),
        0,
        "bloom-first must reject the absent key before probing residency"
    );

    assert_eq!(
        inner.get(b"alpha").await.unwrap().as_deref(),
        Some(b"one".as_slice())
    );
    assert_eq!(inner.readers[0].resident_probes.get(), 1);
}

/// Replace the full filter block of a [`write_filtered_sst`] file with `body`.
async fn replace_full_filter(path: &std::path::Path, body: &[u8]) {
    let reader = brr_sstfile::TokioBlockReader::open(path).await.unwrap();
    let sst = brr_sstfile::SstReader::open(reader).await.unwrap();
    let metaindex_handle = sst.footer().metaindex_handle;
    let metaindex = brr_sstfile::read_and_verify_block(
        sst.reader(),
        sst.footer(),
        metaindex_handle,
        None,
        true,
    )
    .await
    .unwrap();
    let handle = brr_sstfile::Block::new(metaindex.clone())
        .unwrap()
        .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture must have a full filter");
    // The handle is two varints. Two keys fill one 64-byte cache line, so with
    // the 5 bytes of metadata the size takes a single byte.
    let (size, offset) = handle.split_last().unwrap();
    assert_eq!(*size, 69);
    let offset = offset
        .iter()
        .rev()
        .fold(0, |acc, byte| (acc << 7) | usize::from(byte & 0x7f));
    let handle_at = metaindex
        .windows(handle.len())
        .position(|window| window == handle)
        .unwrap();

    let mut file = std::fs::read(path).unwrap();
    let size_at = metaindex_handle.offset as usize + handle_at + handle.len() - 1;
    file[size_at] = body.len() as u8;
    // The trailer: no compression, and a checksum that is not verified.
    let block = [body, &[0; 5]].concat();
    file[offset..offset + block.len()].copy_from_slice(&block);
    std::fs::write(path, file).unwrap();
}

/// An empty full filter is ignored. One with no filter bits hides every key,
/// except that the default ordering finds keys in a resident block first.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_lookups_behind_a_full_filter_without_filter_bits() {
    const EMPTY: &[u8] = &[];
    const METADATA_ONLY: &[u8] = &[0xFF, 0, 6, 0, 0];

    // (filter, bloom first, resident, key found, blocks read)
    for (body, bloom_filters_first, resident, found, reads) in [
        (EMPTY, false, false, true, 1),
        (EMPTY, true, false, true, 1),
        (EMPTY, false, true, true, 0),
        (EMPTY, true, true, true, 0),
        (METADATA_ONLY, false, false, false, 0),
        (METADATA_ONLY, true, false, false, 0),
        (METADATA_ONLY, false, true, true, 0),
        (METADATA_ONLY, true, true, false, 0),
    ] {
        let case = format!("{body:?} first={bloom_filters_first} resident={resident}");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f.sst");
        write_filtered_sst(&path);
        replace_full_filter(&path, body).await;
        let expected = |value: &'static [u8]| found.then(|| Bytes::from_static(value));

        let inner = open_counting_store(&path, true, bloom_filters_first, resident).await;
        assert_eq!(
            inner.get(b"alpha").await.unwrap(),
            expected(b"one"),
            "{case}"
        );
        assert_eq!(inner.readers[0].reads.get(), reads, "{case}");

        let inner = open_counting_store(&path, true, bloom_filters_first, resident).await;
        assert_eq!(
            inner.multi_get(&[b"alpha", b"omega"]).await.unwrap(),
            [expected(b"one"), expected(b"last")],
            "{case}"
        );
        assert_eq!(inner.readers[0].reads.get(), reads, "{case}");

        // An absent key costs a read only when the filter is ignored. The
        // fixture's original filter would reject it.
        let inner = open_counting_store(&path, true, bloom_filters_first, resident).await;
        assert_eq!(inner.get(b"middle").await.unwrap(), None, "{case}");
        assert_eq!(inner.readers[0].reads.get(), reads, "{case}");
    }
}

/// The checksum setting decides whether a data block with a bad checksum is an
/// error, on the resident and the read path.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_checksum_setting_applies_to_every_data_block_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.sst");
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_checksum_type(rocksdb::ChecksumType::CRC32c);
    // One entry per block.
    block_opts.set_block_size(1);
    opts.set_block_based_table_factory(&block_opts);
    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
    for key in [b"a", b"b", b"c"] {
        builder.put(key, b"value").unwrap();
    }
    builder.finish().unwrap();

    let reader = brr_sstfile::TokioBlockReader::open(&path).await.unwrap();
    let mut sst = brr_sstfile::SstReader::open(reader).await.unwrap();
    let blocks = sst.take_data_block_entries().unwrap();
    assert_eq!(blocks.len(), 3);
    // Open verifies the first and last data blocks, so corrupt the middle one.
    // Only the stored checksum changes, so the entry stays readable.
    let handle = blocks[1].1;
    let mut file = std::fs::read(&path).unwrap();
    file[(handle.offset + handle.size + 1) as usize] ^= 0xff;
    std::fs::write(&path, file).unwrap();

    let value = Bytes::from_static(b"value");
    for resident in [false, true] {
        let inner = open_counting_store(&path, true, false, resident).await;
        let get = inner.get(b"b").await.unwrap_err();
        let multi_get = inner.multi_get(&[b"b"]).await.unwrap_err();
        // A resident block with a bad checksum is an error, not a reason to
        // read. Scans never use resident blocks, so count before scanning.
        let reads = if resident { 0 } else { 2 };
        assert_eq!(inner.readers[0].reads.get(), reads);
        let scan = inner.scan(b"a", b"z", 10).await.unwrap_err();
        let positioned = inner.scan_positioned(EngineScanCursor::START, 10).await;
        for (op, err) in [
            ("get", get),
            ("multi_get", multi_get),
            ("scan", scan),
            ("scan_positioned", positioned.err().unwrap()),
        ] {
            assert!(
                matches!(err, brr_sstfile::Error::Checksum { .. }),
                "{op} resident={resident}: {err:?}"
            );
        }

        let inner = open_counting_store(&path, false, false, resident).await;
        assert_eq!(inner.get(b"b").await.unwrap(), Some(value.clone()));
        assert_eq!(
            inner.multi_get(&[b"a", b"b"]).await.unwrap(),
            [Some(value.clone()), Some(value.clone())]
        );
        let reads = if resident { 0 } else { 3 };
        assert_eq!(inner.readers[0].reads.get(), reads);
        let entries = [b"a", b"b", b"c"].map(|key| (key.to_vec(), value.clone()));
        assert_eq!(inner.scan(b"a", b"z", 10).await.unwrap(), entries);
        let positioned = inner.scan_positioned(EngineScanCursor::START, 10).await;
        assert_eq!(positioned.unwrap().keys, entries.map(|(key, _)| key));
    }
}

/// multi-GET takes the resident block when there is one, and the filter saves
/// the residency probe (bloom-first) or the read (default) for an absent key.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_multi_get_residency_probes_and_reads() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("f.sst");
    write_filtered_sst(&path);

    let absent: &[&[u8]] = &[b"middle"];
    let mixed: &[&[u8]] = &[b"alpha", b"middle", b"omega"];
    // (keys, bloom first, resident, residency probes, blocks read)
    for (keys, bloom_filters_first, resident, probes, reads) in [
        (absent, false, false, 1, 0),
        (absent, false, true, 1, 0),
        (absent, true, false, 0, 0),
        (absent, true, true, 0, 0),
        (mixed, false, false, 1, 1),
        (mixed, false, true, 1, 0),
        (mixed, true, false, 1, 1),
        (mixed, true, true, 1, 0),
    ] {
        let case = format!(
            "{} keys first={bloom_filters_first} resident={resident}",
            keys.len()
        );
        let inner = open_counting_store(&path, true, bloom_filters_first, resident).await;
        let expected: Vec<Option<Bytes>> = keys
            .iter()
            .map(|key| match *key {
                b"alpha" => Some(Bytes::from_static(b"one")),
                b"omega" => Some(Bytes::from_static(b"last")),
                _ => None,
            })
            .collect();
        assert_eq!(inner.multi_get(keys).await.unwrap(), expected, "{case}");
        assert_eq!(inner.readers[0].resident_probes.get(), probes, "{case}");
        assert_eq!(inner.readers[0].reads.get(), reads, "{case}");
    }
}

// --- Positioned scan over real blocks ---

/// Write `count` ordered keys in data blocks of about `block_size` bytes.
fn write_scan_sst(path: &std::path::Path, count: usize, block_size: usize) -> Vec<Vec<u8>> {
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_block_size(block_size);
    opts.set_block_based_table_factory(&block_opts);
    let mut builder = brr_testutil::sst::SstBuilder::new(path, &opts).unwrap();
    let keys: Vec<Vec<u8>> = (0..count)
        .map(|i| format!("key{i:06}").into_bytes())
        .collect();
    for key in &keys {
        builder.put(key, b"v").unwrap();
    }
    builder.finish().unwrap();
    keys
}

/// Pages of `limit` keys cover every key of a multi-block store once, in order.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_positioned_scan_pages_through_every_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan.sst");
    let keys = write_scan_sst(&path, 50, 64);
    let inner = open_counting_store(&path, true, false, false).await;
    let num_blocks = inner.store.index.num_blocks() as usize;
    assert!(
        num_blocks > 2 && num_blocks < keys.len(),
        "need several blocks of several entries, got {num_blocks}"
    );

    for limit in [1, 7, POSITIONED_SCAN_MAX_KEYS] {
        let mut cursor = EngineScanCursor::START;
        for (page, expected) in keys.chunks(limit).enumerate() {
            let result = inner.scan_positioned(cursor, limit).await.unwrap();
            assert_eq!(result.keys, expected, "limit {limit} page {page}");
            let last = (page + 1) * limit >= keys.len();
            assert_eq!(result.next.is_none(), last, "limit {limit} page {page}");
            cursor = result.next.unwrap_or(EngineScanCursor::START);
        }
    }
}

#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_positioned_scan_rejects_limit_above_maximum() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan.sst");
    write_scan_sst(&path, 3, 64);
    let inner = open_counting_store(&path, true, false, false).await;

    let result = inner
        .scan_positioned(EngineScanCursor::START, POSITIONED_SCAN_MAX_KEYS + 1)
        .await;
    match result.err() {
        Some(brr_sstfile::Error::Format(message)) => {
            assert_eq!(message, "SCAN COUNT exceeds maximum 10000");
        }
        other => panic!("expected a format error, got {other:?}"),
    }
    assert_eq!(inner.readers[0].reads.get(), 0);
}

/// A cursor sized for this many blocks has three bits left for the position, so
/// it can name only eight places in a block.
const COARSE_CURSOR_BLOCKS: u32 = u32::MAX;

/// When a cursor cannot name the next key, the scan returns extra keys until the
/// cursor moves. Returning at the limit would hand back the same cursor forever.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_positioned_scan_over_returns_until_a_coarse_cursor_advances() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scan.sst");
    // One block of 20 entries, so eight positions are three entries apart.
    let keys = write_scan_sst(&path, 20, 1 << 20);
    let inner = open_counting_store(&path, true, false, false).await;
    assert_eq!(inner.store.index.num_blocks(), 1);

    let mut cursor = EngineScanCursor::START;
    for (page, expected) in keys.chunks(3).enumerate() {
        let result = inner
            .scan_positioned_sized(cursor, 1, COARSE_CURSOR_BLOCKS)
            .await
            .unwrap();
        assert_eq!(result.keys, expected, "page {page}");
        assert_eq!(result.next.is_none(), page == 6, "page {page}");
        cursor = result.next.unwrap_or(EngineScanCursor::START);
    }
}

/// The scan fails when a cursor cannot move within the maximum number of keys.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_positioned_scan_bounds_the_search_for_an_advancing_cursor() {
    let dir = tempfile::tempdir().unwrap();
    for (positions_apart, fails) in [
        (POSITIONED_SCAN_MAX_KEYS, false),
        (POSITIONED_SCAN_MAX_KEYS + 1, true),
    ] {
        let path = dir.path().join(format!("{positions_apart}.sst"));
        let keys = write_scan_sst(&path, positions_apart * 8, 1 << 30);
        let inner = open_counting_store(&path, true, false, false).await;
        assert_eq!(inner.store.index.num_blocks(), 1);

        let result = inner
            .scan_positioned_sized(EngineScanCursor::START, 1, COARSE_CURSOR_BLOCKS)
            .await;
        match result {
            Ok(result) => {
                assert!(!fails, "{positions_apart} keys apart must fail");
                assert!(result.keys == keys[..positions_apart]);
                assert!(result.next.is_some());
            }
            Err(brr_sstfile::Error::Format(message)) => {
                assert!(fails, "{positions_apart} keys apart: {message}");
                assert!(
                    message.starts_with("SCAN internal forward-progress limit exceeded"),
                    "{message}"
                );
            }
            Err(err) => panic!("expected a format error, got {err:?}"),
        }
    }
}
