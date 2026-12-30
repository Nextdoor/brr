use std::future::Future;
use std::path::Path;

use brr_testutil::sst::SstBuilder;
use bytes::Bytes;
use rocksdb::Options;
use tempfile::tempdir;

use super::*;

fn bh(offset: u64) -> BlockHandle {
    BlockHandle { offset, size: 4096 }
}

/// The reader and block offset of each resolved block.
fn locations(blocks: &[ResolvedBlock]) -> Vec<(usize, u64)> {
    blocks
        .iter()
        .map(|block| (block.reader_idx, block.handle.offset))
        .collect()
}

fn run_on_tokio<F>(future: F) -> F::Output
where
    F: Future,
{
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

fn write_sst(path: &Path, entries: &[(&[u8], &[u8])]) {
    let opts = Options::default();
    let mut builder = SstBuilder::new(path, &opts).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
}

/// `BlockReader` over a whole SST in memory, cheap enough to open thousands.
struct MemoryReader(Bytes);

impl BlockReader for MemoryReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> std::io::Result<Bytes> {
        let start = usize::try_from(offset).ok();
        let end = start.and_then(|start| start.checked_add(len));
        match (start, end) {
            (Some(start), Some(end)) if end <= self.0.len() => Ok(self.0.slice(start..end)),
            _ => Err(std::io::ErrorKind::UnexpectedEof.into()),
        }
    }

    fn file_size(&self) -> u64 {
        self.0.len() as u64
    }

    fn file_id(&self) -> u64 {
        0
    }
}

async fn open_sst(path: &Path) -> SstReader<MemoryReader> {
    let file = Bytes::from(std::fs::read(path).unwrap());
    SstReader::open(MemoryReader(file)).await.unwrap()
}

/// Index with separators ["c", "f", "i"] each in reader 0.
fn three_block_index() -> SharedIndex {
    SharedIndex::from_entries(&[(b"c", 0, bh(0)), (b"f", 0, bh(100)), (b"i", 0, bh(200))])
}

/// Index with separators ["c", "f", "i", "m"] across readers 0 and 1.
fn four_block_index() -> SharedIndex {
    SharedIndex::from_entries(&[
        (b"c", 0, bh(0)),
        (b"f", 0, bh(100)),
        (b"i", 1, bh(0)),
        (b"m", 1, bh(100)),
    ])
}

// --- resolve() ---

#[test]
fn test_resolve_empty_index() {
    let idx = SharedIndex::from_entries(&[]);
    assert!(idx.resolve(b"anything").is_none());
}

#[test]
fn test_resolve_key_before_all_separators() {
    let idx = three_block_index();
    let r = idx.resolve(b"a").unwrap();
    assert_eq!(r.handle, bh(0));
}

#[test]
fn test_resolve_exact_separator() {
    let idx = three_block_index();
    let r = idx.resolve(b"f").unwrap();
    assert_eq!(r.handle, bh(100));
}

#[test]
fn test_resolve_key_between_separators() {
    let idx = three_block_index();
    let r = idx.resolve(b"d").unwrap();
    // "d" >= "c" but < "f", so partition_point finds index 1 (separator "f").
    assert_eq!(r.handle, bh(100));
}

#[test]
fn test_resolve_key_after_all_separators() {
    let idx = three_block_index();
    assert!(idx.resolve(b"z").is_none());
}

// --- resolve_range() ---

#[test]
fn test_resolve_range_empty_index() {
    let idx = SharedIndex::from_entries(&[]);
    assert!(idx.resolve_range(b"a", b"z").is_empty());
}

#[test]
fn test_resolve_range_covers_all() {
    let idx = four_block_index();
    let blocks = idx.resolve_range(b"a", b"z");
    assert_eq!(locations(&blocks), [(0, 0), (0, 100), (1, 0), (1, 100)]);
}

#[test]
fn test_resolve_range_partial() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // "j" sorts after separator "i", so only the block of "m" can hold keys
                                  // just before it.
    let blocks = idx.resolve_range(b"e", b"j");
    assert_eq!(locations(&blocks), [(0, 100), (1, 0), (1, 100)]);
}

#[test]
fn test_resolve_range_outside() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // Range entirely beyond all separators.
    let blocks = idx.resolve_range(b"n", b"z");
    assert!(blocks.is_empty());
}

#[test]
fn test_resolve_range_single_block() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // Narrow range within one block boundary.
    let blocks = idx.resolve_range(b"a", b"b");
    assert_eq!(blocks.len(), 1);
    assert_eq!(blocks[0].handle, bh(0));
}

// --- resolve_multi() ---

#[test]
fn test_resolve_multi_dedup_same_block() {
    let idx = three_block_index(); // separators: c, f, i
                                   // All three keys resolve to the first block (separator "c").
    let keys: Vec<&[u8]> = vec![b"a", b"b", b"c"];
    let groups = idx.resolve_multi(&keys);
    assert_eq!(groups.len(), 1);
    let (_, _, key_entries) = groups.values().next().unwrap();
    assert_eq!(key_entries.len(), 3);
}

#[test]
fn test_resolve_multi_different_blocks() {
    let idx = three_block_index(); // separators: c, f, i
                                   // "a" -> block "c", "d" -> block "f", "g" -> block "i"
    let keys: Vec<&[u8]> = vec![b"a", b"d", b"g"];
    let groups = idx.resolve_multi(&keys);
    assert_eq!(groups.len(), 3);
}

#[test]
fn test_resolve_multi_beyond_range_keys_skipped() {
    let idx = three_block_index(); // separators: c, f, i
                                   // "a" resolves, "z" is beyond all separators and should be skipped.
    let keys: Vec<&[u8]> = vec![b"a", b"z"];
    let groups = idx.resolve_multi(&keys);
    assert_eq!(groups.len(), 1);
    let (_, _, key_entries) = groups.values().next().unwrap();
    assert_eq!(key_entries.len(), 1);
    assert_eq!(key_entries[0].1, b"a");
}

/// An empty range still returns the block its bound falls in. The block search
/// then finds no key in the range.
#[test]
fn test_resolve_range_start_equals_end() {
    let idx = four_block_index(); // separators: c, f, i, m
    let blocks = idx.resolve_range(b"f", b"f");
    assert_eq!(locations(&blocks), [(0, 100)]);
}

#[test]
fn test_resolve_range_inverted_bounds() {
    let idx = four_block_index(); // separators: c, f, i, m
    assert!(idx.resolve_range(b"j", b"b").is_empty());
}

#[test]
fn test_resolve_range_exact_separator_boundaries() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // The block of separator "m" can hold keys before "m".
    let blocks = idx.resolve_range(b"c", b"m");
    assert_eq!(locations(&blocks), [(0, 0), (0, 100), (1, 0), (1, 100)]);
    let blocks = idx.resolve_range(b"c", b"i");
    assert_eq!(locations(&blocks), [(0, 0), (0, 100), (1, 0)]);
}

#[test]
fn test_resolve_range_single_entry_index() {
    let idx = SharedIndex::from_entries(&[(b"k", 0, bh(0))]);
    // Range covers the only entry.
    let blocks = idx.resolve_range(b"a", b"z");
    assert_eq!(blocks.len(), 1);
    // Range before the only entry.
    let blocks = idx.resolve_range(b"l", b"z");
    assert!(blocks.is_empty());
}

#[test]
fn test_resolve_range_binary_keys_with_null_bytes() {
    let idx = SharedIndex::from_entries(&[
        (b"\x00\x01", 0, bh(0)),
        (b"\x00\x02", 0, bh(100)),
        (b"\x01\x00", 0, bh(200)),
    ]);
    let blocks = idx.resolve_range(b"\x00\x01", b"\x00\x02");
    assert_eq!(locations(&blocks), [(0, 0), (0, 100)]);
    let blocks = idx.resolve_range(b"\x00\x01", b"\x00\x03");
    assert_eq!(locations(&blocks), [(0, 0), (0, 100), (0, 200)]);
}

// --- resolve_multi() additional ---

#[test]
fn test_resolve_multi_empty_keys() {
    let idx = three_block_index();
    let keys: Vec<&[u8]> = vec![];
    let groups = idx.resolve_multi(&keys);
    assert!(groups.is_empty());
}

#[test]
fn test_resolve_multi_all_beyond_range() {
    let idx = three_block_index(); // separators: c, f, i
    let keys: Vec<&[u8]> = vec![b"x", b"y", b"z"];
    let groups = idx.resolve_multi(&keys);
    assert!(groups.is_empty());
}

#[test]
fn test_resolve_multi_duplicate_keys() {
    let idx = three_block_index(); // separators: c, f, i
                                   // Same key repeated — should all land in one group.
    let keys: Vec<&[u8]> = vec![b"a", b"a", b"a"];
    let groups = idx.resolve_multi(&keys);
    assert_eq!(groups.len(), 1);
    let (_, _, key_entries) = groups.values().next().unwrap();
    assert_eq!(key_entries.len(), 3);
}

#[test]
fn test_resolve_multi_preserves_key_indices() {
    let idx = three_block_index(); // separators: c, f, i
    let keys: Vec<&[u8]> = vec![b"d", b"a", b"g"];
    let groups = idx.resolve_multi(&keys);
    // Collect all (key_idx, key) pairs across groups.
    let mut all_entries: Vec<(usize, &[u8])> = groups
        .values()
        .flat_map(|(_, _, entries)| entries.iter().copied())
        .collect();
    all_entries.sort_by_key(|(idx, _)| *idx);
    assert_eq!(all_entries.len(), 3);
    assert_eq!(all_entries[0], (0, &b"d"[..]));
    assert_eq!(all_entries[1], (1, &b"a"[..]));
    assert_eq!(all_entries[2], (2, &b"g"[..]));
}

// --- heap_size() ---

#[test]
fn test_heap_size_of_empty_index_is_zero() {
    assert_eq!(SharedIndex::from_entries(&[]).heap_size(), 0);
}

/// `heap_size` counts every buffer, and `build` leaves no spare capacity in
/// them: growing them entry by entry would keep up to twice the memory. The
/// files differ in size because doubling fits two equal files exactly.
#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_heap_size_is_exact() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let mut readers = Vec::new();
        for (file, entries) in [("p-a", 100), ("p-b", 50)] {
            let mut opts = Options::default();
            let mut block_opts = rocksdb::BlockBasedOptions::default();
            // One entry per block.
            block_opts.set_block_size(1);
            opts.set_block_based_table_factory(&block_opts);
            let path = dir.path().join(file);
            let mut builder = SstBuilder::new(&path, &opts).unwrap();
            for i in 0..entries {
                builder
                    .put(format!("{file}{i:03}").as_bytes(), b"v")
                    .unwrap();
            }
            builder.finish().unwrap();
            readers.push(open_sst(&path).await);
        }
        let index = SharedIndex::build(&mut readers).unwrap();

        let blocks = 150;
        assert_eq!(index.num_blocks(), blocks as u32);
        let key_bytes: usize = index
            .flat_entries
            .iter()
            .map(|entry| usize::from(entry.key_len))
            .sum();
        // Every 64th entry is sampled, and slot 0 of each tree is a dummy.
        let tree_slots = 3 + 1;
        let common_prefix = "p-".len();
        // A 24-byte entry and an 8-byte key prefix per block.
        let expected = blocks * (24 + 8) + key_bytes + tree_slots * (8 + 4) + common_prefix;
        assert_eq!(index.heap_size(), expected);
    });
}

/// Opening a file walks its first and last index partitions. Damage in another
/// one must fail the build, or the blocks it lists would be missing.
#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_rejects_damaged_middle_index_partition() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("partitioned.sst");
        let mut opts = Options::default();
        let mut block_opts = rocksdb::BlockBasedOptions::default();
        block_opts.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
        // Small blocks, for several partitions.
        block_opts.set_block_size(1);
        block_opts.set_metadata_block_size(64);
        block_opts.set_checksum_type(rocksdb::ChecksumType::NoChecksum);
        opts.set_block_based_table_factory(&block_opts);
        opts.set_compression_type(rocksdb::DBCompressionType::None);
        let mut builder = SstBuilder::new(&path, &opts).unwrap();
        for i in 0..100 {
            builder.put(format!("k{i:03}").as_bytes(), b"v").unwrap();
        }
        builder.finish().unwrap();

        let mut readers = [open_sst(&path).await];
        let index_handle = readers[0].footer().index_handle;
        assert_eq!(
            SharedIndex::build(&mut readers).unwrap().num_blocks(),
            100,
            "the undamaged file must build"
        );

        let mut file = std::fs::read(&path).unwrap();
        let start = index_handle.offset as usize;
        let top_index = Bytes::copy_from_slice(&file[start..start + index_handle.size as usize]);
        let partitions = brr_sstfile::Block::new_index(top_index, true)
            .unwrap()
            .all_block_handles()
            .unwrap();
        assert!(partitions.len() > 2);
        // The first key of a block cannot share bytes with a previous one.
        let shared_len = &mut file[partitions[1].offset as usize];
        assert_eq!(*shared_len, 0);
        *shared_len = 32;
        std::fs::write(&path, file).unwrap();

        let err = SharedIndex::build(&mut [open_sst(&path).await])
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("shared prefix"),
            "unexpected error: {err}"
        );
    });
}

/// The index stores a reader number in 16 bits. The readers are copies of one
/// file, so a count that is allowed fails on the overlap instead.
#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_limits_the_number_of_files() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("copy.sst");
        write_sst(&path, &[(b"a", b"1")]);
        let file = Bytes::from(std::fs::read(&path).unwrap());

        let mut readers = Vec::new();
        for _ in 0..u16::MAX {
            readers.push(SstReader::open(MemoryReader(file.clone())).await.unwrap());
        }
        let err = SharedIndex::build(&mut readers).err().unwrap();
        assert!(
            err.to_string().contains("overlapping SST files"),
            "unexpected error: {err}"
        );

        readers.push(SstReader::open(MemoryReader(file)).await.unwrap());
        let err = SharedIndex::build(&mut readers).err().unwrap();
        assert!(
            err.to_string()
                .contains("too many SST files in one snapshot: 65536 (max 65535)"),
            "unexpected error: {err}"
        );
    });
}

/// Entries hold 32-bit key offsets and 16-bit key lengths. A value that does
/// not fit must fail, because a truncated one would point at another key.
#[test]
fn test_flat_index_entry_field_limits() {
    let max_offset = u32::MAX as usize;
    let max_len = usize::from(u16::MAX);

    let entry = FlatIndexEntry::new(max_offset, max_len, 7, bh(100)).unwrap();
    assert_eq!(entry.key_offset, u32::MAX);
    assert_eq!(entry.key_len, u16::MAX);
    assert_eq!(entry.reader_idx, 7);
    assert_eq!(entry.handle, bh(100));

    for (offset, len, message) in [
        (
            max_offset + 1,
            0,
            "flat index key_data exceeds 4GB (4294967296 bytes)",
        ),
        (
            0,
            max_len + 1,
            "separator key too long: 65536 bytes (max 65535)",
        ),
    ] {
        match FlatIndexEntry::new(offset, len, 0, bh(0)).err() {
            Some(Error::Format(actual)) => assert_eq!(actual, message),
            other => panic!("expected a format error, got {other:?}"),
        }
    }
}

#[test]
fn test_resolve_at_returns_each_block_and_none_past_the_end() {
    let idx = four_block_index();
    assert_eq!(idx.num_blocks(), 4);
    let blocks: Vec<ResolvedBlock> = (0..4).map(|i| idx.resolve_at(i).unwrap()).collect();
    assert_eq!(locations(&blocks), [(0, 0), (0, 100), (1, 0), (1, 100)]);
    assert!(idx.resolve_at(4).is_none());
    assert!(idx.resolve_at(u32::MAX).is_none());
}

#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_sorts_real_ssts_by_max_key_before_flattening() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let late_path = dir.path().join("late.sst");
        let early_path = dir.path().join("early.sst");

        write_sst(&late_path, &[(b"x", b"1"), (b"z", b"2")]);
        write_sst(&early_path, &[(b"a", b"1"), (b"c", b"2")]);

        let mut readers = vec![open_sst(&late_path).await, open_sst(&early_path).await];
        let index = SharedIndex::build(&mut readers).unwrap();

        let (_, first_max) = readers[0].key_range();
        let (_, second_max) = readers[1].key_range();
        assert!(
            first_max < second_max,
            "readers should be sorted by max key"
        );

        let early = index.resolve(b"a").unwrap();
        let late = index.resolve(b"x").unwrap();
        assert_eq!(early.reader_idx, 0);
        assert_eq!(late.reader_idx, 1);
    });
}

#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_rejects_real_overlapping_ssts() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let left_path = dir.path().join("left.sst");
        let right_path = dir.path().join("right.sst");

        write_sst(&left_path, &[(b"a", b"1"), (b"m", b"2")]);
        write_sst(&right_path, &[(b"m", b"3"), (b"z", b"4")]);

        let mut readers = vec![open_sst(&left_path).await, open_sst(&right_path).await];
        let err = match SharedIndex::build(&mut readers) {
            Ok(_) => panic!("index build should reject overlapping readers"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("overlapping SST files in snapshot"),
            "unexpected error: {err}"
        );
    });
}

#[test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
fn test_build_rejects_separator_key_longer_than_u16_max() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("long-separator.sst");
        let long_key = vec![b'k'; u16::MAX as usize + 1];

        write_sst(&path, &[(&long_key, b"1")]);

        let mut readers = vec![open_sst(&path).await];
        let err = match SharedIndex::build(&mut readers) {
            Ok(_) => panic!("index build should reject separator keys longer than u16::MAX"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("separator key too long"),
            "unexpected error: {err}"
        );
    });
}

// --- prefix-accelerated lower_bound: keys sharing an 8-byte prefix ---

/// Separator keys sharing a long prefix, resolved through the public API.
/// With LCP stripping the shared "prefix01-" bytes become the common
/// prefix, so these probes exercise the prologue classification (bare
/// prefix, diverging keys) and tie-free stripped comparison — the case
/// where a stripping or classification bug would silently misroute
/// lookups.
#[test]
fn test_resolve_with_shared_long_prefix_ties() {
    let idx = SharedIndex::from_entries(&[
        (b"prefix01-c", 0, bh(0)),
        (b"prefix01-f", 0, bh(100)),
        (b"prefix01-i", 0, bh(200)),
    ]);

    // Each key routes to the first block whose separator is >= it.
    assert_eq!(idx.resolve(b"prefix01-a").unwrap().handle, bh(0));
    assert_eq!(idx.resolve(b"prefix01-c").unwrap().handle, bh(0));
    assert_eq!(idx.resolve(b"prefix01-d").unwrap().handle, bh(100));
    assert_eq!(idx.resolve(b"prefix01-g").unwrap().handle, bh(200));
    assert!(idx.resolve(b"prefix01-j").is_none());
    // A bare prefix (exactly 8 bytes, ties with every entry's prefix) sorts
    // before all of them.
    assert_eq!(idx.resolve(b"prefix01").unwrap().handle, bh(0));
    // Keys diverging inside the prefix region resolve without ties.
    assert_eq!(idx.resolve(b"prefix00-z").unwrap().handle, bh(0));
    assert!(idx.resolve(b"prefix02").is_none());

    // Range and multi resolves share lower_bound — exercise the tie path.
    let blocks = idx.resolve_range(b"prefix01-d", b"prefix01-h");
    assert_eq!(blocks.len(), 2);
    assert_eq!(blocks[0].handle, bh(100));

    let keys: Vec<&[u8]> = vec![b"prefix01-a", b"prefix01-g"];
    let groups = idx.resolve_multi(&keys);
    assert_eq!(groups.len(), 2);
}

/// Tails of nine bytes that share their first eight tie on the prefix, and only
/// the stored keys can order them.
#[test]
fn test_resolve_compares_stored_keys_for_nine_byte_tails() {
    let idx = SharedIndex::from_entries(&[
        (b"a", 0, bh(0)),
        (b"bXXXXXXX1", 0, bh(100)),
        (b"bXXXXXXX3", 0, bh(200)),
    ]);
    for (key, block) in [
        (b"bXXXXXXX0", 100),
        (b"bXXXXXXX1", 100),
        (b"bXXXXXXX2", 200),
        (b"bXXXXXXX3", 200),
    ] {
        assert_eq!(idx.resolve(key).unwrap().handle, bh(block), "{key:?}");
    }
    assert!(idx.resolve(b"bXXXXXXX4").is_none());
}

/// Two-level lower_bound must agree with the naive partition_point
/// reference on indexes spanning many sample windows. The small-index
/// tests fit in a single sample window, so they cannot catch a
/// window-derivation bug. (The shared "prefix__0" bytes are the LCP and
/// get stripped, so the stored u64s here are distinct digit suffixes;
/// tie runs crossing window boundaries are pinned separately below.)
#[test]
fn test_lower_bound_matches_reference_across_sample_windows() {
    let handle = bh(0);
    // ~600 entries = ~10 sample windows.
    let keys: Vec<Vec<u8>> = (0..600)
        .map(|i| format!("prefix__{:05}", i * 3).into_bytes())
        .collect();
    let entries: Vec<(&[u8], u16, BlockHandle)> =
        keys.iter().map(|k| (k.as_slice(), 0u16, handle)).collect();
    let index = SharedIndex::from_entries(&entries);

    let reference = |key: &[u8]| keys.partition_point(|k| k.as_slice() < key);
    // Probe every stored key, its neighbors, and the extremes.
    let mut probes: Vec<Vec<u8>> = vec![b"".to_vec(), b"zzzz".to_vec()];
    for i in 0..600 * 3 + 2 {
        probes.push(format!("prefix__{:05}", i).into_bytes());
    }
    for p in &probes {
        assert_eq!(index.lower_bound(p), reference(p), "key {:?}", p);
    }
}

/// Same reference sweep with distinct 8-byte prefixes, so the top-level
/// search resolves through the `Less`/`Greater` prefix branches and lands
/// `tlo` at interior samples — the tie-break test above pins every level-1
/// probe to the `Equal` branch and its extremes pin `tlo` to 0 or top-len.
#[test]
fn test_lower_bound_matches_reference_with_distinct_prefixes() {
    let handle = bh(0);
    // 13-digit keys diverge within the first 8 bytes, so no prefix ties.
    let keys: Vec<Vec<u8>> = (0..600)
        .map(|i| format!("{:013}", i * 3).into_bytes())
        .collect();
    let entries: Vec<(&[u8], u16, BlockHandle)> =
        keys.iter().map(|k| (k.as_slice(), 0u16, handle)).collect();
    let index = SharedIndex::from_entries(&entries);

    let reference = |key: &[u8]| keys.partition_point(|k| k.as_slice() < key);
    let mut probes: Vec<Vec<u8>> = vec![b"".to_vec(), b"9".to_vec()];
    for i in 0..600 * 3 + 2 {
        probes.push(format!("{:013}", i).into_bytes());
    }
    for p in &probes {
        assert_eq!(index.lower_bound(p), reference(p), "key {:?}", p);
    }
}

/// LCP-stripped prefixes: keys share the namespace prefix "bench:0" (the
/// index-wide LCP), so the stripped u64s carry only discriminating bytes.
/// Probes cover every prologue classification: keys diverging from the
/// common prefix in both directions (inside its span and at byte 0), keys
/// shorter than it (including the empty key), a key equal to it exactly,
/// and the full in-namespace reference sweep across many sample windows.
#[test]
fn test_lower_bound_matches_reference_with_shared_namespace_prefix() {
    let handle = bh(0);
    let keys: Vec<Vec<u8>> = (0..600)
        .map(|i| format!("bench:{:05}", i * 3).into_bytes())
        .collect();
    let entries: Vec<(&[u8], u16, BlockHandle)> =
        keys.iter().map(|k| (k.as_slice(), 0u16, handle)).collect();
    let index = SharedIndex::from_entries(&entries);

    let reference = |key: &[u8]| keys.partition_point(|k| k.as_slice() < key);
    let mut probes: Vec<Vec<u8>> = vec![
        b"".to_vec(),         // shorter than the common prefix
        b"bench".to_vec(),    // proper prefix of the common prefix
        b"bench:".to_vec(),   // proper prefix (LCP is "bench:0")
        b"bench:0".to_vec(),  // equal to the common prefix exactly
        b"alpha".to_vec(),    // diverges below at byte 0
        b"bench:/x".to_vec(), // diverges below inside the prefix span
        b"bench:1".to_vec(),  // diverges above inside the prefix span
        b"zzz".to_vec(),      // diverges above at byte 0
    ];
    for i in 0..600 * 3 + 2 {
        probes.push(format!("bench:{:05}", i).into_bytes());
    }
    for p in &probes {
        assert_eq!(index.lower_bound(p), reference(p), "key {:?}", p);
    }
}

/// Prefix ties that survive LCP stripping: one outlier entry breaks the
/// common prefix at byte 0 (LCP = 0), while the rest share 9 leading
/// bytes — so their stored u64s (first 8 bytes, unstripped) are all
/// identical and every probe among them takes the full-key tie-break
/// path, in runs crossing many sample windows on both search levels.
#[test]
fn test_lower_bound_matches_reference_with_post_strip_tie_runs() {
    let handle = bh(0);
    let mut keys: Vec<Vec<u8>> = vec![b"a".to_vec()];
    for i in 0..600 {
        keys.push(format!("bXXXXXXXX{:05}", i * 3).into_bytes());
    }
    let entries: Vec<(&[u8], u16, BlockHandle)> =
        keys.iter().map(|k| (k.as_slice(), 0u16, handle)).collect();
    let index = SharedIndex::from_entries(&entries);

    let reference = |key: &[u8]| keys.partition_point(|k| k.as_slice() < key);
    let mut probes: Vec<Vec<u8>> = vec![
        b"".to_vec(),
        b"a".to_vec(),
        b"a0".to_vec(),
        b"b".to_vec(),
        b"bXXXXXXXX".to_vec(),
        b"c".to_vec(),
    ];
    for i in 0..600 * 3 + 2 {
        probes.push(format!("bXXXXXXXX{:05}", i).into_bytes());
    }
    for p in &probes {
        assert_eq!(index.lower_bound(p), reference(p), "key {:?}", p);
    }
}

/// A large index (~20k entries → ~313 top samples) drives the Eytzinger
/// walk ≥9 tree levels deep, exercising rank recovery over long
/// left/right turn histories and the prefetch-guard arithmetic well past
/// the depths the ~10-sample tests reach. Every stored key, both
/// neighbors of every key, and both extremes must agree with the naive
/// partition_point reference. Under Miri the index keeps its full depth but
/// only every 97th probe runs (~600 instead of ~60k). Adjacent top samples
/// are ~64 keys (~192 probe values) apart, so every gap between samples is
/// still probed.
#[test]
fn test_lower_bound_matches_reference_on_large_index() {
    let handle = bh(0);
    let keys: Vec<Vec<u8>> = (0..20_000)
        .map(|i| format!("{:09}", i * 3).into_bytes())
        .collect();
    let entries: Vec<(&[u8], u16, BlockHandle)> =
        keys.iter().map(|k| (k.as_slice(), 0u16, handle)).collect();
    let index = SharedIndex::from_entries(&entries);

    let reference = |key: &[u8]| keys.partition_point(|k| k.as_slice() < key);
    let mut probes: Vec<Vec<u8>> = vec![b"".to_vec(), b"9".to_vec()];
    let stride = if cfg!(miri) { 97 } else { 1 };
    for i in (0..20_000 * 3 + 2).step_by(stride) {
        probes.push(format!("{:09}", i).into_bytes());
    }
    for p in &probes {
        assert_eq!(index.lower_bound(p), reference(p), "key {:?}", p);
    }
}

/// Trailing-NUL keys are the adversarial case for the short-tail tie rule:
/// after stripping the LCP "k", the tails "", "\0", "\0\0" all share the
/// same zero-padded u64 and only their lengths order them. An off-by-one
/// in the length comparison would misroute every probe here.
#[test]
fn test_lower_bound_trailing_nul_keys_order_by_length() {
    let idx = SharedIndex::from_entries(&[
        (b"k", 0, bh(0)),
        (b"k\0", 0, bh(100)),
        (b"k\0\0", 0, bh(200)),
    ]);
    assert_eq!(idx.lower_bound(b"j"), 0);
    assert_eq!(idx.lower_bound(b"k"), 0);
    assert_eq!(idx.lower_bound(b"k\0"), 1);
    assert_eq!(idx.lower_bound(b"k\0\0"), 2);
    assert_eq!(idx.lower_bound(b"k\0\0\0"), 3);
    assert_eq!(idx.lower_bound(b"k\x01"), 3);
    assert_eq!(idx.lower_bound(b"l"), 3);
}

/// A single-entry index has an LCP equal to its whole key, so the stored
/// stripped prefix is empty — the degenerate extreme of prefix stripping.
#[test]
fn test_lower_bound_single_entry_full_lcp() {
    let idx = SharedIndex::from_entries(&[(b"only-key", 0, bh(0))]);
    assert_eq!(idx.lower_bound(b""), 0);
    assert_eq!(idx.lower_bound(b"only"), 0); // proper prefix of the entry
    assert_eq!(idx.lower_bound(b"only-key"), 0); // equal to the entry
    assert_eq!(idx.lower_bound(b"only-key0"), 1); // extends past the entry
    assert_eq!(idx.lower_bound(b"a"), 0);
    assert_eq!(idx.lower_bound(b"z"), 1);
}
