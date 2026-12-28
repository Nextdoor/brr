use std::future::Future;
use std::path::Path;

use brr_sstfile::TokioBlockReader;
use brr_testutil::sst::SstBuilder;
use rocksdb::Options;
use tempfile::tempdir;

use super::*;

fn bh(offset: u64) -> BlockHandle {
    BlockHandle { offset, size: 4096 }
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

async fn open_sst(path: &Path) -> Arc<SstReader<TokioBlockReader>> {
    let reader = TokioBlockReader::open(path).await.unwrap();
    Arc::new(SstReader::open(reader).await.unwrap())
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
    assert_eq!(blocks.len(), 4);
}

#[test]
fn test_resolve_range_partial() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // Range [e, j) should include blocks with separators f, i, and
                                  // potentially m (since the block with separator i may contain keys up
                                  // to just before m).
    let blocks = idx.resolve_range(b"e", b"j");
    // partition_point(< "e") = 1 (sep "f"), partition_point(< "j") = 2 (sep "i")
    // so range is [1..=2] = 2 blocks (f, i). But let's verify:
    assert!(blocks.len() >= 2);
    // All returned blocks should have valid handles.
    for b in &blocks {
        assert_eq!(b.handle.size, 4096);
    }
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

#[test]
fn test_resolve_range_start_equals_end() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // Empty range [f, f) — no keys can be in a zero-width range,
                                  // but the block whose separator is "f" may contain keys < "f",
                                  // so the function may return that block. The important thing is
                                  // it doesn't panic and returns at most 1 block.
    let blocks = idx.resolve_range(b"f", b"f");
    assert!(blocks.len() <= 1);
}

#[test]
fn test_resolve_range_exact_separator_boundaries() {
    let idx = four_block_index(); // separators: c, f, i, m
                                  // Range [c, m) — start and end are exact separators.
    let blocks = idx.resolve_range(b"c", b"m");
    // Should include blocks c, f, i, and m (m's block may contain keys < m).
    assert!(blocks.len() >= 3);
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
    let blocks = idx.resolve_range(b"\x00\x01", b"\x00\x03");
    assert!(blocks.len() >= 2);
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
fn test_heap_size_scales_with_entries() {
    let empty = SharedIndex::from_entries(&[]);
    assert_eq!(empty.heap_size(), 0);

    let keys: Vec<Vec<u8>> = (0..64).map(|i| vec![i as u8; 16]).collect();
    let entries: Vec<(&[u8], u16, BlockHandle)> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (key.as_slice(), 0, bh(i as u64 * 100)))
        .collect();
    let large = SharedIndex::from_entries(&entries);
    assert!(large.heap_size() > 0);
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
fn test_build_rejects_real_ssts_with_multiple_arc_owners() {
    run_on_tokio(async {
        let dir = tempdir().unwrap();
        let path = dir.path().join("owned-twice.sst");
        write_sst(&path, &[(b"a", b"1"), (b"b", b"2")]);

        let reader = open_sst(&path).await;
        let _extra_owner = Arc::clone(&reader);
        let mut readers = vec![reader];

        let err = match SharedIndex::build(&mut readers) {
            Ok(_) => panic!("index build should reject multi-owned readers"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("reader Arc has multiple owners during index build"),
            "unexpected error: {err}"
        );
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
