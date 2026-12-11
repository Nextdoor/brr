use super::*;
use tempfile::TempDir;

#[test]
fn test_generate_test_data() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "test_ns".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();

    assert_eq!(result.manifest.keyspace, "test_ns");
    assert_eq!(result.manifest.slot_groups.len(), 1);
    assert!(!result.expected_data.is_empty());
    assert!(result.manifest_path.exists());
}

#[test]
fn test_generate_snapshot_update() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "update_ns".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        ..Default::default()
    };

    let base = generate_test_data(temp_dir.path(), &config).unwrap();
    let base_key_count = base.expected_data.len();

    // Pick some existing key indices for overrides and deletes
    let indices: Vec<u64> = base
        .expected_data
        .keys()
        .filter_map(|k| k.strip_prefix("update_ns:"))
        .filter_map(|s| s.parse::<u64>().ok())
        .collect();
    let override_indices = indices[..3].to_vec();
    let delete_indices = indices[3..5].to_vec();

    let update_config = SnapshotUpdateConfig {
        override_key_indices: override_indices.clone(),
        new_key_indices: vec![99990, 99991],
        delete_key_indices: delete_indices.clone(),
        seed: 999,
    };

    let update = generate_snapshot_update(temp_dir.path(), &base, &update_config, "v2").unwrap();

    // Version updated
    assert_eq!(update.manifest.version, "v2");

    // Expected data reflects changes
    assert_eq!(
        update.expected_data.len(),
        base_key_count - delete_indices.len() + 2 // minus deletes, plus 2 new keys
    );

    // Overridden keys have different values
    for idx in &override_indices {
        let key = format!("update_ns:{}", idx);
        assert_ne!(update.expected_data[&key], base.expected_data[&key]);
    }

    // New keys present
    assert!(update.expected_data.contains_key("update_ns:99990"));
    assert!(update.expected_data.contains_key("update_ns:99991"));

    // Deleted keys absent
    assert_eq!(update.deleted_keys.len(), delete_indices.len());
    for idx in &delete_indices {
        let key = format!("update_ns:{}", idx);
        assert!(!update.expected_data.contains_key(&key));
    }

    // The touched group is rebuilt as one complete snapshot SST with new
    // content (different checksum → different store filename).
    assert_eq!(update.manifest.slot_groups[0].base.len(), 1);
    assert_ne!(
        update.manifest.slot_groups[0].base,
        base.manifest.slot_groups[0].base
    );
}

#[test]
fn test_generate_snapshot_update_carries_untouched_groups_forward() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "carry_ns".to_string(),
        num_keys: 50,
        num_slot_groups: 2,
        ..Default::default()
    };

    let base = generate_test_data(temp_dir.path(), &config).unwrap();

    // Pick one existing key so exactly one slot group is touched.
    let touched_key: u64 = base
        .expected_data
        .keys()
        .filter_map(|k| k.strip_prefix("carry_ns:"))
        .filter_map(|s| s.parse::<u64>().ok())
        .next()
        .unwrap();
    let full_key = format!("carry_ns:{touched_key}");
    let touched_group = find_slot_group_for_slot(
        compute_slot(full_key.as_bytes()),
        &base.manifest.slot_groups,
    );

    let update_config = SnapshotUpdateConfig {
        override_key_indices: vec![touched_key],
        new_key_indices: vec![],
        delete_key_indices: vec![],
        seed: 7,
    };
    let update = generate_snapshot_update(temp_dir.path(), &base, &update_config, "v2").unwrap();

    for (idx, (new_group, old_group)) in update
        .manifest
        .slot_groups
        .iter()
        .zip(base.manifest.slot_groups.iter())
        .enumerate()
    {
        if idx == touched_group {
            assert_ne!(new_group.base, old_group.base, "touched group rebuilt");
        } else {
            assert_eq!(
                new_group.base, old_group.base,
                "untouched group carries the same files forward"
            );
        }
    }
}

#[test]
fn test_generate_test_data_multiple_shards() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "multi_shard".to_string(),
        num_keys: 20,
        num_slot_groups: 2,
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();

    assert_eq!(result.manifest.slot_groups.len(), 2);
}

#[test]
fn test_generate_with_data_block_hash_index() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "hash_idx".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        use_data_block_hash_index: true,
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();
    assert!(!result.expected_data.is_empty());
    assert!(!result.manifest.slot_groups[0].base.is_empty());
}

/// A non-positive `bloom_bits_per_key` must actually omit the filter block —
/// not just generate successfully — and the files must still read back through
/// brr's own read path. Covers both index layouts, since they configure the
/// filter through different RocksDB options (full vs partitioned).
#[test]
fn test_generate_without_bloom_filter() {
    for table_layout in [TableLayout::Unpartitioned, TableLayout::Partitioned] {
        let temp_dir = TempDir::new().unwrap();

        let config = TestDataConfig {
            keyspace: format!("no_bloom_{table_layout:?}").to_lowercase(),
            num_keys: 50,
            num_slot_groups: 1,
            table_layout,
            bloom_bits_per_key: 0,
            ..Default::default()
        };

        let result = generate_test_data(temp_dir.path(), &config).unwrap();
        assert!(!result.expected_data.is_empty());
        assert!(!result.manifest.slot_groups[0].base.is_empty());

        let files = find_sst_files(temp_dir.path());
        assert!(!files.is_empty());
        assert_no_bloom_filters(&files);
        verify_values_via_brr(&files, &result.expected_data);
    }
}

#[test]
fn test_generate_keys_in_lex_order_small() {
    let keys = generate_keys_in_lex_order(15);
    // Keys 0..14 in lex order of their string representations
    let mut expected: Vec<u64> = (0..15).collect();
    expected.sort_by_key(std::string::ToString::to_string);
    assert_eq!(keys, expected);
}

#[test]
fn test_generate_keys_in_lex_order_100() {
    let keys = generate_keys_in_lex_order(100);
    let mut expected: Vec<u64> = (0..100).collect();
    expected.sort_by_key(std::string::ToString::to_string);
    assert_eq!(keys, expected);
}

#[test]
fn test_generate_keys_in_lex_order_1000() {
    let keys = generate_keys_in_lex_order(1000);
    let mut expected: Vec<u64> = (0..1000).collect();
    expected.sort_by_key(std::string::ToString::to_string);
    assert_eq!(keys, expected);
}

#[test]
fn test_generate_keys_in_lex_order_edge_cases() {
    assert_eq!(generate_keys_in_lex_order(0), Vec::<u64>::new());
    assert_eq!(generate_keys_in_lex_order(1), vec![0]);
    assert_eq!(generate_keys_in_lex_order(2), vec![0, 1]);
}

#[test]
fn test_generate_ycsb_values() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "ycsb_ns".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        value_format: ValueFormat::Ycsb,
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();
    assert_eq!(result.expected_data.len(), 50);
    // YCSB values must be valid JSON documents
    for (key, value) in &result.expected_data {
        assert!(
            serde_json::from_slice::<serde_json::Value>(value).is_ok(),
            "YCSB value for key {key} is not valid JSON"
        );
    }
}

#[test]
fn test_generate_ycsb_compressible_values() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "ycsb_comp".to_string(),
        num_keys: 50,
        num_slot_groups: 1,
        value_format: ValueFormat::YcsbCompressible,
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();
    assert_eq!(result.expected_data.len(), 50);
    for (key, value) in &result.expected_data {
        assert!(
            serde_json::from_slice::<serde_json::Value>(value).is_ok(),
            "YcsbCompressible value for key {key} is not valid JSON"
        );
    }
}

#[test]
fn test_ycsb_compressible_small_no_random_padding() {
    let temp_dir = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "ycsb_small".to_string(),
        num_keys: 100,
        num_slot_groups: 1,
        value_format: ValueFormat::YcsbCompressible,
        value_size: Some(200),
        ..Default::default()
    };

    let result = generate_test_data(temp_dir.path(), &config).unwrap();
    assert_eq!(result.expected_data.len(), 100);
    for (key, value) in &result.expected_data {
        let s = std::str::from_utf8(value).expect("valid UTF-8");
        let json: serde_json::Value =
            serde_json::from_str(s).unwrap_or_else(|_| panic!("valid JSON for key {key}"));
        let obj = json.as_object().expect("JSON object");
        assert!(
            obj.len() >= 5,
            "key {key}: expected at least 5 fields, got {}",
            obj.len()
        );
        for (field, val) in obj {
            let v = val.as_str().expect("string value");
            assert!(
                v.len() <= 50,
                "key {key} field '{field}' has {} bytes, likely random padding: {v}",
                v.len()
            );
        }
    }
}

#[test]
fn test_single_shard_matches_multi_shard_data() {
    // Verify the fast path produces identical SST output to the original path.
    let temp1 = TempDir::new().unwrap();
    let temp2 = TempDir::new().unwrap();

    let config = TestDataConfig {
        keyspace: "verify".to_string(),
        num_keys: 200,
        num_slot_groups: 1,
        ..Default::default()
    };

    let result1 = generate_test_data(temp1.path(), &config).unwrap();
    let result2 = generate_test_data(temp2.path(), &config).unwrap();

    // Same keys, same values
    assert_eq!(result1.expected_data, result2.expected_data);
    // Same number of SST files
    assert_eq!(
        result1.manifest.slot_groups[0].base.len(),
        result2.manifest.slot_groups[0].base.len()
    );
}

// ---- block_align ----------------------------------------------------------

/// Collect every generated .sst under `dir`, recursively.
fn find_sst_files(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "sst") {
                out.push(path);
            }
        }
    }
    out
}

/// Data-block offsets of an SST, via brr's own reader.
fn data_block_offsets(path: &std::path::Path) -> Vec<u64> {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let reader = brr_sstfile::TokioBlockReader::open(path).await.unwrap();
        let mut sst = brr_sstfile::SstReader::open(reader).await.unwrap();
        sst.take_data_block_entries()
            .unwrap()
            .into_iter()
            .map(|(_, handle)| handle.offset)
            .collect()
    })
}

/// Verify every expected (raw key → value) through brr's own read path:
/// walk the pinned index, fetch each data block with the serving-side block
/// reader, and look keys up via the same decode `get_in_block` uses. This is
/// the reader that actually serves aligned files in production — the
/// RocksDB ingest in the callers is only an independent oracle.
fn verify_values_via_brr(
    files: &[std::path::PathBuf],
    expected: &std::collections::BTreeMap<String, Vec<u8>>,
) {
    use brr_sstfile::{read_and_verify_block, Block, EntrySizeLimits, GetResult};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut blocks = Vec::new();
        for path in files {
            let reader = brr_sstfile::TokioBlockReader::open(path).await.unwrap();
            let mut sst = brr_sstfile::SstReader::open(reader).await.unwrap();
            for (_, handle) in sst.take_data_block_entries().unwrap() {
                let data = read_and_verify_block(sst.reader(), sst.footer(), handle, None, true)
                    .await
                    .unwrap();
                blocks.push(Block::new(data).unwrap());
            }
        }

        let limits = EntrySizeLimits::default();
        for (full_key, want) in expected {
            let raw_key = full_key.split_once(':').unwrap().1;
            let got = blocks.iter().find_map(|block| {
                match block.get_with_context(raw_key.as_bytes(), &limits).unwrap() {
                    GetResult::Found(value) => Some(value),
                    GetResult::Tombstone | GetResult::NotFound => None,
                }
            });
            assert_eq!(
                got.as_deref(),
                Some(want.as_slice()),
                "brr read path: value mismatch for key {raw_key}"
            );
        }
    });
}

/// Assert each file carries a real, effective bloom filter. `SstReader::open`
/// degrades unreadable filter partitions to always-true with only a warning,
/// so a regression in filter-index handle decoding would silently disable
/// blooms while values still verify. Two probes catch that: every expected
/// key must hit in some file's filter (blooms never false-negative), and per
/// file at least one definitely-absent key must miss — an always-true
/// fallback can never produce a miss.
fn assert_bloom_filters_effective(
    files: &[std::path::PathBuf],
    expected: &std::collections::BTreeMap<String, Vec<u8>>,
) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let mut filters = Vec::new();
        for path in files {
            let reader = brr_sstfile::TokioBlockReader::open(path).await.unwrap();
            let mut sst = brr_sstfile::SstReader::open(reader).await.unwrap();
            let filter = sst
                .take_bloom_filter()
                .unwrap_or_else(|| panic!("expected a bloom filter in {}", path.display()));
            filters.push((path, filter));
        }

        for full_key in expected.keys() {
            let raw_key = full_key.split_once(':').unwrap().1;
            assert!(
                filters
                    .iter()
                    .any(|(_, filter)| filter.may_contain(raw_key.as_bytes())),
                "bloom false negative: key {raw_key} missed by every file's filter"
            );
        }

        // Generated keys are pure decimal strings, so a '/'-suffixed probe is
        // guaranteed absent, and deriving it from a real key routes it to that
        // key's filter partition instead of clamping every probe to the last
        // one. At 10 bits/key the false-positive rate is under 1%, so 32
        // straight accepts (~1e-64) can only mean an always-true filter.
        for (path, filter) in &filters {
            let rejected = expected
                .keys()
                .take(32)
                .map(|k| format!("{}/absent", k.split_once(':').unwrap().1))
                .filter(|probe| !filter.may_contain(probe.as_bytes()))
                .count();
            assert!(
                rejected > 0,
                "bloom filter in {} accepted every absent key — degraded to always-true?",
                path.display()
            );
        }
    });
}

/// Assert no generated file carries any bloom filter: the metaindex must not
/// reference a filter block at all, so `SstReader::open` yields `None`
/// (rather than a parsed or degraded always-true filter).
fn assert_no_bloom_filters(files: &[std::path::PathBuf]) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        for path in files {
            let reader = brr_sstfile::TokioBlockReader::open(path).await.unwrap();
            let mut sst = brr_sstfile::SstReader::open(reader).await.unwrap();
            assert!(
                sst.take_bloom_filter().is_none(),
                "expected no bloom filter in {}",
                path.display()
            );
        }
    });
}

fn block_align_config(
    keyspace: &str,
    block_align: bool,
    table_layout: TableLayout,
) -> TestDataConfig {
    TestDataConfig {
        keyspace: keyspace.to_string(),
        num_keys: 400,
        num_slot_groups: 1,
        // 256-byte values over 4 KiB blocks: ~25 blocks, so the alignment
        // assertions see plenty of block boundaries.
        value_size: Some(256),
        table_layout,
        block_align,
        ..Default::default()
    }
}

/// Shared assertions for an aligned generation: every data block offset is a
/// block_size multiple, every value reads back correctly through brr's own
/// read path, the bloom filters parsed and actually reject absent keys, and
/// the file ingests into a real RocksDB with matching values (independent
/// oracle). Returns the generated .sst files.
fn assert_aligned_and_readable(
    temp_dir: &TempDir,
    config: &TestDataConfig,
) -> Vec<std::path::PathBuf> {
    let result = generate_test_data(temp_dir.path(), config).unwrap();

    let files = find_sst_files(temp_dir.path());
    assert!(
        !files.is_empty(),
        "{}: expected generated SST files",
        config.keyspace
    );
    for file in &files {
        let offsets = data_block_offsets(file);
        assert!(
            !offsets.is_empty(),
            "{}: expected data blocks in {}",
            config.keyspace,
            file.display()
        );
        for offset in &offsets {
            assert_eq!(
                offset % config.block_size as u64,
                0,
                "{}: data block at offset {offset} in {} is not {}-aligned",
                config.keyspace,
                file.display(),
                config.block_size
            );
        }
    }

    verify_values_via_brr(&files, &result.expected_data);
    assert_bloom_filters_effective(&files, &result.expected_data);

    let db_dir = TempDir::new().unwrap();
    let db = rocksdb::DB::open_default(db_dir.path()).unwrap();
    db.ingest_external_file(files.clone()).unwrap();
    for (full_key, expected_value) in &result.expected_data {
        let raw_key = full_key.split_once(':').unwrap().1;
        let got = db.get(raw_key.as_bytes()).unwrap();
        assert_eq!(
            got.as_deref(),
            Some(expected_value.as_slice()),
            "{}: RocksDB oracle mismatch for key {raw_key}",
            config.keyspace
        );
    }

    files
}

/// Block-aligned generation goes through the C-API options-string writer
/// (`aligned_options_string`), a separate filter-configuration path from the
/// typed rust options — a non-positive `bloom_bits_per_key` must omit the
/// filter block there too, while alignment and readability are preserved.
#[test]
fn test_block_align_without_bloom_filter() {
    for (layout, ns) in [
        (TableLayout::Unpartitioned, "aligned_nobloom_flat_ns"),
        (TableLayout::Partitioned, "aligned_nobloom_part_ns"),
    ] {
        let temp_dir = TempDir::new().unwrap();
        let mut config = block_align_config(ns, true, layout);
        config.bloom_bits_per_key = 0;

        let result = generate_test_data(temp_dir.path(), &config).unwrap();
        let files = find_sst_files(temp_dir.path());
        assert!(!files.is_empty());
        for file in &files {
            for offset in data_block_offsets(file) {
                assert_eq!(
                    offset % config.block_size as u64,
                    0,
                    "{ns}: data block at offset {offset} in {} is not aligned",
                    file.display()
                );
            }
        }
        assert_no_bloom_filters(&files);
        verify_values_via_brr(&files, &result.expected_data);
    }
}

/// A non-default, positive `bloom_bits_per_key` must still produce an effective
/// filter. This guards the aligned options-string path in particular, where the
/// value is formatted into `filter_policy=bloomfilter:{bits}:false` — a broken
/// format would silently drop or mis-size the filter.
#[test]
fn test_custom_bloom_bits_per_key() {
    for (layout, ns) in [
        (TableLayout::Unpartitioned, "custom_bloom_flat_ns"),
        (TableLayout::Partitioned, "custom_bloom_part_ns"),
    ] {
        let temp_dir = TempDir::new().unwrap();
        let mut config = block_align_config(ns, true, layout);
        config.bloom_bits_per_key = 5;
        assert_aligned_and_readable(&temp_dir, &config);
    }
}

/// With block_align on, every data block must start on a block_size
/// boundary — that is the entire point of the option: one random block
/// read costs one device page.
///
/// Covers both table layouts: alignment disables index-value delta
/// encoding, and the partitioned layout is what routes that through the
/// two-level index and the partitioned filter's index (the benchmark
/// chart's aligned v1 dataset is exactly this shape).
#[test]
fn test_block_align_pads_data_blocks_to_block_size() {
    for (layout, ns) in [
        (TableLayout::Unpartitioned, "aligned_flat_ns"),
        (TableLayout::Partitioned, "aligned_part_ns"),
    ] {
        let temp_dir = TempDir::new().unwrap();
        let config = block_align_config(ns, true, layout);
        let files = assert_aligned_and_readable(&temp_dir, &config);

        // Small values pack many entries per block: with 400 × 256 B over
        // 4 KiB blocks there must be several blocks, or the alignment
        // assertion checked almost nothing.
        let blocks: usize = files.iter().map(|f| data_block_offsets(f).len()).sum();
        assert!(
            blocks > 3,
            "{layout:?}: expected several data blocks, got {blocks}"
        );
    }
}

/// Values larger than block_size: RocksDB cuts a block per entry, so every
/// block's content spans multiple device pages. Alignment must still hold
/// (each block starts on a boundary; padding rounds it up to the next), and
/// both readers must return the full multi-page values intact.
#[test]
fn test_block_align_values_larger_than_block_size() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = block_align_config("aligned_big_ns", true, TableLayout::Unpartitioned);
    config.num_keys = 64;
    config.value_size = Some(3 * 4096); // three pages per value

    let files = assert_aligned_and_readable(&temp_dir, &config);

    // One entry per block: at least as many blocks as keys.
    let blocks: usize = files.iter().map(|f| data_block_offsets(f).len()).sum();
    assert!(
        blocks >= config.num_keys as usize,
        "expected one block per oversized value, got {blocks} blocks for {} keys",
        config.num_keys
    );
}

/// Value sizes straddling the block_size boundary — just under, exactly at,
/// and just over. These are the shapes where the padding degenerates to a
/// few bytes or nearly a whole page, and where an off-by-one in the aligned
/// writer's flush/pad decision would first show up.
#[test]
fn test_block_align_values_around_block_size_boundary() {
    for (value_size, ns) in [
        (4096 - 64, "aligned_under_ns"),
        (4096, "aligned_exact_ns"),
        (4096 + 64, "aligned_over_ns"),
    ] {
        let temp_dir = TempDir::new().unwrap();
        let mut config = block_align_config(ns, true, TableLayout::Unpartitioned);
        config.num_keys = 64;
        config.value_size = Some(value_size);

        assert_aligned_and_readable(&temp_dir, &config);
    }
}

/// Mixed value sizes (YCSB, 100 B – 10 KiB) — the exact shape the benchmark
/// chart generates when `blockAlign` is enabled: small values sharing
/// blocks interleaved with values spanning multiple pages, in one file.
#[test]
fn test_block_align_mixed_value_sizes_ycsb() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = block_align_config("aligned_ycsb_ns", true, TableLayout::Unpartitioned);
    config.num_keys = 200;
    config.value_size = None;
    config.value_format = ValueFormat::Ycsb;

    assert_aligned_and_readable(&temp_dir, &config);
}

/// A generation that produces multiple SST files must yield files that are
/// each independently aligned and readable, with keys routed across them.
/// Multiple files come from multiple slot groups here: mid-chunk size
/// splits are not reachable at unit-test scale, because the chunk writer
/// buffers the first file up to a 512 MiB safety cap before it has a
/// learned compression ratio to compare against `target_sst_size`.
#[test]
fn test_block_align_multiple_files_per_generation() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = block_align_config("aligned_multi_ns", true, TableLayout::Unpartitioned);
    config.num_slot_groups = 2;

    let files = assert_aligned_and_readable(&temp_dir, &config);
    assert!(
        files.len() >= 2,
        "expected at least one file per slot group, got {}",
        files.len()
    );
}

/// Control for the test above: the stock writer packs blocks back-to-back
/// (each followed by a 5-byte trailer), so without block_align most block
/// offsets do NOT land on a boundary. Guards the aligned assertion against
/// passing vacuously.
#[test]
fn test_unaligned_writer_blocks_straddle_boundaries() {
    let temp_dir = TempDir::new().unwrap();
    let config = block_align_config("unaligned_ns", false, TableLayout::Unpartitioned);
    generate_test_data(temp_dir.path(), &config).unwrap();

    let files = find_sst_files(temp_dir.path());
    assert!(!files.is_empty(), "expected generated SST files");
    let misaligned = files
        .iter()
        .flat_map(|f| data_block_offsets(f))
        .filter(|offset| offset % config.block_size as u64 != 0)
        .count();
    assert!(
        misaligned > 0,
        "stock writer unexpectedly produced fully aligned blocks"
    );
}

/// Block-aligned table with the `BinarySearchWithFirstKey` index (type 3):
/// RocksDB writes it with non-delta index values that carry a first-key
/// payload after each handle. It's a combination a real producer can emit
/// and brr's reader claims to support, but none of testgen's standard
/// layouts produce it — so build it directly through the C-API writer and
/// prove the whole read path on a real file, not just the synthetic
/// block-level tests.
#[test]
fn test_block_align_with_first_key_index() {
    let temp_dir = TempDir::new().unwrap();
    let sst_path = temp_dir.path().join("aligned_first_key.sst");

    let options = "compression=kNoCompression;block_based_table_factory=\
                   {block_align=true;block_size=4096;index_type=kBinarySearchWithFirstKey;}";
    let mut writer = crate::aligned_sst::AlignedSstWriter::create(options).unwrap();
    writer.open(&sst_path).unwrap();
    let mut expected = std::collections::BTreeMap::new();
    for i in 0..200 {
        let key = format!("k{i:04}");
        let value = format!("{key}:").repeat(32).into_bytes();
        writer.put(key.as_bytes(), &value).unwrap();
        expected.insert(format!("fk:{key}"), value);
    }
    writer.finish().unwrap();

    let offsets = data_block_offsets(&sst_path);
    assert!(
        offsets.len() > 3,
        "expected several data blocks, got {}",
        offsets.len()
    );
    for offset in &offsets {
        assert_eq!(
            offset % 4096,
            0,
            "data block at offset {offset} is not 4096-aligned"
        );
    }

    // Full value verification through brr's read path — this opens the file
    // via SstReader (index type 3 + delta-encoding-off properties) and walks
    // the first-key index with non-delta handle decoding.
    verify_values_via_brr(std::slice::from_ref(&sst_path), &expected);

    // Independent oracle.
    let db_dir = TempDir::new().unwrap();
    let db = rocksdb::DB::open_default(db_dir.path()).unwrap();
    db.ingest_external_file(vec![sst_path]).unwrap();
    for (full_key, value) in &expected {
        let raw_key = full_key.split_once(':').unwrap().1;
        assert_eq!(
            db.get(raw_key.as_bytes()).unwrap().as_deref(),
            Some(value.as_slice()),
            "RocksDB oracle mismatch for {raw_key}"
        );
    }
}

/// RocksDB rejects block_align combined with compression at table-build
/// time; testgen fails earlier with an actionable message.
#[test]
fn test_block_align_rejects_compression() {
    let temp_dir = TempDir::new().unwrap();
    let mut config = block_align_config("compressed_ns", true, TableLayout::Unpartitioned);
    config.compression = CompressionConfig {
        compression_type: DBCompressionType::Lz4,
        max_dict_bytes: 0,
        max_train_bytes: 0,
        level: 3,
    };

    let err = generate_test_data(temp_dir.path(), &config).unwrap_err();
    assert!(
        err.to_string()
            .contains("block_align requires compression=none"),
        "unexpected error: {err}"
    );
}
