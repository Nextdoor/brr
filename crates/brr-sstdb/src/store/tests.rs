use super::*;
use brr_sstfile::BlockHandle;

fn dummy_footer() -> Footer {
    Footer {
        checksum_type: brr_sstfile::ChecksumType::NoChecksum,
        metaindex_handle: BlockHandle::NULL,
        index_handle: BlockHandle::NULL,
        version: 5,
        base_context_checksum: 0,
    }
}

fn dummy_meta() -> SstFileMeta {
    meta_with_keys(0, b"", b"")
}

fn meta_with_keys(file_id: u64, min: &[u8], max: &[u8]) -> SstFileMeta {
    SstFileMeta {
        path: PathBuf::from("/dev/null"),
        file_id,
        footer: dummy_footer(),
        prepared_dict: None,
        bloom_filter: None,
        min_user_key: min.to_vec(),
        max_user_key: max.to_vec(),
    }
}

fn store_with_metas(metas: Vec<SstFileMeta>) -> ReadOnlySstStore {
    ReadOnlySstStore {
        index: SharedIndex::empty(),
        metas,
        direct_io: false,
        verify_checksums: false,
        enable_mmap: false,
        mmap_reclaimer: None,
        use_bloom_filters: true,
        bloom_filters_first: false,
        size_limits: brr_sstfile::EntrySizeLimits::default(),
    }
}

#[test]
fn test_memory_usage_total_sums_components() {
    let usage = MemoryUsage {
        index_bytes: 300,
        bloom_filter_bytes: 50,
        compression_dict_bytes: 30,
    };
    assert_eq!(usage.total(), 380);
}

#[test]
fn test_memory_usage_total_zero_when_empty() {
    let usage = MemoryUsage {
        index_bytes: 0,
        bloom_filter_bytes: 0,
        compression_dict_bytes: 0,
    };
    assert_eq!(usage.total(), 0);
}

#[test]
fn test_memory_usage_empty_store() {
    let store = store_with_metas(vec![]);
    let usage = store.memory_usage();
    assert_eq!(usage.index_bytes, 0);
    assert_eq!(usage.bloom_filter_bytes, 0);
    assert_eq!(usage.compression_dict_bytes, 0);
    assert_eq!(usage.total(), 0);
}

#[test]
fn test_memory_usage_no_bloom_no_dict() {
    let store = store_with_metas(vec![dummy_meta(), dummy_meta()]);
    let usage = store.memory_usage();
    assert_eq!(usage.bloom_filter_bytes, 0);
    assert_eq!(usage.compression_dict_bytes, 0);
}

#[test]
fn test_bloom_bytes_empty_metas() {
    assert_eq!(bloom_bytes(&[]), 0);
}

#[test]
fn test_bloom_bytes_all_none() {
    let metas = vec![dummy_meta(), dummy_meta()];
    assert_eq!(bloom_bytes(&metas), 0);
}

#[test]
fn test_dict_bytes_empty_metas() {
    assert_eq!(dict_bytes(&[]), 0);
}

#[test]
fn test_dict_bytes_all_none() {
    let metas = vec![dummy_meta(), dummy_meta()];
    assert_eq!(dict_bytes(&metas), 0);
}

#[test]
fn file_bounds_empty_store_returns_empty() {
    let store = store_with_metas(vec![]);
    assert!(store.file_bounds().is_empty());
}

/// One entry per SST, carrying both `min_user_key` and `max_user_key`.
/// Distinct min/max are preserved on the same entry (no expansion into
/// two records — expansion is the caller's job).
#[test]
fn file_bounds_emits_one_entry_per_file_with_both_bounds() {
    let store = store_with_metas(vec![
        meta_with_keys(1, b"alpha", b"omega"),
        meta_with_keys(2, b"bravo", b"yankee"),
    ]);
    let bounds = store.file_bounds();
    assert_eq!(bounds.len(), 2);
    assert_eq!(bounds[0].file_id, 1);
    assert_eq!(bounds[0].min_user_key, b"alpha".as_slice());
    assert_eq!(bounds[0].max_user_key, b"omega".as_slice());
    assert_eq!(bounds[1].file_id, 2);
    assert_eq!(bounds[1].min_user_key, b"bravo".as_slice());
    assert_eq!(bounds[1].max_user_key, b"yankee".as_slice());
}

/// `file_bounds()` is semantically neutral — a degenerate single-key
/// SST (`min == max`) is returned as a single entry with both bounds
/// equal. Dedup is the caller's concern, not the store's.
#[test]
fn file_bounds_does_not_dedup_single_key_file() {
    let store = store_with_metas(vec![meta_with_keys(7, b"only", b"only")]);
    let bounds = store.file_bounds();
    assert_eq!(bounds.len(), 1);
    assert_eq!(bounds[0].min_user_key, b"only".as_slice());
    assert_eq!(bounds[0].max_user_key, b"only".as_slice());
}

/// A file whose `min_user_key` is empty is surfaced as-is. The sstdb
/// API does not embed slot-validation framing — interpreting empty keys
/// as a shape error is the validator's job.
#[test]
fn file_bounds_passes_empty_min_key_through_without_rejection() {
    let store = store_with_metas(vec![meta_with_keys(5, b"", b"zzz")]);
    let bounds = store.file_bounds();
    assert_eq!(bounds.len(), 1);
    assert!(bounds[0].min_user_key.is_empty());
    assert_eq!(bounds[0].max_user_key, b"zzz".as_slice());
}

#[test]
fn file_bounds_supports_binary_bytes() {
    let store = store_with_metas(vec![meta_with_keys(
        42,
        &[0x00, 0xff, 0x80],
        &[0xff, 0x00, 0x7f],
    )]);
    let bounds = store.file_bounds();
    assert_eq!(bounds.len(), 1);
    assert_eq!(bounds[0].min_user_key, &[0x00u8, 0xff, 0x80][..]);
    assert_eq!(bounds[0].max_user_key, &[0xffu8, 0x00, 0x7f][..]);
}

#[test]
fn test_memory_usage_sums_dictionary_lengths() {
    let mut metas = vec![dummy_meta(), dummy_meta(), dummy_meta()];
    metas[0].prepared_dict = Some(PreparedDict::new(&[1; 100]));
    metas[2].prepared_dict = Some(PreparedDict::new(&[2; 23]));
    let usage = store_with_metas(metas).memory_usage();
    assert_eq!(usage.compression_dict_bytes, 123);
}

/// Memory usage reports the index of an opened SST, and its dictionary if it has
/// one.
#[tokio::test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
async fn test_memory_usage_counts_index_and_dictionary_of_opened_sst() {
    let fixtures = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    for (name, has_dict) in [
        ("v6_crc32c_zstd_dict.sst", true),
        ("v6_crc32c_zstd.sst", false),
    ] {
        let store = ReadOnlySstStore::open(
            &[fixtures.join(name)],
            false,
            true,
            false,
            true,
            brr_sstfile::EntrySizeLimits::default(),
        )
        .await
        .unwrap();
        assert!(store.index.heap_size() > 0);
        assert_eq!(
            store.memory_usage().index_bytes,
            store.index.heap_size() as u64
        );
        let bytes = store.memory_usage().compression_dict_bytes;
        assert_eq!(bytes > 0, has_dict, "{name}: {bytes} dictionary bytes");
    }
}

/// Memory usage adds up the filter bits of all files. A full filter is made of
/// 64-byte cache lines, here with 10 bits per key.
#[tokio::test]
#[cfg_attr(miri, ignore = "builds a RocksDB fixture (FFI)")]
async fn test_memory_usage_sums_filters_of_opened_ssts() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = rocksdb::Options::default();
    let mut block_opts = rocksdb::BlockBasedOptions::default();
    block_opts.set_bloom_filter(10.0, false);
    opts.set_block_based_table_factory(&block_opts);
    let mut paths = Vec::new();
    for (file, keys) in [("a", 10), ("b", 1000)] {
        let path = dir.path().join(file);
        let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
        for i in 0..keys {
            builder
                .put(format!("{file}{i:04}").as_bytes(), b"v")
                .unwrap();
        }
        paths.push(builder.finish().unwrap());
    }

    let mut usage = Vec::new();
    for paths in [&paths[..1], &paths[1..], &paths[..]] {
        let limits = brr_sstfile::EntrySizeLimits::default();
        let store = ReadOnlySstStore::open(paths, false, true, false, true, limits)
            .await
            .unwrap();
        usage.push(store.memory_usage().bloom_filter_bytes);
    }
    // 100 and 10,000 bits, in lines of 512.
    assert_eq!(usage, [64, 20 * 64, 21 * 64]);
}
