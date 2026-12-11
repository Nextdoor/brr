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
        sst_cache: None,
        size_limits: brr_sstfile::EntrySizeLimits::default(),
        _reservation: None,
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
