use brr_sstfile::{
    read_and_verify_block, read_raw_block, Block, BlockHandle, EntrySizeLimits, Error, GetResult,
    SstReader, TokioBlockReader,
};
use rocksdb::{
    BlockBasedOptions, ChecksumType, DBCompressionType, IngestExternalFileOptions, Options,
    SliceTransform, SstFileWriter, DB,
};
#[path = "support/rejection.rs"]
mod support;

use support::*;

fn ingest_sst_and_get(path: &std::path::Path, key: &[u8]) -> Option<Vec<u8>> {
    let db_dir = tempfile::tempdir().unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let db = DB::open(&opts, db_dir.path()).unwrap();
    let mut ingest_opts = IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    db.ingest_external_file_opts(&ingest_opts, vec![path])
        .unwrap();
    db.get(key).unwrap()
}

fn ingest_sst_and_get_result(
    path: &std::path::Path,
    key: &[u8],
) -> Result<Option<Vec<u8>>, rocksdb::Error> {
    let db_dir = tempfile::tempdir().unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let db = DB::open(&opts, db_dir.path()).unwrap();
    let mut ingest_opts = IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    db.ingest_external_file_opts(&ingest_opts, vec![path])?;
    db.get(key)
}

fn ingest_sst_and_key_may_exist(
    path: &std::path::Path,
    key: &[u8],
) -> Result<bool, rocksdb::Error> {
    let db_dir = tempfile::tempdir().unwrap();
    let mut opts = Options::default();
    opts.create_if_missing(true);
    let db = DB::open(&opts, db_dir.path()).unwrap();
    let mut ingest_opts = IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    db.ingest_external_file_opts(&ingest_opts, vec![path])?;
    Ok(db.key_may_exist(key))
}

fn ribbon_fixture_entries() -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..256)
        .map(|i| {
            (
                format!("k{i:03}").into_bytes(),
                format!("value{i:03}-value{i:03}-value{i:03}").into_bytes(),
            )
        })
        .collect()
}

fn unreadable_block_handle_with_same_varint_lens(
    offset: u64,
    original_size: u64,
    file_len: u64,
    original_handle_bytes: &[u8],
) -> (u64, u64) {
    let (encoded_offset, offset_len) =
        decode_varint64(original_handle_bytes).expect("valid block handle offset varint");
    let (_, size_len) = decode_varint64(&original_handle_bytes[offset_len..])
        .expect("valid block handle size varint");
    assert_eq!(
        encoded_offset, offset,
        "handle bytes should match decoded offset"
    );

    for extra in 1..=4096_u64 {
        let candidate = original_size + extra;
        if encode_varint64(candidate).len() == size_len
            && offset
                .checked_add(candidate)
                .and_then(|v| v.checked_add(5))
                .is_none_or(|end| end > file_len)
        {
            return (offset, candidate);
        }
    }

    for candidate in file_len + 1..=file_len + 4096 {
        if encode_varint64(candidate).len() == offset_len {
            return (candidate, original_size);
        }
    }

    panic!(
        "failed to find unreadable replacement handle with same varint lengths for offset={offset}, size={original_size}, file_len={file_len}"
    );
}

#[tokio::test]
async fn rejects_unsupported_comparator_in_properties_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "unsupported-comparator.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    assert!(
        sst.footer().version >= 6,
        "fixture must use a v6+ footer to depend on metaindex index entry"
    );
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let needle = b"leveldb.BytewiseComparator";
    let position = props
        .data
        .windows(needle.len())
        .position(|window| window == needle)
        .unwrap();
    let replacement = vec![b'X'; needle.len()];
    overwrite_file_range(&path, props_handle.offset + position as u64, &replacement);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("patched comparator should be rejected"),
        Err(err) => err,
    };
    match err {
        Error::Format(message) => assert!(
            message.contains("unsupported comparator"),
            "unexpected message: {message}"
        ),
        other => panic!("expected comparator format error, got {other:?}"),
    }
}

#[tokio::test]
async fn accepts_unknown_filter_policy_in_properties_block_like_rocksdb() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "unknown-filter-policy.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched = props.data.to_vec();
    let entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.filter.policy")
        .unwrap();
    assert_eq!(entry.value_len, 11, "expected bloomfilter property width");
    patched[entry.value_start..entry.value_start + entry.value_len].copy_from_slice(b"customfiltx");
    overwrite_file_range(&path, props_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader)
        .await
        .expect("unknown filter policy should be ignored for builtin bloom blocks");
    assert!(sst.take_bloom_filter().is_some());
}

#[test]
fn rocksdb_accepts_unknown_filter_policy_with_full_filter_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "unknown-filter-policy-rocksdb.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let props_handle = metaindex
            .seek_block_handle_raw(b"rocksdb.properties")
            .unwrap()
            .unwrap();
        let props = read_raw_block(sst.reader(), &footer, props_handle, true)
            .await
            .unwrap();

        let mut patched = props.data.to_vec();
        let entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"rocksdb.filter.policy")
            .unwrap();
        assert_eq!(entry.value_len, 11, "expected bloomfilter property width");
        patched[entry.value_start..entry.value_start + entry.value_len]
            .copy_from_slice(b"customfiltx");
        overwrite_file_range(&path, props_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"b");
    assert_eq!(value.as_deref(), Some(&b"v2"[..]));
}

#[test]
fn rocksdb_accepts_unknown_filter_policy_when_no_filter_block_remains() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "unknown-filter-policy-no-filter-rocksdb.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let props_handle = metaindex
            .seek_block_handle_raw(b"rocksdb.properties")
            .unwrap()
            .unwrap();
        let props = read_raw_block(sst.reader(), &footer, props_handle, true)
            .await
            .unwrap();

        let mut patched_props = props.data.to_vec();
        let entry = parse_standard_block_entries(&patched_props)
            .into_iter()
            .find(|entry| entry.key == b"rocksdb.filter.policy")
            .unwrap();
        assert_eq!(entry.value_len, 11, "expected bloomfilter property width");
        patched_props[entry.value_start..entry.value_start + entry.value_len]
            .copy_from_slice(b"customfiltx");
        overwrite_file_range(&path, props_handle.offset, &patched_props);

        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let mut patched_metaindex = metaindex.data.to_vec();
        let filter_entry = parse_standard_block_entries(&patched_metaindex)
            .into_iter()
            .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
            .unwrap();
        patched_metaindex[filter_entry.key_start] = b'g';
        overwrite_file_range(&path, footer.metaindex_handle.offset, &patched_metaindex);
    });

    let value = ingest_sst_and_get(&path, b"b");
    assert_eq!(value.as_deref(), Some(&b"v2"[..]));
}

#[tokio::test]
async fn accepts_unknown_filter_policy_when_no_filter_block_remains() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "unknown-filter-policy-no-filter-local.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched_props = props.data.to_vec();
    let entry = parse_standard_block_entries(&patched_props)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.filter.policy")
        .unwrap();
    assert_eq!(entry.value_len, 11, "expected bloomfilter property width");
    patched_props[entry.value_start..entry.value_start + entry.value_len]
        .copy_from_slice(b"customfiltx");
    overwrite_file_range(&path, props_handle.offset, &patched_props);

    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched_metaindex = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched_metaindex)
        .into_iter()
        .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap();
    patched_metaindex[filter_entry.key_start] = b'g';
    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched_metaindex);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader)
        .await
        .expect("stale unknown filter policy without filter block should be ignored");
    assert!(sst.take_bloom_filter().is_none());
}

#[tokio::test]
async fn rejects_properties_with_malformed_metaindex_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-properties-handle.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let props_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.properties")
        .expect("fixture should contain a properties entry");
    patched[props_entry.value_start..props_entry.value_start + props_entry.value_len].fill(0xff);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("properties entry with malformed metaindex handle should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed handle error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_malformed_deleted_keys_varint_in_properties_block() {
    let dir = tempfile::tempdir().unwrap();
    let path =
        build_uncompressed_no_checksum_sst_with_tombstone(dir.path(), "bad-deleted-keys.sst");

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    assert!(
        sst.has_tombstones(),
        "fixture should report tombstones before patching"
    );
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched = props.data.to_vec();
    let deleted_keys_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.deleted.keys")
        .expect("fixture should contain rocksdb.deleted.keys");
    patched[deleted_keys_entry.value_start] = 0x80;

    overwrite_file_range(&path, props_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("malformed deleted.keys varint should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed deleted.keys varint error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_unsupported_data_block_compression_on_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_block_size(
        dir.path(),
        "unsupported-compression.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
            (b"k006", b"value6-value6-value6"),
            (b"k007", b"value7-value7-value7"),
            (b"k008", b"value8-value8-value8"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_entries = sst.take_data_block_entries().unwrap();
    assert!(
        data_block_entries.len() >= 3,
        "fixture should contain at least three data blocks"
    );
    let data_block_handle = data_block_entries[1].1;

    overwrite_file_range(
        &path,
        data_block_handle.offset + data_block_handle.size,
        &[2],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[1].1;
    let err = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap_err();

    assert!(
        matches!(err, Error::UnsupportedCompression(2)),
        "expected unsupported zlib compression, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_first_data_block_with_zero_restart_points_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_block_size(
        dir.path(),
        "zero-restarts-first-block.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let first_data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), first_data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let footer_start = patched.len() - 4;
    patched[footer_start..].copy_from_slice(&0_u32.to_le_bytes());
    overwrite_file_range(&path, first_data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("first data block with zero restart points should fail open"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("zero restart points")),
        "expected zero-restart rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_first_data_block_with_reserved_footer_bits_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_block_size(
        dir.path(),
        "reserved-bits-first-block.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let first_data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), first_data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let footer_start = patched.len() - 4;
    let raw_footer = u32::from_le_bytes(patched[footer_start..].try_into().unwrap());
    patched[footer_start..].copy_from_slice(&(raw_footer | (1_u32 << 30)).to_le_bytes());
    overwrite_file_range(&path, first_data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("first data block with reserved footer bits should fail open"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unrecognized feature")),
        "expected reserved-bit rejection, got {err:?}"
    );
}

#[tokio::test]
async fn reports_checksum_mismatch_on_corrupted_data_block_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_crc32c_sst_with_block_size(
        dir.path(),
        "checksum-mismatch.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
            (b"k006", b"value6-value6-value6"),
            (b"k007", b"value7-value7-value7"),
            (b"k008", b"value8-value8-value8"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_entries = sst.take_data_block_entries().unwrap();
    assert!(
        data_block_entries.len() >= 3,
        "fixture should contain at least three data blocks"
    );
    let data_block_handle = data_block_entries[1].1;

    overwrite_file_range(&path, data_block_handle.offset + 1, &[0xFF]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[1].1;
    let err = match read_raw_block(sst.reader(), sst.footer(), data_block_handle, true).await {
        Ok(_) => panic!("corrupted block should fail checksum verification"),
        Err(err) => err,
    };

    assert!(
        matches!(err, Error::Checksum { .. }),
        "expected checksum mismatch, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_unsupported_first_data_block_compression_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_block_size(
        dir.path(),
        "unsupported-first-block-compression.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
            (b"k006", b"value6-value6-value6"),
            (b"k007", b"value7-value7-value7"),
            (b"k008", b"value8-value8-value8"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_entries = sst.take_data_block_entries().unwrap();
    let first_data_block_handle = data_block_entries[0].1;

    overwrite_file_range(
        &path,
        first_data_block_handle.offset + first_data_block_handle.size,
        &[2],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("unsupported compression in first data block should fail open"),
        Err(err) => err,
    };

    assert!(
        matches!(err, Error::UnsupportedCompression(2)),
        "expected unsupported zlib compression, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_checksum_mismatch_in_last_data_block_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_crc32c_sst_with_block_size(
        dir.path(),
        "checksum-mismatch-last-block.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3-value3-value3"),
            (b"k004", b"value4-value4-value4"),
            (b"k005", b"value5-value5-value5"),
            (b"k006", b"value6-value6-value6"),
            (b"k007", b"value7-value7-value7"),
            (b"k008", b"value8-value8-value8"),
        ],
        64,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_entries = sst.take_data_block_entries().unwrap();
    let last_data_block_handle = data_block_entries.last().unwrap().1;

    overwrite_file_range(&path, last_data_block_handle.offset + 1, &[0xFF]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("checksum mismatch in last data block should fail open"),
        Err(err) => err,
    };

    assert!(
        matches!(err, Error::Checksum { .. }),
        "expected checksum mismatch, got {err:?}"
    );
}

/// Open verifies each block it reads. Filter blocks are the exception: see
/// `filter_block_with_bad_checksum_always_matches`.
#[tokio::test]
async fn rejects_checksum_mismatch_in_every_block_read_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_crc32c_dict_partitioned_index_sst(dir.path(), "f.sst");
    let intact = std::fs::read(&path).unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let read = |handle| read_and_verify_block(sst.reader(), &footer, handle, None, true);
    let metaindex = Block::new(read(footer.metaindex_handle).await.unwrap()).unwrap();
    let from_metaindex = |name: &[u8]| {
        metaindex
            .seek_block_handle_raw(name)
            .unwrap()
            .expect("fixture must have this block")
    };
    let mut blocks = vec![
        ("metaindex".to_owned(), footer.metaindex_handle),
        (
            "dictionary".to_owned(),
            from_metaindex(b"rocksdb.compression_dict"),
        ),
        (
            "properties".to_owned(),
            from_metaindex(b"rocksdb.properties"),
        ),
        ("top index".to_owned(), footer.index_handle),
    ];
    let top_index = Block::new_index(read(footer.index_handle).await.unwrap(), true).unwrap();
    let partitions = top_index.all_block_handles().unwrap();
    assert!(partitions.len() >= 3);
    for (i, handle) in partitions.into_iter().enumerate() {
        blocks.push((format!("index partition {i}"), handle));
    }
    let data_blocks = sst.take_data_block_entries().unwrap();
    assert!(data_blocks.len() >= 3);
    blocks.push(("first data block".to_owned(), data_blocks[0].1));
    blocks.push(("last data block".to_owned(), data_blocks.last().unwrap().1));

    for (block, handle) in blocks {
        // The checksum follows the block's compression byte. Only it changes,
        // so nothing but verification can reject the file.
        let start = usize::try_from(handle.offset + handle.size + 1).unwrap();
        let mut corrupt = intact.clone();
        corrupt[start] ^= 0xff;
        let stored = u32::from_le_bytes(corrupt[start..start + 4].try_into().unwrap());
        std::fs::write(&path, corrupt).unwrap();

        let reader = TokioBlockReader::open(&path).await.unwrap();
        match SstReader::open(reader).await {
            Err(Error::Checksum { expected, .. }) => assert_eq!(expected, stored, "{block}"),
            Err(err) => panic!("{block}: expected a checksum mismatch, got {err:?}"),
            Ok(_) => panic!("{block}: open must verify the checksum"),
        }
    }
}

#[tokio::test]
async fn rejects_unknown_footer_checksum_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "unknown-footer-checksum.sst",
        &[(b"a", b"v1"), (b"b", b"v2")],
    );

    let file_len = std::fs::metadata(&path).unwrap().len();
    overwrite_file_range(&path, file_len - 53, &[123]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("unknown footer checksum type should be rejected"),
        Err(err) => err,
    };
    match err {
        Error::Format(message) => assert!(
            message.contains("unknown checksum type: 123"),
            "unexpected message: {message}"
        ),
        other => panic!("expected checksum type format error, got {other:?}"),
    }
}

#[tokio::test]
async fn accepts_partitioned_filter_block_with_nonzero_reserved_bytes_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-partitioned-filter.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_index_bytes = metaindex
        .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a partitioned filter");
    let (filter_index_offset, filter_index_size) =
        decode_block_handle(&filter_index_bytes).expect("valid filter index handle");
    let filter_index_handle = brr_sstfile::BlockHandle {
        offset: filter_index_offset,
        size: filter_index_size,
    };
    let filter_index_data =
        read_and_verify_block(sst.reader(), &footer, filter_index_handle, None, true)
            .await
            .unwrap();
    let filter_index = Block::new_index(filter_index_data, true).unwrap();
    let first_partition_handle = filter_index.all_keyed_block_handles().unwrap()[0].1;

    overwrite_file_range(
        &path,
        first_partition_handle.offset + first_partition_handle.size - 2,
        &[1, 0],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_accepts_partitioned_filter_block_with_nonzero_reserved_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "rocksdb-partitioned-filter-reserved.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let filter_index_bytes = metaindex
            .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .expect("fixture should contain a partitioned filter");
        let (filter_index_offset, filter_index_size) =
            decode_block_handle(&filter_index_bytes).expect("valid filter index handle");
        let filter_index_handle = brr_sstfile::BlockHandle {
            offset: filter_index_offset,
            size: filter_index_size,
        };
        let filter_index_data =
            read_and_verify_block(sst.reader(), &footer, filter_index_handle, None, true)
                .await
                .unwrap();
        let filter_index = Block::new_index(filter_index_data, true).unwrap();
        let first_partition_handle = filter_index.all_keyed_block_handles().unwrap()[0].1;

        overwrite_file_range(
            &path,
            first_partition_handle.offset + first_partition_handle.size - 2,
            &[1, 0],
        );
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[tokio::test]
async fn accepts_partitioned_filter_block_with_invalid_num_probes_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-partitioned-filter-probes.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_index_bytes = metaindex
        .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a partitioned filter");
    let (filter_index_offset, filter_index_size) =
        decode_block_handle(&filter_index_bytes).expect("valid filter index handle");
    let filter_index_handle = brr_sstfile::BlockHandle {
        offset: filter_index_offset,
        size: filter_index_size,
    };
    let filter_index_data =
        read_and_verify_block(sst.reader(), &footer, filter_index_handle, None, true)
            .await
            .unwrap();
    let filter_index = Block::new_index(filter_index_data, true).unwrap();
    let first_partition_handle = filter_index.all_keyed_block_handles().unwrap()[0].1;

    overwrite_file_range(
        &path,
        first_partition_handle.offset + first_partition_handle.size - 3,
        &[0],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_keeps_partitioned_filter_lookup_live_with_out_of_order_separators() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_partitioned_index_sst(dir.path(), "partitioned-filter-unsorted-rocksdb.sst");

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let filter_index_bytes = metaindex
            .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .expect("fixture should contain a partitioned filter");
        let (filter_index_offset, filter_index_size) =
            decode_block_handle(&filter_index_bytes).expect("valid filter index handle");
        let filter_index_handle = brr_sstfile::BlockHandle {
            offset: filter_index_offset,
            size: filter_index_size,
        };
        let raw = read_raw_block(sst.reader(), &footer, filter_index_handle, true)
            .await
            .unwrap();
        let mut patched = raw.data.to_vec();
        let entries = parse_delta_index_entries(&patched);
        assert!(
            entries.len() >= 2,
            "fixture should have at least two partition filter entries"
        );
        let first = &entries[0];
        assert_eq!(first.shared_len, 0, "first entry should be a restart point");
        patched[first.key_start] = 0xff;
        overwrite_file_range(&path, filter_index_handle.offset, &patched);
    });

    for i in 0..96 {
        let key = format!("k{i:03}");
        assert!(
            ingest_sst_and_key_may_exist(&path, key.as_bytes()).unwrap(),
            "RocksDB key_may_exist should stay true for existing key {key}"
        );
        assert!(
            ingest_sst_and_get(&path, key.as_bytes()).is_some(),
            "RocksDB get should still find existing key {key}"
        );
    }
}

#[tokio::test]
async fn local_partitioned_filter_opens_with_corrupted_separators() {
    // When filter index separators are corrupted (with checksums disabled),
    // the SST should still open and return a bloom filter.  Bloom routing may
    // be incorrect — correctness relies on checksums, not cross-index
    // validation — but opening must not fail.
    let dir = tempfile::tempdir().unwrap();
    let path = build_partitioned_index_sst(dir.path(), "partitioned-filter-unsorted-local.sst");

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_index_bytes = metaindex
        .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a partitioned filter");
    let (filter_index_offset, filter_index_size) =
        decode_block_handle(&filter_index_bytes).expect("valid filter index handle");
    let filter_index_handle = brr_sstfile::BlockHandle {
        offset: filter_index_offset,
        size: filter_index_size,
    };
    let raw = read_raw_block(sst.reader(), &footer, filter_index_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_delta_index_entries(&patched);
    assert!(
        entries.len() >= 2,
        "fixture should have at least two partition filter entries"
    );
    let first = &entries[0];
    assert_eq!(first.shared_len, 0, "first entry should be a restart point");
    patched[first.key_start] = 0xff;
    overwrite_file_range(&path, filter_index_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available after separator corruption");
    // With corrupted separators and no checksums, bloom routing may be wrong.
    // Just verify the filter is callable without panic.
    let _ = bloom.may_contain(b"k051");
}

#[tokio::test]
async fn accepts_full_filter_block_with_nonzero_reserved_bytes_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "bad-full-filter.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_handle_bytes = metaindex
        .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a full filter");
    let (filter_offset, filter_size) =
        decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

    overwrite_file_range(&path, filter_offset + filter_size - 2, &[1, 0]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_accepts_ribbon_filter_sst() {
    let dir = tempfile::tempdir().unwrap();
    let owned = ribbon_fixture_entries();
    let borrowed: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (db_path, path) =
        build_flushed_ribbon_filter_sst(dir.path(), "ribbon-filter.sst", &borrowed);

    let db = DB::open(&Options::default(), &db_path).unwrap();
    let value = db.get(b"k123").unwrap();
    assert_eq!(value.as_deref(), Some(&b"value123-value123-value123"[..]));
    assert!(path.exists(), "flushed Ribbon SST should exist on disk");
}

#[test]
fn rocksdb_accepts_stale_ribbon_filter_policy_when_no_filter_block_remains() {
    let dir = tempfile::tempdir().unwrap();
    let owned = ribbon_fixture_entries();
    let borrowed: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (db_path, path) =
        build_flushed_ribbon_filter_sst(dir.path(), "ribbon-filter-stale-rocksdb.sst", &borrowed);

    let mut bytes = std::fs::read(&path).unwrap();
    let needle = b"fullfilter.rocksdb.BuiltinBloomFilter";
    let pos = bytes
        .windows(needle.len())
        .rposition(|window| window == needle)
        .expect("Ribbon SST should use builtin full-filter block name");
    bytes[pos] = b'g';
    std::fs::write(&path, bytes).unwrap();

    let db = DB::open(&Options::default(), &db_path).unwrap();
    let value = db.get(b"k123").unwrap();
    assert_eq!(value.as_deref(), Some(&b"value123-value123-value123"[..]));
}

#[tokio::test]
async fn rejects_ribbon_filter_sst_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let owned = ribbon_fixture_entries();
    let borrowed: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (_db_path, path) =
        build_flushed_ribbon_filter_sst(dir.path(), "ribbon-filter-local.sst", &borrowed);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("Ribbon filter SST should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(&err, Error::Format(message) if message.contains("Ribbon filters not supported")),
        "expected Ribbon rejection, got {err:?}"
    );
}

#[tokio::test]
async fn accepts_stale_ribbon_filter_policy_when_no_filter_block_remains() {
    let dir = tempfile::tempdir().unwrap();
    let owned = ribbon_fixture_entries();
    let borrowed: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (_db_path, path) =
        build_flushed_ribbon_filter_sst(dir.path(), "ribbon-filter-stale-local.sst", &borrowed);

    let mut bytes = std::fs::read(&path).unwrap();
    let needle = b"fullfilter.rocksdb.BuiltinBloomFilter";
    let pos = bytes
        .windows(needle.len())
        .rposition(|window| window == needle)
        .expect("Ribbon SST should use builtin full-filter block name");
    bytes[pos] = b'g';
    std::fs::write(&path, bytes).unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader)
        .await
        .expect("stale Ribbon policy without a filter block should be ignored");
    assert!(sst.take_bloom_filter().is_none());
}

#[test]
fn rocksdb_reads_prefix_only_full_filter_sst() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, path) = build_flushed_prefix_only_full_filter_sst(
        dir.path(),
        "prefix-only-full-filter.sst",
        &[
            (b"a0", b"value-a0"),
            (b"a1", b"value-a1"),
            (b"b0", b"value-b0"),
            (b"b1", b"value-b1"),
        ],
        1,
    );

    let db = DB::open(&Options::default(), &db_path).unwrap();
    let value = db.get(b"a1").unwrap();
    assert_eq!(value.as_deref(), Some(&b"value-a1"[..]));
    assert!(
        path.exists(),
        "flushed prefix-only SST should exist on disk"
    );
}

#[tokio::test]
async fn rejects_prefix_only_full_filter_sst_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let (_db_path, path) = build_flushed_prefix_only_full_filter_sst(
        dir.path(),
        "prefix-only-full-filter-local.sst",
        &[
            (b"a0", b"value-a0"),
            (b"a1", b"value-a1"),
            (b"b0", b"value-b0"),
            (b"b1", b"value-b1"),
        ],
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("prefix-only full-filter SST should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(&err, Error::Format(message) if message.contains("unsupported prefix-only bloom filter configuration")),
        "expected prefix-only bloom rejection, got {err:?}"
    );
}

#[test]
fn rocksdb_reads_prefix_only_partitioned_filter_sst() {
    let dir = tempfile::tempdir().unwrap();
    let (db_path, path) = build_flushed_prefix_only_partitioned_filter_sst(
        dir.path(),
        "prefix-only-partitioned-filter.sst",
        &[
            (b"a000", b"value-a000"),
            (b"a001", b"value-a001"),
            (b"b000", b"value-b000"),
            (b"b001", b"value-b001"),
            (b"c000", b"value-c000"),
            (b"c001", b"value-c001"),
        ],
        1,
    );

    let db = DB::open(&Options::default(), &db_path).unwrap();
    let value = db.get(b"b001").unwrap();
    assert_eq!(value.as_deref(), Some(&b"value-b001"[..]));
    assert!(
        path.exists(),
        "flushed prefix-only partitioned SST should exist on disk"
    );
}

#[tokio::test]
async fn rejects_prefix_only_partitioned_filter_sst_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let (_db_path, path) = build_flushed_prefix_only_partitioned_filter_sst(
        dir.path(),
        "prefix-only-partitioned-filter-local.sst",
        &[
            (b"a000", b"value-a000"),
            (b"a001", b"value-a001"),
            (b"b000", b"value-b000"),
            (b"b001", b"value-b001"),
            (b"c000", b"value-c000"),
            (b"c001", b"value-c001"),
        ],
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("prefix-only partitioned-filter SST should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(&err, Error::Format(message) if message.contains("unsupported prefix-only bloom filter configuration")),
        "expected prefix-only bloom rejection, got {err:?}"
    );
}

#[tokio::test]
async fn accepts_noop_prefix_full_filter_sst_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let (_db_path, path) = build_flushed_noop_prefix_full_filter_sst(
        dir.path(),
        "noop-prefix-full-filter.sst",
        &[
            (b"a0", b"value-a0"),
            (b"a1", b"value-a1"),
            (b"b0", b"value-b0"),
            (b"b1", b"value-b1"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"a1"));
}

#[tokio::test]
async fn rocksdb_accepts_value_preferred_seqno_entry_type() {
    let dir = tempfile::tempdir().unwrap();
    let packed_value = {
        let mut value = b"plain".to_vec();
        value.extend_from_slice(&42_u64.to_le_bytes());
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "value-preferred-seqno.sst",
        &[
            (b"k000", b"other"),
            (b"k001", packed_value.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x18;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k001");
    assert_eq!(value.as_deref(), Some(&b"plain"[..]));
}

#[tokio::test]
async fn reads_value_preferred_seqno_entry_type() {
    let dir = tempfile::tempdir().unwrap();
    let packed_value = {
        let mut value = b"plain".to_vec();
        value.extend_from_slice(&42_u64.to_le_bytes());
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "value-preferred-seqno-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", packed_value.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x18;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k001", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b"plain"),
        GetResult::Tombstone => panic!("expected found value, got tombstone"),
        GetResult::NotFound => panic!("expected found value, got not found"),
    }
}

#[tokio::test]
async fn rejects_truncated_value_preferred_seqno_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "value-preferred-seqno-truncated-local.sst",
        &[(b"k000", b"other"), (b"k001", b"plain"), (b"k002", b"tail")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x18;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("truncated value-preferred-seqno payload should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("value-preferred-seqno payload too short")),
        "expected truncated value-preferred-seqno rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_accepts_wide_column_entity_entry_type() {
    let dir = tempfile::tempdir().unwrap();
    let wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity.sst",
        &[
            (b"k000", b"other"),
            (b"k001", wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k001");
    assert_eq!(value.as_deref(), Some(&b"plain"[..]));
}

#[tokio::test]
async fn reads_wide_column_entity_entry_type() {
    let dir = tempfile::tempdir().unwrap();
    let wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k001", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b"plain"),
        GetResult::Tombstone => panic!("expected found value, got tombstone"),
        GetResult::NotFound => panic!("expected found value, got not found"),
    }
}

#[tokio::test]
async fn rocksdb_rejects_truncated_wide_column_entity_payload() {
    let dir = tempfile::tempdir().unwrap();
    let truncated_wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(b"x");
        value.extend_from_slice(&encode_varint64(4));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-truncated-rocksdb.sst",
        &[
            (b"k000", b"other"),
            (b"k001", truncated_wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let err = ingest_sst_and_get_result(&path, b"k001").unwrap_err();
    let message = err.into_string();
    assert!(
        message.contains("Corruption")
            || message.contains("payload")
            || message.contains("wide column"),
        "expected RocksDB corruption for truncated wide-column payload, got {message}"
    );
}

#[tokio::test]
async fn rejects_truncated_wide_column_entity_payload() {
    let dir = tempfile::tempdir().unwrap();
    let truncated_wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(b"x");
        value.extend_from_slice(&encode_varint64(4));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-truncated-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", truncated_wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(GetResult::Found(value)) => {
            panic!("expected wide-column parse error, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected wide-column parse error, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected wide-column parse error, got not found"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("wide-column value payload extends beyond block")),
        "expected truncated wide-column payload rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_rejects_duplicate_wide_column_names() {
    let dir = tempfile::tempdir().unwrap();
    let duplicate_default_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(4));
        value.extend_from_slice(b"plain");
        value.extend_from_slice(b"tail");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-duplicate-name-rocksdb.sst",
        &[
            (b"k000", b"other"),
            (b"k001", duplicate_default_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let err = ingest_sst_and_get_result(&path, b"k001").unwrap_err();
    let message = err.into_string();
    assert!(
        message.contains("Corruption")
            || message.contains("order")
            || message.contains("wide column"),
        "expected RocksDB corruption for duplicate wide-column names, got {message}"
    );
}

#[tokio::test]
async fn rejects_duplicate_wide_column_names() {
    let dir = tempfile::tempdir().unwrap();
    let duplicate_default_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(4));
        value.extend_from_slice(b"plain");
        value.extend_from_slice(b"tail");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-duplicate-name-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", duplicate_default_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(GetResult::Found(value)) => {
            panic!("expected wide-column parse error, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected wide-column parse error, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected wide-column parse error, got not found"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("wide columns out of order")),
        "expected duplicate wide-column name rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_rejects_unsupported_wide_column_version() {
    let dir = tempfile::tempdir().unwrap();
    let invalid_wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-version-rocksdb.sst",
        &[
            (b"k000", b"other"),
            (b"k001", invalid_wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let err = ingest_sst_and_get_result(&path, b"k001").unwrap_err();
    let message = err.into_string();
    assert!(
        message.contains("Corruption")
            || message.contains("version")
            || message.contains("wide column"),
        "expected RocksDB corruption for unsupported wide-column version, got {message}"
    );
}

#[tokio::test]
async fn rejects_unsupported_wide_column_version() {
    let dir = tempfile::tempdir().unwrap();
    let invalid_wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(2));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(0));
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-version-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", invalid_wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(GetResult::Found(value)) => {
            panic!("expected wide-column parse error, got value {value:?}")
        }
        Ok(GetResult::Tombstone) => panic!("expected wide-column parse error, got tombstone"),
        Ok(GetResult::NotFound) => panic!("expected wide-column parse error, got not found"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unsupported wide-column version")),
        "expected unsupported wide-column version rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_accepts_wide_column_entity_without_default_column() {
    let dir = tempfile::tempdir().unwrap();
    let wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(3));
        value.extend_from_slice(b"col");
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-no-default-rocksdb.sst",
        &[
            (b"k000", b"other"),
            (b"k001", wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k001");
    assert_eq!(value.as_deref(), Some(&b""[..]));
}

#[tokio::test]
async fn reads_wide_column_entity_without_default_column_as_empty_value() {
    let dir = tempfile::tempdir().unwrap();
    let wide_entity = {
        let mut value = Vec::new();
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(1));
        value.extend_from_slice(&encode_varint64(3));
        value.extend_from_slice(b"col");
        value.extend_from_slice(&encode_varint64(5));
        value.extend_from_slice(b"plain");
        value
    };
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "wide-column-entity-no-default-local.sst",
        &[
            (b"k000", b"other"),
            (b"k001", wide_entity.as_slice()),
            (b"k002", b"tail"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x16;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k001", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b""),
        GetResult::Tombstone => panic!("expected found value, got tombstone"),
        GetResult::NotFound => panic!("expected found value, got not found"),
    }
}

#[tokio::test]
async fn rocksdb_accepts_deletion_with_timestamp_entry_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "deletion-with-timestamp.sst",
        &[(b"k000", b"other"), (b"k001", b""), (b"k002", b"tail")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x14;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k001");
    assert_eq!(value, None);
}

#[tokio::test]
async fn reads_deletion_with_timestamp_entry_type_as_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "deletion-with-timestamp-local.sst",
        &[(b"k000", b"other"), (b"k001", b""), (b"k002", b"tail")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    patched[target_entry.key_start + target_entry.key_len - 8] = 0x14;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k001", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Tombstone => {}
        GetResult::Found(value) => panic!("expected tombstone, got value {value:?}"),
        GetResult::NotFound => panic!("expected tombstone, got not found"),
    }
}

#[test]
fn rocksdb_accepts_full_filter_block_with_nonzero_reserved_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "rocksdb-full-filter-reserved.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let filter_handle_bytes = metaindex
            .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .expect("fixture should contain a full filter");
        let (filter_offset, filter_size) =
            decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

        overwrite_file_range(&path, filter_offset + filter_size - 2, &[1, 0]);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[test]
fn rocksdb_accepts_full_filter_block_with_invalid_num_probes() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "rocksdb-full-filter-probes.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let filter_handle_bytes = metaindex
            .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .expect("fixture should contain a full filter");
        let (filter_offset, filter_size) =
            decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

        overwrite_file_range(&path, filter_offset + filter_size - 3, &[0]);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[test]
fn rocksdb_accepts_full_filter_block_with_unsupported_sub_impl() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "rocksdb-full-filter-sub-impl.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let filter_handle_bytes = metaindex
            .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .expect("fixture should contain a full filter");
        let (filter_offset, filter_size) =
            decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

        overwrite_file_range(&path, filter_offset + filter_size - 4, &[1]);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[tokio::test]
async fn accepts_full_filter_block_with_invalid_num_probes_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "bad-full-filter-probes.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_handle_bytes = metaindex
        .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a full filter");
    let (filter_offset, filter_size) =
        decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

    overwrite_file_range(&path, filter_offset + filter_size - 3, &[0]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_accepts_full_filter_block_with_unknown_format_marker() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "rocksdb-full-filter-unknown-marker.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let filter_handle = Block::new(metaindex.data)
            .unwrap()
            .seek_block_handle_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
            .unwrap()
            .unwrap();
        let raw_filter = read_raw_block(sst.reader(), &footer, filter_handle, true)
            .await
            .unwrap();
        let mut patched = raw_filter.data.to_vec();
        let marker_offset = patched.len() - 5;
        patched[marker_offset] = 0;
        overwrite_file_range(&path, filter_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[tokio::test]
async fn accepts_full_filter_block_with_unknown_format_marker_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "full-filter-unknown-marker-local.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let filter_handle = Block::new(metaindex.data)
        .unwrap()
        .seek_block_handle_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .unwrap();
    let raw_filter = read_raw_block(sst.reader(), &footer, filter_handle, true)
        .await
        .unwrap();
    let mut patched = raw_filter.data.to_vec();
    let marker_offset = patched.len() - 5;
    patched[marker_offset] = 0;
    overwrite_file_range(&path, filter_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[tokio::test]
async fn accepts_full_filter_block_with_unsupported_sub_impl_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "bad-full-filter-sub-impl.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let filter_handle_bytes = metaindex
        .get_raw(b"fullfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a full filter");
    let (filter_offset, filter_size) =
        decode_block_handle(&filter_handle_bytes).expect("valid full filter handle");

    overwrite_file_range(&path, filter_offset + filter_size - 4, &[1]);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[tokio::test]
async fn accepts_truncated_full_filter_block_handle_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "bad-full-filter-length.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a full filter entry");
    let ((filter_offset, filter_size), handle_len) =
        decode_block_handle_with_len(&patched[filter_entry.value_start..])
            .expect("valid full filter block handle");
    assert!(
        filter_size > 0,
        "fixture should contain non-empty filter block"
    );
    let replacement = [
        encode_varint64(filter_offset),
        encode_varint64(filter_size - 1),
    ]
    .concat();
    assert_eq!(
        replacement.len(),
        handle_len,
        "replacement handle must preserve block layout"
    );
    patched[filter_entry.value_start..filter_entry.value_start + handle_len]
        .copy_from_slice(&replacement);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_accepts_truncated_full_filter_block_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "rocksdb-bad-full-filter-length.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let mut patched = metaindex.data.to_vec();
        let filter_entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
            .expect("fixture should contain a full filter entry");
        let ((filter_offset, filter_size), handle_len) =
            decode_block_handle_with_len(&patched[filter_entry.value_start..])
                .expect("valid full filter block handle");
        let replacement = [
            encode_varint64(filter_offset),
            encode_varint64(filter_size - 1),
        ]
        .concat();
        assert_eq!(
            replacement.len(),
            handle_len,
            "replacement handle must preserve block layout"
        );
        patched[filter_entry.value_start..filter_entry.value_start + handle_len]
            .copy_from_slice(&replacement);
        overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

/// Keys of the short-filter fixtures, all present in the SST.
const SHORT_FILTER_KEYS: [&[u8]; 6] = [b"k000", b"k001", b"k002", b"k003", b"k004", b"k005"];

/// A key inside the fixtures' range that is absent and that the intact filter
/// rejects, so it shows whether a filter became permissive.
const SHORT_FILTER_ABSENT_KEY: &[u8] = b"k0025";

/// Full filter bodies, and whether the keys stay visible. An empty block is
/// ignored, 1 to 5 bytes hold no filter bits so no keys, and 6 zero bytes carry
/// a zero probe count, which always matches.
const SHORT_FULL_FILTERS: [(&[u8], bool); 8] = [
    (&[], true),
    (&[0], false),
    (&[0; 4], false),
    (&[0; 5], false),
    (&[0xff, 0, 6, 0, 0], false),
    (&[0xfe, 0, 6, 0, 0], false),
    (&[6, 1, 0, 0, 0], false),
    (&[0; 6], true),
];

/// Filter partition bodies, and whether the keys stay visible in RocksDB, which
/// unlike for a full filter also treats an empty block as having no keys. The
/// second 5-byte body is a Ribbon marker.
const SHORT_FILTER_PARTITIONS: [(&[u8], bool); 6] = [
    (&[], false),
    (&[0], false),
    (&[0; 4], false),
    (&[0; 5], false),
    (&[0xfe, 0, 6, 0, 0], false),
    (&[0; 6], true),
];

/// A new-format filter with no bits set, whose data does not fill whole 64-byte
/// cache lines.
fn misaligned_filter(data_len: usize) -> Vec<u8> {
    assert_ne!(data_len % 64, 0);
    [&vec![0; data_len][..], &[0xff, 0, 6, 0, 0]].concat()
}

fn short_filter_entries() -> [(&'static [u8], &'static [u8]); 6] {
    SHORT_FILTER_KEYS.map(|key| (key, &b"value"[..]))
}

/// Replace the uncompressed filter block behind the handle at `handle_start` of
/// `parent` with `body`, in a `NoChecksum` file. A `compression` other than 0
/// (none) is only for a `body` that does not decompress.
///
/// The block needs its own valid trailer. Shrinking only the handle would make
/// filter bytes the trailer, so the read would fail and the filter parser would
/// never see a short block.
async fn replace_filter_block(
    path: &std::path::Path,
    parent: BlockHandle,
    parent_data: &[u8],
    handle_start: usize,
    body: &[u8],
    compression: u8,
) {
    let mut patched = parent_data.to_vec();
    let ((offset, size), handle_len) =
        decode_block_handle_with_len(&patched[handle_start..]).expect("valid filter block handle");
    let body_len = body.len() as u64;
    assert!(size > body_len, "replacement must be shorter");
    let mut replacement = [encode_varint64(offset), encode_varint64(body_len)].concat();
    // Pad the size with empty varint groups to preserve the parent's layout.
    while replacement.len() < handle_len {
        *replacement.last_mut().unwrap() |= 0x80;
        replacement.push(0);
    }
    assert_eq!(replacement.len(), handle_len);
    patched[handle_start..handle_start + handle_len].copy_from_slice(&replacement);
    overwrite_file_range(path, parent.offset, &patched);
    // A NoChecksum trailer's checksum depends only on the block's offset, which
    // is unchanged, so the original stays valid after the shorter body.
    let trailer_start = usize::try_from(offset + size).unwrap();
    let mut trailer = std::fs::read(path).unwrap()[trailer_start..trailer_start + 5].to_vec();
    assert_eq!(trailer[0], 0, "fixture filter must be uncompressed");
    trailer[0] = compression;
    overwrite_file_range(path, offset, &[body, &trailer].concat());

    let reader = TokioBlockReader::open(path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let handle = BlockHandle {
        offset,
        size: body_len,
    };
    let filter = read_and_verify_block(sst.reader(), sst.footer(), handle, None, true).await;
    if compression == 0 {
        let filter = filter.expect("replacement filter block must be readable");
        assert_eq!(filter.as_ref(), body);
    } else {
        assert!(matches!(filter, Err(Error::Decompression(_))));
    }
}

async fn replace_full_filter(path: &std::path::Path, body: &[u8]) {
    let reader = TokioBlockReader::open(path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let handle = sst.footer().metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), sst.footer(), handle, true)
        .await
        .unwrap();
    let entry = parse_standard_block_entries(&metaindex.data)
        .into_iter()
        .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a full filter entry");
    replace_filter_block(path, handle, &metaindex.data, entry.value_start, body, 0).await;
}

/// Replace the last filter partition with `body` and return how many partitions
/// the file has.
async fn replace_last_filter_partition(
    path: &std::path::Path,
    body: &[u8],
    compression: u8,
) -> usize {
    let reader = TokioBlockReader::open(path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer();
    let metaindex =
        read_and_verify_block(sst.reader(), footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let handle_bytes = Block::new(metaindex)
        .unwrap()
        .get_raw(b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .unwrap()
        .expect("fixture should contain a partitioned filter");
    let (offset, size) = decode_block_handle(&handle_bytes).unwrap();
    let handle = BlockHandle { offset, size };
    let index = read_raw_block(sst.reader(), footer, handle, true)
        .await
        .unwrap();
    let entries = parse_delta_index_entries(&index.data);
    let last = entries.last().expect("fixture should have a partition");
    assert_eq!(last.shared_len, 0, "last entry must hold a full handle");
    replace_filter_block(
        path,
        handle,
        &index.data,
        last.value_start,
        body,
        compression,
    )
    .await;
    entries.len()
}

/// Which `SHORT_FILTER_KEYS` RocksDB finds. It reads filter blocks only when the
/// DB has a filter policy.
fn rocksdb_visible_keys(path: &std::path::Path) -> [bool; 6] {
    let db_dir = tempfile::tempdir().unwrap();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_bloom_filter(10.0, false);
    let mut opts = Options::default();
    opts.create_if_missing(true);
    opts.set_block_based_table_factory(&block_options);
    let db = DB::open(&opts, db_dir.path()).unwrap();
    let mut ingest_opts = IngestExternalFileOptions::default();
    ingest_opts.set_move_files(false);
    db.ingest_external_file_opts(&ingest_opts, vec![path])
        .unwrap();
    SHORT_FILTER_KEYS.map(|key| db.get(key).unwrap().is_some())
}

/// Which `SHORT_FILTER_KEYS`, and whether the absent key, may be in the SST
/// according to its filter.
async fn filter_matches(path: &std::path::Path) -> ([bool; 6], bool) {
    let reader = TokioBlockReader::open(path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst.take_bloom_filter().expect("SST should have a filter");
    (
        SHORT_FILTER_KEYS.map(|key| bloom.may_contain(key)),
        bloom.may_contain(SHORT_FILTER_ABSENT_KEY),
    )
}

#[test]
fn rocksdb_hides_every_key_behind_a_one_to_five_byte_full_filter() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (body, visible) in SHORT_FULL_FILTERS {
        let dir = tempfile::tempdir().unwrap();
        let path = build_uncompressed_full_filter_sst(dir.path(), "f.sst", &short_filter_entries());
        assert_eq!(rocksdb_visible_keys(&path), [true; 6]);

        runtime.block_on(replace_full_filter(&path, body));
        assert_eq!(rocksdb_visible_keys(&path), [visible; 6], "body={body:?}");
    }
}

#[tokio::test]
async fn hides_every_key_behind_a_one_to_five_byte_full_filter() {
    for (body, visible) in SHORT_FULL_FILTERS {
        let dir = tempfile::tempdir().unwrap();
        let path = build_uncompressed_full_filter_sst(dir.path(), "f.sst", &short_filter_entries());
        assert_eq!(filter_matches(&path).await, ([true; 6], false));

        replace_full_filter(&path, body).await;
        let expected = ([visible; 6], visible);
        assert_eq!(filter_matches(&path).await, expected, "body={body:?}");
    }
}

/// Filter data lengths short of one 64-byte cache line, and past one or two.
const MISALIGNED_DATA_LENS: [usize; 4] = [63, 65, 127, 129];

/// Files with a full filter and with a single filter partition, both long enough
/// to be replaced by any of `MISALIGNED_DATA_LENS`.
fn misaligned_filter_fixtures(dir: &std::path::Path) -> [std::path::PathBuf; 2] {
    let keys: Vec<_> = (0..200).map(|i| format!("k{i:03}").into_bytes()).collect();
    let entries: Vec<_> = keys.iter().map(|key| (key.as_slice(), &b"v"[..])).collect();
    [
        build_uncompressed_full_filter_sst(dir, "f.sst", &entries),
        build_uncompressed_no_checksum_sst(dir, "p.sst", &entries),
    ]
}

#[test]
fn rocksdb_consults_a_misaligned_filter() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for data_len in MISALIGNED_DATA_LENS {
        let dir = tempfile::tempdir().unwrap();
        let [full, partitioned] = misaligned_filter_fixtures(dir.path());
        assert_eq!(rocksdb_visible_keys(&full), [true; 6]);
        assert_eq!(rocksdb_visible_keys(&partitioned), [true; 6]);

        let filter = misaligned_filter(data_len);
        runtime.block_on(replace_full_filter(&full, &filter));
        let partitions = runtime.block_on(replace_last_filter_partition(&partitioned, &filter, 0));
        assert_eq!(partitions, 1);
        assert_eq!(rocksdb_visible_keys(&full), [false; 6], "{data_len}");
        assert_eq!(rocksdb_visible_keys(&partitioned), [false; 6], "{data_len}");
    }
}

/// Deliberately unlike RocksDB (`rocksdb_consults_a_misaligned_filter`).
#[tokio::test]
async fn misaligned_filter_always_matches() {
    for data_len in MISALIGNED_DATA_LENS {
        let dir = tempfile::tempdir().unwrap();
        let [full, partitioned] = misaligned_filter_fixtures(dir.path());
        assert_eq!(filter_matches(&full).await, ([true; 6], false));
        assert_eq!(filter_matches(&partitioned).await, ([true; 6], false));

        let filter = misaligned_filter(data_len);
        replace_full_filter(&full, &filter).await;
        let partitions = replace_last_filter_partition(&partitioned, &filter, 0).await;
        assert_eq!(partitions, 1);
        let all = ([true; 6], true);
        assert_eq!(filter_matches(&full).await, all, "{data_len}");
        assert_eq!(filter_matches(&partitioned).await, all, "{data_len}");
    }
}

/// Only the stored checksum is damaged, so the filter would still reject the
/// absent key if it were used.
#[tokio::test]
async fn filter_block_with_bad_checksum_always_matches() {
    async fn metaindex_handle(path: &std::path::Path, key: &[u8]) -> BlockHandle {
        let reader = TokioBlockReader::open(path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let handle = sst.footer().metaindex_handle;
        let data = read_and_verify_block(sst.reader(), sst.footer(), handle, None, true)
            .await
            .unwrap();
        let value = Block::new(data).unwrap().get_raw(key).unwrap().unwrap();
        let (offset, size) = decode_block_handle(&value).unwrap();
        BlockHandle { offset, size }
    }

    let dir = tempfile::tempdir().unwrap();
    let entries = short_filter_entries();
    let full = build_crc32c_full_filter_sst(dir.path(), "f.sst", &entries);
    let filter = metaindex_handle(&full, b"fullfilter.rocksdb.BuiltinBloomFilter").await;

    let index_file = build_crc32c_sst_with_block_size(dir.path(), "i.sst", &entries, 4096);
    let index =
        metaindex_handle(&index_file, b"partitionedfilter.rocksdb.BuiltinBloomFilter").await;

    let partition_file = build_crc32c_sst_with_block_size(dir.path(), "p.sst", &entries, 4096);
    let reader = TokioBlockReader::open(&partition_file).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let index_data = read_raw_block(sst.reader(), sst.footer(), index, true)
        .await
        .unwrap()
        .data;
    let partitions = parse_delta_index_entries(&index_data);
    assert_eq!(partitions.len(), 1);
    let (offset, size) = decode_block_handle(&index_data[partitions[0].value_start..]).unwrap();
    let partition = BlockHandle { offset, size };

    for (block, path, handle) in [
        ("full filter", &full, filter),
        ("filter index", &index_file, index),
        ("filter partition", &partition_file, partition),
    ] {
        assert_eq!(filter_matches(path).await, ([true; 6], false), "{block}");

        // The checksum follows the block's compression byte.
        let checksum_start = handle.offset + handle.size + 1;
        let byte = std::fs::read(path).unwrap()[usize::try_from(checksum_start).unwrap()];
        overwrite_file_range(path, checksum_start, &[byte ^ 0xff]);
        let reader = TokioBlockReader::open(path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let read = read_and_verify_block(sst.reader(), sst.footer(), handle, None, true).await;
        assert!(matches!(read, Err(Error::Checksum { .. })), "{block}");

        assert_eq!(filter_matches(path).await, ([true; 6], true), "{block}");
    }
}

/// A block with Snappy's compression type (1) that claims 16 bytes and holds none.
const CORRUPT_SNAPPY: &[u8] = &[16];

/// A partition that is empty, short, misaligned or unreadable matches every key
/// routed to it, and the other partitions keep filtering.
///
/// The unreadable case has no RocksDB counterpart: RocksDB 10.4.2 crashes on a
/// compressed block in a file written without compression.
#[tokio::test]
async fn unusable_filter_partition_leaves_other_partitions_intact() {
    const KEYS: usize = 8000;
    let keys: Vec<_> = (0..KEYS).map(|i| format!("k{i:05}").into_bytes()).collect();
    let entries: Vec<_> = keys.iter().map(|key| (key.as_slice(), &b"v"[..])).collect();
    // `may_contain` for 20 present keys, and for 20 absent ones between them.
    async fn matches(path: &std::path::Path, first: usize) -> (Vec<bool>, Vec<bool>) {
        let reader = TokioBlockReader::open(path).await.unwrap();
        let mut sst = SstReader::open(reader).await.unwrap();
        let bloom = sst.take_bloom_filter().expect("SST should have a filter");
        let query = |suffix: &str| {
            (first..first + 20)
                .map(|i| bloom.may_contain(format!("k{i:05}{suffix}").as_bytes()))
                .collect()
        };
        (query(""), query("x"))
    }

    let unusable: [(&[u8], u8); 5] = [
        (&[], 0),
        (&[0; 5], 0),
        (&misaligned_filter(63), 0),
        (&misaligned_filter(127), 0),
        (CORRUPT_SNAPPY, 1),
    ];
    for (body, compression) in unusable {
        let dir = tempfile::tempdir().unwrap();
        let path = build_uncompressed_no_checksum_sst(dir.path(), "p.sst", &entries);
        let (first, last) = (0, KEYS - 21);
        let intact = matches(&path, first).await;
        assert!(intact.1.contains(&false));
        assert!(matches(&path, last).await.1.contains(&false));

        let partitions = replace_last_filter_partition(&path, body, compression).await;
        assert!(partitions > 1, "fixture should have several partitions");
        let case = format!("body_len={} compression={compression}", body.len());
        assert_eq!(matches(&path, first).await, intact, "{case}");
        let all = (vec![true; 20], vec![true; 20]);
        assert_eq!(matches(&path, last).await, all, "{case}");
    }
}

#[test]
fn rocksdb_hides_every_key_behind_a_filter_partition_of_up_to_five_bytes() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    for (body, visible) in SHORT_FILTER_PARTITIONS {
        let dir = tempfile::tempdir().unwrap();
        let path = build_uncompressed_no_checksum_sst(dir.path(), "p.sst", &short_filter_entries());
        assert_eq!(rocksdb_visible_keys(&path), [true; 6]);

        let partitions = runtime.block_on(replace_last_filter_partition(&path, body, 0));
        assert_eq!(partitions, 1);
        assert_eq!(rocksdb_visible_keys(&path), [visible; 6], "body={body:?}");
    }
}

/// Deliberately unlike RocksDB
/// (`rocksdb_hides_every_key_behind_a_filter_partition_of_up_to_five_bytes`): a
/// partition without filter bits always matches, at the cost of extra reads.
#[tokio::test]
async fn short_filter_partition_always_matches() {
    for (body, _) in SHORT_FILTER_PARTITIONS {
        let dir = tempfile::tempdir().unwrap();
        let path = build_uncompressed_no_checksum_sst(dir.path(), "p.sst", &short_filter_entries());
        assert_eq!(filter_matches(&path).await, ([true; 6], false));

        assert_eq!(replace_last_filter_partition(&path, body, 0).await, 1);
        let expected = ([true; 6], true);
        assert_eq!(filter_matches(&path).await, expected, "body={body:?}");
    }
}

#[test]
fn rocksdb_accepts_unreadable_full_filter_block() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..512)
        .map(|i| (format!("k{i:04}").into_bytes(), vec![b'v'; 96]))
        .collect();
    let refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path =
        build_uncompressed_full_filter_sst(dir.path(), "rocksdb-unreadable-full-filter.sst", &refs);
    let file_len = std::fs::metadata(&path).unwrap().len();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let mut patched = metaindex.data.to_vec();
        let filter_entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
            .expect("fixture should contain a full filter entry");
        let handle_bytes = patched
            [filter_entry.value_start..filter_entry.value_start + filter_entry.value_len]
            .to_vec();
        let ((filter_offset, filter_size), handle_len) =
            decode_block_handle_with_len(&handle_bytes).expect("valid full filter block handle");
        let (unreadable_offset, unreadable_size) = unreadable_block_handle_with_same_varint_lens(
            filter_offset,
            filter_size,
            file_len,
            &handle_bytes,
        );
        let replacement = [
            encode_varint64(unreadable_offset),
            encode_varint64(unreadable_size),
        ]
        .concat();
        assert_eq!(
            replacement.len(),
            handle_len,
            "replacement handle must preserve block layout"
        );
        patched[filter_entry.value_start..filter_entry.value_start + handle_len]
            .copy_from_slice(&replacement);
        overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"k0003");
    assert_eq!(value.as_deref(), Some(&vec![b'v'; 96][..]));
}

#[tokio::test]
async fn accepts_unreadable_full_filter_block_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..512)
        .map(|i| (format!("k{i:04}").into_bytes(), vec![b'v'; 96]))
        .collect();
    let refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path =
        build_uncompressed_full_filter_sst(dir.path(), "bad-unreadable-full-filter.sst", &refs);
    let file_len = std::fs::metadata(&path).unwrap().len();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a full filter entry");
    let handle_bytes = patched
        [filter_entry.value_start..filter_entry.value_start + filter_entry.value_len]
        .to_vec();
    let ((filter_offset, filter_size), handle_len) =
        decode_block_handle_with_len(&handle_bytes).expect("valid full filter block handle");
    let (unreadable_offset, unreadable_size) = unreadable_block_handle_with_same_varint_lens(
        filter_offset,
        filter_size,
        file_len,
        &handle_bytes,
    );
    let replacement = [
        encode_varint64(unreadable_offset),
        encode_varint64(unreadable_size),
    ]
    .concat();
    assert_eq!(
        replacement.len(),
        handle_len,
        "replacement handle must preserve block layout"
    );
    patched[filter_entry.value_start..filter_entry.value_start + handle_len]
        .copy_from_slice(&replacement);
    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(
        bloom.may_contain(b"k0003"),
        "unreadable full filter must not create false negatives"
    );
    assert!(bloom.may_contain(b"missing-key"));
}

#[tokio::test]
async fn rejects_partitioned_filter_with_malformed_metaindex_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-partitioned-filter-handle.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a partitioned filter entry");
    patched[filter_entry.value_start..filter_entry.value_start + filter_entry.value_len].fill(0xff);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("partitioned filter with malformed metaindex handle should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed handle error, got {err:?}"
    );
}

#[test]
fn rocksdb_accepts_too_short_partitioned_filter_index_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "rocksdb-too-short-partitioned-filter-index.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let mut patched = metaindex.data.to_vec();
        let filter_entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"partitionedfilter.rocksdb.BuiltinBloomFilter")
            .expect("fixture should contain a partitioned filter entry");
        let ((filter_offset, _filter_size), handle_len) =
            decode_block_handle_with_len(&patched[filter_entry.value_start..])
                .expect("valid partitioned filter block handle");
        let replacement = [encode_varint64(filter_offset), encode_varint64(4)].concat();
        assert_eq!(
            replacement.len(),
            handle_len,
            "replacement handle must preserve block layout"
        );
        patched[filter_entry.value_start..filter_entry.value_start + handle_len]
            .copy_from_slice(&replacement);
        overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[tokio::test]
async fn accepts_too_short_partitioned_filter_index_block_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-too-short-partitioned-filter-index.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a partitioned filter entry");
    let ((filter_offset, _filter_size), handle_len) =
        decode_block_handle_with_len(&patched[filter_entry.value_start..])
            .expect("valid partitioned filter block handle");
    let replacement = [encode_varint64(filter_offset), encode_varint64(4)].concat();
    assert_eq!(
        replacement.len(),
        handle_len,
        "replacement handle must preserve block layout"
    );
    patched[filter_entry.value_start..filter_entry.value_start + handle_len]
        .copy_from_slice(&replacement);
    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(
        bloom.may_contain(b"k003"),
        "too-short partitioned filter index must not create false negatives"
    );
    assert!(bloom.may_contain(b"missing-key"));
}

#[test]
fn rocksdb_accepts_unreadable_partitioned_filter_index_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "rocksdb-unreadable-partitioned-filter-index.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );
    let file_len = std::fs::metadata(&path).unwrap().len();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
            .await
            .unwrap();
        let mut patched = metaindex.data.to_vec();
        let filter_entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"partitionedfilter.rocksdb.BuiltinBloomFilter")
            .expect("fixture should contain a partitioned filter entry");
        let handle_bytes = patched
            [filter_entry.value_start..filter_entry.value_start + filter_entry.value_len]
            .to_vec();
        let ((filter_offset, filter_size), handle_len) =
            decode_block_handle_with_len(&handle_bytes)
                .expect("valid partitioned filter block handle");
        let (unreadable_offset, unreadable_size) = unreadable_block_handle_with_same_varint_lens(
            filter_offset,
            filter_size,
            file_len,
            &handle_bytes,
        );
        let replacement = [
            encode_varint64(unreadable_offset),
            encode_varint64(unreadable_size),
        ]
        .concat();
        assert_eq!(
            replacement.len(),
            handle_len,
            "replacement handle must preserve block layout"
        );
        patched[filter_entry.value_start..filter_entry.value_start + handle_len]
            .copy_from_slice(&replacement);
        overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"k003");
    assert_eq!(value.as_deref(), Some(&b"value3"[..]));
}

#[tokio::test]
async fn accepts_unreadable_partitioned_filter_index_block_as_permissive_filter() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "bad-unreadable-partitioned-filter-index.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );
    let file_len = std::fs::metadata(&path).unwrap().len();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"partitionedfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a partitioned filter entry");
    let handle_bytes = patched
        [filter_entry.value_start..filter_entry.value_start + filter_entry.value_len]
        .to_vec();
    let ((filter_offset, filter_size), handle_len) =
        decode_block_handle_with_len(&handle_bytes).expect("valid partitioned filter block handle");
    let (unreadable_offset, unreadable_size) = unreadable_block_handle_with_same_varint_lens(
        filter_offset,
        filter_size,
        file_len,
        &handle_bytes,
    );
    let replacement = [
        encode_varint64(unreadable_offset),
        encode_varint64(unreadable_size),
    ]
    .concat();
    assert_eq!(
        replacement.len(),
        handle_len,
        "replacement handle must preserve block layout"
    );
    patched[filter_entry.value_start..filter_entry.value_start + handle_len]
        .copy_from_slice(&replacement);
    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let bloom = sst
        .take_bloom_filter()
        .expect("bloom should still be available");
    assert!(
        bloom.may_contain(b"k003"),
        "unreadable partitioned filter index must not create false negatives"
    );
    assert!(bloom.may_contain(b"missing-key"));
}

#[tokio::test]
async fn rejects_full_filter_with_malformed_metaindex_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_full_filter_sst(
        dir.path(),
        "bad-full-filter-handle.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let filter_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"fullfilter.rocksdb.BuiltinBloomFilter")
        .expect("fixture should contain a full filter entry");
    patched[filter_entry.value_start..filter_entry.value_start + filter_entry.value_len].fill(0xff);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("full filter with malformed metaindex handle should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed handle error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_index_entry_with_malformed_metaindex_handle() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("bad-index-handle.sst");
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_format_version(6);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in [
        (b"a".as_slice(), b"v1".as_slice()),
        (b"b".as_slice(), b"v2".as_slice()),
        (b"c".as_slice(), b"v3".as_slice()),
    ] {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let index_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.index")
        .expect("fixture should contain a rocksdb.index entry");
    patched[index_entry.value_start..index_entry.value_start + index_entry.value_len].fill(0xff);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("malformed metaindex handle for rocksdb.index should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed handle error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_compression_dict_with_malformed_metaindex_handle() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..128)
        .map(|i| {
            (
                format!("k{i:03}").into_bytes(),
                format!("common-prefix trained-dict payload {i:03} repeated repeated repeated")
                    .into_bytes(),
            )
        })
        .collect();
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_zstd_dict_sst(dir.path(), "bad-compression-dict-handle.sst", &entry_refs);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex = read_raw_block(sst.reader(), &footer, footer.metaindex_handle, true)
        .await
        .unwrap();
    let mut patched = metaindex.data.to_vec();
    let dict_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.compression_dict")
        .expect("fixture should contain a compression_dict entry");
    patched[dict_entry.value_start..dict_entry.value_start + dict_entry.value_len].fill(0xff);

    overwrite_file_range(&path, footer.metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("malformed metaindex handle for compression dict should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("unterminated varint")),
        "expected malformed handle error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_zstd_data_block_with_invalid_compressed_payload_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..32)
        .map(|i| {
            (
                format!("k{i:03}").into_bytes(),
                format!("repeated zstd payload {i:03} repeated repeated repeated repeated")
                    .into_bytes(),
            )
        })
        .collect();
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_compressed_no_checksum_sst(
        dir.path(),
        "bad-zstd-payload.sst",
        &entry_refs,
        DBCompressionType::Zstd,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let (_, prefix_len) = decode_varint64(&patched).unwrap();
    patched[prefix_len..].fill(0xff);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("corrupted zstd payload should be rejected at open"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("zstd")),
        "expected zstd decompression error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_lz4_data_block_with_invalid_compressed_payload_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..32)
        .map(|i| {
            (
                format!("k{i:03}").into_bytes(),
                format!("repeated lz4 payload {i:03} repeated repeated repeated repeated")
                    .into_bytes(),
            )
        })
        .collect();
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_compressed_no_checksum_sst(
        dir.path(),
        "bad-lz4-payload.sst",
        &entry_refs,
        DBCompressionType::Lz4,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let (_, prefix_len) = decode_varint64(&patched).unwrap();
    patched[prefix_len..].fill(0xff);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("corrupted lz4 payload should be rejected at open"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("lz4")),
        "expected lz4 decompression error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_snappy_data_block_with_invalid_compressed_payload_at_open() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..32)
        .map(|i| {
            (
                format!("k{i:03}").into_bytes(),
                format!("repeated snappy payload {i:03} repeated repeated repeated repeated")
                    .into_bytes(),
            )
        })
        .collect();
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_compressed_no_checksum_sst(
        dir.path(),
        "bad-snappy-payload.sst",
        &entry_refs,
        DBCompressionType::Snappy,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    patched.fill(0xff);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("corrupted snappy payload should be rejected at open"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Decompression(ref message) if message.contains("snappy")),
        "expected snappy decompression error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_partitioned_index_without_index_type_property() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "missing-index-type-property.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
            (b"k004", b"value4"),
            (b"k005", b"value5"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched = props.data.to_vec();
    let index_type_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.block.based.table.index.type")
        .unwrap();
    patched[index_type_entry.key_start + index_type_entry.key_len - 1] = b'f';

    overwrite_file_range(&path, props_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    if let Ok(sst) = SstReader::open(reader).await {
        let (min_key, max_key) = sst.key_range();
        panic!(
            "partitioned index without index-type property should be rejected, got key range {:?}..={:?}",
            min_key, max_key
        );
    }
}

#[tokio::test]
async fn rejects_hash_search_index_type() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("hash-search.sst");

    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::HashSearch);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);
    options.set_prefix_extractor(SliceTransform::create_fixed_prefix(1));

    let mut builder = SstFileWriter::create(&options);
    builder.open(&path).unwrap();
    builder.put(b"k000", b"v0").unwrap();
    builder.put(b"k001", b"v1").unwrap();
    builder.put(b"k002", b"v2").unwrap();
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("HashSearch should be rejected"),
        Err(err) => err,
    };
    match err {
        Error::Format(message) => assert!(
            message.contains("unsupported index type: HashSearch"),
            "unexpected message: {message}"
        ),
        other => panic!("expected HashSearch format error, got {other:?}"),
    }
}

#[tokio::test]
async fn rejects_merge_entries_on_data_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("merge-entry.sst");

    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = SstFileWriter::create(&options);
    builder.open(&path).unwrap();
    builder.put(b"k000", b"value0").unwrap();
    builder.merge(b"k001", b"merge_operand").unwrap();
    builder.put(b"k002", b"value2").unwrap();
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("merge entry should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::UnsupportedEntryType(0x2)),
        "expected merge entry rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_blob_index_entries_on_data_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "blob-index-entry.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let blob_entry = &entries[1];
    patched[blob_entry.key_start + blob_entry.key_len - 8] = 0x11;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("blob index entry should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::UnsupportedEntryType(0x11)),
        "expected blob index rejection, got {err:?}"
    );
}

#[tokio::test]
async fn reads_single_deletion_entries_as_tombstones() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "single-delete-entry.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let single_delete_entry = &entries[1];
    patched[single_delete_entry.key_start + single_delete_entry.key_len - 8] = 0x07;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k001", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Tombstone => {}
        GetResult::Found(value) => panic!("expected tombstone, got value {value:?}"),
        GetResult::NotFound => panic!("expected tombstone, got not found"),
    }
}

#[tokio::test]
async fn rejects_unknown_entry_type_on_data_read() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "unknown-entry-type.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
        ],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let unknown_entry = &entries[1];
    patched[unknown_entry.key_start + unknown_entry.key_len - 8] = 0x55;
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("unknown entry type should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::UnsupportedEntryType(0x55)),
        "expected unknown entry type rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_corrupted_data_block_hash_index_bucket_array() {
    let dir = tempfile::tempdir().unwrap();
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for i in 0..256 {
        entries.push((
            format!("k{i:03}").into_bytes(),
            format!("value-{i:03}-value-{i:03}").into_bytes(),
        ));
    }
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_hash_index_sst(dir.path(), "corrupted-hash-index.sst", &entry_refs);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let mut hash_index_handle = None;
    let mut patched = Vec::new();
    for (_, handle) in sst.take_data_block_entries().unwrap() {
        let raw = read_raw_block(sst.reader(), sst.footer(), handle, true)
            .await
            .unwrap();
        let raw_footer = u32::from_le_bytes(raw.data[raw.data.len() - 4..].try_into().unwrap());
        if raw_footer & 0x8000_0000 == 0 {
            continue;
        }
        hash_index_handle = Some(handle);
        patched = raw.data.to_vec();
        break;
    }

    let data_block_handle = hash_index_handle.expect("fixture should contain a hash-indexed block");
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let num_buckets = u16::from_le_bytes(
        patched[patched.len() - 6..patched.len() - 4]
            .try_into()
            .unwrap(),
    ) as usize;
    let buckets_offset = patched.len() - (num_restarts * 4 + num_buckets + 2 + 4);
    let buckets_start = buckets_offset + num_restarts * 4;
    let buckets_end = buckets_start + num_buckets;
    patched[buckets_start..buckets_end].fill(0x7f);

    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k000", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("corrupted hash index should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart array")),
        "expected malformed hash index error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_data_block_with_out_of_bounds_restart_offset() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "bad-restart-offset.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();

    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let out_of_bounds_restart = (patched.len() - 4) as u32;
    patched[restarts_offset + 8..restarts_offset + 12]
        .copy_from_slice(&out_of_bounds_restart.to_le_bytes());

    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k002", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("out-of-bounds restart offset should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart offset out of bounds")),
        "expected restart offset error, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_rejects_data_block_with_restart_offset_into_entry_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "restart-into-payload-rocksdb.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let payload_offset = target_entry.value_start as u32;
    patched[restarts_offset + 8..restarts_offset + 12]
        .copy_from_slice(&payload_offset.to_le_bytes());
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let err = ingest_sst_and_get_result(&path, b"k002").unwrap_err();
    let message = err.into_string();
    assert!(
        message.contains("Corruption")
            || message.contains("restart")
            || message.contains("Invalid")
            || message.contains("bad"),
        "expected RocksDB corruption for restart offset into payload, got {message}"
    );
}

#[tokio::test]
async fn rejects_data_block_with_restart_offset_into_entry_payload() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "restart-into-payload-local.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let entries = parse_standard_block_entries(&patched);
    let target_entry = &entries[1];
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let payload_offset = target_entry.value_start as u32;
    patched[restarts_offset + 8..restarts_offset + 12]
        .copy_from_slice(&payload_offset.to_le_bytes());
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k002", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("restart offset into payload should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(
            err,
            Error::Format(ref message)
                if message.contains("restart point has non-zero shared length")
                    || message.contains("restart key extends beyond block")
                    || message.contains("restart offset out of bounds")
                    || message.contains("entry extends beyond block")
        ),
        "expected malformed restart error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_data_block_with_truncated_restart_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "bad-restart-key.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();

    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let truncated_restart_offset = (restarts_offset - 3) as u32;
    patched[restarts_offset - 3..restarts_offset].copy_from_slice(&[0, 10, 0]);
    patched[restarts_offset + 8..restarts_offset + 12]
        .copy_from_slice(&truncated_restart_offset.to_le_bytes());

    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k002", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("truncated restart key should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("restart key extends beyond block")),
        "expected restart key truncation error, got {err:?}"
    );
}

#[tokio::test]
async fn rocksdb_accepts_data_block_with_duplicate_restart_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "duplicate-restart-offset-rocksdb.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let duplicate = patched[restarts_offset + 4..restarts_offset + 8].to_vec();
    patched[restarts_offset + 8..restarts_offset + 12].copy_from_slice(&duplicate);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k002");
    assert_eq!(value.as_deref(), Some(&b"value2"[..]));
}

#[tokio::test]
async fn accepts_data_block_with_duplicate_restart_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "duplicate-restart-offset-local.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let duplicate = patched[restarts_offset + 4..restarts_offset + 8].to_vec();
    patched[restarts_offset + 8..restarts_offset + 12].copy_from_slice(&duplicate);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k002", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b"value2"),
        GetResult::Tombstone => {
            panic!("expected value2 despite duplicate restart offset, got tombstone")
        }
        GetResult::NotFound => {
            panic!("expected value2 despite duplicate restart offset, got not found")
        }
    }
}

#[tokio::test]
async fn rocksdb_accepts_data_block_with_out_of_order_restart_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "out-of-order-restarts-rocksdb.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let earlier = patched[restarts_offset..restarts_offset + 4].to_vec();
    patched[restarts_offset + 8..restarts_offset + 12].copy_from_slice(&earlier);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let value = ingest_sst_and_get(&path, b"k002");
    assert_eq!(value.as_deref(), Some(&b"value2"[..]));
}

#[tokio::test]
async fn accepts_data_block_with_out_of_order_restart_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "out-of-order-restarts-local.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        1,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let raw_footer = u32::from_le_bytes(patched[patched.len() - 4..].try_into().unwrap());
    let num_restarts = (raw_footer & 0x7fff_ffff) as usize;
    let restarts_offset = patched.len() - (num_restarts * 4 + 4);
    let earlier = patched[restarts_offset..restarts_offset + 4].to_vec();
    patched[restarts_offset + 8..restarts_offset + 12].copy_from_slice(&earlier);
    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    match block
        .get_with_context(b"k002", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b"value2"),
        GetResult::Tombstone => {
            panic!("expected value2 despite out-of-order restarts, got tombstone")
        }
        GetResult::NotFound => {
            panic!("expected value2 despite out-of-order restarts, got not found")
        }
    }
}

#[tokio::test]
async fn rejects_non_restart_entry_that_extends_beyond_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "bad-entry-length.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        2,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();

    let entries = parse_standard_block_entries(&patched);
    let entry = &entries[1];
    patched[entry.value_len_offset] = 127;

    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("entry extending beyond the block should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("entry extends beyond block")),
        "expected entry length error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_non_restart_entry_with_shared_prefix_longer_than_previous_key() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst_with_options(
        dir.path(),
        "bad-shared-prefix.sst",
        &[
            (b"k000", b"value0"),
            (b"k001", b"value1"),
            (b"k002", b"value2"),
            (b"k003", b"value3"),
        ],
        4096,
        2,
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let raw = read_raw_block(sst.reader(), sst.footer(), data_block_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();

    let entries = parse_standard_block_entries(&patched);
    let entry = &entries[1];
    patched[entry.entry_offset] = 32;

    overwrite_file_range(&path, data_block_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let data_block_handle = sst.take_data_block_entries().unwrap()[0].1;
    let data = read_and_verify_block(sst.reader(), sst.footer(), data_block_handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();

    let err = match block.get_with_context(b"k001", &EntrySizeLimits::unlimited()) {
        Ok(_) => panic!("oversized shared prefix should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("shared prefix")),
        "expected shared-prefix validation error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_partitioned_top_index_with_oversized_shared_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_partitioned_index_sst(dir.path(), "bad-top-index-shared-prefix.sst");

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let raw = read_raw_block(sst.reader(), &footer, footer.index_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();

    let offsets = parse_delta_index_entry_offsets(&patched);
    assert!(
        offsets.len() >= 2,
        "fixture should have at least two top-index entries"
    );
    patched[offsets[1]] = 32;

    overwrite_file_range(&path, footer.index_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("oversized shared prefix in top index should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("shared prefix")),
        "expected shared-prefix validation error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_partition_index_with_oversized_shared_prefix() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_partitioned_index_sst(dir.path(), "bad-partition-index-shared-prefix.sst");

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let top_index_raw = read_raw_block(sst.reader(), &footer, footer.index_handle, true)
        .await
        .unwrap();
    let top_index = Block::new_index(top_index_raw.data, true).unwrap();
    let partition_handles = top_index.all_block_handles().unwrap();
    assert!(
        !partition_handles.is_empty(),
        "fixture should contain at least one partition index block"
    );

    let partition_handle = partition_handles[0];
    let raw = read_raw_block(sst.reader(), &footer, partition_handle, true)
        .await
        .unwrap();
    let mut patched = raw.data.to_vec();
    let offsets = parse_delta_index_entry_offsets(&patched);
    assert!(
        offsets.len() >= 2,
        "fixture should have at least two entries in a partition index block"
    );
    patched[offsets[1]] = 32;

    overwrite_file_range(&path, partition_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("oversized shared prefix in partition index should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("shared prefix")),
        "expected shared-prefix validation error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_range_delete_marker_in_metaindex() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "range-del-marker.sst",
        &[(b"a", b"v1"), (b"b", b"v2"), (b"c", b"v3")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_handle = footer.metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), &footer, metaindex_handle, true)
        .await
        .unwrap();

    let mut patched = metaindex.data.to_vec();
    let props_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.properties")
        .unwrap();

    assert_eq!(props_entry.key_len, 18);
    assert!(props_entry.value_len < 0x80);
    patched[props_entry.non_shared_len_offset] = 17;
    patched[props_entry.value_len_offset] = (props_entry.value_len + 1) as u8;
    patched[props_entry.key_start..props_entry.key_start + 17]
        .copy_from_slice(b"rocksdb.range_del");
    patched.copy_within(
        props_entry.value_start..props_entry.value_start + props_entry.value_len,
        props_entry.key_start + 17,
    );
    patched[props_entry.value_start + props_entry.value_len] = 0;

    overwrite_file_range(&path, metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("range-delete marker should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::RangeDeletionsNotSupported),
        "expected range-delete rejection, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_missing_index_entry_in_metaindex() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing-index-entry.sst");
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_format_version(6);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in [
        (b"a".as_slice(), b"v1".as_slice()),
        (b"b".as_slice(), b"v2".as_slice()),
        (b"c".as_slice(), b"v3".as_slice()),
    ] {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_handle = footer.metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), &footer, metaindex_handle, true)
        .await
        .unwrap();

    let mut patched = metaindex.data.to_vec();
    let index_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.index")
        .unwrap();
    assert_eq!(index_entry.key_len, b"rocksdb.index".len());
    patched[index_entry.key_start..index_entry.key_start + index_entry.key_len]
        .copy_from_slice(b"rocksdb.indez");

    overwrite_file_range(&path, metaindex_handle.offset, &patched);

    assert!(
        parse_standard_block_entries(&patched)
            .into_iter()
            .all(|entry| entry.key != b"rocksdb.index"),
        "patched metaindex should no longer contain rocksdb.index"
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("missing rocksdb.index entry should be rejected"),
        Err(err) => err,
    };
    match err {
        Error::Format(message) => assert!(
            message.contains("metaindex does not contain 'rocksdb.index' entry"),
            "unexpected message: {message}"
        ),
        other => panic!("expected missing-index format error, got {other:?}"),
    }
}

#[tokio::test]
async fn rejects_partitioned_index_without_properties_entry() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing-properties-entry.sst");
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_format_version(6);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in [
        (b"a".as_slice(), b"v1".as_slice()),
        (b"b".as_slice(), b"v2".as_slice()),
        (b"c".as_slice(), b"v3".as_slice()),
    ] {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_handle = footer.metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), &footer, metaindex_handle, true)
        .await
        .unwrap();

    let mut patched = metaindex.data.to_vec();
    let props_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.properties")
        .unwrap();
    patched[props_entry.key_start..props_entry.key_start + props_entry.key_len]
        .copy_from_slice(b"rocksdb.propertiez");

    overwrite_file_range(&path, metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    if let Ok(sst) = SstReader::open(reader).await {
        let (min_key, max_key) = sst.key_range();
        panic!(
            "partitioned index without properties entry should be rejected, got key range {:?}..={:?}",
            min_key, max_key
        );
    }
}

#[test]
fn rocksdb_accepts_flat_index_sst_claiming_partitioned_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "flat-index-claims-partitioned-rocksdb.sst",
        &[(b"a", b"v1"), (b"b", b"v2"), (b"c", b"v3")],
    );

    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let reader = TokioBlockReader::open(&path).await.unwrap();
        let sst = SstReader::open(reader).await.unwrap();
        let footer = sst.footer().clone();
        let metaindex_data =
            read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
                .await
                .unwrap();
        let metaindex = Block::new(metaindex_data).unwrap();
        let props_handle = metaindex
            .seek_block_handle_raw(b"rocksdb.properties")
            .unwrap()
            .unwrap();
        let props = read_raw_block(sst.reader(), &footer, props_handle, true)
            .await
            .unwrap();

        let mut patched = props.data.to_vec();
        let index_type_entry = parse_standard_block_entries(&patched)
            .into_iter()
            .find(|entry| entry.key == b"rocksdb.block.based.table.index.type")
            .unwrap();
        patched[index_type_entry.value_start..index_type_entry.value_start + 4]
            .copy_from_slice(&2_u32.to_le_bytes());
        overwrite_file_range(&path, props_handle.offset, &patched);
    });

    let value = ingest_sst_and_get(&path, b"b");
    assert_eq!(value.as_deref(), Some(&b"v2"[..]));
}

#[tokio::test]
async fn accepts_flat_index_sst_claiming_partitioned_index_like_rocksdb() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "flat-index-claims-partitioned.sst",
        &[(b"a", b"v1"), (b"b", b"v2"), (b"c", b"v3")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched = props.data.to_vec();
    let index_type_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.block.based.table.index.type")
        .unwrap();
    patched[index_type_entry.value_start..index_type_entry.value_start + 4]
        .copy_from_slice(&2_u32.to_le_bytes());
    overwrite_file_range(&path, props_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    let entries = sst.take_data_block_entries().unwrap();
    assert!(
        !entries.is_empty(),
        "mutated SST should still yield data block entries"
    );
}

#[tokio::test]
async fn rejects_zstd_dict_sst_without_dictionary_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for i in 0..128 {
        let key = format!("k{i:03}").into_bytes();
        let value = format!(
            "common-prefix common-prefix trained-dict payload {i:03} repeated repeated repeated repeated"
        )
        .into_bytes();
        entries.push((key, value));
    }
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_zstd_dict_sst(dir.path(), "missing-compression-dict.sst", &entry_refs);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_handle = footer.metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), &footer, metaindex_handle, true)
        .await
        .unwrap();

    let mut patched = metaindex.data.to_vec();
    let dict_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.compression_dict")
        .unwrap();
    patched[dict_entry.key_start..dict_entry.key_start + dict_entry.key_len]
        .copy_from_slice(b"rocksdb.compression_dicu");

    overwrite_file_range(&path, metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("dict-compressed SST without dictionary entry should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Decompression(_) | Error::Format(_)),
        "expected decompression or format error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_lz4_dict_sst_without_dictionary_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
    for i in 0..128 {
        let key = format!("k{i:03}").into_bytes();
        let value = format!(
            "common-prefix common-prefix trained-dict payload {i:03} repeated repeated repeated repeated"
        )
        .into_bytes();
        entries.push((key, value));
    }
    let entry_refs: Vec<(&[u8], &[u8])> = entries
        .iter()
        .map(|(k, v)| (k.as_slice(), v.as_slice()))
        .collect();
    let path = build_lz4_dict_sst(dir.path(), "missing-lz4-compression-dict.sst", &entry_refs);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_handle = footer.metaindex_handle;
    let metaindex = read_raw_block(sst.reader(), &footer, metaindex_handle, true)
        .await
        .unwrap();

    let mut patched = metaindex.data.to_vec();
    let dict_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.compression_dict")
        .unwrap();
    patched[dict_entry.key_start..dict_entry.key_start + dict_entry.key_len]
        .copy_from_slice(b"rocksdb.compression_dicu");

    overwrite_file_range(&path, metaindex_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("dict-compressed SST without dictionary entry should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Decompression(_) | Error::Format(_)),
        "expected decompression or format error, got {err:?}"
    );
}

#[tokio::test]
async fn rejects_unknown_index_type_in_properties_block() {
    let dir = tempfile::tempdir().unwrap();
    let path = build_uncompressed_no_checksum_sst(
        dir.path(),
        "unknown-index-type.sst",
        &[(b"a", b"v1"), (b"b", b"v2"), (b"c", b"v3")],
    );

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let sst = SstReader::open(reader).await.unwrap();
    let footer = sst.footer().clone();
    let metaindex_data =
        read_and_verify_block(sst.reader(), &footer, footer.metaindex_handle, None, true)
            .await
            .unwrap();
    let metaindex = Block::new(metaindex_data).unwrap();
    let props_handle = metaindex
        .seek_block_handle_raw(b"rocksdb.properties")
        .unwrap()
        .unwrap();
    let props = read_raw_block(sst.reader(), &footer, props_handle, true)
        .await
        .unwrap();

    let mut patched = props.data.to_vec();
    let index_type_entry = parse_standard_block_entries(&patched)
        .into_iter()
        .find(|entry| entry.key == b"rocksdb.block.based.table.index.type")
        .unwrap();
    assert_eq!(index_type_entry.value_len, 4);
    patched[index_type_entry.value_start..index_type_entry.value_start + 4]
        .copy_from_slice(&99_u32.to_le_bytes());

    overwrite_file_range(&path, props_handle.offset, &patched);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open(reader).await {
        Ok(_) => panic!("unknown index type should be rejected"),
        Err(err) => err,
    };
    match err {
        Error::Format(message) => assert!(
            message.contains("unsupported index type: 99"),
            "unexpected message: {message}"
        ),
        other => panic!("expected index-type format error, got {other:?}"),
    }
}

/// `open_with_filters(_, false)` skips filter loading: the same file that
/// yields a bloom through `open()` yields none, for both full and
/// partitioned filter layouts.
#[tokio::test]
async fn skipping_filter_load_yields_no_bloom_filter() {
    let dir = tempfile::tempdir().unwrap();
    let entries: Vec<(&[u8], &[u8])> =
        vec![(b"alpha", b"one"), (b"beta", b"two"), (b"gamma", b"three")];
    let full = build_uncompressed_full_filter_sst(dir.path(), "full-filter-skip.sst", &entries);
    let partitioned = build_partitioned_index_sst(dir.path(), "partitioned-filter-skip.sst");

    for path in [&full, &partitioned] {
        let reader = TokioBlockReader::open(path).await.unwrap();
        let mut sst = SstReader::open(reader).await.unwrap();
        assert!(
            sst.take_bloom_filter().is_some(),
            "fixture {path:?} should carry a bloom filter when loaded"
        );

        let reader = TokioBlockReader::open(path).await.unwrap();
        let mut sst = SstReader::open_with_filters(reader, false).await.unwrap();
        assert!(
            sst.take_bloom_filter().is_none(),
            "skipping filter load should leave no bloom filter for {path:?}"
        );
        // The rest of the file is intact: index entries are still extracted.
        let entries = sst.take_data_block_entries().unwrap();
        assert!(!entries.is_empty());
    }
}

/// Property-driven filter rejection is independent of filter loading: a
/// Ribbon-policy SST is rejected at open even when filter blocks are never
/// read.
#[tokio::test]
async fn rejects_ribbon_filter_sst_at_open_when_filter_load_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let owned = ribbon_fixture_entries();
    let borrowed: Vec<(&[u8], &[u8])> = owned
        .iter()
        .map(|(key, value)| (key.as_slice(), value.as_slice()))
        .collect();
    let (_db_path, path) =
        build_flushed_ribbon_filter_sst(dir.path(), "ribbon-filter-skip-local.sst", &borrowed);

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let err = match SstReader::open_with_filters(reader, false).await {
        Ok(_) => panic!("Ribbon filter SST should be rejected even with filter load skipped"),
        Err(err) => err,
    };
    assert!(
        matches!(&err, Error::Format(message) if message.contains("Ribbon filters not supported")),
        "expected Ribbon rejection, got {err:?}"
    );
}

/// An SST written with no filter policy at all (RocksDB's default) opens
/// cleanly, yields no bloom filter — as opposed to a degraded always-true
/// one — and its data still reads back.
#[tokio::test]
async fn sst_without_filter_block_opens_with_no_bloom_and_serves() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("no-filter.sst");
    let opts = Options::default(); // default BlockBasedOptions: no filter policy
    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &opts).unwrap();
    builder.put(b"alpha", b"one").unwrap();
    builder.put(b"beta", b"two").unwrap();
    builder.finish().unwrap();

    let reader = TokioBlockReader::open(&path).await.unwrap();
    let mut sst = SstReader::open(reader).await.unwrap();
    assert!(
        sst.take_bloom_filter().is_none(),
        "file without a filter block must yield no bloom filter"
    );

    let entries = sst.take_data_block_entries().unwrap();
    let (_, handle) = entries.first().expect("expected a data block");
    let data = read_and_verify_block(sst.reader(), sst.footer(), *handle, None, true)
        .await
        .unwrap();
    let block = Block::new(data).unwrap();
    match block
        .get_with_context(b"alpha", &EntrySizeLimits::unlimited())
        .unwrap()
    {
        GetResult::Found(value) => assert_eq!(value.as_ref(), b"one"),
        GetResult::Tombstone => panic!("expected value for 'alpha', got tombstone"),
        GetResult::NotFound => panic!("expected value for 'alpha', got not found"),
    }
}
