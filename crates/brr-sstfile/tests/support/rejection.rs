use std::fs::{self, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use rocksdb::{
    BlockBasedOptions, ChecksumType, DBCompressionType, FlushOptions, Options, SliceTransform, DB,
};

pub(crate) fn build_uncompressed_no_checksum_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> PathBuf {
    build_uncompressed_no_checksum_sst_with_block_size(dir, name, entries, 4096)
}

pub(crate) fn build_uncompressed_no_checksum_sst_with_block_size(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    block_size: usize,
) -> PathBuf {
    build_uncompressed_no_checksum_sst_with_options(dir, name, entries, block_size, 16)
}

pub(crate) fn build_uncompressed_no_checksum_sst_with_options(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    block_size: usize,
    block_restart_interval: i32,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    block_options.set_block_size(block_size);
    block_options.set_block_restart_interval(block_restart_interval);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap()
}

pub(crate) fn build_crc32c_sst_with_block_size(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    block_size: usize,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(4096);
    block_options.set_block_size(block_size);
    block_options.set_checksum_type(ChecksumType::CRC32c);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn build_uncompressed_full_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> PathBuf {
    build_full_filter_sst(dir, name, entries, ChecksumType::NoChecksum)
}

pub(crate) fn build_crc32c_full_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> PathBuf {
    build_full_filter_sst(dir, name, entries, ChecksumType::CRC32c)
}

fn build_full_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    checksum_type: ChecksumType,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_checksum_type(checksum_type);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn build_flushed_prefix_only_full_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    prefix_len: usize,
) -> (PathBuf, PathBuf) {
    let db_path = dir.join(format!("{name}.db"));
    let mut options = Options::default();
    options.create_if_missing(true);
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_whole_key_filtering(false);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_prefix_extractor(SliceTransform::create_fixed_prefix(prefix_len));
    options.set_compression_type(DBCompressionType::None);

    let db = DB::open(&options, &db_path).unwrap();
    for (key, value) in entries {
        db.put(key, value).unwrap();
    }
    let mut flush_options = FlushOptions::default();
    flush_options.set_wait(true);
    db.flush_opt(&flush_options).unwrap();
    let live_files = db.live_files().unwrap();
    assert_eq!(
        live_files.len(),
        1,
        "expected a single flushed prefix-only SST, got {live_files:?}"
    );
    let sst_path = find_file_by_name(&db_path, &live_files[0].name)
        .unwrap_or_else(|| panic!("failed to locate live SST {}", live_files[0].name));
    drop(db);
    (db_path, sst_path)
}

pub(crate) fn build_flushed_prefix_only_partitioned_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    prefix_len: usize,
) -> (PathBuf, PathBuf) {
    let db_path = dir.join(format!("{name}.db"));
    let mut options = Options::default();
    options.create_if_missing(true);
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(128);
    block_options.set_block_size(128);
    block_options.set_index_block_restart_interval(2);
    block_options.set_whole_key_filtering(false);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_prefix_extractor(SliceTransform::create_fixed_prefix(prefix_len));
    options.set_compression_type(DBCompressionType::None);

    let db = DB::open(&options, &db_path).unwrap();
    for (key, value) in entries {
        db.put(key, value).unwrap();
    }
    let mut flush_options = FlushOptions::default();
    flush_options.set_wait(true);
    db.flush_opt(&flush_options).unwrap();
    let live_files = db.live_files().unwrap();
    assert_eq!(
        live_files.len(),
        1,
        "expected a single flushed prefix-only partitioned SST, got {live_files:?}"
    );
    let sst_path = find_file_by_name(&db_path, &live_files[0].name)
        .unwrap_or_else(|| panic!("failed to locate live SST {}", live_files[0].name));
    drop(db);
    (db_path, sst_path)
}

pub(crate) fn build_flushed_noop_prefix_full_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> (PathBuf, PathBuf) {
    let db_path = dir.join(format!("{name}.db"));
    let mut options = Options::default();
    options.create_if_missing(true);
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_whole_key_filtering(false);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_prefix_extractor(SliceTransform::create_noop());
    options.set_compression_type(DBCompressionType::None);

    let db = DB::open(&options, &db_path).unwrap();
    for (key, value) in entries {
        db.put(key, value).unwrap();
    }
    let mut flush_options = FlushOptions::default();
    flush_options.set_wait(true);
    db.flush_opt(&flush_options).unwrap();
    let live_files = db.live_files().unwrap();
    assert_eq!(
        live_files.len(),
        1,
        "expected a single flushed noop-prefix SST, got {live_files:?}"
    );
    let sst_path = find_file_by_name(&db_path, &live_files[0].name)
        .unwrap_or_else(|| panic!("failed to locate live SST {}", live_files[0].name));
    drop(db);
    (db_path, sst_path)
}

pub(crate) fn build_flushed_ribbon_filter_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
) -> (PathBuf, PathBuf) {
    let db_path = dir.join(format!("{name}.db"));
    let mut options = Options::default();
    options.create_if_missing(true);
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_ribbon_filter(10.0);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let db = DB::open(&options, &db_path).unwrap();
    for (key, value) in entries {
        db.put(key, value).unwrap();
    }
    let mut flush_options = FlushOptions::default();
    flush_options.set_wait(true);
    db.flush_opt(&flush_options).unwrap();
    let live_files = db.live_files().unwrap();
    assert_eq!(
        live_files.len(),
        1,
        "expected a single flushed Ribbon SST, got {live_files:?}"
    );
    let sst_path = find_file_by_name(&db_path, &live_files[0].name)
        .unwrap_or_else(|| panic!("failed to locate live SST {}", live_files[0].name));
    drop(db);
    (db_path, sst_path)
}

fn find_file_by_name(root: &Path, target_name: &str) -> Option<PathBuf> {
    let target_name = Path::new(target_name).file_name()?.to_owned();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(&dir).ok()? {
            let entry = entry.ok()?;
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if path.file_name().is_some_and(|name| name == target_name) {
                return Some(path);
            }
        }
    }
    None
}

pub(crate) fn build_uncompressed_no_checksum_sst_with_tombstone(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    builder.put(b"a", b"v1").unwrap();
    builder.delete(b"b").unwrap();
    builder.put(b"c", b"v3").unwrap();
    builder.finish().unwrap();
    path
}

pub(crate) fn build_compressed_no_checksum_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    compression: DBCompressionType,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_block_size(128);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(compression);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn build_hash_index_sst(dir: &Path, name: &str, entries: &[(&[u8], &[u8])]) -> PathBuf {
    build_hash_index_sst_with_options(dir, name, entries, 128, 16)
}

pub(crate) fn build_hash_index_sst_with_options(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    block_size: usize,
    block_restart_interval: i32,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_data_block_index_type(rocksdb::DataBlockIndexType::BinaryAndHash);
    block_options.set_data_block_hash_ratio(0.75);
    block_options.set_block_size(block_size);
    block_options.set_block_restart_interval(block_restart_interval);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn build_partitioned_index_sst(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_bloom_filter(10.0, false);
    block_options.set_partition_filters(true);
    block_options.set_metadata_block_size(128);
    block_options.set_block_size(128);
    block_options.set_index_block_restart_interval(2);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::None);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for i in 0..96 {
        let key = format!("k{i:03}");
        let value = vec![b'z'; 64];
        builder.put(key.as_bytes(), &value).unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn build_zstd_dict_sst(dir: &Path, name: &str, entries: &[(&[u8], &[u8])]) -> PathBuf {
    build_dict_compressed_sst(dir, name, entries, DBCompressionType::Zstd)
}

pub(crate) fn build_lz4_dict_sst(dir: &Path, name: &str, entries: &[(&[u8], &[u8])]) -> PathBuf {
    build_dict_compressed_sst(dir, name, entries, DBCompressionType::Lz4)
}

pub(crate) fn build_dict_compressed_sst(
    dir: &Path,
    name: &str,
    entries: &[(&[u8], &[u8])],
    compression: DBCompressionType,
) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::BinarySearch);
    block_options.set_checksum_type(ChecksumType::NoChecksum);
    block_options.set_block_size(128);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(compression);
    options.set_compression_options(-14, 6, 0, 16384);
    options.set_zstd_max_train_bytes(65536);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for (key, value) in entries {
        builder.put(key, value).unwrap();
    }
    builder.finish().unwrap();
    path
}

/// An SST with every kind of block that open reads apart from filters,
/// including several index partitions.
pub(crate) fn build_crc32c_dict_partitioned_index_sst(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    let mut options = Options::default();
    let mut block_options = BlockBasedOptions::default();
    block_options.set_index_type(rocksdb::BlockBasedIndexType::TwoLevelIndexSearch);
    block_options.set_metadata_block_size(128);
    block_options.set_block_size(128);
    block_options.set_checksum_type(ChecksumType::CRC32c);
    options.set_block_based_table_factory(&block_options);
    options.set_compression_type(DBCompressionType::Zstd);
    options.set_compression_options(-14, 6, 0, 16384);
    options.set_zstd_max_train_bytes(65536);

    let mut builder = brr_testutil::sst::SstBuilder::new(&path, &options).unwrap();
    for i in 0..128 {
        let value = format!("common-prefix trained-dict payload {i:03} repeated repeated repeated");
        builder
            .put(format!("k{i:03}").as_bytes(), value.as_bytes())
            .unwrap();
    }
    builder.finish().unwrap();
    path
}

pub(crate) fn overwrite_file_range(path: &Path, offset: u64, bytes: &[u8]) {
    let mut file = OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(offset)).unwrap();
    file.write_all(bytes).unwrap();
    file.flush().unwrap();
}

pub(crate) fn decode_varint64(data: &[u8]) -> Option<(u64, usize)> {
    let mut result = 0_u64;
    let mut shift = 0_u32;
    for (i, &byte) in data.iter().take(10).enumerate() {
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((result, i + 1));
        }
        shift += 7;
    }
    None
}

pub(crate) fn encode_varint64(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let mut byte = (value & 0x7f) as u8;
        value >>= 7;
        if value != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if value == 0 {
            break;
        }
    }
    out
}

pub(crate) fn decode_block_handle(data: &[u8]) -> Option<(u64, u64)> {
    let (offset, first_len) = decode_varint64(data)?;
    let (size, _) = decode_varint64(&data[first_len..])?;
    Some((offset, size))
}

pub(crate) fn decode_block_handle_with_len(data: &[u8]) -> Option<((u64, u64), usize)> {
    let (offset, first_len) = decode_varint64(data)?;
    let (size, second_len) = decode_varint64(&data[first_len..])?;
    Some(((offset, size), first_len + second_len))
}

pub(crate) fn decode_varsignedint64(data: &[u8]) -> Option<(i64, usize)> {
    let (encoded, len) = decode_varint64(data)?;
    let value = ((encoded >> 1) as i64) ^ (-((encoded & 1) as i64));
    Some((value, len))
}

pub(crate) struct RawEntry {
    pub(crate) entry_offset: usize,
    pub(crate) key: Vec<u8>,
    pub(crate) non_shared_len_offset: usize,
    pub(crate) value_len_offset: usize,
    pub(crate) key_start: usize,
    pub(crate) key_len: usize,
    pub(crate) value_start: usize,
    pub(crate) value_len: usize,
}

pub(crate) struct RawDeltaIndexEntry {
    pub(crate) shared_len: usize,
    pub(crate) key_start: usize,
    pub(crate) value_start: usize,
}

pub(crate) fn parse_standard_block_entries(data: &[u8]) -> Vec<RawEntry> {
    let num_restarts = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap()) as usize;
    let entries_end = data.len() - (num_restarts * 4 + 4);

    let mut entries = Vec::new();
    let mut offset = 0;
    let mut key = Vec::new();
    while offset < entries_end {
        let (shared_len, n1) = decode_varint64(&data[offset..]).unwrap();
        let non_shared_len_offset = offset + n1;
        let (non_shared_len, n2) = decode_varint64(&data[non_shared_len_offset..]).unwrap();
        let value_len_offset = non_shared_len_offset + n2;
        let (value_len, n3) = decode_varint64(&data[value_len_offset..]).unwrap();

        let key_start = value_len_offset + n3;
        let key_len = non_shared_len as usize;
        let value_start = key_start + key_len;
        let value_len = value_len as usize;
        let next_offset = value_start + value_len;

        key.truncate(shared_len as usize);
        key.extend_from_slice(&data[key_start..key_start + key_len]);

        entries.push(RawEntry {
            entry_offset: offset,
            key: key.clone(),
            non_shared_len_offset,
            value_len_offset,
            key_start,
            key_len,
            value_start,
            value_len,
        });
        offset = next_offset;
    }

    entries
}

pub(crate) fn parse_delta_index_entry_offsets(data: &[u8]) -> Vec<usize> {
    let num_restarts = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap()) as usize;
    let entries_end = data.len() - (num_restarts * 4 + 4);

    let mut offsets = Vec::new();
    let mut offset = 0;
    while offset < entries_end {
        offsets.push(offset);
        let (shared_len, n1) = decode_varint64(&data[offset..]).unwrap();
        let (non_shared_len, n2) = decode_varint64(&data[offset + n1..]).unwrap();
        let key_start = offset + n1 + n2;
        let value_start = key_start + non_shared_len as usize;
        let value_len = if shared_len == 0 {
            decode_block_handle_with_len(&data[value_start..])
                .unwrap()
                .1
        } else {
            decode_varsignedint64(&data[value_start..]).unwrap().1
        };
        offset = value_start + value_len;
    }
    offsets
}

pub(crate) fn parse_delta_index_entries(data: &[u8]) -> Vec<RawDeltaIndexEntry> {
    let num_restarts = u32::from_le_bytes(data[data.len() - 4..].try_into().unwrap()) as usize;
    let entries_end = data.len() - (num_restarts * 4 + 4);

    let mut entries = Vec::new();
    let mut offset = 0;
    while offset < entries_end {
        let (shared_len, n1) = decode_varint64(&data[offset..]).unwrap();
        let shared_len = shared_len as usize;
        let non_shared_len_offset = offset + n1;
        let (non_shared_len, n2) = decode_varint64(&data[non_shared_len_offset..]).unwrap();
        let key_start = non_shared_len_offset + n2;
        let key_len = non_shared_len as usize;
        let value_start = key_start + key_len;
        let value_len = if shared_len == 0 {
            decode_block_handle_with_len(&data[value_start..])
                .unwrap()
                .1
        } else {
            decode_varsignedint64(&data[value_start..]).unwrap().1
        };
        offset = value_start + value_len;

        entries.push(RawDeltaIndexEntry {
            shared_len,
            key_start,
            value_start,
        });
    }

    entries
}
