use super::*;
use bytes::Bytes;
use proptest::prelude::*;

/// Build a bloom filter block in the new (RocksDB 8.x+) format.
fn build_new_format_block(num_lines: u32, num_probes: u8, fill_byte: u8) -> Vec<u8> {
    let data_len = num_lines as usize * 64;
    let mut block = vec![fill_byte; data_len];
    block.push(0xFF); // marker for newer bloom
    block.push(0x00); // sub_impl = FastLocalBloom
    block.push(num_probes & 31); // block_and_probes (64-byte blocks = top 3 bits 0)
    block.push(0x00); // reserved
    block.push(0x00); // reserved
    block
}

/// Build a bloom filter block in the legacy format.
fn build_legacy_format_block(num_lines: u32, num_probes: u8, fill_byte: u8) -> Vec<u8> {
    build_legacy_format_block_with_line_bytes(num_lines, 64, num_probes, fill_byte)
}

fn build_legacy_format_block_with_line_bytes(
    num_lines: u32,
    line_bytes: usize,
    num_probes: u8,
    fill_byte: u8,
) -> Vec<u8> {
    let data_len = num_lines as usize * line_bytes;
    let mut block = vec![fill_byte; data_len];
    block.push(num_probes);
    block.extend_from_slice(&num_lines.to_le_bytes());
    block
}

fn legacy_insert_key(
    data: &mut [u8],
    num_lines: u32,
    log2_cache_line_bytes: u8,
    key: &[u8],
    num_probes: u8,
) {
    let mut h = legacy_bloom_hash(key);
    let delta = h.rotate_right(17);
    let line_bytes = 1usize << log2_cache_line_bytes;
    let line_idx = (h % num_lines) as usize;
    let line_start = line_idx * line_bytes;
    let log2_cache_line_bits = log2_cache_line_bytes as u32 + 3;
    let line = &mut data[line_start..line_start + line_bytes];

    for _ in 0..num_probes {
        let bit_pos = h & ((1u32 << log2_cache_line_bits) - 1);
        let byte_idx = (bit_pos / 8) as usize;
        let bit_mask = 1u8 << (bit_pos % 8);
        line[byte_idx] |= bit_mask;
        h = h.wrapping_add(delta);
    }
}

#[test]
fn test_parse_new_format() {
    let block = build_new_format_block(4, 7, 0);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert_eq!(filter.num_lines, 4);
    assert_eq!(filter.num_probes, 7);
    assert_eq!(filter.data.len(), 256);
}

#[test]
fn test_parse_legacy_format() {
    let block = build_legacy_format_block(4, 6, 0);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert_eq!(filter.num_lines, 4);
    assert_eq!(filter.num_probes, 6);
    assert_eq!(filter.data.len(), 256);
}

#[test]
fn test_parse_legacy_format_with_non_native_cache_line_size() {
    let block = build_legacy_format_block_with_line_bytes(8, 32, 6, 0);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert_eq!(filter.num_lines, 8);
    assert_eq!(filter.num_probes, 6);
    assert_eq!(filter.data.len(), 256);
}

#[test]
fn test_parse_legacy_format_rejects_non_power_of_two_cache_line_size() {
    let block = build_legacy_format_block_with_line_bytes(3, 48, 6, 0);
    let err = match BloomFilter::from_block(Bytes::from(block)) {
        Ok(_) => panic!("non power-of-two cache line size should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("not a power of two")),
        "unexpected error: {err:?}"
    );
}

/// The vectors of `HashTest.Values` in RocksDB 10.4.2's `util/hash_test.cc`,
/// which use the bloom hash's seed.
#[test]
fn test_legacy_bloom_hash_matches_rocksdb() {
    let vectors: &[(&[u8], u32)] = &[
        (b"", 3_164_544_308),
        (b"\x08", 422_599_524),
        (b"\x17", 3_168_152_998),
        (b"\x9a", 3_195_034_349),
        (b"\x1c", 2_651_681_383),
        (b"\x4d\x76", 2_447_836_956),
        (b"\x52\xd5", 3_854_228_105),
        (b"\x91\xf7", 31_066_776),
        (b"\xd6\x27", 1_806_091_603),
        (b"\x30\x46\x0b", 3_808_221_797),
        (b"\x56\xdc\xd6", 2_157_698_265),
        (b"\xd4\x52\x33", 1_721_992_661),
        (b"\x6a\xb5\xf4", 2_469_105_222),
        (b"\x67\x53\x81\x1c", 118_283_265),
        (b"\x69\xb8\xc0\x88", 3_416_318_611),
        (b"\x1e\x84\xaf\x2d", 3_315_003_572),
        (b"\x46\xdc\x54\xbe", 447_346_355),
        (b"\xd0\x7a\x6e\xea\x56", 4_255_445_370),
        (b"\x86\x83\xd5\xa4\xd8", 2_390_603_402),
        (b"\xb7\x46\xbb\x77\xce", 2_048_907_743),
        (b"\x6c\xa8\xbc\xe5\x99", 2_177_978_500),
        (b"\x5c\x5e\xe1\xa0\x73\x81", 1_036_846_008),
        (b"\x08\x5d\x73\x1c\xe5\x2e", 229_980_482),
        (b"\x42\xfb\xf2\x52\xb4\x10", 3_655_585_422),
        (b"\x73\xe1\xff\x56\x9c\xce", 3_502_708_029),
        (b"\x5c\xbe\x97\x75\x54\x9a\x52", 815_120_748),
        (b"\x16\x82\x39\x49\x88\x2b\x36", 3_056_033_698),
        (b"\x59\x77\xf0\xa7\x24\xf4\x78", 587_205_227),
        (b"\xd3\xa5\x7c\x0e\xc0\x02\x07", 2_030_937_252),
        (b"\x31\x1b\x98\x75\x96\x22\xd3\x9a", 469_635_402),
        (b"\x38\xd6\xf7\x28\x20\xb4\x8a\xe9", 3_530_274_698),
        (b"\xbb\x18\x5d\xf4\x12\x03\xf7\x99", 1_974_545_809),
        (b"\x80\xd4\x3b\x3b\xae\x22\xa2\x78", 3_563_570_120),
        (b"\x1a\xb5\xd0\xfe\xab\xc3\x61\xb2\x99", 2_706_087_434),
        (b"\x8e\x4a\xc3\x18\x20\x2f\x06\xe6\x3c", 1_534_654_151),
        (b"\xb6\xc0\xdd\x05\x3f\xc4\x86\x4c\xef", 2_355_554_696),
        (b"\x9a\x5f\x78\x0d\xaf\x50\xe1\x1f\x55", 1_400_800_912),
        (b"\x22\x6f\x39\x1f\xf8\xdd\x4f\x52\x17\x94", 3_420_325_137),
        (b"\x32\x89\x2a\x75\x48\x3a\x4a\x02\x69\xdd", 3_427_803_584),
        (b"\x06\x92\x5c\xf4\x88\x0e\x7e\x68\x38\x3e", 1_152_407_945),
        (b"\xbd\x2c\x63\x38\xbf\xe9\x78\xb7\xbf\x15", 3_382_479_516),
    ];
    for (key, hash) in vectors {
        assert_eq!(legacy_bloom_hash(key), *hash, "key={key:02x?}");
    }
}

#[test]
fn test_legacy_filter_matches_inserted_key() {
    let mut block = build_legacy_format_block(4, 6, 0);
    let data_len = block.len() - METADATA_LEN;
    legacy_insert_key(&mut block[..data_len], 4, 6, b"legacy-key", 6);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert!(filter.may_contain(b"legacy-key"));
    assert!(!filter.may_contain(b"different-key"));
}

#[test]
fn test_legacy_filter_matches_inserted_key_with_non_native_cache_line_size() {
    let mut block = build_legacy_format_block_with_line_bytes(8, 32, 5, 0);
    let data_len = block.len() - METADATA_LEN;
    legacy_insert_key(&mut block[..data_len], 8, 5, b"legacy-32-byte-line", 5);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert!(filter.may_contain(b"legacy-32-byte-line"));
    assert!(!filter.may_contain(b"different-key"));
}

#[test]
fn test_parse_too_short() {
    assert!(BloomFilter::from_block(Bytes::from(vec![0; 3])).is_err());
}

#[test]
fn test_parse_new_format_bad_sub_impl() {
    let mut block = build_new_format_block(1, 7, 0);
    block[64 + 1] = 0x01; // invalid sub_impl
    assert!(BloomFilter::from_block(Bytes::from(block)).is_err());
}

#[test]
fn test_parse_new_format_bad_probes() {
    // num_probes = 0 is reserved
    let block = build_new_format_block(1, 0, 0);
    assert!(BloomFilter::from_block(Bytes::from(block)).is_err());
}

#[test]
fn test_parse_rejects_unknown_format_marker() {
    let mut block = build_new_format_block(1, 7, 0);
    block[64] = 0;
    let err = match BloomFilter::from_block(Bytes::from(block)) {
        Ok(_) => panic!("unknown format marker should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("format marker")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_new_format_rejects_non_64_byte_block_size() {
    let mut block = build_new_format_block(1, 7, 0);
    block[64 + 2] = (1 << 5) | 7;
    let err = match BloomFilter::from_block(Bytes::from(block)) {
        Ok(_) => panic!("unsupported bloom block size should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("block size")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_new_format_rejects_unaligned_data_region() {
    for data_len in [63, 65, 127] {
        let mut block = vec![0u8; data_len];
        block.extend_from_slice(&[0xFF, 0x00, 7, 0x00, 0x00]);
        let err = match BloomFilter::from_block(Bytes::from(block)) {
            Ok(_) => panic!("{data_len}-byte bloom payload should be rejected"),
            Err(err) => err,
        };
        assert!(
            matches!(err, Error::Format(ref message) if message.contains("cache lines")),
            "unexpected error: {err:?}"
        );
    }
}

#[test]
fn test_parse_new_format_rejects_reserved_bytes() {
    let mut block = build_new_format_block(1, 7, 0);
    block[64 + 3] = 1;
    let err = match BloomFilter::from_block(Bytes::from(block)) {
        Ok(_) => panic!("non-zero reserved bytes should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("reserved")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_parse_legacy_data_length_mismatch() {
    // Claim 2 lines but provide 96 bytes of data, which implies a
    // non-power-of-two 48-byte cache line size and should be rejected.
    let mut block = vec![0u8; 96];
    block.push(6); // num_probes
    block.extend_from_slice(&2u32.to_le_bytes()); // num_lines = 2
    assert!(BloomFilter::from_block(Bytes::from(block)).is_err());
}

#[test]
fn test_all_zeros_filter_rejects_everything() {
    let block = build_new_format_block(4, 7, 0x00);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert!(!filter.may_contain(b"any_key"));
    assert!(!filter.may_contain(b"another_key"));
    assert!(!filter.may_contain(b""));
}

#[test]
fn test_all_ones_filter_accepts_everything() {
    let block = build_new_format_block(4, 7, 0xFF);
    let filter = BloomFilter::from_block(Bytes::from(block)).unwrap();
    assert!(filter.may_contain(b"any_key"));
    assert!(filter.may_contain(b"another_key"));
    assert!(filter.may_contain(b""));
}

/// A FastLocal filter block written by RocksDB (`gen_fuzz_seeds`,
/// `write_bloom_sst`) for the keys `key:00000000`..`key:00000199`, 10 bits per
/// key. It spans four cache lines, so probes must pick the right line and bits
/// in a filter whose bits are actually sparse; the uniform fixtures above can't
/// tell a correct probe from one that always reads line zero.
const ROCKSDB_FULL_FILTER: &[u8] = include_bytes!("../../fuzz/seeds/bloom/full_0.bin");

#[test]
fn test_rocksdb_built_filter_has_no_false_negatives_and_rejects_nonmembers() {
    assert_eq!(
        ROCKSDB_FULL_FILTER.len(),
        4 * 64 + 5,
        "fixture is four lines"
    );
    let filter = BloomFilter::from_block(Bytes::from_static(ROCKSDB_FULL_FILTER)).unwrap();
    for i in 0..200u32 {
        let key = format!("key:{i:08}");
        assert!(
            filter.may_contain(key.as_bytes()),
            "false negative for {key}"
        );
    }
    // ~1% false positives at 10 bits per key; a probe reading the wrong line or
    // bit would let far more through (or reject members above).
    let accepted = (200..400u32)
        .filter(|i| filter.may_contain(format!("key:{i:08}").as_bytes()))
        .count();
    assert!(accepted <= 10, "{accepted} of 200 nonmembers accepted");
}

#[test]
fn test_fastrange32() {
    assert_eq!(fastrange32(0, 100), 0);
    assert_eq!(fastrange32(u32::MAX, 100), 99);
    // Midpoint should be ~50
    let mid = fastrange32(u32::MAX / 2, 100);
    assert!((49..=50).contains(&mid));
}

#[test]
fn test_partitioned_routing() {
    // Create partitions with all-ones filters (accept everything)
    let filter_accept =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0xFF))).unwrap();
    // Create a partition with all-zeros filter (reject everything)
    let filter_reject =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0x00))).unwrap();

    let bloom = SstBloomFilter::partitioned(vec![
        (
            b"key_b".to_vec(),
            PartitionBloomFilter::Parsed(filter_reject.clone()),
        ),
        (
            b"key_d".to_vec(),
            PartitionBloomFilter::Parsed(filter_accept.clone()),
        ),
        (
            b"key_f".to_vec(),
            PartitionBloomFilter::Parsed(filter_reject.clone()),
        ),
    ]);

    // "key_a" < "key_b" → routes to partition 0 (reject)
    assert!(!bloom.may_contain(b"key_a"));
    // "key_b" == "key_b" → routes to partition 0 (reject)
    assert!(!bloom.may_contain(b"key_b"));
    // "key_c" < "key_d" → routes to partition 1 (accept)
    assert!(bloom.may_contain(b"key_c"));
    // "key_d" → routes to partition 1 (accept)
    assert!(bloom.may_contain(b"key_d"));
    // "key_e" < "key_f" → routes to partition 2 (reject)
    assert!(!bloom.may_contain(b"key_e"));
    // "key_z" > all separators → check last partition, matching RocksDB.
    assert!(!bloom.may_contain(b"key_z"));
}

#[test]
fn test_partitioned_routing_uses_last_partition_beyond_all_separators() {
    let filter_reject =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0x00))).unwrap();
    let filter_accept =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0xFF))).unwrap();

    let bloom = SstBloomFilter::partitioned(vec![
        (
            b"key_b".to_vec(),
            PartitionBloomFilter::Parsed(filter_reject),
        ),
        (
            b"key_d".to_vec(),
            PartitionBloomFilter::Parsed(filter_accept),
        ),
    ]);

    assert!(bloom.may_contain(b"key_z"));
}

#[test]
fn test_empty_partitioned_filter() {
    let bloom = SstBloomFilter::partitioned(vec![]);
    // Empty partitioned filter is permissive
    assert!(bloom.may_contain(b"anything"));
}

#[test]
fn test_full_wrapper_dispatch_and_heap_size() {
    let filter = BloomFilter::from_block(Bytes::from(build_new_format_block(2, 7, 0xFF))).unwrap();
    let raw_size = filter.data.len();
    let bloom = SstBloomFilter::full(filter);

    assert!(bloom.may_contain(b"any_key"));
    assert_eq!(bloom.heap_size(), raw_size);
}

#[test]
fn test_partitioned_heap_size_includes_separators() {
    let filter_a =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0xFF))).unwrap();
    let filter_b =
        BloomFilter::from_block(Bytes::from(build_new_format_block(2, 7, 0x00))).unwrap();
    let expected = b"key_b".len()
        + filter_a.data.len()
        + b"key_d".len()
        + filter_b.data.len()
        + 2 * std::mem::size_of::<u64>()
        + b"key_".len();

    let bloom = SstBloomFilter::partitioned(vec![
        (b"key_b".to_vec(), PartitionBloomFilter::Parsed(filter_a)),
        (b"key_d".to_vec(), PartitionBloomFilter::Parsed(filter_b)),
    ]);

    assert_eq!(bloom.heap_size(), expected);
}

#[test]
fn test_rocksdb_compatible_block_without_filter_bits_is_always_false() {
    // The 5-byte blocks are complete metadata: zeros, a new-format marker, a
    // Ribbon marker and a legacy probe count. None may reach its own parser.
    let blocks: [&[u8]; 6] = [
        &[0],
        &[0; 4],
        &[0; 5],
        &[0xff, 0, 6, 0, 0],
        &[0xfe, 0, 6, 0, 0],
        &[6, 1, 0, 0, 0],
    ];
    for block in blocks {
        let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from_static(block));
        match compat {
            Ok(CompatBloomFilter::AlwaysFalse(reason)) => {
                assert_eq!(reason, "bloom filter block has no filter bits");
            }
            _ => panic!("{block:?} should become always-false"),
        }
    }
}

#[test]
fn test_rocksdb_compatible_empty_block_is_always_true() {
    match BloomFilter::from_block_rocksdb_compatible(Bytes::new()).unwrap() {
        CompatBloomFilter::AlwaysTrue(reason) => assert_eq!(reason, "empty bloom filter block"),
        _ => panic!("empty bloom block should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_new_format_invalid_probes_is_always_true() {
    let compat =
        BloomFilter::from_block_rocksdb_compatible(Bytes::from(build_new_format_block(1, 0, 0xff)))
            .unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("num_probes"));
        }
        _ => panic!("invalid new-format probe count should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_new_format_unsupported_sub_impl_is_always_true() {
    let mut block = build_new_format_block(1, 7, 0xff);
    block[64 + 1] = 0x01;
    let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)).unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("sub_impl/block size"));
        }
        _ => panic!("unsupported new-format sub-impl should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_new_format_non_64_block_size_is_always_true() {
    let mut block = build_new_format_block(1, 7, 0xff);
    block[64 + 2] = (1 << 5) | 7;
    let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)).unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("sub_impl/block size"));
        }
        _ => panic!("non-64 new-format block size should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_legacy_geometry_mismatch_is_always_true() {
    let mut block = build_legacy_format_block(2, 6, 0xff);
    let len = block.len();
    block[len - 4..].copy_from_slice(&3_u32.to_le_bytes());
    let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)).unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("legacy bloom geometry"));
        }
        _ => panic!("legacy geometry mismatch should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_legacy_non_power_of_two_line_size_is_always_true() {
    let block = build_legacy_format_block_with_line_bytes(3, 48, 6, 0xff);
    let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)).unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("cache line size"));
        }
        _ => panic!("legacy non-power-of-two line size should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_unknown_negative_marker_is_always_true() {
    let mut block = vec![0u8; 64];
    block.push(0xfd);
    block.extend_from_slice(&1_u32.to_le_bytes());
    let compat = BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)).unwrap();
    match compat {
        CompatBloomFilter::AlwaysTrue(reason) => {
            assert!(reason.contains("future-safe bloom format marker"));
        }
        _ => panic!("unknown negative marker should become always-true"),
    }
}

#[test]
fn test_rocksdb_compatible_ribbon_marker_is_rejected() {
    let mut block = vec![0u8; 64];
    block.push(0xfe);
    block.extend_from_slice(&1_u32.to_le_bytes());
    let err = match BloomFilter::from_block_rocksdb_compatible(Bytes::from(block)) {
        Ok(_) => panic!("Ribbon marker should be rejected"),
        Err(err) => err,
    };
    assert!(
        matches!(err, Error::Format(ref message) if message.contains("Ribbon filters not supported")),
        "unexpected error: {err:?}"
    );
}

#[test]
fn test_wrapper_always_true_and_false_have_zero_heap_and_expected_semantics() {
    let always_true = SstBloomFilter::always_true();
    let always_false = SstBloomFilter::always_false();

    assert_eq!(always_true.heap_size(), 0);
    assert_eq!(always_false.heap_size(), 0);
    assert!(always_true.may_contain(b"any-key"));
    assert!(!always_false.may_contain(b"any-key"));
}

#[test]
fn test_partitioned_wrapper_supports_per_partition_compat_fallbacks() {
    let filter_accept =
        BloomFilter::from_block(Bytes::from(build_new_format_block(1, 7, 0xFF))).unwrap();
    let bloom = SstBloomFilter::partitioned(vec![
        (b"key_b".to_vec(), PartitionBloomFilter::AlwaysFalse),
        (
            b"key_d".to_vec(),
            PartitionBloomFilter::Parsed(filter_accept),
        ),
        (b"key_f".to_vec(), PartitionBloomFilter::AlwaysTrue),
    ]);

    assert!(!bloom.may_contain(b"key_a"));
    assert!(bloom.may_contain(b"key_c"));
    assert!(bloom.may_contain(b"key_e"));
}

/// Compare the selected partition itself, not just the final Bloom decision:
/// two permissive filters could otherwise hide an incorrect routing boundary.
fn assert_partition_routing(separators: &[Vec<u8>], queries: &[Vec<u8>]) {
    let filter = PartitionedBloomFilter::new(
        separators
            .iter()
            .enumerate()
            .map(|(i, key)| {
                (
                    key.clone(),
                    if i % 2 == 0 {
                        PartitionBloomFilter::AlwaysFalse
                    } else {
                        PartitionBloomFilter::AlwaysTrue
                    },
                )
            })
            .collect(),
    );
    let wrapper = SstBloomFilter(SstBloomFilterInner::Partitioned(filter.clone()));
    for key in queries {
        let expected = (!separators.is_empty()).then(|| {
            separators
                .partition_point(|sep| sep.as_slice() < key.as_slice())
                .min(separators.len() - 1)
        });
        assert_eq!(filter.partition_index(key), expected, "query={key:?}");
        assert_eq!(
            wrapper.may_contain(key),
            expected.is_none_or(|i| i % 2 == 1)
        );
    }
}

#[test]
fn test_partition_prefix_boundaries_and_ties() {
    // Zero padding must not make a shorter binary key equal to an extension.
    // Include duplicate separators and ties that require bytes after the u64.
    let separators = [
        b"".as_slice(),
        b"\0",
        b"\0\0",
        b"aaaaaaaa0",
        b"aaaaaaaa0",
        b"aaaaaaaa2",
        b"aaaaaaaa2\0",
        b"aaaaaaaa2\0\0",
        b"aaaaaaab",
        b"\xff",
    ]
    .into_iter()
    .map(<[u8]>::to_vec)
    .collect::<Vec<_>>();
    let mut queries = separators.clone();
    for separator in &separators {
        for len in 0..separator.len() {
            queries.push(separator[..len].to_vec());
        }
        for suffix in [0, 1, 255] {
            let mut key = separator.clone();
            key.push(suffix);
            queries.push(key);
        }
    }
    queries.push(b"aaaaaaaa1".to_vec());
    queries.push(b"aaaaaaaa3".to_vec());
    assert_partition_routing(&separators, &queries);

    // Repeat the same binary boundaries after a long common prefix, and
    // classify keys shorter than or diverging within that prefix.
    let prefix = b"customer:features:";
    let prepend = |key: &[u8]| [prefix.as_slice(), key].concat();
    let prefixed = separators
        .iter()
        .map(|key| prepend(key))
        .collect::<Vec<_>>();
    let mut prefixed_queries = queries.iter().map(|key| prepend(key)).collect::<Vec<_>>();
    prefixed_queries.extend([
        b"".to_vec(),
        b"customer:".to_vec(),
        b"customer:featurer:z".to_vec(),
        b"customer:featuret:".to_vec(),
    ]);
    assert_partition_routing(&prefixed, &prefixed_queries);
    assert_partition_routing(&[], &queries);
    assert_partition_routing(&[b"single".to_vec()], &queries);
    assert_partition_routing(&vec![b"identical".to_vec(); 8], &queries);
}

proptest! {
    #![proptest_config(ProptestConfig {
        // Interpreting the nested generators is expensive; keep native coverage broad.
        cases: if cfg!(miri) { 8 } else { 256 },
        // Miri isolation forbids the filesystem access used for regression seeds.
        #[cfg(miri)]
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn partition_prefix_routing_matches_bytewise_search(
        prefix in proptest::collection::vec(any::<u8>(), 0..40),
        suffixes in proptest::collection::vec(
            proptest::collection::vec(any::<u8>(), 0..40), 0..96),
        probes in proptest::collection::vec(
            proptest::collection::vec(any::<u8>(), 0..48), 1..48),
    ) {
        let mut separators: Vec<Vec<u8>> = suffixes
            .iter()
            .map(|suffix| [prefix.as_slice(), suffix].concat())
            .collect();
        separators.sort();
        let mut queries = probes.clone();
        queries.extend(probes.iter().map(|probe| [prefix.as_slice(), probe].concat()));
        queries.extend(separators.iter().cloned());
        queries.extend((0..=prefix.len()).map(|len| prefix[..len].to_vec()));
        assert_partition_routing(&separators, &queries);
    }
}
