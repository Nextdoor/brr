use super::*;

fn push_varint64(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn build_footer_v5(
    checksum_type: ChecksumType,
    metaindex: BlockHandle,
    index: BlockHandle,
    version: u32,
) -> Vec<u8> {
    let mut footer = vec![0_u8; FOOTER_LEN];
    footer[0] = checksum_type as u8;

    let mut handles = Vec::new();
    push_varint64(&mut handles, metaindex.offset);
    push_varint64(&mut handles, metaindex.size);
    push_varint64(&mut handles, index.offset);
    push_varint64(&mut handles, index.size);
    footer[1..1 + handles.len()].copy_from_slice(&handles);

    footer[41..45].copy_from_slice(&version.to_le_bytes());
    footer[45..53].copy_from_slice(&TABLE_MAGIC_NUMBER.to_le_bytes());
    footer
}

fn build_footer_v6(
    checksum_type: ChecksumType,
    version: u32,
    base_context_checksum: u32,
    metaindex_size: u32,
) -> Vec<u8> {
    let mut footer = vec![0_u8; FOOTER_LEN];
    footer[0] = checksum_type as u8;
    footer[1..5].copy_from_slice(&EXTENDED_MAGIC);
    footer[9..13].copy_from_slice(&base_context_checksum.to_le_bytes());
    footer[13..17].copy_from_slice(&metaindex_size.to_le_bytes());
    footer[41..45].copy_from_slice(&version.to_le_bytes());
    footer[45..53].copy_from_slice(&TABLE_MAGIC_NUMBER.to_le_bytes());
    footer
}

#[test]
fn test_decode_varint64_single_byte() {
    let data = [0x05];
    let (val, n) = decode_varint64(&data).unwrap();
    assert_eq!(val, 5);
    assert_eq!(n, 1);
}

#[test]
fn test_decode_varint64_multi_byte() {
    // 300 = 0b100101100 → [0xAC, 0x02]
    let data = [0xAC, 0x02];
    let (val, n) = decode_varint64(&data).unwrap();
    assert_eq!(val, 300);
    assert_eq!(n, 2);
}

#[test]
fn test_decode_varint64_zero() {
    let data = [0x00];
    let (val, n) = decode_varint64(&data).unwrap();
    assert_eq!(val, 0);
    assert_eq!(n, 1);
}

#[test]
fn test_decode_varsignedint64_positive() {
    let data = [0xC8, 0x01]; // zigzag(100)
    let (val, n) = decode_varsignedint64(&data).unwrap();
    assert_eq!(val, 100);
    assert_eq!(n, 2);
}

#[test]
fn test_decode_varsignedint64_negative() {
    let data = [0x8B, 0x01]; // zigzag(-70)
    let (val, n) = decode_varsignedint64(&data).unwrap();
    assert_eq!(val, -70);
    assert_eq!(n, 2);
}

#[test]
fn test_decode_block_handle() {
    // offset=100 (0x64), size=200 (0xC8, 0x01)
    let data = [0x64, 0xC8, 0x01];
    let (handle, n) = decode_block_handle(&data).unwrap();
    assert_eq!(handle.offset, 100);
    assert_eq!(handle.size, 200);
    assert_eq!(n, 3);
}

#[test]
fn test_decode_varint64_empty() {
    let data = [];
    assert!(decode_varint64(&data).is_err());
}

#[test]
fn test_decode_footer_v5_parses_handles() {
    let metaindex = BlockHandle {
        offset: 123,
        size: 45,
    };
    let index = BlockHandle {
        offset: 234,
        size: 67,
    };
    let footer = build_footer_v5(ChecksumType::Crc32c, metaindex, index, FORMAT_VERSION_5);

    let decoded = decode_footer(&footer, 4096).unwrap();
    assert_eq!(decoded.checksum_type, ChecksumType::Crc32c);
    assert_eq!(decoded.metaindex_handle, metaindex);
    assert_eq!(decoded.index_handle, index);
    assert_eq!(decoded.version, FORMAT_VERSION_5);
    assert_eq!(decoded.base_context_checksum, 0);
}

#[test]
fn test_decode_footer_v7_parses_context_checksum_and_metaindex() {
    let footer_offset = 8192;
    let metaindex_size = 321_u32;
    let footer = build_footer_v6(
        ChecksumType::XXH3,
        FORMAT_VERSION_7,
        0x1234_5678,
        metaindex_size,
    );

    let decoded = decode_footer(&footer, footer_offset).unwrap();
    assert_eq!(decoded.checksum_type, ChecksumType::XXH3);
    assert_eq!(decoded.version, FORMAT_VERSION_7);
    assert_eq!(decoded.base_context_checksum, 0x1234_5678);
    assert_eq!(decoded.metaindex_handle.size, u64::from(metaindex_size));
    assert_eq!(
        decoded.metaindex_handle.offset,
        footer_offset - 5 - u64::from(metaindex_size)
    );
    assert_eq!(decoded.index_handle, BlockHandle::NULL);
}

#[test]
fn test_decode_footer_v6_rejects_oversized_metaindex() {
    // `metaindex_size` comes straight from the (untrusted) footer; a value
    // larger than the file must be rejected, not underflow the offset
    // computation. Regression test for a subtract-with-overflow panic found by
    // the sst_open fuzz target.
    let footer_offset = 163;
    let metaindex_size = 1_000_000_u32;
    let footer = build_footer_v6(ChecksumType::XXH3, FORMAT_VERSION_6, 0, metaindex_size);

    let err = decode_footer(&footer, footer_offset).unwrap_err();
    assert!(
        matches!(err, Error::Format(_)),
        "expected Format error, got {err:?}"
    );
}

#[test]
fn test_decode_footer_v6_rejects_footer_offset_below_trailer() {
    // A footer offset smaller than the 5-byte block trailer must not underflow.
    let footer = build_footer_v6(ChecksumType::XXH3, FORMAT_VERSION_6, 0, 0);

    let err = decode_footer(&footer, 3).unwrap_err();
    assert!(
        matches!(err, Error::Format(_)),
        "expected Format error, got {err:?}"
    );
}

#[test]
fn test_decode_footer_rejects_bad_magic_number() {
    let mut footer = build_footer_v5(
        ChecksumType::NoChecksum,
        BlockHandle { offset: 1, size: 2 },
        BlockHandle { offset: 3, size: 4 },
        FORMAT_VERSION_5,
    );
    footer[45..53].copy_from_slice(&0xdead_beef_cafe_babe_u64.to_le_bytes());

    let err = decode_footer(&footer, 4096).unwrap_err();
    match err {
        Error::Format(message) => assert!(message.contains("bad magic number")),
        other => panic!("expected bad magic number error, got {other:?}"),
    }
}

#[test]
fn test_decode_footer_rejects_unsupported_format_versions() {
    for version in [0, 1, 2, 3, 4, 8, u32::MAX] {
        let footer = build_footer_v5(
            ChecksumType::NoChecksum,
            BlockHandle { offset: 1, size: 2 },
            BlockHandle { offset: 3, size: 4 },
            version,
        );

        let err = decode_footer(&footer, 4096).unwrap_err();
        let expected = format!("unsupported format version: {version},");
        assert!(
            matches!(err, Error::Format(ref message) if message.starts_with(&expected)),
            "version {version}: {err:?}"
        );
    }
}

#[test]
fn test_decode_footer_rejects_bad_extended_magic() {
    let mut footer = build_footer_v6(ChecksumType::Crc32c, FORMAT_VERSION_6, 0, 64);
    footer[1..5].copy_from_slice(b"BAD!");

    let err = decode_footer(&footer, 4096).unwrap_err();
    match err {
        Error::Format(message) => assert!(message.contains("bad extended magic")),
        other => panic!("expected bad extended magic error, got {other:?}"),
    }
}
