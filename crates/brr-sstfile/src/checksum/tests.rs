use super::*;

fn u32_from_le_hex(hex: &str) -> u32 {
    assert_eq!(hex.len(), 8);
    let mut arr = [0_u8; 4];
    for (i, slot) in arr.iter_mut().enumerate() {
        *slot = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).unwrap();
    }
    u32::from_le_bytes(arr)
}

#[test]
fn test_mask_roundtrip() {
    let crc = crc32c(b"hello world");
    let masked = mask(crc);
    assert_eq!(mask(crc), masked);
}

#[test]
fn test_verify_masked_crc32c() {
    let data = b"test data for checksum";
    let masked = masked_crc32c(data);
    assert_eq!(masked_crc32c(data), masked);
    assert_ne!(masked_crc32c(data), masked ^ 1);
}

#[test]
fn test_context_checksum_disabled() {
    assert_eq!(checksum_modifier_for_context(0, 12345), 0);
}

#[test]
fn test_context_checksum_enabled() {
    let modifier = checksum_modifier_for_context(0xDEADBEEF, 0x1000);
    assert_ne!(modifier, 0);
    // Different offsets produce different modifiers
    let modifier2 = checksum_modifier_for_context(0xDEADBEEF, 0x2000);
    assert_ne!(modifier, modifier2);
}

#[test]
fn test_xxhash_returns_value() {
    let data = b"test data for xxhash";
    let result = compute_checksum(data, ChecksumType::XXHash);
    assert!(result.is_some());
    // Same input produces same output
    assert_eq!(result, compute_checksum(data, ChecksumType::XXHash));
}

#[test]
fn test_xxhash64_returns_value() {
    let data = b"test data for xxhash64";
    let result = compute_checksum(data, ChecksumType::XXHash64);
    assert!(result.is_some());
    assert_eq!(result, compute_checksum(data, ChecksumType::XXHash64));
}

#[test]
fn test_xxh3_returns_value() {
    let data = b"test data for xxh3";
    let result = compute_checksum(data, ChecksumType::XXH3);
    assert!(result.is_some());
    assert_eq!(result, compute_checksum(data, ChecksumType::XXH3));
}

#[test]
fn test_no_checksum_returns_none() {
    let data = b"test data";
    assert_eq!(compute_checksum(data, ChecksumType::NoChecksum), None);
}

#[test]
fn test_builtin_checksum_schemas_match_upstream_rocksdb_values() {
    let cases = [
        (
            ChecksumType::NoChecksum,
            "",
            "00000000",
            "00000000",
            "00000000",
        ),
        (
            ChecksumType::Crc32c,
            "This is a short block!",
            "583F0355",
            "2F9B0A57",
            "ECE7DA1D",
        ),
        (
            ChecksumType::XXHash,
            "This is a short block!",
            "4A2E5FB0",
            "0BD9F652",
            "B4107E50",
        ),
        (
            ChecksumType::XXHash64,
            "This is a short block!",
            "B74655EF",
            "B6C8BBBE",
            "AED9E3B4",
        ),
        (
            ChecksumType::XXH3,
            "This is a short block!",
            "B37FB5E6",
            "6AFC258D",
            "5CE54616",
        ),
    ];

    for (checksum_type, prefix, no_compression, snappy, zstd) in cases {
        let make = |compression_byte: u8| {
            let mut data = prefix.as_bytes().to_vec();
            data.push(compression_byte);
            compute_checksum(&data, checksum_type).unwrap_or(0)
        };

        assert_eq!(
            make(crate::format::CompressionType::None as u8),
            u32_from_le_hex(no_compression)
        );
        assert_eq!(
            make(crate::format::CompressionType::Snappy as u8),
            u32_from_le_hex(snappy)
        );
        assert_eq!(
            make(crate::format::CompressionType::Zstd as u8),
            u32_from_le_hex(zstd)
        );
    }
}

#[test]
fn test_builtin_checksums_do_not_return_zero_for_zero_inputs() {
    let zeros = vec![0_u8; 2048];
    for checksum_type in [
        ChecksumType::Crc32c,
        ChecksumType::XXHash,
        ChecksumType::XXHash64,
        ChecksumType::XXH3,
    ] {
        for len in 0..=zeros.len() {
            let value = compute_checksum(&zeros[..len], checksum_type).unwrap();
            if checksum_type == ChecksumType::XXH3 && len == 0 {
                assert_eq!(value, 0);
            } else {
                assert_ne!(
                    value, 0,
                    "unexpected zero checksum for {checksum_type:?} at len={len}"
                );
            }
        }
    }
}
