//! CRC32c checksum with RocksDB masking and context checksums.

use crate::format::ChecksumType;

/// Compute CRC32c checksum of data.
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// Apply RocksDB's checksum mask: `((crc >> 15) | (crc << 17)).wrapping_add(0xa282ead8)`
pub fn mask(crc: u32) -> u32 {
    crc.rotate_right(15).wrapping_add(0xa282_ead8)
}

/// Compute and mask a CRC32c checksum (RocksDB format).
pub fn masked_crc32c(data: &[u8]) -> u32 {
    mask(crc32c(data))
}

/// RocksDB's last-byte modification for XXH3 checksums.
///
/// Instead of feeding the last byte through the streaming API, RocksDB hashes
/// everything except the last byte, then XOR-mixes the last byte in cheaply.
/// This is its own inverse (uses XOR).
fn modify_checksum_for_last_byte(checksum: u32, last_byte: u8) -> u32 {
    const RANDOM_PRIME: u32 = 0x6b90_83d9;
    checksum ^ (last_byte as u32).wrapping_mul(RANDOM_PRIME)
}

/// Compute checksum for the given checksum type.
///
/// For CRC32c, this produces the RocksDB masked CRC.
/// For XXHash/XXHash64, raw (unmasked) checksums over the full data.
/// For XXH3, RocksDB hashes all-but-the-last-byte with `XXH3_64bits`,
/// then mixes in the last byte via `ModifyChecksumForLastByte`.
pub fn compute_checksum(data: &[u8], checksum_type: ChecksumType) -> Option<u32> {
    match checksum_type {
        ChecksumType::Crc32c => Some(masked_crc32c(data)),
        ChecksumType::NoChecksum => None,
        ChecksumType::XXHash => Some(xxhash_rust::xxh32::xxh32(data, 0)),
        ChecksumType::XXHash64 => Some(xxhash_rust::xxh64::xxh64(data, 0) as u32),
        ChecksumType::XXH3 => {
            if data.is_empty() {
                Some(0)
            } else {
                let v = xxhash_rust::xxh3::xxh3_64(&data[..data.len() - 1]) as u32;
                Some(modify_checksum_for_last_byte(v, data[data.len() - 1]))
            }
        }
    }
}

/// Compute the RocksDB context checksum modifier for format_version >= 6.
///
/// `modifier = base_context_checksum ^ (lower32(offset) + upper32(offset))`
/// Returns 0 if base_context_checksum is 0 (feature disabled).
pub fn checksum_modifier_for_context(base_context_checksum: u32, offset: u64) -> u32 {
    let all_or_nothing = u32::wrapping_sub(0, u32::from(base_context_checksum != 0));
    let lower = offset as u32;
    let upper = (offset >> 32) as u32;
    let modifier = base_context_checksum ^ lower.wrapping_add(upper);
    modifier & all_or_nothing
}

#[cfg(test)]
mod tests;
