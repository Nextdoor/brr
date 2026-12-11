//! Valkey-compatible hash slot computation per the Valkey cluster spec.

use crc::{Crc, Table, CRC_16_XMODEM};

pub const HASH_SLOT_COUNT: u16 = 16384;

const CLUSTER_CRC: Crc<u16, Table<16>> = Crc::<u16, Table<16>>::new(&CRC_16_XMODEM);

/// Returns the portion of `key` to hash. Per Valkey spec: if `key` contains a
/// non-empty `{...}` group, returns the bytes between the first `{` and the
/// first `}` after it; otherwise returns the whole key.
pub fn extract_hash_tag(key: &[u8]) -> &[u8] {
    let Some(open) = key.iter().position(|&b| b == b'{') else {
        return key;
    };
    let after = &key[open + 1..];
    let Some(close) = after.iter().position(|&b| b == b'}') else {
        return key;
    };
    if close == 0 {
        key
    } else {
        &after[..close]
    }
}

/// Computes the hash slot for `key` in `[0, HASH_SLOT_COUNT)`.
pub fn compute_slot(key: &[u8]) -> u16 {
    CLUSTER_CRC.checksum(extract_hash_tag(key)) % HASH_SLOT_COUNT
}

#[cfg(test)]
mod tests;
