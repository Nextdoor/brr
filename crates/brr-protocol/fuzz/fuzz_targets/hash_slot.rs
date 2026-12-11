//! Fuzz target for Valkey cluster hash-slot computation (`hash.rs`).
//!
//! Three checks per input key:
//!
//! 1. **Range** — `compute_slot` stays in `[0, HASH_SLOT_COUNT)`.
//! 2. **Differential** — a spec-literal reimplementation (bitwise
//!    CRC16-XMODEM over the cluster spec's hashtag pseudocode) must agree
//!    with the production implementation (table-driven `crc` crate over
//!    `extract_hash_tag`). Divergence means we route keys to the wrong shard
//!    relative to every other Valkey client.
//! 3. **Hashtag equivalence** — two keys sharing a `{tag}` prefix that
//!    extracts to a non-empty tag must land on the same slot regardless of
//!    suffix; that co-location guarantee is the whole point of hashtags.
//!
//! Run with:
//!   cd crates/brr-protocol && cargo fuzz run hash_slot

#![no_main]

use brr_protocol::hash::{compute_slot, HASH_SLOT_COUNT};
use libfuzzer_sys::fuzz_target;

/// Bitwise CRC16-XMODEM (poly 0x1021, init 0, no reflection, no xorout),
/// transcribed from the Valkey cluster spec appendix — deliberately not the
/// table-driven `crc` crate the production code uses.
fn crc16_xmodem_bitwise(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &byte in data {
        crc ^= (byte as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// Hashtag selection transcribed from the spec's HASH_SLOT pseudocode: hash
/// the bytes between the first `{` and the first `}` after it, iff that span
/// is non-empty; otherwise hash the whole key.
fn spec_slot(key: &[u8]) -> u16 {
    let tag = match key.iter().position(|&b| b == b'{') {
        None => key,
        Some(open) => match key[open + 1..].iter().position(|&b| b == b'}') {
            Some(close) if close > 0 => &key[open + 1..open + 1 + close],
            _ => key,
        },
    };
    crc16_xmodem_bitwise(tag) % HASH_SLOT_COUNT
}

fuzz_target!(|key: &[u8]| {
    let slot = compute_slot(key);
    assert!(slot < HASH_SLOT_COUNT, "slot {slot} out of range");
    assert_eq!(
        slot,
        spec_slot(key),
        "production slot diverges from spec-literal slot for {key:?}"
    );

    // Wrap the input as `{key}a` / `{key}b`: both share the extracted tag, so
    // they must collide. Skip keys starting with `}` — there `{key}…` hits the
    // spec's empty-tag rule (`{}` → hash the whole key) and the suffixes
    // legitimately produce different slots.
    if !key.is_empty() && key[0] != b'}' {
        let mut k1 = Vec::with_capacity(key.len() + 3);
        k1.push(b'{');
        k1.extend_from_slice(key);
        k1.extend_from_slice(b"}a");
        let mut k2 = k1.clone();
        *k2.last_mut().unwrap() = b'b';
        assert_eq!(
            compute_slot(&k1),
            compute_slot(&k2),
            "keys sharing hashtag {key:?} landed on different slots"
        );
    }
});
