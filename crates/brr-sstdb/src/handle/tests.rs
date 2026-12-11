use super::*;

fn found(v: &[u8]) -> GetResult {
    GetResult::Found(Bytes::copy_from_slice(v))
}

fn entry(k: &[u8], v: &[u8]) -> (Vec<u8>, GetResult) {
    (k.to_vec(), found(v))
}

// --- EngineScanCursor tests ---

#[test]
fn test_engine_scan_cursor_start_is_zero() {
    assert_eq!(EngineScanCursor::START.to_raw(), 0);
    assert!(EngineScanCursor::START.is_start());
}

#[test]
fn test_engine_scan_cursor_from_raw_masks_36_bits() {
    let all_ones = u64::MAX;
    let cursor = EngineScanCursor::from_raw(all_ones);
    assert_eq!(cursor.to_raw(), (1u64 << 36) - 1);
}

#[test]
fn test_engine_scan_cursor_roundtrip() {
    for raw in [0, 1, 42, (1u64 << 36) - 1, 1u64 << 35] {
        let cursor = EngineScanCursor::from_raw(raw);
        assert_eq!(cursor.to_raw(), raw & ((1u64 << 36) - 1));
    }
}

#[test]
fn test_engine_scan_cursor_nonzero_is_not_start() {
    assert!(!EngineScanCursor::from_raw(1).is_start());
    assert!(!EngineScanCursor::from_raw(1u64 << 35).is_start());
}

// --- block_idx_bits tests ---

#[test]
fn test_block_idx_bits_zero_blocks() {
    assert_eq!(block_idx_bits(0), 1);
}

#[test]
fn test_block_idx_bits_one_block() {
    assert_eq!(block_idx_bits(1), 1);
}

#[test]
fn test_block_idx_bits_two_blocks() {
    assert_eq!(block_idx_bits(2), 2);
}

#[test]
fn test_block_idx_bits_power_of_two() {
    assert_eq!(block_idx_bits(4), 3);
    assert_eq!(block_idx_bits(8), 4);
}

#[test]
fn test_block_idx_bits_non_power_of_two() {
    assert_eq!(block_idx_bits(3), 2);
    assert_eq!(block_idx_bits(5), 3);
    assert_eq!(block_idx_bits(100), 7);
    assert_eq!(block_idx_bits(1000), 10);
}

// --- encode/decode position roundtrip tests ---

#[test]
fn test_position_roundtrip() {
    let num_blocks = 100;
    let cursor = encode_position(42, 7, num_blocks);
    assert!(!cursor.is_start());

    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(decoded.block_idx, 42);
    assert_eq!(decoded.position_token, 7);
}

#[test]
fn test_position_roundtrip_edge_values() {
    let num_blocks = 100;
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;
    let max_entry = (1u64 << ent_bits) - 1;

    let cursor = encode_position(99, max_entry as u32, num_blocks);
    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(decoded.block_idx, 99);
    assert_eq!(decoded.position_token, max_entry as u32);
}

#[test]
fn test_position_zero_block_zero_entry_is_start() {
    let cursor = encode_position(0, 0, 100);
    assert!(cursor.is_start());
}

#[test]
fn test_position_token_truncated_to_available_bits() {
    let num_blocks = 1 << 20;
    let blk_bits = block_idx_bits(num_blocks);
    let ent_bits = POSITION_BITS - blk_bits;
    let max_entry = (1u64 << ent_bits) - 1;

    let cursor = encode_position(0, u32::MAX, num_blocks);
    let decoded = decode_position(cursor, num_blocks);
    assert_eq!(
        decoded.position_token as u64,
        u64::from(u32::MAX) & max_entry
    );
}

#[test]
fn test_quantized_position_roundtrip_does_not_skip() {
    let num_blocks = 1 << 20;
    let entries_len = 10_000;

    for entry_idx in [0usize, 1, 17, 255, 1024, 4095, 9999] {
        let token = quantize_entry_idx_to_position_token(entry_idx, entries_len, num_blocks);
        let resumed = decode_position_token_to_entry_idx(token, entries_len, num_blocks);
        assert!(resumed <= entry_idx);
    }
}

#[test]
fn test_quantized_position_is_coarse_for_dense_block() {
    let num_blocks = u32::MAX;
    let entries_len = 10_000;

    let token_a = quantize_entry_idx_to_position_token(5000, entries_len, num_blocks);
    let token_b = quantize_entry_idx_to_position_token(5001, entries_len, num_blocks);

    assert_eq!(token_a, token_b);
}

/// Cursors minted before delta removal carry the old layer flag in bit 35.
/// Their position bits describe a store shape that no longer exists, so they
/// must restart the scan from the beginning — duplicates, never skips.
#[test]
fn test_legacy_delta_layer_cursor_restarts_from_beginning() {
    let legacy = EngineScanCursor::from_raw(LEGACY_DELTA_LAYER_BIT | 0x1234);
    let decoded = decode_position(legacy, 100);
    assert_eq!(decoded.block_idx, 0);
    assert_eq!(decoded.position_token, 0);
}

/// New cursors never set the reserved legacy bit.
#[test]
fn test_encoded_cursors_never_set_legacy_bit() {
    for num_blocks in [1u32, 7, 100, 1 << 20] {
        let cursor = encode_position(num_blocks - 1, u32::MAX, num_blocks);
        assert_eq!(cursor.to_raw() & LEGACY_DELTA_LAYER_BIT, 0);
    }
}

#[test]
fn test_decode_position_with_mismatched_block_counts_stays_in_bounds() {
    let encoded_blocks = 8;
    let decoded_blocks = 128;
    let cursor = encode_position(3, 17, encoded_blocks);

    let decoded = decode_position(cursor, decoded_blocks);
    assert!(decoded.block_idx < (1u32 << block_idx_bits(decoded_blocks)));

    let resumed = decode_position_token_to_entry_idx(decoded.position_token, 37, decoded_blocks);
    assert!(resumed <= 37);
}

#[test]
fn test_decode_position_with_mismatched_entry_shape_stays_in_bounds() {
    let num_blocks = 64;
    let encoded_entries_len = 4_096;
    let decoded_entries_len = 23;
    let token = quantize_entry_idx_to_position_token(4_095, encoded_entries_len, num_blocks);

    let resumed = decode_position_token_to_entry_idx(token, decoded_entries_len, num_blocks);
    assert!(resumed <= decoded_entries_len);
}

// --- encode_next_cursor tests ---

#[test]
fn test_encode_next_cursor_exhausted() {
    let state = ScanState {
        entries: vec![],
        entry_idx: 0,
        block_idx: 10,
        num_blocks: 10,
        exhausted: true,
    };
    assert_eq!(encode_next_cursor(&state, 10), None);
}

#[test]
fn test_encode_next_cursor_entries_remaining() {
    let state = ScanState {
        entries: vec![entry(b"foo", b"v")],
        entry_idx: 0,
        block_idx: 3,
        num_blocks: 10,
        exhausted: false,
    };
    let next = encode_next_cursor(&state, 10).unwrap();
    let decoded = decode_position(next, 10);
    assert_eq!(decoded.block_idx, 3);
    assert_eq!(decoded.position_token, 0);
}

#[test]
fn test_encode_next_cursor_consumed_entries_is_none() {
    let state = ScanState {
        entries: vec![entry(b"foo", b"v")],
        entry_idx: 1,
        block_idx: 3,
        num_blocks: 10,
        exhausted: false,
    };
    // `current()` is None once entries are consumed; the caller advances the
    // state via `ensure_scan_current` before encoding, so a `None` here means
    // exhaustion from the cursor's perspective.
    assert_eq!(encode_next_cursor(&state, 10), None);
}
