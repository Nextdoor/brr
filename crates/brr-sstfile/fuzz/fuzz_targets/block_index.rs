//! Fuzz target for SST index block parsing and handle seeking.
//!
//! The first input byte selects the index-value encoding: bit 0 enables
//! delta-encoded 2-varint entries (otherwise full-handle 3-varint entries, the
//! `block_align` layout), and bit 1 enables first-key payloads. The rest
//! is consumed as an index-block body (the form `read_and_verify_block` hands
//! to `Block::new_index`), then handle seeking and extraction are exercised.
//!
//! The body is raw bytes (not an `Arbitrary` struct) so a real index block
//! prepended with one selector byte maps directly onto the input. Seek keys
//! are derived from the block's own first/last keys (real hits) and from a
//! prefix of the raw input (adversarial).

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_sstfile::Block;
use bytes::Bytes;

fuzz_target!(|data: &[u8]| {
    let Some((&selector, body)) = data.split_first() else {
        return;
    };
    let value_delta_encoded = selector & 1 == 1;
    let bytes = Bytes::copy_from_slice(body);
    let parsed = if selector & 2 != 0 {
        Block::new_index_with_first_key(bytes, value_delta_encoded)
    } else {
        Block::new_index(bytes, value_delta_encoded)
    };
    let block = match parsed {
        Ok(b) => b,
        Err(_) => return,
    };

    let mut keys: Vec<Vec<u8>> = vec![Vec::new(), body.iter().take(64).copied().collect()];
    if let Ok(k) = block.first_key() {
        keys.push(k.to_vec());
    }
    if let Ok(k) = block.last_key() {
        keys.push(k);
    }

    // Seek for a block handle by key.
    for k in &keys {
        let _ = block.seek_block_handle_raw(k);
    }

    // Extract all block handles.
    let handles = block.all_block_handles();
    let keyed = block.all_keyed_block_handles();
    match (handles, keyed) {
        (Ok(handles), Ok(keyed)) => {
            assert_eq!(
                handles,
                keyed.iter().map(|(_, handle)| *handle).collect::<Vec<_>>()
            );
        }
        (Err(_), Err(_)) => {}
        _ => panic!("index handle enumeration APIs disagree on validity"),
    }
});
