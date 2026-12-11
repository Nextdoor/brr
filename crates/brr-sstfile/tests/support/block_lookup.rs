//! Small prefix-compressed data blocks for lookup allocation tests and benchmarks.

use brr_sstfile::Block;
use bytes::Bytes;

pub const VALUE: &[u8] = b"0123456789abcdef0123456789abcdef";

/// Store proper internal keys with one restart every `restart_interval` entries.
/// `value_type` is 1 for values and 0 for tombstones.
pub fn block(keys: &[&[u8]], restart_interval: usize, value_type: u8) -> Block {
    assert!(!keys.is_empty());
    assert!(restart_interval > 0);
    let mut data = Vec::new();
    let mut restarts = Vec::new();
    let mut previous = Vec::new();
    for (i, user_key) in keys.iter().enumerate() {
        let mut key = user_key.to_vec();
        key.extend_from_slice(&u64::from(value_type).to_le_bytes());
        let shared = if i % restart_interval == 0 {
            restarts.push(data.len() as u32);
            0
        } else {
            previous
                .iter()
                .zip(&key)
                .take_while(|(a, b)| a == b)
                .count()
        };
        let value = if value_type == 0 {
            b"".as_slice()
        } else {
            VALUE
        };
        varint(&mut data, shared);
        varint(&mut data, key.len() - shared);
        varint(&mut data, value.len());
        data.extend_from_slice(&key[shared..]);
        data.extend_from_slice(value);
        previous = key;
    }
    for restart in &restarts {
        data.extend_from_slice(&restart.to_le_bytes());
    }
    data.extend_from_slice(&(restarts.len() as u32).to_le_bytes());
    Block::new(Bytes::from(data)).unwrap()
}

fn varint(out: &mut Vec<u8>, mut value: usize) {
    while value >= 128 {
        out.push((value as u8) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}
