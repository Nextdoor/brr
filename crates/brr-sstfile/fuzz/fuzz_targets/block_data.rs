//! Fuzz target for SST data block parsing and lookup.
//!
//! Consumes raw decompressed block bodies so existing SST-derived seeds and
//! warm corpora remain usable. Raw lookups use internal keys; production GET
//! and SCAN probes strip the sequence/type trailer to actually find user keys.
//! Entry-size limits straddle decoded key/value sizes. Successful limited
//! reads must preserve the results of the same operation without limits.

#![no_main]

use brr_sstfile::{
    get_in_block, scan_in_block, Block, BlockMeta, EntrySizeLimits, Error, GetResult, Result,
};
use bytes::Bytes;
use libfuzzer_sys::fuzz_target;

/// Derive limits without adding a selector prefix to the raw block format.
fn boundary_limits(key_len: usize, value_len: usize) -> [EntrySizeLimits; 7] {
    [
        EntrySizeLimits::new(0, 0),
        EntrySizeLimits::new(key_len.saturating_sub(1), usize::MAX),
        EntrySizeLimits::new(key_len, usize::MAX),
        EntrySizeLimits::new(key_len.saturating_add(1), usize::MAX),
        EntrySizeLimits::new(usize::MAX, value_len.saturating_sub(1)),
        EntrySizeLimits::new(usize::MAX, value_len),
        EntrySizeLimits::new(usize::MAX, value_len.saturating_add(1)),
    ]
}

fn check_limit_error<T>(result: &Result<T>, limits: &EntrySizeLimits) {
    match result {
        Err(Error::KeyTooLarge { size, limit }) => {
            assert_eq!(*limit, limits.max_user_key_size);
            assert!(size > limit);
        }
        Err(Error::ValueTooLarge { size, limit }) => {
            assert_eq!(*limit, limits.max_value_size);
            assert!(size > limit);
        }
        _ => {}
    }
}

fn check_value(actual: &GetResult, expected: &GetResult, limits: &EntrySizeLimits) {
    match (actual, expected) {
        (GetResult::Found(actual), GetResult::Found(expected)) => {
            assert_eq!(actual, expected, "entry limits changed the returned value");
            assert!(actual.len() <= limits.max_value_size);
        }
        (GetResult::Tombstone, GetResult::Tombstone)
        | (GetResult::NotFound, GetResult::NotFound) => {}
        _ => panic!("entry limits changed the lookup outcome"),
    }
}

fuzz_target!(|data: &[u8]| {
    let bytes = Bytes::copy_from_slice(data);
    let mut raw_keys: Vec<Vec<u8>> = vec![Vec::new(), data.iter().take(64).copied().collect()];
    // (user key, encoded value length). Limits apply before special entry
    // types are unpacked, so use the raw value length, not the returned length.
    let mut probes = vec![
        (Vec::new(), 0),
        (data.iter().take(64).copied().collect(), data.len()),
    ];

    if let Ok(block) = Block::new(bytes) {
        if let Ok(key) = block.first_key() {
            raw_keys.push(key.to_vec());
        }
        if let Ok(key) = block.last_key() {
            raw_keys.push(key);
        }
        for (i, key) in raw_keys.iter().enumerate() {
            let raw_value = block.get_raw(key);
            if i >= 2 {
                // first_key/last_key include the 8-byte sequence/type trailer.
                // Preserve short malformed keys, matching the reader's rule.
                let user_key = key
                    .len()
                    .checked_sub(8)
                    .map_or(key.as_slice(), |n| &key[..n]);
                let value_len = raw_value.ok().flatten().map_or(0, |value| value.len());
                probes.push((user_key.to_vec(), value_len));
            }
        }
    }

    let meta = match BlockMeta::parse(data, false, false) {
        Ok(meta) => meta,
        Err(_) => return,
    };
    let unlimited = EntrySizeLimits::unlimited();
    for (key, value_len) in &probes {
        let expected = get_in_block(data, &meta, key, &unlimited);
        for limits in boundary_limits(key.len(), *value_len) {
            let actual = get_in_block(data, &meta, key, &limits);
            check_limit_error(&actual, &limits);
            if let Ok(actual) = actual {
                let expected = expected
                    .as_ref()
                    .expect("unlimited lookup must also succeed");
                check_value(&actual, expected, &limits);
            }
        }
    }

    // Use decoded sizes for scan limits; the adversarial probes need not
    // describe real entries and would otherwise inflate the limits.
    let key_len = probes
        .iter()
        .skip(2)
        .map(|(key, _)| key.len())
        .max()
        .unwrap_or(0);
    let value_len = probes
        .iter()
        .skip(2)
        .map(|(_, len)| *len)
        .max()
        .unwrap_or(0);
    probes.sort_unstable();
    let start = probes.first().unwrap().0.as_slice();
    let end = probes.last().unwrap().0.as_slice();
    // Arbitrary corrupt blocks need not be sorted or have valid hash buckets,
    // so don't equate point lookups with scans. A successful limited operation
    // must agree with the same operation without limits even on malformed data.
    // Do not assert returned-key lengths: short malformed internal keys are
    // returned verbatim but charged zero user-key bytes by the limit check.
    for (start, end) in [(b"".as_slice(), None), (start, Some(end))] {
        let expected = scan_in_block(data, &meta, start, end, &unlimited);
        for limits in boundary_limits(key_len, value_len) {
            let actual = scan_in_block(data, &meta, start, end, &limits);
            check_limit_error(&actual, &limits);
            if let Ok(actual) = actual {
                let expected = expected.as_ref().expect("unlimited scan must also succeed");
                assert_eq!(
                    actual.len(),
                    expected.len(),
                    "entry limits changed scan length"
                );
                for ((key, value), (expected_key, expected_value)) in actual.iter().zip(expected) {
                    assert_eq!(key, expected_key);
                    check_value(value, expected_value, &limits);
                }
            }
        }
    }
});
