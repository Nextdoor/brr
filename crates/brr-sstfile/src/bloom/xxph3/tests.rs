use super::*;

/// Deterministic, non-repeating bytes so every input position matters.
fn input(len: usize) -> Vec<u8> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}

/// The port must match the vendored C implementation exactly. Lengths cover
/// every size class and both edges of each, the long path's partial last
/// stripe, and several full 1024-byte blocks (each block is 16 stripes before
/// a scramble), so every branch of `hash_long` runs.
// Not compiled under Miri, which has no C shim to compare against.
#[test]
#[cfg(not(miri))]
fn test_matches_c_shim_for_every_length_class() {
    let data = input(4096 + 64 + 8);
    for len in (0..=1100).chain([2047, 2048, 2049, 3071, 3072, 3073, 4096, 4096 + 63]) {
        for offset in [0, 1, 7] {
            let key = &data[offset..offset + len];
            assert_eq!(
                xxph3_64(key),
                super::super::c_bloom_hash(key),
                "len {len} offset {offset}"
            );
        }
    }
}

/// Golden values from the C shim, one per size class, so the port itself
/// runs under Miri (which cannot call the shim) and still proves it computes
/// RocksDB's hash.
#[test]
fn test_golden_values_per_length_class() {
    let data = input(2100);
    for (len, expected) in GOLDEN {
        assert_eq!(xxph3_64(&data[..*len]), *expected, "len {len}");
    }
}

/// The same golden values through `bloom_hash`, the function the probes call:
/// natively it dispatches to the C shim, under Miri to the port, so a wrong
/// dispatch fails here in either build rather than slipping past probe tests
/// whose filters answer the same for every hash.
#[test]
fn test_bloom_hash_dispatch_matches_golden_values() {
    let data = input(2100);
    for (len, expected) in GOLDEN {
        assert_eq!(
            super::super::bloom_hash(&data[..*len]),
            *expected,
            "len {len}"
        );
    }
}

/// `(len, XXPH3_64bits(input(2100)[..len]))`, captured from the C shim.
const GOLDEN: &[(usize, u64)] = &[
    (0, 0x5342c3010fe1dd04),
    (1, 0x77e8416cdd47838f),
    (2, 0x7949f9f8ff8b3e91),
    (3, 0xe153b0f0b52f71f8),
    (4, 0x46c3ea94008ad415),
    (7, 0x8e72947d183e0523),
    (8, 0x2136720f9de49dd7),
    (9, 0xe02170b8ed8ed341),
    (16, 0x6e12619cc616395c),
    (17, 0x8fbcf68894ad977b),
    (32, 0x8c02828daf6d6cc3),
    (33, 0x52f5f84dad4aad71),
    (64, 0x79ebde1cc1a78112),
    (65, 0x07fee436c56143c3),
    (96, 0x94fe205bb6d91e24),
    (97, 0x00cc837e8eb933b7),
    (128, 0x9ee8fe125c1dc2f2),
    (129, 0x561f85b90cdb9cce),
    (200, 0x8284302fc33678af),
    (240, 0x3c581bc259808543),
    (241, 0xc63fc4949140efb9),
    (1023, 0xd6cf61bc2484155c),
    (1024, 0x26b82038825d6316),
    (1025, 0x8b3ce8014aa1ca9e),
    (2049, 0x718f383066d3ae4e),
];
