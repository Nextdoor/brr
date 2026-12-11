//! Fuzz target for block decompression.
//!
//! Feeds raw bytes to `decompress` under every supported codec. The
//! decompression wrappers parse untrusted size prefixes (varint for Zstd/LZ4)
//! and must not panic on malformed data.
//!
//! Input is raw bytes (not an `Arbitrary` struct) so a real compressed block
//! dropped into the corpus maps directly onto the input. Each input is run
//! through all four codecs: the one that actually produced it decompresses
//! successfully, exercising the happy path, while the others stress the
//! malformed-prefix path.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_sstfile::CompressionType;

fuzz_target!(|data: &[u8]| {
    for compression in [
        CompressionType::Snappy,
        CompressionType::Zstd,
        CompressionType::Lz4,
        CompressionType::Lz4hc,
    ] {
        // Decompress without a dictionary — should never panic.
        let _ = brr_sstfile::decompress(data, compression, None);
    }
});
