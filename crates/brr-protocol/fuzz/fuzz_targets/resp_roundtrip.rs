//! Fuzz target for RESP2 serialize → parse round-trip.
//!
//! Parses arbitrary bytes into a `RespValue`, serializes it back to bytes,
//! then re-parses and asserts the two values are identical. This catches
//! any divergence between the parser and serializer.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::Parser;
use bytes::BytesMut;

fuzz_target!(|data: &[u8]| {
    // Step 1: parse from raw bytes.
    let (value, consumed) = match Parser::parse(data) {
        Ok(v) => v,
        Err(_) => return, // invalid / incomplete — skip
    };

    // Step 2: serialize the parsed value back to bytes.
    let mut buf = BytesMut::new();
    value.serialize_flat(&mut buf);

    // Step 3: re-parse the serialized output.
    let (value2, consumed2) =
        Parser::parse(&buf).expect("re-parse of serialized output must succeed");

    // The re-serialized form must consume the entire buffer.
    assert_eq!(consumed2, buf.len(), "re-parse did not consume all bytes");

    // The two values must be identical.
    assert_eq!(value, value2, "round-trip mismatch");

    // Sanity: original consumed bytes should not exceed input length.
    assert!(consumed <= data.len());
});
