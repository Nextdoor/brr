//! Fuzz target for RESP3 serialize → parse round-trip.
//!
//! Parses arbitrary bytes into a `RespValue`, serializes it under RESP3, and
//! re-parses. Unlike the RESP2 `resp_roundtrip` target, RESP3 collapses both
//! null bulk strings (`$-1`) and null arrays (`*-1`) to the single null token
//! `_`, so a one-shot equality check would spuriously fail on those inputs.
//! Instead this asserts the round-trip reaches a fixed point: the first
//! serialize→parse normalizes nulls, and serializing the normalized value must
//! reproduce identical bytes and an equal value.
//!
//! Today the only RESP3-specific variants the codebase emits are `Null` (`_`)
//! and `Map` (`%`), plus RESP3 framing for null bulk/array. As more RESP3 types
//! land (Double, BigNumber, Verbatim, Push, Set), they flow through this target
//! for free — the parser is protocol-agnostic and the oracle is structural.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::{Parser, ProtocolVersion, RespValue, VectoredBuf};

/// Serialize a value to a flat byte buffer using RESP3 framing.
fn serialize_resp3(value: &RespValue) -> Vec<u8> {
    let mut buf = VectoredBuf::new();
    buf.set_protocol(ProtocolVersion::Resp3);
    value.serialize(&mut buf);
    let mut out = Vec::new();
    for seg in buf.take_segments() {
        out.extend_from_slice(&seg);
    }
    out
}

fuzz_target!(|data: &[u8]| {
    // Step 1: parse arbitrary bytes. The parser is protocol-agnostic and
    // already decodes the RESP3 `_` and `%` tokens.
    let (value, _consumed) = match Parser::parse(data) {
        Ok(v) => v,
        Err(_) => return, // invalid / incomplete — skip
    };

    // Step 2: serialize under RESP3 and re-parse. Must round-trip cleanly and
    // consume the entire buffer.
    let bytes = serialize_resp3(&value);
    let (value2, consumed2) = Parser::parse(&bytes).expect("re-parse of RESP3 output must succeed");
    assert_eq!(consumed2, bytes.len(), "RESP3 re-parse left trailing bytes");

    // Step 3: the normalized value is a fixed point — serializing it again
    // yields identical bytes, and re-parsing yields an equal value. This is the
    // differential oracle once RESP3 null collapse has settled.
    let bytes2 = serialize_resp3(&value2);
    assert_eq!(bytes, bytes2, "RESP3 serialization is not idempotent");
    let (value3, _) = Parser::parse(&bytes2).expect("re-parse of RESP3 output must succeed");
    assert_eq!(value2, value3, "RESP3 round-trip is not a fixed point");
});
