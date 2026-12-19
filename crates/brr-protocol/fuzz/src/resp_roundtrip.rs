//! Fuzz target for RESP2 serialize → parse round-trip.
//!
//! Parses arbitrary bytes into a `RespValue`, serializes it back to bytes
//! under RESP2, then re-parses and asserts the result equals the original
//! value downgraded to RESP2 (see [`to_resp2`]). This catches any divergence
//! between the parser and serializer, including in the RESP2 downgrade of
//! RESP3-only values.

use brr_protocol::{Parser, RespValue};
use bytes::BytesMut;

/// The value a RESP2 client reads back for `value`: the serializer writes
/// RESP3 `Null` as a null bulk string, a `Map` as a flat array of its keys
/// and values, and a `Verbatim` string as a bulk string of its data, as Valkey
/// does. Every other value is unchanged.
fn to_resp2(value: RespValue) -> RespValue {
    match value {
        RespValue::Null => RespValue::BulkString(None),
        RespValue::Verbatim { data, .. } => RespValue::BulkString(Some(data)),
        RespValue::Map(entries) => RespValue::Array(Some(
            entries
                .into_iter()
                .flat_map(|(k, v)| [to_resp2(k), to_resp2(v)])
                .collect(),
        )),
        RespValue::Array(Some(items)) => {
            RespValue::Array(Some(items.into_iter().map(to_resp2).collect()))
        }
        other => other,
    }
}

pub fn run(data: &[u8]) {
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

    // The re-parsed value must be the original as a RESP2 client sees it.
    assert_eq!(to_resp2(value), value2, "round-trip mismatch");

    // Sanity: original consumed bytes should not exceed input length.
    assert!(consumed <= data.len());
}
