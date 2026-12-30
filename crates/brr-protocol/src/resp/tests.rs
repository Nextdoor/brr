use super::*;

#[test]
fn test_serialize_simple_string() {
    let mut buf = VectoredBuf::new();
    RespValue::ok().serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"+OK\r\n");
}

#[test]
fn test_serialize_error() {
    let mut buf = VectoredBuf::new();
    RespValue::error("ERR unknown command").serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"-ERR unknown command\r\n");
}

#[test]
fn test_serialize_integer() {
    let mut buf = VectoredBuf::new();
    RespValue::Integer(42).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b":42\r\n");
}

#[test]
fn test_serialize_bulk_string() {
    let mut buf = VectoredBuf::new();
    RespValue::bulk(b"hello".to_vec()).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"$5\r\nhello\r\n");
}

#[test]
fn test_serialize_null() {
    let mut buf = VectoredBuf::new();
    RespValue::null().serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"$-1\r\n");
}

#[test]
fn test_serialize_array() {
    let mut buf = VectoredBuf::new();
    RespValue::array(vec![
        RespValue::bulk(b"GET".to_vec()),
        RespValue::bulk(b"key".to_vec()),
    ])
    .serialize(&mut buf);
    assert_eq!(
        vectored_to_bytes(&mut buf),
        b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n"
    );
}

// Edge value tests
#[test]
fn test_serialize_empty_string() {
    let mut buf = VectoredBuf::new();
    RespValue::SimpleString("".to_string()).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"+\r\n");
}

#[test]
fn test_serialize_empty_bulk_string() {
    let mut buf = VectoredBuf::new();
    RespValue::bulk(vec![]).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"$0\r\n\r\n");
}

#[test]
fn test_serialize_zero_integer() {
    let mut buf = VectoredBuf::new();
    RespValue::Integer(0).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b":0\r\n");
}

#[test]
fn test_serialize_negative_integer() {
    let mut buf = VectoredBuf::new();
    RespValue::Integer(-42).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b":-42\r\n");
}

#[test]
fn test_serialize_large_integers() {
    let mut buf = VectoredBuf::new();
    RespValue::Integer(i64::MAX).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b":9223372036854775807\r\n");

    let mut buf = VectoredBuf::new();
    RespValue::Integer(i64::MIN).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b":-9223372036854775808\r\n");
}

#[test]
fn test_serialize_empty_array() {
    let mut buf = VectoredBuf::new();
    RespValue::array(vec![]).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"*0\r\n");
}

#[test]
fn test_serialize_null_array() {
    let mut buf = VectoredBuf::new();
    RespValue::null_array().serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"*-1\r\n");
}

#[test]
fn test_serialize_nested_array() {
    let mut buf = VectoredBuf::new();
    RespValue::array(vec![
        RespValue::array(vec![RespValue::bulk(b"hello".to_vec())]),
        RespValue::array(vec![RespValue::bulk(b"world".to_vec())]),
    ])
    .serialize(&mut buf);
    assert_eq!(
        vectored_to_bytes(&mut buf),
        b"*2\r\n*1\r\n$5\r\nhello\r\n*1\r\n$5\r\nworld\r\n"
    );
}

#[test]
fn test_serialize_mixed_array() {
    let mut buf = VectoredBuf::new();
    RespValue::array(vec![
        RespValue::SimpleString("OK".to_string()),
        RespValue::Integer(42),
        RespValue::bulk(b"data".to_vec()),
        RespValue::null(),
    ])
    .serialize(&mut buf);
    assert_eq!(
        vectored_to_bytes(&mut buf),
        b"*4\r\n+OK\r\n:42\r\n$4\r\ndata\r\n$-1\r\n"
    );
}

// Binary data tests
#[test]
fn test_serialize_binary_bulk_string() {
    let mut buf = VectoredBuf::new();
    RespValue::bulk(vec![0xFF, 0xFE, 0xFD, 0xFC]).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"$4\r\n\xFF\xFE\xFD\xFC\r\n");
}

#[test]
fn test_serialize_bulk_string_with_crlf() {
    let mut buf = VectoredBuf::new();
    RespValue::bulk(b"hel\r\nlo".to_vec()).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), b"$7\r\nhel\r\nlo\r\n");
}

// --- Frame-injection defense (see put_line_content) ---
//
// A SimpleString/Error whose content embeds a raw CRLF must not split the
// reply into extra frames on the wire. The serializer replaces each `\r\n` pair
// with two spaces, so the value re-parses to exactly one frame consuming the
// whole buffer. A lone `\r` or `\n` is kept.

#[test]
fn test_serialize_simple_string_crlf_is_sanitized() {
    // Short (fast-path) content with an embedded CRLF and a would-be injected
    // frame ("+injected").
    let mut buf = VectoredBuf::new();
    RespValue::SimpleString("a\r\n+bad".to_string()).serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"+a  +bad\r\n");
    assert_single_frame(&bytes);
}

#[test]
fn test_serialize_error_crlf_is_sanitized() {
    let mut buf = VectoredBuf::new();
    RespValue::error("ERR bad\r\n-INJECTED").serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"-ERR bad  -INJECTED\r\n");
    assert_single_frame(&bytes);
}

#[test]
fn test_serialize_neutralizes_every_embedded_crlf() {
    // The prefix takes a simple string past the 20-byte stack path.
    for prefix in ["", "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"] {
        for (content, want) in [
            ("a\r\nb\r\nc", "a  b  c"),
            ("\r\n\r\n", "    "),
            ("\r\r\n", "\r  "),
            ("\r\n", "  "),
            ("\n\r\n\r", "\n  \r"),
        ] {
            let content = format!("{prefix}{content}");
            for protocol in [ProtocolVersion::Resp2, ProtocolVersion::Resp3] {
                assert_eq!(
                    serialize_as(&RespValue::SimpleString(content.clone()), protocol),
                    format!("+{prefix}{want}\r\n").as_bytes(),
                    "{protocol:?} {content:?}"
                );
                assert_eq!(
                    serialize_as(&RespValue::Error(content.clone()), protocol),
                    format!("-{prefix}{want}\r\n").as_bytes(),
                    "{protocol:?} {content:?}"
                );
            }
        }
    }
}

#[test]
fn test_serialize_simple_string_around_the_stack_buffer() {
    // Up to 20 bytes are assembled in a 24-byte array, longer ones are not.
    for len in 18..=25 {
        let clean = "a".repeat(len);
        let body = "a".repeat(len - 2);
        for protocol in [ProtocolVersion::Resp2, ProtocolVersion::Resp3] {
            assert_eq!(
                serialize_as(&RespValue::SimpleString(clean.clone()), protocol),
                format!("+{clean}\r\n").as_bytes(),
                "{protocol:?} {len}"
            );
            assert_eq!(
                serialize_as(&RespValue::SimpleString(format!("{body}\r\n")), protocol),
                format!("+{body}  \r\n").as_bytes(),
                "{protocol:?} {len} ending in CRLF"
            );
        }
    }
}

#[test]
fn test_serialize_lone_cr_lf_preserved() {
    // A lone CR or LF (not a full CRLF) is not a RESP frame delimiter, so it
    // cannot inject and is left untouched. Preserving it keeps serialization a
    // faithful inverse of the parser, which accepts lone control bytes in a line
    // body — the identity the resp_roundtrip / resp3_roundtrip oracles rely on.
    let mut buf = VectoredBuf::new();
    RespValue::SimpleString("a\rb\nc".to_string()).serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"+a\rb\nc\r\n");
    assert_single_frame(&bytes);
    // Round-trips to the identical value.
    let (v, _) = crate::Parser::parse(&bytes).unwrap();
    assert_eq!(v, RespValue::SimpleString("a\rb\nc".to_string()));
}

#[test]
fn test_serialize_lone_cr_roundtrips() {
    // Regression for the resp_roundtrip crash: a parsed SimpleString can hold a
    // lone `\r` (e.g. from `+\r\r\n`); serialization must preserve it exactly.
    let mut buf = VectoredBuf::new();
    RespValue::SimpleString("\r".to_string()).serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"+\r\r\n");
    let (v, consumed) = crate::Parser::parse(&bytes).unwrap();
    assert_eq!(consumed, bytes.len());
    assert_eq!(v, RespValue::SimpleString("\r".to_string()));
}

// Helper method tests
#[test]
fn test_helper_ok() {
    let value = RespValue::ok();
    assert_eq!(value, RespValue::SimpleString("OK".to_string()));
}

#[test]
fn test_helper_pong() {
    let value = RespValue::pong();
    assert_eq!(value, RespValue::SimpleString("PONG".to_string()));
}

#[test]
fn test_helper_error() {
    let value = RespValue::error("ERR something");
    assert_eq!(value, RespValue::Error("ERR something".to_string()));
}

#[test]
fn test_helper_null() {
    let value = RespValue::null();
    assert_eq!(value, RespValue::BulkString(None));
}

#[test]
fn test_helper_null_array() {
    let value = RespValue::null_array();
    assert_eq!(value, RespValue::Array(None));
}

#[test]
fn test_helper_bulk() {
    let value = RespValue::bulk(b"hello".to_vec());
    assert_eq!(value, RespValue::BulkString(Some(b"hello".to_vec().into())));
}

#[test]
fn test_helper_bulk_from_bytes() {
    let value = RespValue::bulk(Bytes::from_static(b"hello"));
    assert_eq!(
        value,
        RespValue::BulkString(Some(Bytes::from_static(b"hello")))
    );
}

#[test]
fn test_helper_array() {
    let items = vec![RespValue::Integer(1), RespValue::Integer(2)];
    let value = RespValue::array(items.clone());
    assert_eq!(value, RespValue::Array(Some(items)));
}

// Unicode tests
#[test]
fn test_serialize_unicode_simple_string() {
    let mut buf = VectoredBuf::new();
    RespValue::SimpleString("Hello 世界".to_string()).serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), "+Hello 世界\r\n".as_bytes());
}

#[test]
fn test_serialize_unicode_error() {
    let mut buf = VectoredBuf::new();
    RespValue::error("ERR 错误").serialize(&mut buf);
    assert_eq!(vectored_to_bytes(&mut buf), "-ERR 错误\r\n".as_bytes());
}

#[test]
fn test_serialize_unicode_bulk_string() {
    let mut buf = VectoredBuf::new();
    RespValue::bulk("Hello 世界".as_bytes().to_vec()).serialize(&mut buf);
    let expected = format!("${}\r\nHello 世界\r\n", "Hello 世界".len());
    assert_eq!(vectored_to_bytes(&mut buf), expected.as_bytes());
}

// --- VectoredBuf tests ---

/// Concatenate VectoredBuf segments into a single byte vec for comparison.
fn vectored_to_bytes(buf: &mut VectoredBuf) -> Vec<u8> {
    let segments = buf.take_segments();
    let mut out = Vec::new();
    for seg in &segments {
        out.extend_from_slice(seg);
    }
    out
}

/// Assert `bytes` re-parse to exactly one RESP frame that consumes the whole
/// buffer — i.e. serialization did not emit content that splits into extra
/// frames (the frame-injection oracle mirrored by the `serializer_injection`
/// fuzz target).
fn assert_single_frame(bytes: &[u8]) {
    let (_, consumed) = crate::Parser::parse(bytes).expect("serialized value must re-parse");
    assert_eq!(
        consumed,
        bytes.len(),
        "serialized value left {} trailing bytes — frame injection: {bytes:?}",
        bytes.len() - consumed,
    );
}

/// Assert that serialize produces bytes with consistent length tracking
/// for both RESP2 and RESP3 protocol modes.
fn assert_vectored_matches_serialize(value: &RespValue) {
    // RESP2: verify length tracking is consistent with actual bytes.
    let mut vectored = VectoredBuf::new();
    value.serialize(&mut vectored);

    let expected_len = vectored.len();
    let vectored_bytes = vectored_to_bytes(&mut vectored);
    assert_eq!(vectored_bytes.len(), expected_len, "resp2: length mismatch");

    // RESP3: verify length tracking is consistent with actual bytes.
    let mut vectored_r3 = VectoredBuf::new();
    vectored_r3.set_protocol(ProtocolVersion::Resp3);
    value.serialize(&mut vectored_r3);

    let expected_len = vectored_r3.len();
    let r3_bytes = vectored_to_bytes(&mut vectored_r3);
    assert_eq!(r3_bytes.len(), expected_len, "resp3: length mismatch");
}

#[test]
fn test_vectored_simple_string() {
    assert_vectored_matches_serialize(&RespValue::ok());
    assert_vectored_matches_serialize(&RespValue::pong());
}

#[test]
fn test_vectored_error() {
    assert_vectored_matches_serialize(&RespValue::error("ERR something went wrong"));
}

#[test]
fn test_vectored_integer() {
    assert_vectored_matches_serialize(&RespValue::Integer(42));
    assert_vectored_matches_serialize(&RespValue::Integer(-1));
    assert_vectored_matches_serialize(&RespValue::Integer(0));
}

#[test]
fn test_vectored_null() {
    assert_vectored_matches_serialize(&RespValue::null());
    assert_vectored_matches_serialize(&RespValue::null_array());
}

#[test]
fn test_vectored_bulk_string() {
    assert_vectored_matches_serialize(&RespValue::bulk(b"hello".to_vec()));
    assert_vectored_matches_serialize(&RespValue::bulk(vec![]));
    assert_vectored_matches_serialize(&RespValue::bulk(vec![0xFF; 1024]));
}

#[test]
fn test_vectored_array() {
    let value = RespValue::array(vec![
        RespValue::ok(),
        RespValue::Integer(42),
        RespValue::bulk(b"data".to_vec()),
        RespValue::null(),
    ]);
    assert_vectored_matches_serialize(&value);
}

#[test]
fn test_vectored_nested_array() {
    let value = RespValue::array(vec![
        RespValue::array(vec![RespValue::bulk(b"inner".to_vec())]),
        RespValue::array(vec![RespValue::Integer(1), RespValue::Integer(2)]),
    ]);
    assert_vectored_matches_serialize(&value);
}

#[test]
fn test_vectored_mget_response() {
    // Simulate an MGET response: array of bulk strings and nulls
    let value = RespValue::array(vec![
        RespValue::bulk(b"value1".to_vec()),
        RespValue::null(),
        RespValue::bulk(b"value3".to_vec()),
    ]);
    assert_vectored_matches_serialize(&value);
}

#[test]
fn test_vectored_small_bulk_string_is_inlined() {
    // Small payloads (≤ INLINE_PAYLOAD_THRESHOLD) are copied into the
    // framing buffer to reduce segment count and writev iovec overhead.
    let mut buf = VectoredBuf::new();
    RespValue::bulk(Bytes::from_static(b"payload")).serialize(&mut buf);

    let segments = buf.take_segments();
    // Everything should be in a single segment (framing + inlined payload).
    assert_eq!(
        segments.len(),
        1,
        "small payload should be inlined, got {} segments",
        segments.len()
    );
    // Full RESP encoding: "$7\r\npayload\r\n"
    let flat: Vec<u8> = segments.iter().flat_map(|s| s.iter().copied()).collect();
    assert_eq!(flat, b"$7\r\npayload\r\n");
}

#[test]
fn test_vectored_large_bulk_string_is_separate_segment() {
    // Large payloads (> INLINE_PAYLOAD_THRESHOLD) are added as separate
    // zero-copy segments to avoid copying.
    let large = Bytes::from(vec![0xAB; 1024]);
    let mut buf = VectoredBuf::new();
    RespValue::BulkString(Some(large.clone())).serialize(&mut buf);

    let segments = buf.take_segments();
    // Should have at least 2 segments: framing header + payload.
    assert!(
        segments.len() >= 2,
        "large payload should be a separate segment, got {}",
        segments.len()
    );

    // The large payload should appear as its own segment.
    let has_payload_segment = segments.iter().any(|s| s.as_ref() == large.as_ref());
    assert!(
        has_payload_segment,
        "large payload should be a separate segment"
    );
}

#[test]
fn test_payload_inline_threshold_and_sharing() {
    let at = Bytes::from(vec![b'v'; INLINE_PAYLOAD_THRESHOLD]);
    let over = Bytes::from(vec![b'v'; INLINE_PAYLOAD_THRESHOLD + 1]);
    let bulk = |data: &Bytes| RespValue::BulkString(Some(data.clone()));
    let verbatim = |data: &Bytes| RespValue::verbatim_txt(data.clone());
    use ProtocolVersion::{Resp2, Resp3};

    // The header of a value of `extra` more bytes than its payload.
    let header = |kind: &str, data: &Bytes, extra: usize, format: &str| {
        format!("{kind}{}\r\n{format}", data.len() + extra).into_bytes()
    };
    for (protocol, value, data, header) in [
        (Resp2, bulk(&at), &at, header("$", &at, 0, "")),
        (Resp3, bulk(&at), &at, header("$", &at, 0, "")),
        (Resp2, verbatim(&at), &at, header("$", &at, 0, "")),
        (Resp3, verbatim(&at), &at, header("=", &at, 4, "txt:")),
        (Resp2, bulk(&over), &over, header("$", &over, 0, "")),
        (Resp3, bulk(&over), &over, header("$", &over, 0, "")),
        (Resp2, verbatim(&over), &over, header("$", &over, 0, "")),
        (Resp3, verbatim(&over), &over, header("=", &over, 4, "txt:")),
    ] {
        let mut buf = VectoredBuf::new();
        buf.set_protocol(protocol);
        value.serialize(&mut buf);
        let segments = buf.take_segments();
        let case = format!("{protocol:?} {}", header.escape_ascii());
        if data.len() > INLINE_PAYLOAD_THRESHOLD {
            assert_eq!(segments.len(), 3, "{case}");
            assert_eq!(segments[0], header, "{case}");
            assert_eq!(segments[1], *data, "{case}");
            assert_eq!(segments[1].as_ptr(), data.as_ptr(), "{case}: copied");
            assert_eq!(segments[2], b"\r\n"[..], "{case}");
        } else {
            assert_eq!(segments.len(), 1, "{case}");
            assert_eq!(segments[0], [&header[..], data, b"\r\n"].concat(), "{case}");
        }
    }
}

#[test]
fn test_vectored_buf_default_is_empty_resp2() {
    let mut buf = VectoredBuf::default();
    assert_eq!(buf.protocol(), ProtocolVersion::Resp2);
    assert!(buf.is_empty());
    assert_eq!(buf.len(), 0);
    assert!(buf.take_segments().is_empty());
}

#[test]
fn test_vectored_buf_len_tracking() {
    let mut buf = VectoredBuf::new();
    assert!(buf.is_empty());
    assert_eq!(buf.len(), 0);

    RespValue::ok().serialize(&mut buf);
    assert!(!buf.is_empty());
    assert_eq!(buf.len(), 5); // "+OK\r\n"

    RespValue::bulk(b"hi".to_vec()).serialize(&mut buf);
    assert_eq!(buf.len(), 5 + 8); // "+OK\r\n" + "$2\r\nhi\r\n"

    let segments = buf.take_segments();
    assert!(!segments.is_empty());
    assert!(buf.is_empty());
    assert_eq!(buf.len(), 0);
}

#[test]
fn test_vectored_empty_take() {
    let mut buf = VectoredBuf::new();
    let segments = buf.take_segments();
    assert!(segments.is_empty());
}

// --- RESP3 tests ---

fn serialize_as(value: &RespValue, protocol: ProtocolVersion) -> Vec<u8> {
    let mut buf = VectoredBuf::new();
    buf.set_protocol(protocol);
    value.serialize(&mut buf);
    vectored_to_bytes(&mut buf)
}

fn sample_map() -> RespValue {
    RespValue::Map(vec![
        (
            RespValue::bulk(b"key".to_vec()),
            RespValue::bulk(b"value".to_vec()),
        ),
        (RespValue::bulk(b"count".to_vec()), RespValue::Integer(42)),
    ])
}

#[test]
fn test_serialize_resp3_null() {
    assert_eq!(
        serialize_as(&RespValue::Null, ProtocolVersion::Resp3),
        b"_\r\n"
    );
}

#[test]
fn test_serialize_null_downgrades_for_resp2() {
    // Valkey's addReplyNull sends `$-1` to a RESP2 client.
    assert_eq!(
        serialize_as(&RespValue::Null, ProtocolVersion::Resp2),
        b"$-1\r\n"
    );
}

#[test]
fn test_serialize_resp3_map() {
    assert_eq!(
        serialize_as(&sample_map(), ProtocolVersion::Resp3),
        b"%2\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$5\r\ncount\r\n:42\r\n"
    );
}

#[test]
fn test_serialize_map_downgrades_for_resp2() {
    // Valkey's addReplyMapLen sends a RESP2 client a flat array of twice the
    // entry count.
    assert_eq!(
        serialize_as(&sample_map(), ProtocolVersion::Resp2),
        b"*4\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$5\r\ncount\r\n:42\r\n"
    );
}

#[test]
fn test_serialize_nested_map_downgrades_for_resp2() {
    let nested = RespValue::array(vec![RespValue::Map(vec![(
        RespValue::bulk(b"inner".to_vec()),
        RespValue::Map(vec![(RespValue::bulk(b"v".to_vec()), RespValue::Null)]),
    )])]);
    assert_eq!(
        serialize_as(&nested, ProtocolVersion::Resp2),
        b"*1\r\n*2\r\n$5\r\ninner\r\n*2\r\n$1\r\nv\r\n$-1\r\n"
    );
    assert_eq!(
        serialize_as(&nested, ProtocolVersion::Resp3),
        b"*1\r\n%1\r\n$5\r\ninner\r\n%1\r\n$1\r\nv\r\n_\r\n"
    );
}

#[test]
fn test_serialize_empty_map() {
    let empty = RespValue::Map(vec![]);
    assert_eq!(serialize_as(&empty, ProtocolVersion::Resp3), b"%0\r\n");
    assert_eq!(serialize_as(&empty, ProtocolVersion::Resp2), b"*0\r\n");
}

#[test]
fn test_vectored_resp3_map() {
    let map = RespValue::Map(vec![(
        RespValue::bulk(b"proto".to_vec()),
        RespValue::Integer(3),
    )]);
    assert_vectored_matches_serialize(&map);
}

#[test]
fn test_resp3_null_bulk_string_vectored() {
    // In RESP3 mode, BulkString(None) should emit `_\r\n`.
    let mut buf = VectoredBuf::new();
    buf.set_protocol(ProtocolVersion::Resp3);
    RespValue::null().serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"_\r\n");
}

#[test]
fn test_resp3_null_array_vectored() {
    // In RESP3 mode, Array(None) should emit `_\r\n`.
    let mut buf = VectoredBuf::new();
    buf.set_protocol(ProtocolVersion::Resp3);
    RespValue::null_array().serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"_\r\n");
}

#[test]
fn test_resp2_null_bulk_string_unchanged() {
    // In RESP2 mode, BulkString(None) should still emit `$-1\r\n`.
    let mut buf = VectoredBuf::new();
    RespValue::null().serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    assert_eq!(bytes, b"$-1\r\n");
}

#[test]
fn test_resp3_mget_response() {
    // MGET with nulls in RESP3 mode.
    let mut buf = VectoredBuf::new();
    buf.set_protocol(ProtocolVersion::Resp3);
    let resp = RespValue::array(vec![
        RespValue::bulk(b"val1".to_vec()),
        RespValue::null(),
        RespValue::bulk(b"val3".to_vec()),
    ]);
    resp.serialize(&mut buf);
    let bytes = vectored_to_bytes(&mut buf);
    // Array header + val1 + null (RESP3) + val3
    assert_eq!(bytes, b"*3\r\n$4\r\nval1\r\n_\r\n$4\r\nval3\r\n");
}

#[test]
fn test_vectored_buf_protocol_default() {
    let buf = VectoredBuf::new();
    assert_eq!(buf.protocol(), ProtocolVersion::Resp2);
}

#[test]
fn test_vectored_buf_set_protocol() {
    let mut buf = VectoredBuf::new();
    buf.set_protocol(ProtocolVersion::Resp3);
    assert_eq!(buf.protocol(), ProtocolVersion::Resp3);
}

#[test]
fn test_serialize_verbatim_resp3() {
    assert_eq!(
        serialize_as(
            &RespValue::verbatim_txt(&b"hello"[..]),
            ProtocolVersion::Resp3
        ),
        b"=9\r\ntxt:hello\r\n"
    );
}

#[test]
fn test_serialize_verbatim_downgrades_for_resp2() {
    // Valkey's addReplyVerbatim sends a RESP2 client a plain bulk string.
    assert_eq!(
        serialize_as(
            &RespValue::verbatim_txt(&b"hello"[..]),
            ProtocolVersion::Resp2
        ),
        b"$5\r\nhello\r\n"
    );
}

#[test]
fn test_serialize_large_verbatim_round_trips() {
    // Above the inline threshold the data goes out as its own segment.
    let data = Bytes::from(vec![b'x'; INLINE_PAYLOAD_THRESHOLD + 1]);
    let value = RespValue::verbatim_txt(data);
    assert_vectored_matches_serialize(&value);
    let bytes = serialize_as(&value, ProtocolVersion::Resp3);
    assert_eq!(crate::Parser::parse(&bytes).unwrap(), (value, bytes.len()));
}
