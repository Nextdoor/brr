use super::*;

fn invalid(message: &str) -> Result<(RespValue, usize), ParseError> {
    Err(ParseError::Invalid(message.to_string()))
}

#[test]
fn test_parse_simple_string() {
    let (value, consumed) = Parser::parse(b"+OK\r\n").unwrap();
    assert_eq!(value, RespValue::SimpleString("OK".to_string()));
    assert_eq!(consumed, 5);
}

#[test]
fn test_parse_error() {
    let (value, consumed) = Parser::parse(b"-ERR unknown\r\n").unwrap();
    assert_eq!(value, RespValue::Error("ERR unknown".to_string()));
    assert_eq!(consumed, 14);
}

#[test]
fn test_parse_integer() {
    let (value, consumed) = Parser::parse(b":42\r\n").unwrap();
    assert_eq!(value, RespValue::Integer(42));
    assert_eq!(consumed, 5);
}

#[test]
fn test_parse_bulk_string() {
    let (value, consumed) = Parser::parse(b"$5\r\nhello\r\n").unwrap();
    assert_eq!(value, RespValue::BulkString(Some(b"hello".to_vec().into())));
    assert_eq!(consumed, 11);
}

#[test]
fn test_parse_null_bulk_string() {
    let (value, consumed) = Parser::parse(b"$-1\r\n").unwrap();
    assert_eq!(value, RespValue::BulkString(None));
    assert_eq!(consumed, 5);
}

#[test]
fn test_parse_array() {
    let (value, consumed) = Parser::parse(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n").unwrap();
    assert_eq!(
        value,
        RespValue::Array(Some(vec![
            RespValue::BulkString(Some(b"GET".to_vec().into())),
            RespValue::BulkString(Some(b"key".to_vec().into())),
        ]))
    );
    assert_eq!(consumed, 22);
}

#[test]
fn test_parse_incomplete() {
    assert_eq!(Parser::parse(b"+OK\r"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"$5\r\nhel"), Err(ParseError::Incomplete));
}

// Buffer boundary tests
#[test]
fn test_every_strict_prefix_is_incomplete() {
    for frame in [
        &b"+OK\r\n"[..],
        b"-ERR message\r\n",
        b":42\r\n",
        b":-9223372036854775808\r\n",
        b"$5\r\nhello\r\n",
        b"$6\r\nhel\r\no\r\n",
        b"$0\r\n\r\n",
        b"$-1\r\n",
        b"*-1\r\n",
        b"*0\r\n",
        b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n",
        b"_\r\n",
        b"%0\r\n",
        b"%1\r\n+k\r\n*2\r\n:1\r\n_\r\n",
        b"=4\r\ntxt:\r\n",
        b"=9\r\ntxt:hello\r\n",
    ] {
        for cut in 0..frame.len() {
            assert_eq!(
                Parser::parse(&frame[..cut]),
                Err(ParseError::Incomplete),
                "first {cut} bytes of {}",
                frame.escape_ascii()
            );
        }
        let (_, consumed) = Parser::parse(frame).unwrap();
        assert_eq!(consumed, frame.len(), "{}", frame.escape_ascii());
    }
}

#[test]
fn test_parse_empty_buffer() {
    assert_eq!(Parser::parse(b""), Err(ParseError::Incomplete));
}

#[test]
fn test_parse_just_type_byte() {
    assert_eq!(Parser::parse(b"+"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"-"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b":"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"$"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"*"), Err(ParseError::Incomplete));
}

// Malformed data tests
#[test]
fn test_parse_invalid_type_byte() {
    assert_eq!(Parser::parse(b"@OK\r\n"), invalid("unknown type byte: 64"));
}

#[test]
fn test_parse_invalid_integer_format() {
    assert_eq!(Parser::parse(b":abc\r\n"), invalid("invalid integer"));
}

#[test]
fn test_parse_invalid_bulk_length() {
    assert_eq!(
        Parser::parse(b"$abc\r\n"),
        invalid("invalid bulk string length")
    );
}

#[test]
fn test_parse_invalid_array_length() {
    assert_eq!(Parser::parse(b"*abc\r\n"), invalid("invalid array length"));
}

#[test]
fn test_parse_invalid_map_length() {
    // Unlike an array, a map has no null form.
    for bad in [&b"%abc\r\n"[..], b"%-1\r\n"] {
        assert_eq!(Parser::parse(bad), invalid("invalid map length"));
    }
}

#[test]
fn test_numbers_must_be_canonical() {
    for (type_byte, what) in [
        (':', "integer"),
        ('$', "bulk string length"),
        ('*', "array length"),
        ('%', "map length"),
        ('=', "verbatim string length"),
    ] {
        for number in [
            "",
            "-",
            "+",
            "+5",
            "05",
            "00",
            "-0",
            "-05",
            "+0",
            "--1",
            " 5",
            "5 ",
            "5a",
            "\r5",
            "0x5",
            "9223372036854775808",
            "-9223372036854775809",
        ] {
            let frame = format!("{type_byte}{number}\r\n");
            assert_eq!(
                Parser::parse(frame.as_bytes()),
                invalid(&format!("invalid {what}")),
                "{frame:?}"
            );
        }
    }
    let not_utf8 = Parser::parse(b":\xff\r\n");
    assert_eq!(not_utf8, invalid("invalid integer"));
}

#[test]
fn test_only_minus_one_is_a_null_length() {
    for number in ["-2", "-5", "-7", "-10", "-01", "-9223372036854775808"] {
        for (type_byte, what) in [('$', "bulk string length"), ('*', "array length")] {
            let frame = format!("{type_byte}{number}\r\n");
            assert_eq!(
                Parser::parse(frame.as_bytes()),
                invalid(&format!("invalid {what}")),
                "{frame:?}"
            );
        }
    }
}

#[test]
fn test_bulk_string_data_must_end_in_crlf() {
    // Stricter than Valkey reading a request, which does not check the two
    // bytes: a reply with the wrong ones must not pass a test.
    for bad in [
        &b"$5\r\nhelloXX"[..],
        b"$5\r\nhello\rX",
        b"$5\r\nhelloX\n",
        b"$0\r\nXX",
        b"*1\r\n$5\r\nhelloXX",
    ] {
        assert_eq!(
            Parser::parse(bad),
            invalid("expected \\r\\n after bulk string"),
            "{}",
            bad.escape_ascii()
        );
    }
}

#[test]
fn test_line_content_must_be_utf8() {
    for bad in [&b"+\xff\r\n"[..], b"-ERR \xff\r\n", b"+ok\xe4\xb8\r\n"] {
        assert_eq!(
            Parser::parse(bad),
            invalid("line is not UTF-8"),
            "{}",
            bad.escape_ascii()
        );
    }
}

#[test]
fn test_length_past_the_buffer_is_incomplete() {
    for type_byte in ['$', '*', '%', '='] {
        let frame = format!("{type_byte}{}\r\ntxt:\r\n", i64::MAX);
        assert_eq!(
            Parser::parse(frame.as_bytes()),
            Err(ParseError::Incomplete),
            "{frame:?}"
        );
    }
}

#[test]
fn test_parse_bulk_string_too_short() {
    // Says 10 bytes but only provides 5
    assert_eq!(
        Parser::parse(b"$10\r\nhello\r\n"),
        Err(ParseError::Incomplete)
    );
}

// Edge value tests
#[test]
fn test_parse_zero_length_bulk_string() {
    let (value, consumed) = Parser::parse(b"$0\r\n\r\n").unwrap();
    assert_eq!(value, RespValue::BulkString(Some(vec![].into())));
    assert_eq!(consumed, 6);
}

#[test]
fn test_parse_empty_array() {
    let (value, consumed) = Parser::parse(b"*0\r\n").unwrap();
    assert_eq!(value, RespValue::Array(Some(vec![])));
    assert_eq!(consumed, 4);
}

#[test]
fn test_parse_null_array() {
    let (value, consumed) = Parser::parse(b"*-1\r\n").unwrap();
    assert_eq!(value, RespValue::Array(None));
    assert_eq!(consumed, 5);
}

#[test]
fn test_parse_negative_integer() {
    let (value, consumed) = Parser::parse(b":-42\r\n").unwrap();
    assert_eq!(value, RespValue::Integer(-42));
    assert_eq!(consumed, 6);
}

#[test]
fn test_parse_large_integers() {
    let (value, consumed) = Parser::parse(b":9223372036854775807\r\n").unwrap();
    assert_eq!(value, RespValue::Integer(i64::MAX));
    assert_eq!(consumed, 22);

    let (value, consumed) = Parser::parse(b":-9223372036854775808\r\n").unwrap();
    assert_eq!(value, RespValue::Integer(i64::MIN));
    assert_eq!(consumed, 23);
}

#[test]
fn test_parse_nested_arrays() {
    let data = b"*2\r\n*1\r\n$5\r\nhello\r\n*1\r\n$5\r\nworld\r\n";
    let (value, consumed) = Parser::parse(data).unwrap();
    assert_eq!(
        value,
        RespValue::array(vec![
            RespValue::array(vec![RespValue::bulk(b"hello".to_vec())]),
            RespValue::array(vec![RespValue::bulk(b"world".to_vec())]),
        ])
    );
    assert_eq!(consumed, data.len());
}

#[test]
fn test_parse_integer_out_of_range() {
    // i64::MAX + 1 and i64::MIN - 1
    for frame in [
        &b":9223372036854775808\r\n"[..],
        b":-9223372036854775809\r\n",
    ] {
        assert_eq!(Parser::parse(frame), invalid("invalid integer"));
    }
}

#[test]
fn test_parse_large_bulk_string() {
    let data = vec![b'x'; 100 * 1024];
    let frame = [b"$102400\r\n", &data[..], b"\r\n"].concat();
    let (value, consumed) = Parser::parse(&frame).unwrap();
    assert_eq!(value, RespValue::bulk(data));
    assert_eq!(consumed, frame.len());
}

// UTF-8 handling tests
#[test]
fn test_parse_unicode_simple_string() {
    let (value, consumed) = Parser::parse("+Hello 世界\r\n".as_bytes()).unwrap();
    assert_eq!(value, RespValue::SimpleString("Hello 世界".to_string()));
    assert_eq!(consumed, 15);
}

#[test]
fn test_parse_non_utf8_bulk_string() {
    // Binary data (not valid UTF-8) should work in bulk strings
    let data = b"$4\r\n\xFF\xFE\xFD\xFC\r\n";
    let (value, consumed) = Parser::parse(data).unwrap();
    assert_eq!(
        value,
        RespValue::BulkString(Some(vec![0xFF, 0xFE, 0xFD, 0xFC].into()))
    );
    assert_eq!(consumed, 10); // $4\r\n (4 bytes) + data (4 bytes) + \r\n (2 bytes) = 10
}

#[test]
fn test_parse_command_with_binary_key() {
    // A key with a NUL and bytes that are not UTF-8 survives both steps.
    let frame = b"*2\r\n$3\r\nGET\r\n$7\r\n\xFF\xFE\xFD\xFC\x00\x01\x02\r\n";
    let (value, consumed) = Parser::parse(frame).unwrap();
    assert_eq!(consumed, frame.len());
    assert_eq!(
        crate::Command::parse(&value).unwrap(),
        crate::Command::Get {
            key: b"\xFF\xFE\xFD\xFC\x00\x01\x02"
        }
    );
}

// Pipelining tests
#[test]
fn test_parse_commands_multiple() {
    let mut buf = BytesMut::from(&b"+OK\r\n+PONG\r\n:42\r\n"[..]);
    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 3);
    assert_eq!(commands[0], RespValue::SimpleString("OK".to_string()));
    assert_eq!(commands[1], RespValue::SimpleString("PONG".to_string()));
    assert_eq!(commands[2], RespValue::Integer(42));
    assert!(buf.is_empty());
}

#[test]
fn test_parse_commands_has_no_limit_of_its_own() {
    let values: Vec<_> = (0..200).map(RespValue::Integer).collect();
    let mut buf = BytesMut::new();
    for value in &values {
        value.serialize_flat(&mut buf);
    }
    assert_eq!(parse_commands(&mut buf), values);
    assert!(buf.is_empty());
}

#[test]
fn test_parse_commands_with_incomplete() {
    let mut buf = BytesMut::from(&b"+OK\r\n+PONG\r\n:42\r"[..]);
    let commands = parse_commands(&mut buf);
    let want = [RespValue::ok(), RespValue::pong()]; // the two complete ones
    assert_eq!(commands, want);
    assert_eq!(buf, b":42\r"[..]); // Incomplete remains in buffer
}

#[test]
fn test_parse_commands_with_error() {
    let mut buf = BytesMut::from(&b"+OK\r\n@BAD\r\n:42\r\n"[..]);
    let commands = parse_commands(&mut buf);
    assert_eq!(commands, [RespValue::ok()]); // the one before the error
    assert_eq!(buf, b"@BAD\r\n:42\r\n"[..]); // Error and rest remain
}

#[test]
fn test_parse_commands_empty_buffer() {
    let mut buf = BytesMut::new();
    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 0);
    assert!(buf.is_empty());
}

#[test]
fn test_parse_commands_buffer_consumption() {
    let mut buf = BytesMut::from(&b"+OK\r\n"[..]);
    let commands = parse_commands(&mut buf);
    assert_eq!(commands, [RespValue::ok()]);
    assert!(buf.is_empty());
}

#[test]
fn test_parse_bulk_string_with_crlf_in_data() {
    // Bulk string containing \r\n in the data
    let data = b"$6\r\nhel\r\no\r\n";
    let (value, consumed) = Parser::parse(data).unwrap();
    assert_eq!(
        value,
        RespValue::BulkString(Some(b"hel\r\no".to_vec().into()))
    );
    assert_eq!(consumed, 12); // $6\r\n (4 bytes) + data (6 bytes) + \r\n (2 bytes) = 12
}

#[test]
fn test_parse_array_incomplete_element() {
    // Array says 2 elements but only provides 1
    let data = b"*2\r\n$3\r\nGET\r\n";
    assert_eq!(Parser::parse(data), Err(ParseError::Incomplete));
}

// parse_commands_limited tests
#[test]
fn test_parse_commands_limited_returns_at_most_limit() {
    let mut buf = BytesMut::from(&b"+OK\r\n+PONG\r\n:42\r\n"[..]);
    let commands = parse_commands_limited(&mut buf, 2);
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0], RespValue::SimpleString("OK".to_string()));
    assert_eq!(commands[1], RespValue::SimpleString("PONG".to_string()));
    // The third command remains in the buffer
    assert_eq!(buf, b":42\r\n"[..]);
}

#[test]
fn test_parse_commands_limited_drains_remaining_on_next_call() {
    let mut buf = BytesMut::from(&b"+OK\r\n+PONG\r\n:42\r\n"[..]);
    let first = parse_commands_limited(&mut buf, 2);
    assert_eq!(first.len(), 2);

    let second = parse_commands_limited(&mut buf, 2);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0], RespValue::Integer(42));
    assert!(buf.is_empty());
}

#[test]
fn test_parse_commands_limited_zero_limit() {
    let mut buf = BytesMut::from(&b"+OK\r\n"[..]);
    let commands = parse_commands_limited(&mut buf, 0);
    assert_eq!(commands.len(), 0);
    assert_eq!(buf, b"+OK\r\n"[..]);
}

#[test]
fn test_parse_commands_limited_limit_greater_than_available() {
    let mut buf = BytesMut::from(&b"+OK\r\n:42\r\n"[..]);
    let commands = parse_commands_limited(&mut buf, 100);
    assert_eq!(commands, [RespValue::ok(), RespValue::Integer(42)]);
    assert!(buf.is_empty());
}

// --- RESP3 parser tests ---

#[test]
fn test_parse_resp3_null() {
    let (value, consumed) = Parser::parse(b"_\r\n").unwrap();
    assert_eq!(value, RespValue::Null);
    assert_eq!(consumed, 3);
}

#[test]
fn test_parse_resp3_null_incomplete() {
    assert_eq!(Parser::parse(b"_\r"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"_"), Err(ParseError::Incomplete));
}

#[test]
fn test_parse_resp3_null_invalid() {
    assert_eq!(Parser::parse(b"_x\r\n"), invalid("expected \\r\\n after _"));
}

#[test]
fn test_parse_resp3_map() {
    let data = b"%2\r\n$3\r\nkey\r\n$5\r\nvalue\r\n$5\r\ncount\r\n:42\r\n";
    let (value, consumed) = Parser::parse(data).unwrap();
    assert_eq!(
        value,
        RespValue::Map(vec![
            (
                RespValue::BulkString(Some(b"key".to_vec().into())),
                RespValue::BulkString(Some(b"value".to_vec().into())),
            ),
            (
                RespValue::BulkString(Some(b"count".to_vec().into())),
                RespValue::Integer(42),
            ),
        ])
    );
    assert_eq!(consumed, data.len());
}

#[test]
fn test_parse_resp3_empty_map() {
    let (value, consumed) = Parser::parse(b"%0\r\n").unwrap();
    assert_eq!(value, RespValue::Map(vec![]));
    assert_eq!(consumed, 4);
}

#[test]
fn test_parse_resp3_map_incomplete() {
    // Map says 1 entry but only provides key, no value
    assert_eq!(
        Parser::parse(b"%1\r\n$3\r\nkey\r\n"),
        Err(ParseError::Incomplete)
    );
}

#[test]
fn test_parse_resp3_map_with_nested_array() {
    let data = b"%1\r\n$4\r\ndata\r\n*2\r\n:1\r\n:2\r\n";
    let (value, consumed) = Parser::parse(data).unwrap();
    assert_eq!(
        value,
        RespValue::Map(vec![(
            RespValue::BulkString(Some(b"data".to_vec().into())),
            RespValue::Array(Some(vec![RespValue::Integer(1), RespValue::Integer(2)])),
        )])
    );
    assert_eq!(consumed, data.len());
}

#[test]
fn test_parse_resp3_null_in_pipeline() {
    let mut buf = BytesMut::from(&b"_\r\n+OK\r\n"[..]);
    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 2);
    assert_eq!(commands[0], RespValue::Null);
    assert_eq!(commands[1], RespValue::SimpleString("OK".to_string()));
}

// --- Allocation / recursion bounds (regression for the nightly fuzz OOMs) ---

/// `levels` nested single-element arrays wrapping `leaf`.
fn nested_arrays(levels: usize, leaf: &[u8]) -> Vec<u8> {
    let mut data = Vec::new();
    for _ in 0..levels {
        data.extend_from_slice(b"*1\r\n");
    }
    data.extend_from_slice(leaf);
    data
}

#[test]
fn test_nesting_at_depth_limit_is_accepted() {
    // The innermost array sits at depth MAX_DEPTH-1, which is still allowed.
    let data = nested_arrays(MAX_DEPTH, b":0\r\n");
    let (value, consumed) = Parser::parse(&data).expect("nesting up to the limit must parse");
    assert_eq!(consumed, data.len());
    let want = (0..MAX_DEPTH).fold(RespValue::Integer(0), |v, _| RespValue::array(vec![v]));
    assert_eq!(value, want);
}

#[test]
fn test_nesting_past_depth_limit_is_rejected() {
    // One level deeper drives the innermost array to depth MAX_DEPTH.
    let data = nested_arrays(MAX_DEPTH + 1, b":0\r\n");
    assert_eq!(Parser::parse(&data), invalid("nesting too deep"));
}

#[test]
fn test_map_shares_the_depth_budget() {
    // Maps and arrays draw from the same depth counter: an (empty) map reached
    // through MAX_DEPTH enclosing arrays is one level too deep, but the same
    // map one array shallower is fine.
    assert_eq!(
        Parser::parse(&nested_arrays(MAX_DEPTH, b"%0\r\n")),
        invalid("nesting too deep"),
    );
    let ok = nested_arrays(MAX_DEPTH - 1, b"%0\r\n");
    assert!(Parser::parse(&ok).is_ok());
}

#[test]
fn test_nested_maps_draw_from_the_depth_budget_through_keys_and_values() {
    // `levels` one-entry maps, each the value or the key of the one around it.
    let through_values =
        |levels: usize| [b"%1\r\n:0\r\n".repeat(levels), b":0\r\n".to_vec()].concat();
    let through_keys = |levels: usize| {
        [
            b"%1\r\n".repeat(levels),
            b":0\r\n".to_vec(),
            b":0\r\n".repeat(levels),
        ]
        .concat()
    };
    for nested in [&through_values as &dyn Fn(usize) -> Vec<u8>, &through_keys] {
        let at_limit = nested(MAX_DEPTH);
        let (_, consumed) = Parser::parse(&at_limit).unwrap();
        assert_eq!(consumed, at_limit.len());
        assert_eq!(
            Parser::parse(&nested(MAX_DEPTH + 1)),
            invalid("nesting too deep"),
        );
    }
}

#[test]
fn test_large_array_count_parses_when_elements_present() {
    // A count well past MAX_PREALLOC must still parse correctly — the cap only
    // limits up-front reservation; the vec grows to hold the real elements.
    let n = MAX_PREALLOC * 4;
    let mut data = format!("*{n}\r\n").into_bytes();
    for i in 0..n {
        data.extend_from_slice(format!(":{i}\r\n").as_bytes());
    }
    let (value, consumed) = Parser::parse(&data).unwrap();
    let want = (0..n).map(|i| RespValue::Integer(i as i64)).collect();
    assert_eq!(value, RespValue::array(want));
    assert_eq!(consumed, data.len());
}

#[test]
fn test_parse_resp3_verbatim() {
    let (value, consumed) = Parser::parse(b"=9\r\ntxt:hello\r\n").unwrap();
    assert_eq!(value, RespValue::verbatim_txt(&b"hello"[..]));
    assert_eq!(consumed, 15);
}

#[test]
fn test_parse_resp3_verbatim_empty_and_binary() {
    let (value, _) = Parser::parse(b"=4\r\nmkd:\r\n").unwrap();
    assert_eq!(
        value,
        RespValue::Verbatim {
            format: *b"mkd",
            data: bytes::Bytes::new(),
        }
    );
    // Length-prefixed, so an embedded CRLF is data.
    let (value, consumed) = Parser::parse(b"=8\r\ntxt:a\r\nb\r\n").unwrap();
    assert_eq!(value, RespValue::verbatim_txt(&b"a\r\nb"[..]));
    assert_eq!(consumed, 14);
}

#[test]
fn test_parse_resp3_verbatim_incomplete() {
    for partial in [&b"=9\r\n"[..], b"=9\r\ntxt:hel", b"=9\r\ntxt:hello\r"] {
        assert_eq!(Parser::parse(partial), Err(ParseError::Incomplete));
    }
}

#[test]
fn test_parse_resp3_verbatim_invalid() {
    let short = "verbatim string shorter than its format prefix";
    let format = "verbatim string format must be three bytes and a colon";
    let trailer = "expected \\r\\n after verbatim string";
    let length = "invalid verbatim string length";
    for (bad, message) in [
        (&b"=3\r\ntxt\r\n"[..], short),
        (b"=9\r\ntxtxhello\r\n", format),
        (b"=5\r\ntxt:hello\r\n", trailer), // length disagrees with the data
        (b"=4\r\ntxt:\rx", trailer),
        (b"=4\r\ntxt:x\n", trailer),
        (b"=-1\r\n", length), // no null verbatim string
        (b"=x\r\ntxt:\r\n", length),
    ] {
        assert_eq!(
            Parser::parse(bad),
            invalid(message),
            "{}",
            bad.escape_ascii()
        );
    }
}

#[test]
fn test_parse_resp3_verbatim_length_boundaries() {
    for short in [
        &b"=0\r\n\r\n"[..],
        b"=1\r\nt\r\n",
        b"=2\r\ntx\r\n",
        b"=3\r\ntxt\r\n",
    ] {
        assert_eq!(
            Parser::parse(short),
            invalid("verbatim string shorter than its format prefix"),
            "{}",
            short.escape_ascii()
        );
    }
}
