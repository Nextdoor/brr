//! Valkey compatibility tests - verify response formats match Valkey exactly.

use brr_protocol::{Command, Parser, RespValue};
use bytes::BytesMut;

#[test]
fn test_resp_ok_response_format() {
    let mut buf = BytesMut::new();
    RespValue::ok().serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"+OK\r\n");
}

#[test]
fn test_resp_pong_response_format() {
    let mut buf = BytesMut::new();
    RespValue::pong().serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"+PONG\r\n");
}

#[test]
fn test_resp_error_format() {
    let mut buf = BytesMut::new();
    RespValue::error("ERR unknown command 'BADCMD'").serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"-ERR unknown command 'BADCMD'\r\n");
}

#[test]
fn test_resp_null_bulk_string_format() {
    let mut buf = BytesMut::new();
    RespValue::null().serialize_flat(&mut buf);
    // Valkey uses $-1\r\n for null
    assert_eq!(&buf[..], b"$-1\r\n");
}

#[test]
fn test_resp_null_array_format() {
    let mut buf = BytesMut::new();
    RespValue::null_array().serialize_flat(&mut buf);
    // Valkey uses *-1\r\n for null arrays
    assert_eq!(&buf[..], b"*-1\r\n");
}

#[test]
fn test_resp_integer_response_format() {
    let mut buf = BytesMut::new();
    RespValue::Integer(42).serialize_flat(&mut buf);
    assert_eq!(&buf[..], b":42\r\n");

    buf.clear();
    RespValue::Integer(0).serialize_flat(&mut buf);
    assert_eq!(&buf[..], b":0\r\n");

    buf.clear();
    RespValue::Integer(-1).serialize_flat(&mut buf);
    assert_eq!(&buf[..], b":-1\r\n");
}

#[test]
fn test_resp_bulk_string_format() {
    let mut buf = BytesMut::new();
    RespValue::bulk(b"hello".to_vec()).serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"$5\r\nhello\r\n");
}

#[test]
fn test_resp_empty_bulk_string_format() {
    let mut buf = BytesMut::new();
    RespValue::bulk(vec![]).serialize_flat(&mut buf);
    // Empty string is $0\r\n\r\n (not null)
    assert_eq!(&buf[..], b"$0\r\n\r\n");
}

#[test]
fn test_resp_array_format() {
    let mut buf = BytesMut::new();
    RespValue::array(vec![
        RespValue::bulk(b"foo".to_vec()),
        RespValue::bulk(b"bar".to_vec()),
    ])
    .serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
}

#[test]
fn test_resp_empty_array_format() {
    let mut buf = BytesMut::new();
    RespValue::array(vec![]).serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"*0\r\n");
}

#[test]
fn test_resp_mget_response_with_nulls() {
    // MGET returns array with nulls for missing keys
    let mut buf = BytesMut::new();
    RespValue::array(vec![
        RespValue::bulk(b"value1".to_vec()),
        RespValue::null(),
        RespValue::bulk(b"value3".to_vec()),
    ])
    .serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"*3\r\n$6\r\nvalue1\r\n$-1\r\n$6\r\nvalue3\r\n");
}

#[test]
fn test_resp_case_insensitivity() {
    // Valkey accepts commands in any case
    let test_cases = vec![
        (b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n".as_slice(), "GET"),
        (b"*2\r\n$3\r\nget\r\n$3\r\nkey\r\n", "get"),
        (b"*2\r\n$3\r\nGeT\r\n$3\r\nkey\r\n", "GeT"),
    ];

    for (input, _name) in test_cases {
        let (resp_value, _) = Parser::parse(input).unwrap();
        let result = Command::parse(&resp_value);
        assert!(result.is_ok(), "Failed to parse case variant");
        assert!(matches!(result.unwrap(), Command::Get { .. }));
    }
}

#[test]
fn test_resp_cluster_slots_response_structure() {
    // CLUSTER SLOTS returns nested arrays
    // Format: [[start, end, [host, port, id, metadata], ...], ...]
    let slot_info = RespValue::array(vec![RespValue::array(vec![
        RespValue::Integer(0),
        RespValue::Integer(5460),
        RespValue::array(vec![
            RespValue::bulk(b"127.0.0.1".to_vec()),
            RespValue::Integer(7000),
            RespValue::bulk(b"node-0".to_vec()),
            RespValue::Map(vec![]),
        ]),
    ])]);

    let mut buf = BytesMut::new();
    slot_info.serialize_flat(&mut buf);

    // Verify it's properly nested
    let output = String::from_utf8(buf.to_vec()).unwrap();
    assert!(output.starts_with("*1\r\n*3\r\n")); // 1 slot range, 3 elements per range
}

#[test]
fn test_resp_hash_slot_for_known_keys() {
    // Redis-cli CLUSTER KEYSLOT returns these exact values
    // Verify our implementation matches
    use brr_protocol::compute_slot;

    // Known hash slot values from redis-cli (verified with redis-cli CLUSTER KEYSLOT)
    assert_eq!(compute_slot(b"foo"), 12182);
    assert_eq!(compute_slot(b"bar"), 5061);
    // Different keys have different slots
    assert_ne!(compute_slot(b"foo"), compute_slot(b"bar"));

    // Hash tags - only the portion in {} is hashed
    assert_eq!(compute_slot(b"{user:1000}"), 1649); // Hashes "user:1000"
    assert_eq!(compute_slot(b"{user:1000}:profile"), 1649); // Same hash tag
    assert_eq!(compute_slot(b"{user:1000}:settings"), 1649); // Same hash tag
}

#[test]
fn test_resp_command_parsing_compatibility() {
    // Test that we parse commands the same way Valkey does
    let commands = vec![
        // Basic GET
        (b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n".as_slice(), "GET"),
        // PING without message
        (b"*1\r\n$4\r\nPING\r\n", "PING"),
        // PING with message
        (b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n", "PING with msg"),
        // MGET - command + 2 keys = 3 elements
        (b"*3\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$2\r\nk2\r\n", "MGET"),
        // EXISTS
        (b"*2\r\n$6\r\nEXISTS\r\n$3\r\nkey\r\n", "EXISTS"),
    ];

    for (input, name) in commands {
        let result = Parser::parse(input);
        assert!(result.is_ok(), "{} failed to parse", name);

        let (resp_value, _) = result.unwrap();
        let cmd_result = Command::parse(&resp_value);
        assert!(cmd_result.is_ok(), "{} failed command parse", name);
    }
}

#[test]
fn test_resp_binary_safe_keys_and_values() {
    // Valkey is binary-safe for bulk strings
    let binary_data = vec![0x00, 0xFF, 0xFE, 0xFD, 0xFC, 0x01, 0x02];

    let mut buf = BytesMut::new();
    RespValue::bulk(binary_data.clone()).serialize_flat(&mut buf);

    // Parse it back
    let (parsed, _) = Parser::parse(&buf).unwrap();
    match parsed {
        RespValue::BulkString(Some(data)) => {
            assert_eq!(data, binary_data);
        }
        _ => panic!("expected bulk string"),
    }
}

#[test]
fn test_resp_protocol_version_info() {
    // INFO command should return proper format
    let info = b"# Server\nredis_version:7.0.0-brr\nredis_mode:cluster\n";

    let mut buf = BytesMut::new();
    RespValue::bulk(info.to_vec()).serialize_flat(&mut buf);

    // Should be a bulk string
    let expected = format!("${}\r\n", info.len()).into_bytes();
    assert!(buf.starts_with(&expected));
}

#[test]
fn test_resp_error_message_format() {
    // Valkey error messages follow specific patterns
    let error_cases = vec![
        (
            "ERR unknown command 'BADCMD'",
            b"-ERR unknown command 'BADCMD'\r\n".as_slice(),
        ),
        (
            "WRONGTYPE Operation against a key",
            b"-WRONGTYPE Operation against a key\r\n",
        ),
        (
            "ERR wrong number of arguments",
            b"-ERR wrong number of arguments\r\n",
        ),
    ];

    for (msg, expected) in error_cases {
        let mut buf = BytesMut::new();
        RespValue::error(msg).serialize_flat(&mut buf);
        assert_eq!(&buf[..], expected);
    }
}

#[test]
fn test_resp_moved_ask_format() {
    // MOVED and ASK responses follow specific format
    let mut buf = BytesMut::new();
    RespValue::error("MOVED 3999 127.0.0.1:6381").serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"-MOVED 3999 127.0.0.1:6381\r\n");

    buf.clear();
    RespValue::error("ASK 3999 127.0.0.1:6381").serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"-ASK 3999 127.0.0.1:6381\r\n");
}
