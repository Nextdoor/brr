use super::*;

fn make_cmd(args: &[&[u8]]) -> RespValue {
    RespValue::Array(Some(
        args.iter()
            .map(|a| RespValue::BulkString(Some(a.to_vec().into())))
            .collect(),
    ))
}

#[test]
fn test_parse_get() {
    let value = make_cmd(&[b"GET", b"mykey"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Get { key: b"mykey" });
}

#[test]
fn test_parse_mget() {
    let value = make_cmd(&[b"MGET", b"key1", b"key2"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::MGet {
            keys: vec![&b"key1"[..], &b"key2"[..]]
        }
    );
}

#[test]
fn test_parse_ping() {
    let value = make_cmd(&[b"PING"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Ping { message: None });

    let value = make_cmd(&[b"PING", b"hello"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Ping {
            message: Some(&b"hello"[..])
        }
    );
}

#[test]
fn test_parse_cluster_keyslot() {
    let value = make_cmd(&[b"CLUSTER", b"KEYSLOT", b"mykey"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterKeyslot { key: b"mykey" });
}

#[test]
fn test_parse_unknown_command() {
    let value = make_cmd(&[b"UNKNOWN"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// GET command tests
#[test]
fn test_parse_get_wrong_args_none() {
    let value = make_cmd(&[b"GET"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("wrong number"));
}

#[test]
fn test_parse_get_wrong_args_multiple() {
    let value = make_cmd(&[b"GET", b"key1", b"key2"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// MGET command tests
#[test]
fn test_parse_mget_single_key() {
    let value = make_cmd(&[b"MGET", b"key1"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::MGet {
            keys: vec![&b"key1"[..]]
        }
    );
}

#[test]
fn test_parse_mget_no_keys() {
    let value = make_cmd(&[b"MGET"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// EXISTS command tests
#[test]
fn test_parse_exists_single() {
    let value = make_cmd(&[b"EXISTS", b"key1"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Exists {
            keys: vec![&b"key1"[..]]
        }
    );
}

#[test]
fn test_parse_exists_multiple() {
    let value = make_cmd(&[b"EXISTS", b"key1", b"key2", b"key3"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Exists {
            keys: vec![&b"key1"[..], &b"key2"[..], &b"key3"[..]]
        }
    );
}

#[test]
fn test_parse_exists_no_keys() {
    let value = make_cmd(&[b"EXISTS"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// ECHO command tests
#[test]
fn test_parse_echo() {
    let value = make_cmd(&[b"ECHO", b"hello"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Echo { message: b"hello" });
}

#[test]
fn test_parse_echo_no_message() {
    let value = make_cmd(&[b"ECHO"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_parse_echo_multiple_args() {
    let value = make_cmd(&[b"ECHO", b"hello", b"world"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// PING command edge cases
#[test]
fn test_parse_ping_with_multiple_args() {
    let value = make_cmd(&[b"PING", b"hello", b"world"]);
    let result = Command::parse(&value);
    assert!(result.is_ok()); // PING accepts any number of args (Valkey behavior)
}

// CLUSTER command tests
#[test]
fn test_parse_cluster_slots() {
    let value = make_cmd(&[b"CLUSTER", b"SLOTS"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterSlots);
}

#[test]
fn test_parse_cluster_shards() {
    let value = make_cmd(&[b"CLUSTER", b"SHARDS"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterShards);
}

#[test]
fn test_parse_cluster_nodes() {
    let value = make_cmd(&[b"CLUSTER", b"NODES"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterNodes);
}

#[test]
fn test_parse_cluster_info() {
    let value = make_cmd(&[b"CLUSTER", b"INFO"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterInfo);
}

#[test]
fn test_parse_cluster_keyslot_no_key() {
    let value = make_cmd(&[b"CLUSTER", b"KEYSLOT"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_parse_cluster_unknown_subcommand() {
    let value = make_cmd(&[b"CLUSTER", b"UNKNOWN"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("unknown CLUSTER subcommand"));
}

#[test]
fn test_parse_cluster_no_subcommand() {
    let value = make_cmd(&[b"CLUSTER"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// Replica commands tests
#[test]
fn test_parse_readonly() {
    let value = make_cmd(&[b"READONLY"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Readonly);
}

#[test]
fn test_parse_readwrite() {
    let value = make_cmd(&[b"READWRITE"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Readwrite);
}

#[test]
fn test_parse_asking() {
    let value = make_cmd(&[b"ASKING"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Asking);
}

#[test]
fn test_parse_readonly_with_args() {
    let value = make_cmd(&[b"READONLY", b"extra"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Readonly); // Extra args ignored (Valkey behavior)
}

// INFO command tests
#[test]
fn test_parse_info() {
    let value = make_cmd(&[b"INFO"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Info { section: None });
}

#[test]
fn test_parse_info_with_section() {
    let value = make_cmd(&[b"INFO", b"replication"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Info {
            section: Some("replication")
        }
    );
}

// COMMAND tests
#[test]
fn test_parse_command() {
    let value = make_cmd(&[b"COMMAND"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Command);
}

#[test]
fn test_parse_command_docs() {
    let value = make_cmd(&[b"COMMAND", b"DOCS"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::CommandDocs { commands: vec![] });
}

#[test]
fn test_parse_command_docs_with_commands() {
    let value = make_cmd(&[b"COMMAND", b"DOCS", b"GET", b"SET"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::CommandDocs {
            commands: vec!["GET", "SET"]
        }
    );
}

// BRR command tests
#[test]
fn test_parse_brr_status() {
    let value = make_cmd(&[b"BRR", b"STATUS"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::BrrStatus);
}

#[test]
fn test_parse_brr_status_case_insensitive() {
    let value = make_cmd(&[b"brr", b"status"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::BrrStatus);

    let value = make_cmd(&[b"Brr", b"Status"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::BrrStatus);
}

#[test]
fn test_parse_brr_unknown_subcommand() {
    let value = make_cmd(&[b"BRR", b"UNKNOWN"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("unknown BRR subcommand"));
}

#[test]
fn test_parse_brr_no_subcommand() {
    let value = make_cmd(&[b"BRR"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

// Case insensitivity tests
#[test]
fn test_parse_lowercase_command() {
    let value = make_cmd(&[b"get", b"mykey"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Get { key: b"mykey" });
}

#[test]
fn test_parse_mixed_case_command() {
    let value = make_cmd(&[b"GeT", b"mykey"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Get { key: b"mykey" });
}

#[test]
fn test_parse_lowercase_cluster_subcommand() {
    let value = make_cmd(&[b"cluster", b"slots"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::ClusterSlots);
}

// Error handling tests
#[test]
fn test_parse_empty_array() {
    let value = RespValue::Array(Some(vec![]));
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("expected non-empty array"));
}

#[test]
fn test_parse_non_array() {
    let value = RespValue::SimpleString("GET".to_string());
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_parse_null_array() {
    let value = RespValue::Array(None);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_parse_integer_as_command() {
    let value = RespValue::Array(Some(vec![RespValue::Integer(42)]));
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_parse_non_utf8_command_name() {
    let invalid_utf8 = vec![0xFF, 0xFE, 0xFD];
    let value = RespValue::Array(Some(vec![RespValue::BulkString(Some(invalid_utf8.into()))]));
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("unknown command"));
}

// Binary key tests
#[test]
fn test_parse_get_with_binary_key() {
    let binary_key = vec![0xFF, 0xFE, 0xFD, 0xFC];
    let value = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"GET".to_vec().into())),
        RespValue::BulkString(Some(binary_key.clone().into())),
    ]));
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Get { key: &binary_key });
}

#[test]
fn test_parse_mget_with_mixed_keys() {
    let binary = vec![0xFF, 0xFE];
    let value = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"MGET".to_vec().into())),
        RespValue::BulkString(Some(b"key1".to_vec().into())),
        RespValue::BulkString(Some(binary.clone().into())),
        RespValue::BulkString(Some(b"key3".to_vec().into())),
    ]));
    let cmd = Command::parse(&value).unwrap();
    match cmd {
        Command::MGet { keys } => {
            assert_eq!(keys.len(), 3);
            assert_eq!(keys[0], b"key1");
            assert_eq!(keys[1], &binary[..]);
            assert_eq!(keys[2], b"key3");
        }
        _ => panic!("expected MGET"),
    }
}

// SCAN command tests
#[test]
fn test_parse_scan_basic() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"users:*"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"users:*"[..]),
            count: None,
        }
    );
}

#[test]
fn test_parse_scan_with_count() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"ns:*", b"COUNT", b"100"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(100),
        }
    );
}

#[test]
fn test_parse_scan_with_cursor() {
    let value = make_cmd(&[b"SCAN", b"abc123", b"MATCH", b"users"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"abc123",
            match_pattern: Some(&b"users"[..]),
            count: None,
        }
    );
}

#[test]
fn test_parse_scan_count_before_match() {
    let value = make_cmd(&[b"SCAN", b"0", b"COUNT", b"50", b"MATCH", b"ns:*"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(50),
        }
    );
}

#[test]
fn test_parse_scan_case_insensitive() {
    let value = make_cmd(&[b"scan", b"0", b"match", b"ns:*", b"count", b"10"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: Some(10),
        }
    );
}

#[test]
fn test_parse_scan_keyspace_only() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"users"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"users"[..]),
            count: None,
        }
    );
}

#[test]
fn test_parse_scan_no_match() {
    // SCAN 0 without MATCH should succeed — scans all keyspaces
    let value = make_cmd(&[b"SCAN", b"0"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: None,
            count: None,
        }
    );
}

#[test]
fn test_parse_scan_no_match_with_count() {
    let value = make_cmd(&[b"SCAN", b"0", b"COUNT", b"50"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: None,
            count: Some(50),
        }
    );
}

#[test]
fn test_parse_scan_missing_cursor() {
    let value = make_cmd(&[b"SCAN"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("wrong number"));
}

#[test]
fn test_parse_scan_invalid_count() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"ns:*", b"COUNT", b"abc"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("not an integer"));
}

#[test]
fn test_parse_scan_match_missing_pattern() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("MATCH requires"));
}

#[test]
fn test_parse_scan_count_missing_value() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"ns:*", b"COUNT"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("COUNT requires"));
}

#[test]
fn test_parse_scan_unexpected_arg() {
    let value = make_cmd(&[b"SCAN", b"0", b"MATCH", b"ns:*", b"TYPE", b"string"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("unexpected argument"));
}

// HELLO command tests
#[test]
fn test_parse_hello_no_args() {
    let value = make_cmd(&[b"HELLO"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Hello { version: None });
}

#[test]
fn test_parse_hello_resp2() {
    let value = make_cmd(&[b"HELLO", b"2"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Hello { version: Some(2) });
}

#[test]
fn test_parse_hello_resp3() {
    let value = make_cmd(&[b"HELLO", b"3"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Hello { version: Some(3) });
}

#[test]
fn test_parse_hello_case_insensitive() {
    let value = make_cmd(&[b"hello", b"3"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Hello { version: Some(3) });
}

#[test]
fn test_parse_hello_unsupported_version() {
    // Valkey's helloCommand replies `-NOPROTO unsupported protocol version`
    // for any integer other than 2 or 3, with NOPROTO as the error code.
    // The i64 bounds pin that the version is read as 64-bit, as Valkey's
    // getLongLongFromObjectOrReply reads it.
    for version in [
        &b"4"[..],
        b"1",
        b"0",
        b"-1",
        b"9223372036854775807",
        b"-9223372036854775808",
    ] {
        let value = make_cmd(&[b"HELLO", version]);
        let err = Command::parse(&value).unwrap_err();
        assert_eq!(err.code, "NOPROTO");
        assert_eq!(err.reply_text(), "NOPROTO unsupported protocol version");
    }
}

#[test]
fn test_parse_hello_non_canonical_version_is_not_an_integer() {
    // Like Valkey's string2ll, only the canonical form is an integer.
    // Past the i64 bounds is out of range, which Valkey reports the same way.
    for version in [
        &b"three"[..],
        b"+3",
        b"03",
        b" 3",
        b"",
        b"9223372036854775808",
        b"-9223372036854775809",
    ] {
        let value = make_cmd(&[b"HELLO", version]);
        let err = Command::parse(&value).unwrap_err();
        assert_eq!(
            err.reply_text(),
            "ERR Protocol version is not an integer or out of range",
            "{version:?}"
        );
    }
}

#[test]
fn test_parse_hello_invalid_version() {
    let value = make_cmd(&[b"HELLO", b"abc"]);
    let result = Command::parse(&value);
    assert!(result.is_err());
}
