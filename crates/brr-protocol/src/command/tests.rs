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

// ECHO command tests
#[test]
fn test_parse_echo() {
    let value = make_cmd(&[b"ECHO", b"hello"]);
    let cmd = Command::parse(&value).unwrap();
    assert_eq!(cmd, Command::Echo { message: b"hello" });
}

// PING command edge cases
#[test]
fn test_parse_ping_with_multiple_args() {
    let value = make_cmd(&[b"PING", b"hello", b"world"]);
    let cmd = Command::parse(&value).unwrap();
    // Differs from Valkey, which rejects extra arguments; a known exception in
    // valkey_golden.rs (#56).
    assert_eq!(
        cmd,
        Command::Ping {
            message: Some(&b"hello"[..])
        }
    );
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
    // Differs from Valkey, which rejects extra arguments; a known exception in
    // valkey_golden.rs (#56).
    assert_eq!(cmd, Command::Readonly);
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

#[test]
fn test_names_are_case_insensitive() {
    // GET, SCAN, HELLO and BRR STATUS have tests of their own.
    let cases: &[(&[&[u8]], Command)] = &[
        (&[b"mget", b"k"], Command::MGet { keys: vec![b"k"] }),
        (&[b"exists", b"k"], Command::Exists { keys: vec![b"k"] }),
        (&[b"ping"], Command::Ping { message: None }),
        (&[b"echo", b"m"], Command::Echo { message: b"m" }),
        (&[b"readonly"], Command::Readonly),
        (&[b"readwrite"], Command::Readwrite),
        (&[b"asking"], Command::Asking),
        (&[b"info"], Command::Info { section: None }),
        (&[b"cluster", b"shards"], Command::ClusterShards),
        (&[b"cluster", b"nodes"], Command::ClusterNodes),
        (&[b"cluster", b"info"], Command::ClusterInfo),
        (
            &[b"cluster", b"keyslot", b"k"],
            Command::ClusterKeyslot { key: b"k" },
        ),
        (
            &[b"command", b"docs", b"get"],
            Command::CommandDocs {
                commands: vec!["get"],
            },
        ),
    ];
    for (args, want) in cases {
        assert_eq!(Command::from_args(args).unwrap(), *want, "{want:?}");
    }
}

#[test]
fn test_command_ignores_an_unknown_subcommand() {
    // Differs from Valkey: `ERR unknown subcommand 'FOO'. Try COMMAND HELP.`; a
    // known exception in valkey_golden.rs (#56).
    assert_eq!(
        Command::from_args(&[b"COMMAND", b"FOO"]).unwrap(),
        Command::Command
    );
}

// Error handling tests
#[test]
fn test_parse_empty_array() {
    let value = RespValue::Array(Some(vec![]));
    let err = Command::parse(&value).unwrap_err();
    assert_eq!(err.reply_text(), "ERR expected non-empty array");
}

#[test]
fn test_parse_non_array() {
    let value = RespValue::SimpleString("GET".to_string());
    let err = Command::parse(&value).unwrap_err();
    assert_eq!(err.reply_text(), "ERR expected non-empty array");
}

#[test]
fn test_parse_null_array() {
    let value = RespValue::Array(None);
    let err = Command::parse(&value).unwrap_err();
    assert_eq!(err.reply_text(), "ERR expected non-empty array");
}

#[test]
fn test_parse_non_string_elements() {
    for element in [
        RespValue::Integer(42),
        RespValue::BulkString(None),
        RespValue::Null,
        RespValue::Array(Some(vec![])),
    ] {
        let value = RespValue::Array(Some(vec![element]));
        let err = Command::parse(&value).unwrap_err();
        assert_eq!(err.reply_text(), "ERR expected bulk string", "{value:?}");
    }
}

#[test]
fn test_parse_simple_string_as_command_name() {
    let value = RespValue::Array(Some(vec![RespValue::SimpleString("PING".to_string())]));
    assert_eq!(
        Command::parse(&value).unwrap(),
        Command::Ping { message: None }
    );
}

#[test]
fn test_from_args_without_arguments() {
    let err = Command::from_args(&[]).unwrap_err();
    assert_eq!(err.reply_text(), "ERR expected non-empty array");
}

/// Error replies, byte for byte. Those for a bad `HELLO` version and for a
/// `RespValue` that is not a command have tests of their own.
///
/// Except where a comment says otherwise, a reply that differs from Valkey
/// does so only in wording, a known exception in `valkey_golden.rs` (#55).
/// `BRR` is brr's own command.
#[test]
fn test_error_replies_are_exact() {
    let cases: &[(&[&[u8]], &str)] = &[
        (&[b"GET"], "ERR wrong number of arguments for 'GET' command"),
        (
            &[b"GET", b"key1", b"key2"],
            "ERR wrong number of arguments for 'GET' command",
        ),
        (
            &[b"MGET"],
            "ERR wrong number of arguments for 'MGET' command",
        ),
        // Differs from Valkey: `ERR wrong number of arguments for 'exists'
        // command`.
        (
            &[b"EXISTS"],
            "ERR wrong number of arguments for 'EXISTS' command",
        ),
        (
            &[b"ECHO"],
            "ERR wrong number of arguments for 'ECHO' command",
        ),
        (
            &[b"ECHO", b"hello", b"world"],
            "ERR wrong number of arguments for 'ECHO' command",
        ),
        (
            &[b"CLUSTER"],
            "ERR wrong number of arguments for 'CLUSTER' command",
        ),
        (
            &[b"CLUSTER", b"KEYSLOT"],
            "ERR wrong number of arguments for 'CLUSTER KEYSLOT' command",
        ),
        // Differs from Valkey: `ERR wrong number of arguments for
        // 'cluster|keyslot' command`.
        (
            &[b"CLUSTER", b"KEYSLOT", b"a", b"b"],
            "ERR wrong number of arguments for 'CLUSTER KEYSLOT' command",
        ),
        (
            &[b"CLUSTER", b"UNKNOWN"],
            "ERR unknown CLUSTER subcommand 'UNKNOWN'",
        ),
        (
            &[b"cluster", b"foo"],
            "ERR unknown CLUSTER subcommand 'FOO'",
        ),
        (&[b"BRR"], "ERR wrong number of arguments for 'BRR' command"),
        (
            &[b"BRR", b"UNKNOWN"],
            "ERR unknown BRR subcommand 'UNKNOWN'",
        ),
        (&[b"brr", b"foo"], "ERR unknown BRR subcommand 'FOO'"),
        (&[b"UNKNOWN"], "ERR unknown command 'UNKNOWN'"),
        (&[b"foo", b"bar"], "ERR unknown command 'FOO'"),
        (&[b""], "ERR unknown command ''"),
        // Differs from Valkey, which echoes the raw bytes: `ERR unknown command
        // '\xff\xfe', with args beginning with: `.
        (&[b"\xff\xfe"], "ERR unknown command '\u{fffd}\u{fffd}'"),
        (
            &[b"\xff\xfe\xfd"],
            "ERR unknown command '\u{fffd}\u{fffd}\u{fffd}'",
        ),
        (
            &[b"SCAN"],
            "ERR wrong number of arguments for 'SCAN' command",
        ),
        // Differs from Valkey, where TYPE is a valid option: it replies with a
        // SCAN page.
        (
            &[b"SCAN", b"0", b"TYPE", b"string"],
            "ERR syntax error: unexpected argument 'TYPE'",
        ),
        (
            &[b"SCAN", b"0", b"MATCH", b"ns:*", b"TYPE", b"string"],
            "ERR syntax error: unexpected argument 'TYPE'",
        ),
        // Differs from Valkey: `ERR syntax error`.
        (
            &[b"SCAN", b"0", b"MATCH"],
            "ERR syntax error: MATCH requires a pattern argument",
        ),
        (
            &[b"SCAN", b"0", b"COUNT"],
            "ERR syntax error: COUNT requires a numeric argument",
        ),
        (
            &[b"SCAN", b"0", b"MATCH", b"ns:*", b"COUNT"],
            "ERR syntax error: COUNT requires a numeric argument",
        ),
        // Same as Valkey.
        (
            &[b"SCAN", b"0", b"COUNT", b"abc"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"SCAN", b"0", b"MATCH", b"ns:*", b"COUNT", b"abc"],
            "ERR value is not an integer or out of range",
        ),
        (
            &[b"SCAN", b"0", b"COUNT", b"18446744073709551616"],
            "ERR value is not an integer or out of range",
        ),
        // Differs from Valkey: `ERR syntax error`.
        (
            &[b"SCAN", b"0", b"COUNT", b"-1"],
            "ERR value is not an integer or out of range",
        ),
        // Differs from Valkey: `ERR value is not an integer or out of range`.
        (&[b"SCAN", b"0", b"COUNT", b"\xff"], "ERR invalid UTF-8"),
        // Differs from Valkey: an empty payload, as for any unknown section
        // (`$0`, or `=4 txt:` on RESP3).
        (&[b"INFO", b"\xff"], "ERR invalid UTF-8"),
        // Differs from Valkey: `*0` (`%0` on RESP3), as for any unknown name.
        (&[b"COMMAND", b"DOCS", b"\xff"], "ERR invalid UTF-8"),
        // Differs from Valkey: `ERR Protocol version is not an integer or out
        // of range`.
        (&[b"HELLO", b"\xff"], "ERR invalid UTF-8"),
    ];
    for (args, want) in cases {
        let shown: Vec<String> = args.iter().map(|a| a.escape_ascii().to_string()).collect();
        let err = Command::from_args(args).expect_err(&shown.join(" "));
        assert_eq!(err.reply_text(), *want, "{shown:?}");
    }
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
fn test_scan_last_repeated_option_wins() {
    let args: &[&[u8]] = &[
        b"SCAN", b"0", b"MATCH", b"a", b"COUNT", b"1", b"MATCH", b"b", b"COUNT", b"2",
    ];
    assert_eq!(
        Command::from_args(args).unwrap(),
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(b"b"),
            count: Some(2),
        }
    );
}

#[test]
fn test_scan_count_boundaries() {
    for (count, want) in [
        // Differs from Valkey: `ERR syntax error`; a known exception in
        // valkey_golden.rs (#56).
        (&b"0"[..], 0),
        (b"255", 255),
        (b"256", 256),
        (b"9223372036854775807", i64::MAX as u64),
        // Differs from Valkey: `ERR value is not an integer or out of range`
        // for a count above i64::MAX, a sign or a leading zero.
        (b"18446744073709551615", u64::MAX),
        (b"+5", 5),
        (b"007", 7),
    ] {
        assert_eq!(
            Command::from_args(&[b"SCAN", b"0", b"COUNT", count]).unwrap(),
            Command::Scan {
                cursor: b"0",
                match_pattern: None,
                count: Some(want),
            },
            "{}",
            count.escape_ascii()
        );
    }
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
