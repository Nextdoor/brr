use super::*;

fn parse_ok(buf: &[u8]) -> (Command<'_>, usize) {
    let (result, consumed) = parse_command(buf).expect("expected complete frame");
    (result.expect("expected valid command"), consumed)
}

fn parse_err(buf: &[u8]) -> (CommandError, usize) {
    let (result, consumed) = parse_command(buf).expect("expected complete frame");
    (result.unwrap_err(), consumed)
}

#[test]
fn test_parse_get() {
    let buf = b"*2\r\n$3\r\nGET\r\n$11\r\nbench:12345\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(
        cmd,
        Command::Get {
            key: b"bench:12345"
        }
    );
}

#[test]
fn test_parse_get_case_insensitive() {
    let buf = b"*2\r\n$3\r\nget\r\n$3\r\nfoo\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(cmd, Command::Get { key: b"foo" });
}

#[test]
fn test_parse_mget() {
    let buf = b"*3\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(
        cmd,
        Command::MGet {
            keys: vec![&b"key1"[..], &b"key2"[..]]
        }
    );
}

#[test]
fn test_parse_mget_spills_past_inline_args() {
    // More keys than INLINE_ARGS exercises the heap-spill branch in
    // parse_command. Build MGET with 20 keys (21 args total) and verify every
    // key is parsed correctly across the inline/spill boundary.
    let key_count = 20;
    let mut buf = format!("*{}\r\n$4\r\nMGET\r\n", key_count + 1).into_bytes();
    let mut expected: Vec<Vec<u8>> = Vec::new();
    for i in 0..key_count {
        let key = format!("key{i}");
        buf.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
        expected.push(key.into_bytes());
    }

    let (cmd, consumed) = parse_ok(&buf);
    assert_eq!(consumed, buf.len());
    match cmd {
        Command::MGet { keys } => {
            let got: Vec<Vec<u8>> = keys.iter().map(|k| k.to_vec()).collect();
            assert_eq!(got, expected);
        }
        other => panic!("expected MGET, got {other:?}"),
    }
}

#[test]
fn test_parse_args_at_inline_boundary() {
    // Exactly INLINE_ARGS arguments must parse via the inline path. An MGET
    // with INLINE_ARGS-1 keys (command name + keys == INLINE_ARGS) is the
    // widest command that stays inline.
    let key_count = INLINE_ARGS - 1;
    let mut buf = format!("*{}\r\n$4\r\nMGET\r\n", key_count + 1).into_bytes();
    for i in 0..key_count {
        let key = format!("k{i}");
        buf.extend_from_slice(format!("${}\r\n{}\r\n", key.len(), key).as_bytes());
    }

    let (cmd, consumed) = parse_ok(&buf);
    assert_eq!(consumed, buf.len());
    match cmd {
        Command::MGet { keys } => assert_eq!(keys.len(), key_count),
        other => panic!("expected MGET, got {other:?}"),
    }
}

#[test]
fn test_parse_exists() {
    let buf = b"*3\r\n$6\r\nEXISTS\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(
        cmd,
        Command::Exists {
            keys: vec![&b"key1"[..], &b"key2"[..]]
        }
    );
}

#[test]
fn test_parse_ping() {
    let buf = b"*1\r\n$4\r\nPING\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(cmd, Command::Ping { message: None });
}

#[test]
fn test_parse_ping_with_message() {
    let buf = b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(
        cmd,
        Command::Ping {
            message: Some(&b"hello"[..])
        }
    );
}

#[test]
fn test_parse_echo() {
    let buf = b"*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(cmd, Command::Echo { message: b"hello" });
}

#[test]
fn test_parse_cluster_slots() {
    let buf = b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(cmd, Command::ClusterSlots);
}

#[test]
fn test_parse_readonly() {
    let buf = b"*1\r\n$8\r\nREADONLY\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(cmd, Command::Readonly);
}

#[test]
fn test_parse_info() {
    let buf = b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(
        cmd,
        Command::Info {
            section: Some("server")
        }
    );
}

#[test]
fn test_parse_scan() {
    let buf = b"*4\r\n$4\r\nSCAN\r\n$1\r\n0\r\n$5\r\nMATCH\r\n$4\r\nns:*\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(
        cmd,
        Command::Scan {
            cursor: b"0",
            match_pattern: Some(&b"ns:*"[..]),
            count: None,
        }
    );
}

#[test]
fn test_parse_unknown_command() {
    let buf = b"*1\r\n$7\r\nUNKNOWN\r\n";
    let (err, consumed) = parse_err(buf);
    assert_eq!(consumed, buf.len());
    assert!(err.message.contains("unknown command"));
}

#[test]
fn test_parse_get_wrong_arg_count() {
    let buf = b"*3\r\n$3\r\nGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n";
    let (err, consumed) = parse_err(buf);
    assert_eq!(consumed, buf.len());
    assert!(err.message.contains("wrong number"));
}

#[test]
fn test_parse_incomplete() {
    assert!(parse_command(b"*2\r\n$3\r\nGET\r\n$5\r\nhe").is_none());
    assert!(parse_command(b"*2\r\n$3\r\nGET\r").is_none());
    assert!(parse_command(b"*2\r\n").is_none());
    assert!(parse_command(b"").is_none());
}

#[test]
fn test_parse_lone_empty_command_name() {
    // The smallest complete frame: one 6-byte element and nothing behind it.
    let buf = b"*1\r\n$0\r\n\r\n";
    let (err, consumed) = parse_err(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(err.reply_text(), "ERR unknown command ''");
}

#[test]
fn test_parse_mget_of_empty_keys() {
    // Four 6-byte keys outweigh the 10-byte name, so the frame averages under
    // 7 bytes per element.
    let buf = b"*5\r\n$4\r\nMGET\r\n$0\r\n\r\n$0\r\n\r\n$0\r\n\r\n$0\r\n\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(
        cmd,
        Command::MGet {
            keys: vec![&b""[..]; 4]
        }
    );
    for cut in 0..buf.len() {
        assert!(
            parse_command(&buf[..cut]).is_none(),
            "prefix of {cut} bytes"
        );
    }
}

#[test]
fn test_parse_with_trailing_data() {
    let buf = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*1\r\n$4\r\nPING\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, 22); // just the GET command
    assert_eq!(cmd, Command::Get { key: b"foo" });
}

#[test]
fn test_parse_non_array() {
    assert!(parse_command(b"+OK\r\n").is_none());
    assert!(parse_command(b"$3\r\nGET\r\n").is_none());
}

#[test]
fn test_parse_binary_key() {
    let buf = b"*2\r\n$3\r\nGET\r\n$4\r\n\xff\xfe\xfd\xfc\r\n";
    let (cmd, _) = parse_ok(buf);
    assert_eq!(
        cmd,
        Command::Get {
            key: &[0xff, 0xfe, 0xfd, 0xfc]
        }
    );
}

#[test]
fn test_parse_hello_no_args() {
    let buf = b"*1\r\n$5\r\nHELLO\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(cmd, Command::Hello { version: None });
}

#[test]
fn test_parse_hello_resp3() {
    let buf = b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n";
    let (cmd, consumed) = parse_ok(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(cmd, Command::Hello { version: Some(3) });
}

#[test]
fn test_parse_hello_unsupported_version() {
    let buf = b"*2\r\n$5\r\nHELLO\r\n$1\r\n4\r\n";
    let (err, consumed) = parse_err(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(err.reply_text(), "NOPROTO unsupported protocol version");
}
