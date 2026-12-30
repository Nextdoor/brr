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
    // INLINE_ARGS arguments are the most that stay inline; one more spills.
    for arg_count in [INLINE_ARGS, INLINE_ARGS + 1] {
        let keys: Vec<String> = (1..arg_count).map(|i| format!("k{i}")).collect();
        let keys: Vec<&[u8]> = keys.iter().map(String::as_bytes).collect();
        let buf = frame(&[&[&b"MGET"[..]], &keys[..]].concat());

        let (cmd, consumed) = parse_ok(&buf);
        assert_eq!(consumed, buf.len());
        assert_eq!(cmd, Command::MGet { keys });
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
    assert_eq!(err.reply_text(), "ERR unknown command 'UNKNOWN'");
}

#[test]
fn test_parse_get_wrong_arg_count() {
    let buf = b"*3\r\n$3\r\nGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n";
    let (err, consumed) = parse_err(buf);
    assert_eq!(consumed, buf.len());
    assert_eq!(
        err.reply_text(),
        "ERR wrong number of arguments for 'GET' command"
    );
}

#[test]
fn test_parse_incomplete() {
    assert!(parse_command(b"*2\r\n$3\r\nGET\r\n$5\r\nhe").is_none());
    assert!(parse_command(b"*2\r\n$3\r\nGET\r").is_none());
    assert!(parse_command(b"*2\r\n").is_none());
    assert!(parse_command(b"").is_none());
}

/// The wire form of a command: an array of bulk strings.
fn frame(args: &[&[u8]]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
        out.extend_from_slice(arg);
        out.extend_from_slice(b"\r\n");
    }
    out
}

const PING: &[u8] = b"*1\r\n$4\r\nPING\r\n";

#[test]
fn test_every_strict_prefix_is_incomplete() {
    // TCP can split a frame anywhere, including inside the final CRLF.
    let long_key = [b'k'; 300];
    for args in [
        &[&b"GET"[..], b"foo"][..],
        &[b"PING"],
        &[b"ECHO", b""],
        &[b"MGET", b"a", b"bb", b"ccc"],
        &[b"MGET", b"", b"", b"", b""],
        &[b"GET", &long_key],
        &[b"SCAN", b"0", b"MATCH", b"a\r\nb", b"COUNT", b"10"],
    ] {
        let buf = frame(args);
        for cut in 0..buf.len() {
            assert!(
                parse_command(&buf[..cut]).is_none(),
                "first {cut} bytes of {}",
                buf.escape_ascii()
            );
        }
        let (cmd, consumed) = parse_ok(&buf);
        assert_eq!(cmd, Command::from_args(args).unwrap());
        assert_eq!(consumed, buf.len());
    }
}

#[test]
fn test_malformed_frames_are_not_commands() {
    // Every row differs from Valkey, which never waits for more data here; the
    // comments say what it does. The PING behind each frame tells a parser that
    // skips the bad frame from one that stalls on it.
    for bad in [
        // `-ERR Protocol error: expected '$', got ':'`, closes.
        &b"*1\r\n:1\r\n"[..],
        // `-ERR Protocol error: expected '$', got '='`, closes.
        b"*1\r\n=4\r\nPING\r\n",
        // `-ERR Protocol error: invalid multibulk length`, closes.
        b"*abc\r\n",
        b"*1x\n$4\r\nPING\r\n",
        b"*a1\r\n$4\r\nPING\r\n",
        b"*1a\r\n$4\r\nPING\r\n",
        b"* 1\r\n$4\r\nPING\r\n",
        b"*+1\r\n$4\r\nPING\r\n",
        // No reply; skips the frame and answers the PING.
        b"*-1\r\n",
        // `-ERR Protocol error: invalid bulk length`, closes.
        b"*1\r\n$-1\r\n",
        b"*1\r\n$4x\r\nPING\r\n",
        b"*1\r\n$ 4\r\nPING\r\n",
        // `+PONG`: it does not check the two bytes after the data.
        b"*1\r\n$4\r\nPINGxx",
        b"*1\r\n$4\r\nPING\rx",
        b"*1\r\n$4\r\nPINGx\n",
        // `+PONG`: it does not check the byte after the header's `\r`.
        b"*1\rx$4\r\nPING\r\n",
        // Read as an inline command: an unknown-command error for `+OK`.
        b"+OK\r\n",
        // Read as an inline command: `+PONG`.
        b"PING\r\n",
        // A valid frame but for its first byte, so only the `*` check rejects
        // it. Read as two inline commands: unknown-command errors for `$1`
        // and `$4`, then `+PONG`.
        b"$1\r\n$4\r\nPING\r\n",
    ] {
        let buf = [bad, PING].concat();
        assert!(parse_command(&buf).is_none(), "{}", bad.escape_ascii());
    }
}

#[test]
fn test_empty_and_zero_padded_lengths_are_accepted() {
    // Differs from Valkey, which replies `-ERR Protocol error: invalid
    // multibulk length` to these counts and `invalid bulk length` to these bulk
    // lengths, and closes. An empty length reads as 0.
    for (bad, want) in [
        (&b"*\r\n"[..], Err("ERR expected non-empty array")),
        (
            b"*01\r\n$4\r\nPING\r\n",
            Ok(Command::Ping { message: None }),
        ),
        (
            b"*1\r\n$04\r\nPING\r\n",
            Ok(Command::Ping { message: None }),
        ),
        (b"*1\r\n$\r\n\r\n", Err("ERR unknown command ''")),
    ] {
        let buf = [bad, PING].concat();
        let (result, consumed) = parse_command(&buf).expect("a complete frame");
        let result = result.map_err(|e| e.reply_text());
        let want = want.map_err(str::to_string);
        assert_eq!(result, want, "{}", bad.escape_ascii());
        assert_eq!(consumed, bad.len(), "{}", bad.escape_ascii());
    }
}

#[test]
fn test_length_limits() {
    // Differs from Valkey, which replies `-ERR Protocol error: invalid
    // multibulk length` to the counts and `invalid bulk length` to the bulk
    // lengths, and closes.
    for header in [
        "*18446744073709551615\r\n",       // usize::MAX
        "*18446744073709551617\r\n",       // usize::MAX + 2, which wraps to 1
        "*1000000000000\r\n",              // fits a usize, but not the buffer
        "*1\r\n$18446744073709551615\r\n", // usize::MAX
        // Wraps to an end two bytes before the data starts, on the header's own
        // CRLF, so the trailing-CRLF check would pass and the slice would panic.
        "*1\r\n$18446744073709551614\r\n",
        // The data would start at byte 23, so it ends at usize::MAX and only
        // adding the trailing CRLF overflows.
        "*1\r\n$18446744073709551592\r\n",
    ] {
        let tail = if header.contains('$') {
            "PING\r\n"
        } else {
            "$4\r\nPING\r\n"
        };
        let buf = format!("{header}{tail}");
        assert!(parse_command(buf.as_bytes()).is_none(), "{buf:?}");
    }
}

#[test]
fn test_empty_array_is_an_error_that_consumes_its_header() {
    // Differs from Valkey, which sends no reply to `*0` and answers the PING.
    let buf = [b"*0\r\n", PING].concat();
    let (err, consumed) = parse_err(&buf);
    assert_eq!(err.reply_text(), "ERR expected non-empty array");
    assert_eq!(consumed, 4);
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
}

#[test]
fn test_parse_pipeline_by_consumed() {
    // How the connection's read loop uses it: advance by `consumed` until the
    // buffer holds only a partial frame.
    let partial = &frame(&[b"GET", b"foo"])[..15];
    let buf = [
        &frame(&[b"GET", b"foo"])[..],
        &frame(&[b"PING"]),
        &frame(&[b"MGET", b"a", b"bb"]),
        partial,
    ]
    .concat();

    let mut commands = Vec::new();
    let mut offset = 0;
    while let Some((result, consumed)) = parse_command(&buf[offset..]) {
        // Without this a parser that consumed nothing would loop for ever.
        assert!(consumed > 0 && consumed <= buf.len() - offset);
        commands.push(result.unwrap());
        offset += consumed;
    }
    assert_eq!(
        commands,
        [
            Command::Get { key: b"foo" },
            Command::Ping { message: None },
            Command::MGet {
                keys: vec![b"a", b"bb"]
            },
        ]
    );
    assert_eq!(&buf[offset..], partial);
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
