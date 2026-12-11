//! Tests for pipelining support - multiple commands in a single buffer.

use brr_protocol::{parse_commands, Command, RespValue};
use bytes::BytesMut;

#[test]
fn test_pipeline_multiple_gets() {
    // 5 GET commands in one buffer
    let mut buf = BytesMut::new();
    for i in 1..=5 {
        let cmd = format!("*2\r\n$3\r\nGET\r\n$4\r\nkey{}\r\n", i);
        buf.extend_from_slice(cmd.as_bytes());
    }

    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 5);
    assert!(buf.is_empty());

    // Verify each is a GET command
    for (i, resp_value) in commands.iter().enumerate() {
        let cmd = Command::parse(resp_value).unwrap();
        match cmd {
            Command::Get { key } => {
                let expected = format!("key{}", i + 1);
                assert_eq!(key, expected.as_bytes());
            }
            _ => panic!("expected GET command"),
        }
    }
}

#[test]
fn test_pipeline_mixed_commands() {
    // Pipeline with different command types - build properly without whitespace
    let mut buf = BytesMut::new();
    buf.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
    buf.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n");
    buf.extend_from_slice(b"*3\r\n$4\r\nMGET\r\n$2\r\nk1\r\n$2\r\nk2\r\n"); // MGET + 2 keys = 3 elements
    buf.extend_from_slice(b"*2\r\n$6\r\nEXISTS\r\n$3\r\nkey\r\n");

    let commands = parse_commands(&mut buf);

    // Debug: print what we got
    eprintln!(
        "Got {} commands, buffer remaining: {} bytes",
        commands.len(),
        buf.len()
    );
    if !buf.is_empty() {
        eprintln!("Remaining buffer: {:?}", std::str::from_utf8(&buf));
    }

    assert_eq!(
        commands.len(),
        4,
        "Expected 4 commands but got {}",
        commands.len()
    );
    assert!(buf.is_empty());

    // Verify command types
    assert!(matches!(
        Command::parse(&commands[0]).unwrap(),
        Command::Ping { .. }
    ));
    assert!(matches!(
        Command::parse(&commands[1]).unwrap(),
        Command::Get { .. }
    ));
    assert!(matches!(
        Command::parse(&commands[2]).unwrap(),
        Command::MGet { .. }
    ));
    assert!(matches!(
        Command::parse(&commands[3]).unwrap(),
        Command::Exists { .. }
    ));
}

#[test]
fn test_pipeline_with_errors() {
    // Pipeline where second command is malformed
    let pipeline = b"*1\r\n$4\r\nPING\r\n\
                     @INVALID\r\n\
                     *1\r\n$4\r\nPING\r\n";

    let mut buf = BytesMut::from(&pipeline[..]);
    let commands = parse_commands(&mut buf);

    // Should only parse first command, stop at error
    assert_eq!(commands.len(), 1);
    assert!(matches!(
        Command::parse(&commands[0]).unwrap(),
        Command::Ping { .. }
    ));

    // Invalid data should remain in buffer
    assert!(buf.starts_with(b"@INVALID"));
}

#[test]
fn test_pipeline_with_incomplete_last_command() {
    // Complete commands followed by incomplete
    let pipeline = b"*1\r\n$4\r\nPING\r\n\
                     *1\r\n$4\r\nPING\r\n\
                     *2\r\n$3\r\nGET\r\n";

    let mut buf = BytesMut::from(&pipeline[..]);
    let commands = parse_commands(&mut buf);

    // Should parse first two complete commands
    assert_eq!(commands.len(), 2);

    // Incomplete command should remain in buffer
    assert_eq!(&buf[..], b"*2\r\n$3\r\nGET\r\n");
}

#[test]
fn test_large_pipeline() {
    // 100 commands in pipeline
    let mut buf = BytesMut::new();
    for i in 0..100 {
        let cmd = format!("*2\r\n$3\r\nGET\r\n$5\r\nkey{:02}\r\n", i);
        buf.extend_from_slice(cmd.as_bytes());
    }

    let _original_len = buf.len();
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 100);
    assert!(buf.is_empty());

    // Verify all commands parsed correctly
    for (i, resp_value) in commands.iter().enumerate() {
        let cmd = Command::parse(resp_value).unwrap();
        match cmd {
            Command::Get { key } => {
                let expected = format!("key{:02}", i);
                assert_eq!(key, expected.as_bytes());
            }
            _ => panic!("expected GET command"),
        }
    }
}

#[test]
fn test_pipeline_buffer_growth() {
    // Start with small buffer, add commands that exceed initial capacity
    let mut buf = BytesMut::with_capacity(64);

    // Add commands that will exceed 64 bytes
    for i in 0..10 {
        let key = format!("verylongk{}", i);
        let cmd = format!("*2\r\n$3\r\nGET\r\n${}\r\n{}\r\n", key.len(), key);
        buf.extend_from_slice(cmd.as_bytes());
    }

    assert!(buf.len() > 64); // Should have grown

    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 10);
    assert!(buf.is_empty());
}

#[test]
fn test_pipeline_response_order() {
    // Verify responses are generated in same order as commands
    let pipeline = b"*1\r\n$4\r\nPING\r\n\
                     *2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n\
                     *1\r\n$4\r\nPING\r\n\
                     *2\r\n$4\r\nECHO\r\n$5\r\nworld\r\n";

    let mut buf = BytesMut::from(&pipeline[..]);
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 4);

    // Generate responses in order
    let mut response_buf = BytesMut::new();
    for resp_value in commands {
        let cmd = Command::parse(&resp_value).unwrap();
        let response = match cmd {
            Command::Ping { message: None } => RespValue::pong(),
            Command::Echo { message } => RespValue::bulk(message.to_vec()),
            _ => panic!("unexpected command"),
        };
        response.serialize_flat(&mut response_buf);
    }

    // Should have: PONG, hello, PONG, world
    let expected = b"+PONG\r\n$5\r\nhello\r\n+PONG\r\n$5\r\nworld\r\n";
    assert_eq!(&response_buf[..], expected);
}

#[test]
fn test_pipeline_empty_buffer() {
    let mut buf = BytesMut::new();
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 0);
    assert!(buf.is_empty());
}

#[test]
fn test_pipeline_single_command() {
    let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n"[..]);
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 1);
    assert!(buf.is_empty());
}

#[test]
fn test_pipeline_with_large_bulk_strings() {
    // Pipeline with commands containing large values
    let mut buf = BytesMut::new();

    // Add 3 commands with 10KB keys each
    for _i in 0..3 {
        let key = vec![b'x'; 10 * 1024];
        buf.extend_from_slice(b"*2\r\n$3\r\nGET\r\n");
        buf.extend_from_slice(format!("${}\r\n", key.len()).as_bytes());
        buf.extend_from_slice(&key);
        buf.extend_from_slice(b"\r\n");
    }

    let commands = parse_commands(&mut buf);
    assert_eq!(commands.len(), 3);
    assert!(buf.is_empty());

    // Verify each command has correct key size
    for resp_value in commands {
        let cmd = Command::parse(&resp_value).unwrap();
        match cmd {
            Command::Get { key } => {
                assert_eq!(key.len(), 10 * 1024);
            }
            _ => panic!("expected GET command"),
        }
    }
}

#[test]
fn test_pipeline_preserves_buffer_on_incomplete() {
    // Multiple complete commands, then incomplete
    let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPI"[..]);
    let original_incomplete = b"*1\r\n$4\r\nPI";

    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 2);
    assert_eq!(&buf[..], original_incomplete);
}

#[test]
fn test_pipeline_cluster_commands() {
    // Pipeline with cluster commands
    let pipeline = b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n\
                     *2\r\n$7\r\nCLUSTER\r\n$5\r\nNODES\r\n\
                     *2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n\
                     *3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$3\r\nkey\r\n";

    let mut buf = BytesMut::from(&pipeline[..]);
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 4);
    assert!(buf.is_empty());

    // Verify cluster commands
    assert!(matches!(
        Command::parse(&commands[0]).unwrap(),
        Command::ClusterSlots
    ));
    assert!(matches!(
        Command::parse(&commands[1]).unwrap(),
        Command::ClusterNodes
    ));
    assert!(matches!(
        Command::parse(&commands[2]).unwrap(),
        Command::ClusterInfo
    ));
    assert!(matches!(
        Command::parse(&commands[3]).unwrap(),
        Command::ClusterKeyslot { .. }
    ));
}
