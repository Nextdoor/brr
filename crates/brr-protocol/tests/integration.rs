//! Integration tests for full request-response cycles.

use brr_protocol::parser::ParseError;
use brr_protocol::{parse_commands, Command, Parser, RespValue};
use bytes::BytesMut;

/// Helper function to simulate a full command cycle: parse RESP -> extract command -> generate response
fn command_cycle(input: &[u8]) -> Result<RespValue, String> {
    // Parse RESP
    let (resp_value, _) = Parser::parse(input).map_err(|e| format!("{:?}", e))?;

    // Parse command
    let command = Command::parse(&resp_value).map_err(|e| e.message)?;

    // Generate mock response based on command
    Ok(generate_mock_response(command))
}

/// Generate a mock response for a command (simulates server behavior)
fn generate_mock_response(cmd: Command) -> RespValue {
    match cmd {
        Command::Get { key: _ } => RespValue::null(), // Key not found
        Command::MGet { keys } => RespValue::array(vec![RespValue::null(); keys.len()]),
        Command::Exists { keys: _ } => RespValue::Integer(0), // None exist
        Command::Ping { message } => match message {
            Some(msg) => RespValue::bulk(msg.to_vec()),
            None => RespValue::pong(),
        },
        Command::Echo { message } => RespValue::bulk(message.to_vec()),
        Command::ClusterSlots => RespValue::array(vec![]),
        Command::ClusterShards => RespValue::array(vec![]),
        Command::ClusterNodes => RespValue::bulk(b"".to_vec()),
        Command::ClusterInfo => RespValue::bulk(b"cluster_state:ok\n".to_vec()),
        Command::ClusterKeyslot { key: _ } => RespValue::Integer(0),
        Command::Readonly => RespValue::ok(),
        Command::Readwrite => RespValue::ok(),
        Command::Asking => RespValue::ok(),
        Command::Info { section: _ } => {
            RespValue::bulk(b"# Server\nredis_version:7.0.0\n".to_vec())
        }
        Command::BrrStatus => RespValue::bulk(b"{}".to_vec()),
        Command::Command => RespValue::array(vec![]),
        Command::CommandDocs { commands: _ } => RespValue::array(vec![]),
        Command::Scan { .. } => RespValue::array(vec![
            RespValue::bulk(b"0".to_vec()),
            RespValue::array(vec![]),
        ]),
        Command::Hello { version } => {
            let proto = version.unwrap_or(2);
            RespValue::array(vec![
                RespValue::bulk(b"proto".to_vec()),
                RespValue::Integer(i64::from(proto)),
            ])
        }
    }
}

#[test]
fn test_get_request_response_cycle() {
    let input = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
    let response = command_cycle(input).unwrap();

    // Should return null for non-existent key
    assert_eq!(response, RespValue::null());

    // Serialize response
    let mut buf = BytesMut::new();
    response.serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"$-1\r\n");
}

#[test]
fn test_mget_request_response() {
    let input = b"*4\r\n$4\r\nMGET\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n";
    let response = command_cycle(input).unwrap();

    // Should return array of nulls
    match response {
        RespValue::Array(Some(items)) => {
            assert_eq!(items.len(), 3);
            assert!(items
                .iter()
                .all(|v| matches!(v, RespValue::BulkString(None))));
        }
        _ => panic!("expected array response"),
    }
}

#[test]
fn test_exists_multiple_keys() {
    let input = b"*4\r\n$6\r\nEXISTS\r\n$4\r\nkey1\r\n$4\r\nkey2\r\n$4\r\nkey3\r\n";
    let response = command_cycle(input).unwrap();

    // Should return integer count
    assert_eq!(response, RespValue::Integer(0));
}

#[test]
fn test_ping_without_message() {
    let input = b"*1\r\n$4\r\nPING\r\n";
    let response = command_cycle(input).unwrap();

    assert_eq!(response, RespValue::pong());

    let mut buf = BytesMut::new();
    response.serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"+PONG\r\n");
}

#[test]
fn test_ping_with_message() {
    let input = b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
    let response = command_cycle(input).unwrap();

    assert_eq!(response, RespValue::bulk(b"hello".to_vec()));
}

#[test]
fn test_echo_cycle() {
    let input = b"*2\r\n$4\r\nECHO\r\n$11\r\nhello world\r\n";
    let response = command_cycle(input).unwrap();

    assert_eq!(response, RespValue::bulk(b"hello world".to_vec()));

    let mut buf = BytesMut::new();
    response.serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"$11\r\nhello world\r\n");
}

#[test]
fn test_cluster_info() {
    let input = b"*2\r\n$7\r\nCLUSTER\r\n$4\r\nINFO\r\n";
    let response = command_cycle(input).unwrap();

    match response {
        RespValue::BulkString(Some(data)) => {
            assert!(data.starts_with(b"cluster_state:"));
        }
        _ => panic!("expected bulk string"),
    }
}

#[test]
fn test_cluster_slots() {
    let input = b"*2\r\n$7\r\nCLUSTER\r\n$5\r\nSLOTS\r\n";
    let response = command_cycle(input).unwrap();

    // Should return array (empty in mock)
    assert!(matches!(response, RespValue::Array(Some(_))));
}

#[test]
fn test_cluster_keyslot() {
    let input = b"*3\r\n$7\r\nCLUSTER\r\n$7\r\nKEYSLOT\r\n$6\r\nmykey1\r\n";
    let response = command_cycle(input).unwrap();

    // Should return integer slot
    assert!(matches!(response, RespValue::Integer(_)));
}

#[test]
fn test_info_command() {
    let input = b"*1\r\n$4\r\nINFO\r\n";
    let response = command_cycle(input).unwrap();

    match response {
        RespValue::BulkString(Some(data)) => {
            assert!(data.starts_with(b"# Server"));
        }
        _ => panic!("expected bulk string"),
    }
}

#[test]
fn test_readonly_command() {
    let input = b"*1\r\n$8\r\nREADONLY\r\n";
    let response = command_cycle(input).unwrap();

    assert_eq!(response, RespValue::ok());
}

#[test]
fn test_unknown_command_error() {
    let input = b"*1\r\n$7\r\nUNKNOWN\r\n";
    let result = command_cycle(input);

    assert!(result.is_err());
    assert!(result.unwrap_err().contains("unknown command"));
}

#[test]
fn test_incomplete_command_handling() {
    // First part of command
    let incomplete = b"*2\r\n$3\r\nGET\r\n";
    let result = Parser::parse(incomplete);

    // Should return Incomplete
    assert!(matches!(result, Err(ParseError::Incomplete)));

    // Complete command
    let complete = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
    let result = Parser::parse(complete);
    assert!(result.is_ok());
}

#[test]
fn test_large_bulk_string() {
    // Create a 100KB bulk string
    let data = vec![b'x'; 100 * 1024];
    let mut input = format!("${}\r\n", data.len()).into_bytes();
    input.extend_from_slice(&data);
    input.extend_from_slice(b"\r\n");

    let (resp_value, consumed) = Parser::parse(&input).unwrap();
    match resp_value {
        RespValue::BulkString(Some(parsed_data)) => {
            assert_eq!(parsed_data.len(), 100 * 1024);
            assert_eq!(parsed_data, data);
        }
        _ => panic!("expected bulk string"),
    }
    assert_eq!(consumed, input.len());
}

#[test]
fn test_binary_data_round_trip() {
    // Binary data (non-UTF8)
    let binary_data = vec![0xFF, 0xFE, 0xFD, 0xFC, 0x00, 0x01, 0x02];

    // Create GET command with binary key
    let mut input = b"*2\r\n$3\r\nGET\r\n$7\r\n".to_vec();
    input.extend_from_slice(&binary_data);
    input.extend_from_slice(b"\r\n");

    let (resp_value, _) = Parser::parse(&input).unwrap();
    let command = Command::parse(&resp_value).unwrap();

    match command {
        Command::Get { key } => {
            assert_eq!(key, binary_data);
        }
        _ => panic!("expected GET command"),
    }
}

#[test]
fn test_pipelining_parse_and_serialize() {
    // Multiple commands in pipeline
    let pipeline = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\n";

    let mut buf = BytesMut::from(&pipeline[..]);
    let commands = parse_commands(&mut buf);

    assert_eq!(commands.len(), 3);
    assert!(buf.is_empty());

    // Generate responses for each
    let mut response_buf = BytesMut::new();
    for resp_value in commands {
        let cmd = Command::parse(&resp_value).unwrap();
        let response = generate_mock_response(cmd);
        response.serialize_flat(&mut response_buf);
    }

    // Should have 3 PONG responses
    assert_eq!(&response_buf[..], b"+PONG\r\n+PONG\r\n+PONG\r\n");
}

#[test]
fn test_case_insensitive_commands() {
    // Lowercase
    let input = b"*2\r\n$3\r\nget\r\n$3\r\nkey\r\n";
    let result = command_cycle(input);
    assert!(result.is_ok());

    // Mixed case
    let input = b"*2\r\n$3\r\nGeT\r\n$3\r\nkey\r\n";
    let result = command_cycle(input);
    assert!(result.is_ok());

    // Uppercase (standard)
    let input = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
    let result = command_cycle(input);
    assert!(result.is_ok());
}
