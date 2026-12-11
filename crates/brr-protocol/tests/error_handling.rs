//! Tests for error handling scenarios - malformed data, incomplete reads, etc.

use brr_protocol::parser::ParseError;
use brr_protocol::{Command, Parser, RespValue};
use bytes::BytesMut;

// Malformed RESP data tests
#[test]
fn test_invalid_type_byte() {
    let result = Parser::parse(b"@INVALID\r\n");
    assert!(matches!(result, Err(ParseError::Invalid(_))));
}

#[test]
fn test_invalid_integer_not_a_number() {
    let result = Parser::parse(b":notanumber\r\n");
    assert!(matches!(result, Err(ParseError::Invalid(_))));
}

#[test]
fn test_invalid_bulk_string_length_not_a_number() {
    let result = Parser::parse(b"$notanumber\r\n");
    assert!(matches!(result, Err(ParseError::Invalid(_))));
}

#[test]
fn test_invalid_array_length_not_a_number() {
    let result = Parser::parse(b"*notanumber\r\n");
    assert!(matches!(result, Err(ParseError::Invalid(_))));
}

#[test]
fn test_bulk_string_length_mismatch() {
    // Says 100 bytes but only provides 5
    let result = Parser::parse(b"$100\r\nhello\r\n");
    assert!(matches!(result, Err(ParseError::Incomplete)));
}

#[test]
fn test_array_count_mismatch() {
    // Says 5 elements but only provides 2
    let result = Parser::parse(b"*5\r\n$3\r\nfoo\r\n$3\r\nbar\r\n");
    assert!(matches!(result, Err(ParseError::Incomplete)));
}

// Incomplete data at various boundaries
#[test]
fn test_incomplete_type_byte_only() {
    assert_eq!(Parser::parse(b"+"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"-"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b":"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"$"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"*"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_simple_string_no_crlf() {
    assert_eq!(Parser::parse(b"+OK"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"+OK\r"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_error_no_crlf() {
    assert_eq!(Parser::parse(b"-ERR message"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_integer_no_crlf() {
    assert_eq!(Parser::parse(b":42"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_bulk_string_no_length_crlf() {
    assert_eq!(Parser::parse(b"$5"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"$5\r"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_bulk_string_partial_data() {
    assert_eq!(Parser::parse(b"$5\r\nhel"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_bulk_string_no_data_crlf() {
    assert_eq!(Parser::parse(b"$5\r\nhello"), Err(ParseError::Incomplete));
    assert_eq!(Parser::parse(b"$5\r\nhello\r"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_array_no_count_crlf() {
    assert_eq!(Parser::parse(b"*2"), Err(ParseError::Incomplete));
}

#[test]
fn test_incomplete_array_missing_elements() {
    assert_eq!(
        Parser::parse(b"*2\r\n$3\r\nfoo\r\n"),
        Err(ParseError::Incomplete)
    );
}

// Buffer split scenarios
#[test]
fn test_buffer_split_in_crlf() {
    // First buffer ends with \r, second starts with \n
    let incomplete = Parser::parse(b"+OK\r");
    assert_eq!(incomplete, Err(ParseError::Incomplete));

    // Complete version
    let complete = Parser::parse(b"+OK\r\n");
    assert!(complete.is_ok());
}

#[test]
fn test_buffer_split_in_bulk_string_length() {
    // Length split across buffers
    let incomplete = Parser::parse(b"$1");
    assert_eq!(incomplete, Err(ParseError::Incomplete));
}

#[test]
fn test_buffer_split_in_bulk_string_data() {
    // Data split across buffers
    let incomplete = Parser::parse(b"$10\r\nhello");
    assert_eq!(incomplete, Err(ParseError::Incomplete));
}

#[test]
fn test_buffer_split_in_array_elements() {
    // Array with incomplete last element
    let incomplete = Parser::parse(b"*2\r\n$3\r\nfoo\r\n$3\r\nba");
    assert_eq!(incomplete, Err(ParseError::Incomplete));
}

// Command parsing error tests
#[test]
fn test_command_parse_empty_array() {
    let value = RespValue::Array(Some(vec![]));
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_null_array() {
    let value = RespValue::Array(None);
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_wrong_type() {
    let value = RespValue::SimpleString("GET".to_string());
    let result = Command::parse(&value);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_get_no_args() {
    let cmd = RespValue::Array(Some(vec![RespValue::BulkString(Some(
        b"GET".to_vec().into(),
    ))]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("wrong number"));
}

#[test]
fn test_command_parse_get_too_many_args() {
    let cmd = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"GET".to_vec().into())),
        RespValue::BulkString(Some(b"key1".to_vec().into())),
        RespValue::BulkString(Some(b"key2".to_vec().into())),
    ]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_echo_no_message() {
    let cmd = RespValue::Array(Some(vec![RespValue::BulkString(Some(
        b"ECHO".to_vec().into(),
    ))]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_cluster_no_subcommand() {
    let cmd = RespValue::Array(Some(vec![RespValue::BulkString(Some(
        b"CLUSTER".to_vec().into(),
    ))]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
}

#[test]
fn test_command_parse_cluster_invalid_subcommand() {
    let cmd = RespValue::Array(Some(vec![
        RespValue::BulkString(Some(b"CLUSTER".to_vec().into())),
        RespValue::BulkString(Some(b"INVALID".to_vec().into())),
    ]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("unknown CLUSTER subcommand"));
}

#[test]
fn test_command_parse_unknown_command() {
    let cmd = RespValue::Array(Some(vec![RespValue::BulkString(Some(
        b"UNKNOWNCMD".to_vec().into(),
    ))]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("unknown command"));
}

#[test]
fn test_command_parse_non_utf8_command_name() {
    let cmd = RespValue::Array(Some(vec![RespValue::BulkString(Some(
        vec![0xFF, 0xFE, 0xFD].into(),
    ))]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("unknown command"));
}

#[test]
fn test_command_parse_integer_as_command_name() {
    let cmd = RespValue::Array(Some(vec![RespValue::Integer(42)]));
    let result = Command::parse(&cmd);
    assert!(result.is_err());
}

// Error message format tests
#[test]
fn test_error_response_serialization() {
    let mut buf = BytesMut::new();
    RespValue::error("ERR unknown command 'BADCMD'").serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"-ERR unknown command 'BADCMD'\r\n");
}

#[test]
fn test_error_response_with_special_chars() {
    let mut buf = BytesMut::new();
    RespValue::error("ERR message with: special chars!").serialize_flat(&mut buf);
    assert_eq!(&buf[..], b"-ERR message with: special chars!\r\n");
}

// Edge cases that should NOT error
#[test]
fn test_valid_negative_integer() {
    let result = Parser::parse(b":-42\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::Integer(-42));
}

#[test]
fn test_valid_null_bulk_string() {
    let result = Parser::parse(b"$-1\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::BulkString(None));
}

#[test]
fn test_valid_null_array() {
    let result = Parser::parse(b"*-1\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::Array(None));
}

#[test]
fn test_valid_zero_length_bulk_string() {
    let result = Parser::parse(b"$0\r\n\r\n");
    assert!(result.is_ok());
    assert_eq!(
        result.unwrap().0,
        RespValue::BulkString(Some(vec![].into()))
    );
}

#[test]
fn test_valid_empty_array() {
    let result = Parser::parse(b"*0\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::Array(Some(vec![])));
}

// Binary data should not cause errors
#[test]
fn test_binary_bulk_string_not_utf8() {
    let data = b"$4\r\n\xFF\xFE\xFD\xFC\r\n";
    let result = Parser::parse(data);
    assert!(result.is_ok());
    match result.unwrap().0 {
        RespValue::BulkString(Some(bytes)) => {
            assert_eq!(bytes, vec![0xFF, 0xFE, 0xFD, 0xFC]);
        }
        _ => panic!("expected bulk string"),
    }
}

// Very large numbers
#[test]
fn test_integer_max_value() {
    let result = Parser::parse(b":9223372036854775807\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::Integer(i64::MAX));
}

#[test]
fn test_integer_min_value() {
    let result = Parser::parse(b":-9223372036854775808\r\n");
    assert!(result.is_ok());
    assert_eq!(result.unwrap().0, RespValue::Integer(i64::MIN));
}

#[test]
fn test_integer_overflow() {
    // Larger than i64::MAX
    let result = Parser::parse(b":9223372036854775808\r\n");
    assert!(matches!(result, Err(ParseError::Invalid(_))));
}
