//! Fuzz target for the pipelining parser (`parse_commands`).
//!
//! Feeds arbitrary bytes into a `BytesMut` and calls `parse_commands`,
//! verifying that it never panics and that buffer accounting is consistent.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::parse_commands;
use bytes::BytesMut;

fuzz_target!(|data: &[u8]| {
    let mut buf = BytesMut::from(data);
    let original_len = buf.len();

    let commands = parse_commands(&mut buf);

    // Whatever was consumed must not exceed the original length.
    let remaining = buf.len();
    assert!(remaining <= original_len);

    // If we parsed commands, some bytes must have been consumed.
    if !commands.is_empty() {
        assert!(remaining < original_len);
    }
});
