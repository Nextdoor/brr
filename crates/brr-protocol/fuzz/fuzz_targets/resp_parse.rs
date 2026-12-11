//! Fuzz target for the RESP2 frame parser.
//!
//! Feeds arbitrary bytes to `Parser::parse` and asserts it never panics.
//! Valid parses are checked for consumed-bytes consistency.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::Parser;

fuzz_target!(|data: &[u8]| {
    match Parser::parse(data) {
        Ok((_value, consumed)) => {
            // Consumed must be within bounds.
            assert!(consumed <= data.len());
            // Consumed must be > 0 for any successful parse.
            assert!(consumed > 0);
        }
        Err(_) => {
            // Errors (Incomplete / Invalid) are expected — just don't panic.
        }
    }
});
