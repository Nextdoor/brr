//! Fuzz target for the zero-copy RESP command parser.
//!
//! Feeds arbitrary bytes to `parse_command` and asserts it never panics.
//! When a complete frame is found, verifies consumed-bytes consistency.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::parse_command;

fuzz_target!(|data: &[u8]| {
    match parse_command(data) {
        Some((result, consumed)) => {
            // Consumed must be within bounds.
            assert!(consumed <= data.len());
            assert!(consumed > 0);
            // Whether the command itself is Ok or Err (unknown command, wrong
            // arg count, etc.) is fine — the frame was successfully delimited.
            let _ = result;
        }
        None => {
            // Incomplete frame — expected for most random inputs.
        }
    }
});
