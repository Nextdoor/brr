//! Fuzz target for `parse_commands_limited` — the DoS-bounded pipeline parser.
//!
//! `parse_commands_limited` caps how many pipelined commands are parsed per
//! batch; its limit/offset accounting is exactly the off-by-one-prone code the
//! pipeline-depth defense relies on. The first input byte selects the per-call
//! limit and the rest is the RESP byte stream (so seeds are a 1-byte prefix on
//! a plain pipeline).
//!
//! Two checks:
//!  1. Single-call invariants: never returns more than `limit`, never grows the
//!     buffer, and consumes input iff it produced commands.
//!  2. Differential oracle: draining the buffer in `limit`-sized batches yields
//!     exactly the same commands, and leaves the same unparsed tail, as one
//!     unbounded `parse_commands`.

#![no_main]

use libfuzzer_sys::fuzz_target;

use brr_protocol::{parse_commands, parse_commands_limited};
use bytes::BytesMut;

fuzz_target!(|data: &[u8]| {
    let Some((&limit_byte, payload)) = data.split_first() else {
        return;
    };
    let limit = limit_byte as usize;

    // (1) Single bounded call: respects the limit, never grows the buffer, and
    // consumes iff it produced commands.
    {
        let mut buf = BytesMut::from(payload);
        let before = buf.len();
        let cmds = parse_commands_limited(&mut buf, limit);
        assert!(cmds.len() <= limit, "returned more commands than the limit");
        assert!(buf.len() <= before, "buffer grew");
        if !cmds.is_empty() {
            assert!(buf.len() < before, "produced commands without consuming");
        }
    }

    // (2) Differential oracle: chunked draining == one unbounded parse. A
    // non-zero step keeps the loop progressing (limit 0 consumes nothing).
    let step = limit.max(1);

    let mut full = BytesMut::from(payload);
    let all = parse_commands(&mut full); // `full` now holds the unparsed tail.

    let mut buf = BytesMut::from(payload);
    let mut collected = Vec::new();
    loop {
        let batch = parse_commands_limited(&mut buf, step);
        if batch.is_empty() {
            break; // no progress possible — front is incomplete/invalid or empty.
        }
        assert!(batch.len() <= step);
        collected.extend(batch);
    }

    assert_eq!(collected, all, "chunked drain produced different commands");
    assert_eq!(buf, full, "chunked drain left a different tail");
});
