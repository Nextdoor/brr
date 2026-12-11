//! Connection-level fuzz target for `handle_connection_uring`.
//!
//! Feeds arbitrary byte streams through the *real* production connection
//! handler over a compio loopback socket. This is the layer where partial-read
//! assembly, pipeline batching, response coalescing, back-pressure flushing,
//! and io_uring zero-copy send live — none of which the pure parser targets
//! reach.
//!
//! ## Why the configuration is also fuzzed
//!
//! A connection bug often lives at a *boundary* — a frame split exactly across
//! a read, a response that lands one byte over the output-buffer limit, a flush
//! exactly at the zero-copy threshold, a pipeline one command past the join
//! chunk size. If the harness pinned a single `ServerState` config it would
//! only ever probe that one set of boundaries, and the fuzzer would overfit to
//! it. So the input's first bytes derive the config too:
//!
//! - **`chunk_cap`** — how finely the byte stream is fragmented into separate
//!   writes (1 = byte-by-byte, large = one write), so frames split across reads
//!   at every granularity.
//! - **`max_pipeline_depth`** (1..=256) — crosses the handler's join chunk size
//!   (`MAX_CONCURRENT_OPS_PER_CONNECTION` = 16) and the prod default (64).
//! - **`client_output_buffer_limit`** (16 B..256 KiB) — when responses flush
//!   mid-batch (back-pressure) vs. once at the end.
//! - **`max_read_buffer_size`** (64 B..64 KiB) — when the overflow guard trips.
//! - **`zerocopy_flush_threshold`** — `None` (disabled) or 1 B..32 KiB, so both
//!   the ordinary vectored write and `SEND_ZC` (with its short-send tail
//!   reassembly) are exercised across the full range.
//!
//! The ranges straddle the production defaults (depth 64, output 128 KiB, read
//! 64 KiB, zerocopy 16 KiB) rather than fixating on the small values that make a
//! 16 KiB input convenient.
//!
//! The harness uses a tiny **empty** coordinator (no keyspaces): data commands
//! resolve as keyspace misses, but the framing/buffering/flush machinery — the
//! actual target — runs in full. The `connection_data` sibling target runs the
//! same byte streams against a *populated* coordinator so GET/MGET/EXISTS/SCAN
//! execute for real; the raw storage read path is fuzzed separately by the
//! `brr-sstfile` targets.
//!
//! A concurrent reader drains responses so a large flush never stalls the
//! server on a full socket buffer (which would otherwise burn the iteration on
//! a stall timeout).
//!
//! Run with:
//!   cd crates/brr-server && cargo fuzz run connection

#![no_main]

use std::path::PathBuf;

use libfuzzer_sys::fuzz_target;

#[path = "connection_shared.rs"]
mod connection_shared;
use connection_shared::{ConnInput, Harness};

/// Data dir for the throwaway coordinator. Never written to (no keyspaces).
const DATA_DIR: &str = "/tmp/brr-fuzz-connection";

thread_local! {
    static HARNESS: Harness = Harness::new(PathBuf::from(DATA_DIR), |_| {});
}

fuzz_target!(|data: &[u8]| {
    let Some(input) = ConnInput::parse(data) else {
        return;
    };
    HARNESS.with(|h| h.run(&input));
});
