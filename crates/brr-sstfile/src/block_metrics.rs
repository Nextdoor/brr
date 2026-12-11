//! Block-read metrics for the SST read path (io_uring + mmap fast path).
//!
//! The actual aggregation lives in `brr_metrics::sstfile`, which folds these
//! per-worker (plain non-atomic writes drained on a periodic tick) instead of
//! recording through the `metrics` facade per read. This module keeps the
//! [`CacheOutcome`] type the reader uses and a thin shim that routes a fetch into
//! the fold. `# HELP` for `sst.block.*` is registered by the data-plane fold's
//! `describe` (see `brr_metrics::data_plane::describe`).
//!
//! ## Metrics
//!
//! - `sst.block.read{result=hit|miss}` — counter, one per block fetch (including
//!   failures, so the rate stays trustworthy when the disk misbehaves). The only
//!   source of read rate and cache hit ratio.
//! - `sst.block.fetch_seconds{result=miss}` — io_uring fetch latency on a miss.
//! - `sst.block.size_bytes` — distribution of bytes fetched per block.

use std::time::Duration;

/// Whether a block read was served from the mmap page-cache fast path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CacheOutcome {
    /// Pages were resident; served from the mmap mapping (userspace copy).
    Hit,
    /// Not resident, mmap disabled, or `O_DIRECT`; fetched via io_uring.
    Miss,
}

/// Record one block fetch into the per-worker SST-read fold. The read is counted
/// by `outcome` unconditionally (including failures); the byte size and — for
/// misses — the io_uring fetch time are recorded only on success. `fetch` is
/// `Some` only on the miss path.
pub(crate) fn record_block_read(
    len: usize,
    fetch: Option<Duration>,
    outcome: CacheOutcome,
    succeeded: bool,
) {
    let result = match outcome {
        CacheOutcome::Hit => brr_metrics::CacheResult::Hit,
        CacheOutcome::Miss => brr_metrics::CacheResult::Miss,
    };
    brr_metrics::sstfile::record_block_read(len, fetch, result, succeeded);
}
