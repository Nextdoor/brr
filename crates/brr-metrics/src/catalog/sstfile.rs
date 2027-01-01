//! SST-file read metric **definitions** (`sst.block.*`).
//!
//! The hottest read-path metrics, recorded per SST block fetch through the
//! per-worker aggregator (see [`crate::data_plane`]):
//!
//! - `sst.block.read{result}` — counter, one per read (labelled by
//!   [`CacheResult`]: `hit` = mmap page-cache, `miss` = io_uring), counted on
//!   failures too so the rate stays trustworthy.
//! - `sst.block.fetch_seconds{result=miss}` — gauge family, io_uring fetch
//!   latency on cache misses.
//! - `sst.block.size_bytes` — gauge family, bytes fetched per block read.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use metrics::{counter, describe_counter, gauge, Counter};

use super::DataPlaneAggregator;
use crate::metric_enum;
use crate::recorder::aggregator::WorkerAggregator;
use crate::recorder::histogram::{describe_family, LocalHistogram, SharedHistogram};

// ============================================================================
// Public API
// ============================================================================

metric_enum! {
    /// Cache result labelling `sst.block.read`: `hit` = mmap page-cache, `miss` =
    /// io_uring. Also the array index into the per-result read counters.
    pub enum CacheResult {
        Hit  => "hit",
        Miss => "miss",
    }
}

/// Record one SST block fetch. `result` is the cache outcome; `fetch` is the
/// io_uring latency, `Some` only on the miss path.
#[inline]
pub fn record_block_read(
    len: usize,
    fetch: Option<Duration>,
    result: CacheResult,
    succeeded: bool,
) {
    DataPlaneAggregator::with(|a| a.sstfile.record(len, fetch, result, succeeded));
}

// ============================================================================
// Internal: per-worker local + shared mirror
// ============================================================================

/// One worker thread's block-read metrics: a per-[`CacheResult`] read counter
/// plus the fetch-latency and size histograms.
pub(crate) struct BlockLocal {
    read: [u64; CacheResult::COUNT],
    fetch_seconds: LocalHistogram,
    size_bytes: LocalHistogram,
}

impl BlockLocal {
    pub(crate) const EMPTY: Self = Self {
        read: [0; CacheResult::COUNT],
        fetch_seconds: LocalHistogram::EMPTY,
        size_bytes: LocalHistogram::EMPTY,
    };

    #[inline]
    fn record(
        &mut self,
        len: usize,
        fetch: Option<Duration>,
        result: CacheResult,
        succeeded: bool,
    ) {
        // The read is counted regardless of success so the rate stays trustworthy
        // during disk trouble; size/latency only when the fetch succeeded.
        self.read[result as usize] += 1;
        if succeeded {
            if let Some(elapsed) = fetch {
                self.fetch_seconds.record(elapsed.as_secs_f64());
            }
            self.size_bytes.record(len as f64);
        }
    }

    pub(crate) fn merge_into(&mut self, shared: &BlockShared) {
        for (o, slot) in self.read.iter_mut().enumerate() {
            if *slot > 0 {
                shared.read[o].fetch_add(*slot, Ordering::Relaxed);
                *slot = 0;
            }
        }
        self.fetch_seconds.merge_into(&shared.fetch_seconds);
        self.size_bytes.merge_into(&shared.size_bytes);
    }
}

/// The shared atomic mirror for the block-read metrics.
pub(crate) struct BlockShared {
    // `pub(super)`: read by the catalog integration test; not crate-wide.
    pub(super) read: [AtomicU64; CacheResult::COUNT],
    read_counters: [Counter; CacheResult::COUNT],
    pub(super) fetch_seconds: SharedHistogram,
    pub(super) size_bytes: SharedHistogram,
}

impl Default for BlockShared {
    fn default() -> Self {
        Self {
            read: std::array::from_fn(|_| AtomicU64::new(0)),
            read_counters: std::array::from_fn(
                |i| counter!("sst.block.read", "result" => CacheResult::LABELS[i]),
            ),
            fetch_seconds: SharedHistogram::new(
                |suffix| gauge!(format!("sst.block.fetch_seconds.{suffix}"), "result" => "miss"),
            ),
            size_bytes: SharedHistogram::new(|suffix| {
                gauge!(format!("sst.block.size_bytes.{suffix}"))
            }),
        }
    }
}

impl BlockShared {
    pub(crate) fn emit(&self) {
        for (o, counter) in self.read_counters.iter().enumerate() {
            let delta = self.read[o].swap(0, Ordering::Relaxed);
            if delta > 0 {
                counter.increment(delta);
            }
        }
        self.fetch_seconds.publish();
        self.size_bytes.publish();
    }
}

/// Register `# HELP` for the SST-read metrics. Driven by [`crate::data_plane::describe`].
pub(crate) fn describe() {
    describe_counter!(
        "sst.block.read",
        "SST block fetches, one per read, labelled by cache result (hit = mmap \
         page-cache, miss = io_uring). Counted on failures too, so the rate is \
         trustworthy; the only source of read rate and cache hit ratio."
    );
    describe_family(
        "sst.block.fetch_seconds",
        "io_uring fetch latency for SST block reads served outside the mmap fast \
         path (result=miss); buffered reads may still hit the kernel page cache.",
    );
    describe_family(
        "sst.block.size_bytes",
        "Distribution of bytes fetched per SST block read.",
    );
}

#[cfg(test)]
mod tests;
