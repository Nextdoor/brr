//! Process-global memory coordinator for the SST read path.
//!
//! `SstCache` owns the shared block cache (moka) and coordinates the memory
//! budget across all keyspaces and version swaps. Data-plane threads read
//! lock-free via `get()`; inserts flow through per-thread channels to a
//! background core that calls `cache.insert()` and `run_pending_tasks()`.
//!
//! See `docs/specs/block-cache.md` for the full design.

use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use brr_sstfile::{BlockMeta, RawBlock};
use moka::sync::Cache;
use tokio::sync::Notify;
use tracing::debug;

/// A cached block entry: compressed data + pre-parsed metadata.
///
/// Storing the parsed [`BlockMeta`] avoids re-parsing restart offsets and
/// hash-index trailers on every cache hit.
///
/// Wrapped in `Arc` inside the cache so that `cache.get()` returns a
/// cheap refcount bump instead of cloning the `Vec<u32>` restart offsets
/// on every lookup.
pub struct CachedBlock {
    pub raw: RawBlock,
    pub meta: BlockMeta,
}

/// Default insert channel capacity per thread.
const INSERT_CHANNEL_CAPACITY: usize = 256;

/// Fallback maintenance interval when no inserts arrive.
const MAINTENANCE_INTERVAL: Duration = Duration::from_millis(100);

// ---------------------------------------------------------------------------
// SstCache
// ---------------------------------------------------------------------------

/// Process-global memory coordinator for the SST read path.
///
/// Created once at startup, shared across all keyspaces and version swaps.
/// Owns the moka block cache and coordinates the reserve/release protocol
/// for index/bloom/dict overhead.
#[derive(Clone)]
pub struct SstCache {
    inner: Arc<SstCacheInner>,
}

struct SstCacheInner {
    cache: Cache<(u64, u64), Arc<CachedBlock>>,
    total_budget: u64,
    committed: Mutex<u64>,
    notify: Arc<Notify>,
    /// New receivers registered by `create_insert_channel()`, drained by the
    /// background core each iteration.
    new_receivers: Mutex<Vec<flume::Receiver<InsertEntry>>>,
    hits: AtomicU64,
    misses: AtomicU64,
}

type InsertEntry = (u64, u64, Arc<CachedBlock>);

impl SstCache {
    /// Create a new `SstCache` with the given total memory budget.
    ///
    /// The cache is immediately usable for `get()`, `try_reserve()`, and
    /// `create_insert_channel()`, but inserts are not processed until
    /// [`spawn_background_core`] is called with a runtime handle.
    pub fn new(total_budget: u64) -> Self {
        let cache = Cache::builder()
            .max_capacity(total_budget)
            .weigher(|_key: &(u64, u64), value: &Arc<CachedBlock>| -> u32 {
                // The cached BlockMeta is plain old data — the compressed
                // block bytes are the entry's only heap footprint.
                value.raw.data.len().try_into().unwrap_or(u32::MAX)
            })
            .build();

        let notify = Arc::new(Notify::new());

        let inner = Arc::new(SstCacheInner {
            cache,
            total_budget,
            committed: Mutex::new(0),
            notify: Arc::clone(&notify),
            new_receivers: Mutex::new(Vec::new()),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
        });

        Self { inner }
    }

    /// Spawn the background core that drains insert channels and runs
    /// moka maintenance.
    ///
    /// Must be called on a runtime whose threads are **not** data-plane
    /// threads — typically the process control-plane runtime. The returned
    /// task runs until aborted or until its runtime shuts down.
    pub fn spawn_background_core(
        &self,
        rt: &tokio::runtime::Handle,
    ) -> tokio::task::JoinHandle<()> {
        rt.spawn(background_core(Arc::clone(&self.inner)))
    }

    /// Look up a block in the cache. Lock-free on the data-plane.
    ///
    /// Returns an `Arc` — the caller borrows through it, so the lookup
    /// is a single atomic refcount bump (no `Vec<u32>` clone).
    pub fn get(&self, file_id: u64, block_offset: u64) -> Option<Arc<CachedBlock>> {
        let result = self.inner.cache.get(&(file_id, block_offset));
        if result.is_some() {
            self.inner.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner.misses.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// Reserve `overhead` bytes of the memory budget for fixed metadata
    /// (index + bloom + dict). Returns a [`Reservation`] handle that
    /// releases the overhead when dropped.
    pub fn try_reserve(&self, overhead: u64) -> Result<Reservation, ReserveError> {
        let mut committed = self.inner.committed.lock().unwrap();
        let new_committed = *committed + overhead;
        if new_committed > self.inner.total_budget {
            return Err(ReserveError {
                requested: overhead,
                committed: *committed,
                budget: self.inner.total_budget,
            });
        }
        *committed = new_committed;
        let new_capacity = self.inner.total_budget - new_committed;
        drop(committed);

        // TODO: dynamically resize moka cache when a public API becomes
        // available (set_max_capacity is pub(crate) in moka 0.12).

        debug!(overhead, new_capacity, "reserved SST metadata overhead");

        Ok(Reservation {
            inner: Arc::clone(&self.inner),
            overhead,
        })
    }

    /// Create a new per-thread insert channel.
    ///
    /// The receiver is registered with the background core automatically.
    pub fn create_insert_channel(&self) -> InsertSender {
        let (tx, rx) = flume::bounded(INSERT_CHANNEL_CAPACITY);
        self.inner.new_receivers.lock().unwrap().push(rx);
        InsertSender {
            tx,
            notify: Arc::clone(&self.inner.notify),
        }
    }

    /// Total memory budget at creation.
    pub fn total_budget(&self) -> u64 {
        self.inner.total_budget
    }

    /// Sum of all live stores' reserved overhead.
    pub fn committed_overhead(&self) -> u64 {
        *self.inner.committed.lock().unwrap()
    }

    /// Block cache capacity (budget - overhead).
    pub fn effective_capacity(&self) -> u64 {
        self.inner.total_budget - self.committed_overhead()
    }

    /// Current weight of cached blocks.
    pub fn weighted_size(&self) -> u64 {
        self.inner.cache.weighted_size()
    }

    /// Cumulative `(hits, misses)`.
    pub fn stats(&self) -> (u64, u64) {
        (
            self.inner.hits.load(Ordering::Relaxed),
            self.inner.misses.load(Ordering::Relaxed),
        )
    }
}

// ---------------------------------------------------------------------------
// Reservation
// ---------------------------------------------------------------------------

/// Handle that releases reserved overhead when dropped.
///
/// Returned by [`SstCache::try_reserve()`]. When the store holding this
/// reservation is dropped, the overhead is released and the block cache
/// capacity expands.
pub struct Reservation {
    inner: Arc<SstCacheInner>,
    /// Bytes reserved by this handle.
    pub overhead: u64,
}

impl fmt::Debug for Reservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reservation")
            .field("overhead", &self.overhead)
            .finish()
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut committed = self.inner.committed.lock().unwrap();
        *committed -= self.overhead;
        let new_capacity = self.inner.total_budget - *committed;
        drop(committed);

        debug!(
            released = self.overhead,
            new_capacity, "released SST metadata overhead"
        );
    }
}

// ---------------------------------------------------------------------------
// InsertSender
// ---------------------------------------------------------------------------

/// Per-thread sender for block cache inserts.
///
/// After a cache miss on the data-plane, the raw block is sent through
/// this channel to the background core for insertion. Uses `try_send`
/// semantics: if the channel is full, the insert is silently dropped.
pub struct InsertSender {
    tx: flume::Sender<InsertEntry>,
    notify: Arc<Notify>,
}

impl InsertSender {
    /// Attempt to send a block for background insertion.
    ///
    /// Non-blocking. If the channel is full, the insert is dropped — a
    /// future read will try again. After a successful send, wakes the
    /// background core via `Notify`.
    pub fn try_send(&self, file_id: u64, block_offset: u64, block: CachedBlock) {
        if self
            .tx
            .try_send((file_id, block_offset, Arc::new(block)))
            .is_ok()
        {
            self.notify.notify_one();
        }
    }
}

// ---------------------------------------------------------------------------
// ReserveError
// ---------------------------------------------------------------------------

/// Error returned when a memory reservation would exceed the budget.
#[derive(Debug)]
pub struct ReserveError {
    pub requested: u64,
    pub committed: u64,
    pub budget: u64,
}

impl fmt::Display for ReserveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "memory budget exceeded: requested {} bytes, already committed {}/{} bytes",
            self.requested, self.committed, self.budget
        )
    }
}

impl std::error::Error for ReserveError {}

// ---------------------------------------------------------------------------
// Background core
// ---------------------------------------------------------------------------

/// Background task that drains per-thread insert channels and runs moka
/// maintenance.
///
/// Reactive: wakes immediately on `Notify` after a data-plane `try_send`.
/// Falls back to a 100 ms periodic timeout for maintenance even when idle.
async fn background_core(inner: Arc<SstCacheInner>) {
    let mut local_receivers: Vec<flume::Receiver<InsertEntry>> = Vec::new();

    loop {
        // Collect any newly registered receivers.
        {
            let mut new_rx = inner.new_receivers.lock().unwrap();
            local_receivers.append(&mut *new_rx);
        }

        // Drain all per-thread channels.
        for rx in &local_receivers {
            while let Ok((file_id, offset, raw_block)) = rx.try_recv() {
                inner.cache.insert((file_id, offset), raw_block);
            }
        }

        // Run deferred maintenance (frequency sketch updates, eviction).
        inner.cache.run_pending_tasks();

        // Remove disconnected channels (sender dropped).
        local_receivers.retain(|rx| !rx.is_disconnected());

        // Wait for new data or a periodic maintenance timeout.
        tokio::select! {
            _ = inner.notify.notified() => {}
            _ = tokio::time::sleep(MAINTENANCE_INTERVAL) => {}
        }
    }
}

#[cfg(test)]
mod tests;
