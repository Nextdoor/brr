//! Runtime-neutral storage-owned read access.
//!
//! Storage owns keyspace lifecycle, refresh bookkeeping, query activity, scan
//! identity, metrics, and the public read facade consumed by BRR command
//! execution. Data-plane workers host an [`EngineKeyspaceAccessCell`] and ask
//! it to materialize refreshes on their local runtime.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use brr_metrics::KeyspaceAccessMetrics;
use bytes::Bytes;
use thiserror::Error;

/// Result type for engine snapshot and handle operations.
pub type EngineResult<T> = std::result::Result<T, EngineError>;

/// Error returned by engine snapshots and handles.
#[derive(Debug, Error)]
pub enum EngineError {
    /// I/O failures while opening or reading through the underlying engine.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// Engine-specific read/open failures.
    #[error("engine error: {0}")]
    Engine(String),
}

/// Stable coordinator-assigned identifier for one keyspace.
///
/// Identifier `0` is reserved as an internal "unassigned" sentinel and is not
/// emitted by the coordinator for normal stores.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct KeyspaceIdentifier(u16);

impl KeyspaceIdentifier {
    pub const UNASSIGNED: Self = Self(0);

    pub const fn new(raw: u16) -> Self {
        Self(raw)
    }

    pub const fn as_u16(self) -> u16 {
        self.0
    }
}

/// Monotonic internal identifier for one published read snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnapshotIdentifier(u64);

impl SnapshotIdentifier {
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn as_u64(self) -> u64 {
        self.0
    }

    pub const fn initial() -> Self {
        Self(1)
    }

    pub fn next(self) -> Self {
        Self(self.0.checked_add(1).expect("snapshot identifier overflow"))
    }
}

/// Raw engine cursor payload embedded inside a keyspace scan cursor.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EngineScanCursor(u64);

impl EngineScanCursor {
    pub const START: Self = Self(0);

    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    pub const fn to_raw(self) -> u64 {
        self.0
    }
}

/// Opaque positioned scan cursor for one keyspace on one shard.
///
/// Layout within the 43-bit payload:
/// - `[42:36]` local slot-group ordinal (7 bits)
/// - `[35:0]` engine cursor (36 bits)
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyspaceScanCursor(u64);

impl KeyspaceScanCursor {
    const TOTAL_BITS: u32 = 43;
    const ENGINE_CURSOR_BITS: u32 = 36;
    const LOCAL_SLOT_GROUP_BITS: u32 = 7;
    const ENGINE_CURSOR_SHIFT: u32 = 0;
    const ENGINE_CURSOR_MASK: u64 =
        ((1u64 << Self::ENGINE_CURSOR_BITS) - 1) << Self::ENGINE_CURSOR_SHIFT;
    const LOCAL_SLOT_GROUP_SHIFT: u32 = Self::ENGINE_CURSOR_SHIFT + Self::ENGINE_CURSOR_BITS;
    const LOCAL_SLOT_GROUP_MASK: u64 =
        ((1u64 << Self::LOCAL_SLOT_GROUP_BITS) - 1) << Self::LOCAL_SLOT_GROUP_SHIFT;

    pub const START: Self = Self(0);

    pub fn from_raw(raw: u64) -> Option<Self> {
        if raw >= (1u64 << Self::TOTAL_BITS) {
            return None;
        }
        Some(Self(raw))
    }

    pub const fn to_raw(self) -> u64 {
        self.0
    }

    pub fn from_parts(local_slot_group: u8, engine_cursor: EngineScanCursor) -> Self {
        Self(
            (u64::from(local_slot_group) << Self::LOCAL_SLOT_GROUP_SHIFT)
                | (engine_cursor.to_raw() << Self::ENGINE_CURSOR_SHIFT),
        )
    }

    pub fn into_parts(self) -> (u8, EngineScanCursor) {
        let local_slot_group =
            ((self.0 & Self::LOCAL_SLOT_GROUP_MASK) >> Self::LOCAL_SLOT_GROUP_SHIFT) as u8;
        let engine_cursor = EngineScanCursor::from_raw(
            (self.0 & Self::ENGINE_CURSOR_MASK) >> Self::ENGINE_CURSOR_SHIFT,
        );
        (local_slot_group, engine_cursor)
    }
}

pub struct PositionedKeyspaceScanResult {
    pub keys: Vec<Vec<u8>>,
    pub next: Option<KeyspaceScanCursor>,
}

/// Published read snapshot for one loaded keyspace.
#[derive(Clone)]
pub struct PublishedKeyspaceSnapshot<E> {
    pub keyspace_identifier: KeyspaceIdentifier,
    pub snapshot_identifier: SnapshotIdentifier,
    pub engine_snapshot: E,
}

/// Runtime-neutral query activity marker for one keyspace on one data-plane worker.
///
/// Storage owns the flag and periodically flushes it into keyspace lifecycle
/// state. The access facade only flips the bit on the hot path.
#[derive(Clone)]
pub struct QueryActivityTracker {
    queried_since_last_check: Arc<AtomicBool>,
}

impl QueryActivityTracker {
    pub fn new(queried_since_last_check: Arc<AtomicBool>) -> Self {
        Self {
            queried_since_last_check,
        }
    }

    pub fn mark_queried(&self) {
        self.queried_since_last_check.store(true, Ordering::Relaxed);
    }
}

/// Opaque access refresh entry for one keyspace.
#[derive(Clone)]
pub struct KeyspaceAccessUpdateEntry<E> {
    pub(crate) keyspace_identifier: KeyspaceIdentifier,
    pub(crate) snapshot_identifier: Option<SnapshotIdentifier>,
    pub(crate) engine_snapshot: Option<E>,
    pub(crate) query_activity: QueryActivityTracker,
}

/// Opaque storage-owned update used to materialize the next keyspace access.
#[derive(Clone)]
pub struct KeyspaceAccessUpdate<E> {
    pub(crate) keyspaces: HashMap<String, KeyspaceAccessUpdateEntry<E>>,
}

impl<E> Default for KeyspaceAccessUpdate<E> {
    fn default() -> Self {
        Self {
            keyspaces: HashMap::new(),
        }
    }
}

/// Scan identity for one keyspace in a keyspace access value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyspaceScanState {
    pub keyspace_identifier: KeyspaceIdentifier,
    pub snapshot_identifier: SnapshotIdentifier,
}

impl KeyspaceScanState {
    pub(crate) fn from_update_entry<E>(snapshot: &KeyspaceAccessUpdateEntry<E>) -> Self {
        Self {
            keyspace_identifier: snapshot.keyspace_identifier,
            snapshot_identifier: snapshot
                .snapshot_identifier
                .unwrap_or_else(|| SnapshotIdentifier::new(0)),
        }
    }

    pub fn from_published_snapshot<E>(snapshot: &PublishedKeyspaceSnapshot<E>) -> Self {
        Self {
            keyspace_identifier: snapshot.keyspace_identifier,
            snapshot_identifier: snapshot.snapshot_identifier,
        }
    }

    pub fn for_unloaded_keyspace(keyspace_identifier: KeyspaceIdentifier) -> Self {
        Self {
            keyspace_identifier,
            snapshot_identifier: SnapshotIdentifier::new(0),
        }
    }

    /// Lossy 5-bit projection used only at the wire cursor boundary.
    pub fn scan_version(self) -> u8 {
        (self.snapshot_identifier.as_u64() & 0x1f) as u8
    }
}

/// Error returned by keyspace access methods.
///
/// Unknown or unloaded keyspaces are represented as misses, not errors. This
/// error is reserved for failed reads through an existing access handle.
#[derive(Debug)]
pub struct AccessError(pub String);

impl fmt::Display for AccessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AccessError {}

impl From<EngineError> for AccessError {
    fn from(value: EngineError) -> Self {
        Self(value.to_string())
    }
}

// The per-keyspace access counter (`command.count`) is defined in
// `brr_metrics::KeyspaceAccessMetrics`; emission stays here.

/// Runtime-local read handle for one keyspace.
///
/// Implemented by the concrete engine handle and by shared wrappers (`Rc` /
/// `Arc`) used by data-plane workers and test adapters.
#[allow(async_fn_in_trait)]
pub trait KeyspaceReadHandle {
    /// Per-group generation for progressive mode; None retains atomic SCAN semantics.
    fn scan_group_version(&self, _cursor: KeyspaceScanCursor) -> Option<u8> {
        None
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>>;

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>>;

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool>;

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult>;
}

impl KeyspaceReadHandle for crate::engine::KeyspaceEngineHandle {
    fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        self.scan_group_version(cursor)
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.get(slot, key).await
    }

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.multi_get(slot, keys).await
    }

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        self.exists(slot, key).await
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        self.scan_positioned(cursor, limit).await
    }
}

impl<T: KeyspaceReadHandle + ?Sized> KeyspaceReadHandle for Rc<T> {
    fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        self.as_ref().scan_group_version(cursor)
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.as_ref().get(slot, key).await
    }

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.as_ref().multi_get(slot, keys).await
    }

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        self.as_ref().exists(slot, key).await
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        self.as_ref().scan_positioned(cursor, limit).await
    }
}

impl<T: KeyspaceReadHandle + ?Sized> KeyspaceReadHandle for Arc<T> {
    fn scan_group_version(&self, cursor: KeyspaceScanCursor) -> Option<u8> {
        self.as_ref().scan_group_version(cursor)
    }

    async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        self.as_ref().get(slot, key).await
    }

    async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        self.as_ref().multi_get(slot, keys).await
    }

    async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        self.as_ref().exists(slot, key).await
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        self.as_ref().scan_positioned(cursor, limit).await
    }
}

/// Materialized access state for one keyspace.
///
/// This object is the hot-path boundary: it owns the runtime-local handle,
/// query activity marker, access metrics, and scan identity for the keyspace.
pub struct KeyspaceAccessHandle<H> {
    handle: Option<H>,
    query_activity: QueryActivityTracker,
    metrics: KeyspaceAccessMetrics,
    scan_state: KeyspaceScanState,
}

impl<H> KeyspaceAccessHandle<H> {
    pub fn new(
        keyspace: &str,
        handle: Option<H>,
        query_activity: QueryActivityTracker,
        scan_state: KeyspaceScanState,
    ) -> Self {
        Self {
            handle,
            query_activity,
            metrics: KeyspaceAccessMetrics::new(keyspace),
            scan_state,
        }
    }

    fn with_metrics(
        handle: Option<H>,
        query_activity: QueryActivityTracker,
        metrics: KeyspaceAccessMetrics,
        scan_state: KeyspaceScanState,
    ) -> Self {
        Self {
            handle,
            query_activity,
            metrics,
            scan_state,
        }
    }

    pub fn handle(&self) -> Option<&H> {
        self.handle.as_ref()
    }

    pub fn scan_state(&self) -> KeyspaceScanState {
        self.scan_state
    }

    fn record_get(&self) {
        self.query_activity.mark_queried();
        self.metrics.record_get();
    }

    fn record_mget(&self) {
        self.query_activity.mark_queried();
        self.metrics.record_mget();
    }

    fn record_exists(&self) {
        self.query_activity.mark_queried();
        self.metrics.record_exists();
    }

    fn record_scan(&self) {
        self.query_activity.mark_queried();
        self.metrics.record_scan();
    }

    /// Per-key lookup outcomes; query activity was already marked by the
    /// command's `record_*` call.
    fn record_key_reads(&self, hits: u64, misses: u64) {
        self.metrics.record_key_reads(hits, misses);
    }
}

/// Runtime-local access handle set.
pub struct KeyspaceAccessHandles<H> {
    keyspaces: HashMap<String, KeyspaceAccessHandle<H>>,
    scan_entries: Vec<(KeyspaceIdentifier, String, KeyspaceScanState)>,
}

impl<H> Default for KeyspaceAccessHandles<H> {
    fn default() -> Self {
        Self {
            keyspaces: HashMap::new(),
            scan_entries: Vec::new(),
        }
    }
}

impl<H> KeyspaceAccessHandles<H> {
    pub fn new(keyspaces: HashMap<String, KeyspaceAccessHandle<H>>) -> Self {
        let mut scan_entries: Vec<_> = keyspaces
            .iter()
            .map(|(name, keyspace)| {
                (
                    keyspace.scan_state.keyspace_identifier,
                    name.clone(),
                    keyspace.scan_state,
                )
            })
            .collect();
        scan_entries.sort_by_key(|(id, _, _)| id.as_u16());
        Self {
            keyspaces,
            scan_entries,
        }
    }

    pub fn keyspace(&self, keyspace: &str) -> Option<&KeyspaceAccessHandle<H>> {
        self.keyspaces.get(keyspace)
    }

    pub fn scan_entries_by_id(&self) -> Vec<(KeyspaceIdentifier, String, KeyspaceScanState)> {
        self.scan_entries.clone()
    }
}

/// Single-threaded async read limiter.
///
/// Each data-plane worker owns its limiter via `Rc` (the `Cell`/`RefCell`
/// fields make the type `!Sync`, and the owning `Rc` confines it to one
/// thread), so there is never cross-thread contention to synchronize — a
/// plain counter and a FIFO waker queue replace the atomic semaphore that
/// previously cost two atomic RMWs plus event-listener bookkeeping per read
/// on the hot path.
///
/// Waiters are served strictly FIFO: a newcomer never takes a permit while
/// the queue is non-empty, and only the front waiter may claim a released
/// permit. Every transition that can free a permit for the queue (release,
/// front-waiter success with surplus permits, cancellation of a queued
/// waiter) wakes the front entry, so wakeups cannot be lost; a waiter
/// dropped before completion simply removes itself from the queue.
pub struct ReadLimiter {
    permits: Cell<usize>,
    next_waiter_id: Cell<u64>,
    waiters: RefCell<VecDeque<(u64, Waker)>>,
}

impl ReadLimiter {
    pub fn new(permits: usize) -> Self {
        Self {
            permits: Cell::new(permits),
            next_waiter_id: Cell::new(0),
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    fn acquire(&self) -> AcquireRead<'_> {
        AcquireRead {
            limiter: self,
            queued: None,
        }
    }

    fn release(&self) {
        self.permits.set(self.permits.get() + 1);
        self.wake_front();
    }

    /// Wake the front waiter, if any. Clone the waker out of the queue first
    /// so no `RefCell` borrow is held across the wake call.
    fn wake_front(&self) {
        let front = self
            .waiters
            .borrow()
            .front()
            .map(|(_, waker)| waker.clone());
        if let Some(waker) = front {
            waker.wake();
        }
    }

    fn remove_waiter(&self, id: u64) {
        let mut waiters = self.waiters.borrow_mut();
        if let Some(pos) = waiters.iter().position(|(wid, _)| *wid == id) {
            waiters.remove(pos);
        }
    }
}

struct AcquireRead<'a> {
    limiter: &'a ReadLimiter,
    /// `Some(id)` once this future has joined the wait queue.
    queued: Option<u64>,
}

impl<'a> Future for AcquireRead<'a> {
    type Output = ReadPermit<'a>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let limiter = self.limiter;

        // FIFO: newcomers yield to the queue; queued waiters claim only from
        // the front.
        let may_claim = limiter.permits.get() > 0
            && match self.queued {
                None => limiter.waiters.borrow().is_empty(),
                Some(id) => limiter
                    .waiters
                    .borrow()
                    .front()
                    .is_some_and(|(front_id, _)| *front_id == id),
            };

        if may_claim {
            limiter.permits.set(limiter.permits.get() - 1);
            if let Some(id) = self.queued.take() {
                limiter.remove_waiter(id);
            }
            // Surplus permits can serve the next waiter immediately.
            if limiter.permits.get() > 0 {
                limiter.wake_front();
            }
            return Poll::Ready(ReadPermit { limiter });
        }

        match self.queued {
            None => {
                let id = limiter.next_waiter_id.get();
                limiter.next_waiter_id.set(id + 1);
                limiter
                    .waiters
                    .borrow_mut()
                    .push_back((id, cx.waker().clone()));
                self.queued = Some(id);
            }
            Some(id) => {
                let mut waiters = limiter.waiters.borrow_mut();
                if let Some((_, waker)) = waiters.iter_mut().find(|(wid, _)| *wid == id) {
                    waker.clone_from(cx.waker());
                }
            }
        }
        Poll::Pending
    }
}

impl Drop for AcquireRead<'_> {
    fn drop(&mut self) {
        if let Some(id) = self.queued {
            self.limiter.remove_waiter(id);
            // If a release woke this (now cancelled) waiter, hand the wakeup
            // to the new front so the permit is not stranded.
            if self.limiter.permits.get() > 0 {
                self.limiter.wake_front();
            }
        }
    }
}

struct ReadPermit<'a> {
    limiter: &'a ReadLimiter,
}

impl Drop for ReadPermit<'_> {
    fn drop(&mut self) {
        self.limiter.release();
    }
}

/// Storage-owned read facade over a materialized handle set.
pub struct KeyspaceAccessView<H> {
    handles: Rc<KeyspaceAccessHandles<H>>,
    read_limiter: Rc<ReadLimiter>,
}

impl<H> KeyspaceAccessView<H> {
    pub fn new(handles: Rc<KeyspaceAccessHandles<H>>, read_limiter: Rc<ReadLimiter>) -> Self {
        Self {
            handles,
            read_limiter,
        }
    }

    fn keyspace(&self, keyspace: &str) -> Option<&KeyspaceAccessHandle<H>> {
        self.handles.keyspace(keyspace)
    }

    async fn acquire_read_permit(&self) -> ReadPermit<'_> {
        self.read_limiter.acquire().await
    }
}

impl<H: KeyspaceReadHandle> KeyspaceAccessView<H> {
    pub fn scan(&self, keyspace: &str) -> Option<KeyspaceAccessScanner<'_, H>> {
        let keyspace = self.keyspace(keyspace)?;
        keyspace.record_scan();
        Some(KeyspaceAccessScanner {
            keyspace,
            read_limiter: &self.read_limiter,
        })
    }
}

/// Runtime-local scan access for one keyspace.
pub struct KeyspaceAccessScanner<'a, H> {
    keyspace: &'a KeyspaceAccessHandle<H>,
    read_limiter: &'a ReadLimiter,
}

impl<H> KeyspaceAccessScanner<'_, H> {
    async fn acquire_read_permit(&self) -> ReadPermit<'_> {
        self.read_limiter.acquire().await
    }
}

/// Positioned scan access for one logical keyspace scan.
#[allow(async_fn_in_trait)]
pub trait KeyspaceScanner {
    fn scan_state(&self) -> KeyspaceScanState;

    fn cursor_version(&self, _cursor: KeyspaceScanCursor) -> u8 {
        self.scan_state().scan_version()
    }

    fn resume_cursor(&self, cursor: KeyspaceScanCursor, version: u8) -> KeyspaceScanCursor {
        if version == self.cursor_version(cursor) {
            cursor
        } else {
            KeyspaceScanCursor::START
        }
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> Result<PositionedKeyspaceScanResult, AccessError>;
}

impl<H: KeyspaceReadHandle> KeyspaceScanner for KeyspaceAccessScanner<'_, H> {
    fn cursor_version(&self, cursor: KeyspaceScanCursor) -> u8 {
        self.keyspace
            .handle()
            .and_then(|handle| handle.scan_group_version(cursor))
            .unwrap_or_else(|| self.scan_state().scan_version())
    }

    fn resume_cursor(&self, cursor: KeyspaceScanCursor, version: u8) -> KeyspaceScanCursor {
        if version == self.cursor_version(cursor) {
            return cursor;
        }
        if self
            .keyspace
            .handle()
            .and_then(|handle| handle.scan_group_version(cursor))
            .is_some()
        {
            KeyspaceScanCursor::from_parts(cursor.into_parts().0, EngineScanCursor::START)
        } else {
            KeyspaceScanCursor::START
        }
    }

    fn scan_state(&self) -> KeyspaceScanState {
        self.keyspace.scan_state()
    }

    async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> Result<PositionedKeyspaceScanResult, AccessError> {
        let _permit = self.acquire_read_permit().await;
        let Some(handle) = self.keyspace.handle() else {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: None,
            });
        };
        handle
            .scan_positioned(cursor, limit)
            .await
            .map_err(AccessError::from)
    }
}

/// Abstraction over keyspace storage access.
///
/// Data command implementations are generic over this trait so the RESP
/// protocol layer receives a single facade for reads, query-activity
/// bookkeeping, metrics, and scan state.
#[allow(async_fn_in_trait)]
pub trait KeyspaceAccess {
    type Scanner<'a>: KeyspaceScanner + 'a
    where
        Self: 'a;

    /// Point lookup.
    async fn get(
        &self,
        keyspace: &str,
        slot: u16,
        key: &[u8],
    ) -> Result<Option<Bytes>, AccessError>;

    /// Batch lookup. Implementations may split `keys` into internal chunks no
    /// larger than `max_batch_size` while still recording one logical MGET.
    async fn multi_get(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<Vec<Option<Bytes>>, AccessError>;

    /// Count how many keys exist in one keyspace. Implementations may split
    /// `keys` into internal chunks while still recording one logical EXISTS.
    async fn exists(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<i64, AccessError>;

    /// Begin one logical keyspace scan.
    fn scan(&self, keyspace: &str) -> Option<Self::Scanner<'_>>;

    /// Active keyspaces ordered by stable keyspace identifier.
    fn scan_entries_by_id(&self) -> Vec<(KeyspaceIdentifier, String, KeyspaceScanState)>;
}

impl<H: KeyspaceReadHandle> KeyspaceAccess for KeyspaceAccessView<H> {
    type Scanner<'a>
        = KeyspaceAccessScanner<'a, H>
    where
        H: 'a;

    async fn get(
        &self,
        keyspace: &str,
        slot: u16,
        key: &[u8],
    ) -> Result<Option<Bytes>, AccessError> {
        let Some(keyspace) = self.keyspace(keyspace) else {
            return Ok(None);
        };
        keyspace.record_get();
        let _permit = self.acquire_read_permit().await;
        let Some(handle) = keyspace.handle() else {
            keyspace.record_key_reads(0, 1);
            return Ok(None);
        };
        let value = handle.get(slot, key).await.map_err(AccessError::from)?;
        keyspace.record_key_reads(value.is_some() as u64, value.is_none() as u64);
        Ok(value)
    }

    async fn multi_get(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<Vec<Option<Bytes>>, AccessError> {
        let Some(keyspace) = self.keyspace(keyspace) else {
            return Ok(vec![None; keys.len()]);
        };
        keyspace.record_mget();
        let _permit = self.acquire_read_permit().await;
        let Some(handle) = keyspace.handle() else {
            keyspace.record_key_reads(0, keys.len() as u64);
            return Ok(vec![None; keys.len()]);
        };

        let mut values = Vec::with_capacity(keys.len());
        for chunk in keys.chunks(max_batch_size.max(1)) {
            values.extend(
                handle
                    .multi_get(slot, chunk)
                    .await
                    .map_err(AccessError::from)?,
            );
        }
        let hits = values.iter().filter(|v| v.is_some()).count() as u64;
        keyspace.record_key_reads(hits, values.len() as u64 - hits);
        Ok(values)
    }

    async fn exists(
        &self,
        keyspace: &str,
        slot: u16,
        keys: &[&[u8]],
        max_batch_size: usize,
    ) -> Result<i64, AccessError> {
        let Some(keyspace) = self.keyspace(keyspace) else {
            return Ok(0);
        };
        keyspace.record_exists();
        let _permit = self.acquire_read_permit().await;
        let Some(handle) = keyspace.handle() else {
            keyspace.record_key_reads(0, keys.len() as u64);
            return Ok(0);
        };

        let mut count = 0i64;
        for chunk in keys.chunks(max_batch_size.max(1)) {
            for key in chunk {
                if handle.exists(slot, key).await.map_err(AccessError::from)? {
                    count += 1;
                }
            }
        }
        keyspace.record_key_reads(count as u64, keys.len() as u64 - count as u64);
        Ok(count)
    }

    fn scan(&self, keyspace: &str) -> Option<Self::Scanner<'_>> {
        KeyspaceAccessView::scan(self, keyspace)
    }

    fn scan_entries_by_id(&self) -> Vec<(KeyspaceIdentifier, String, KeyspaceScanState)> {
        self.handles.scan_entries_by_id()
    }
}

pub type EngineKeyspaceAccessHandles =
    KeyspaceAccessHandles<Rc<crate::engine::KeyspaceEngineHandle>>;
pub type EngineKeyspaceAccess = KeyspaceAccessView<Rc<crate::engine::KeyspaceEngineHandle>>;

/// Runtime-local storage access state for one data-plane worker.
///
/// The coordinator publishes logical access updates. This cell is hosted on the
/// data-plane runtime and owns the details needed to turn those updates into a
/// swappable read facade: handle reuse, stale-handle fallback, scan identity,
/// metric handle reuse, and the read limiter.
pub struct EngineKeyspaceAccessCell {
    current: RefCell<Rc<EngineKeyspaceAccess>>,
    last_snapshot_identifiers: Cell<HashMap<String, Option<SnapshotIdentifier>>>,
    read_limiter: Rc<ReadLimiter>,
    worker_id: usize,
    prepared: Cell<HashMap<String, crate::engine::KeyspaceEngineHandle>>,
}

impl EngineKeyspaceAccessCell {
    /// Open the initial runtime-local access facade for one data-plane worker.
    pub async fn open(
        worker_id: usize,
        initial_update: KeyspaceAccessUpdate<crate::engine::KeyspaceEngineSnapshot>,
        max_concurrent_reads: usize,
    ) -> Result<Self, EngineError> {
        let read_limiter = Rc::new(ReadLimiter::new(max_concurrent_reads));
        let (access, last_snapshot_identifiers, refreshed, init_error) =
            materialize_engine_keyspace_access(
                worker_id,
                initial_update,
                None,
                HashMap::new(),
                &HashMap::new(),
                Rc::clone(&read_limiter),
            )
            .await;

        tracing::info!(
            "data-plane worker {worker_id}: initialized {refreshed}/{} keyspace handles; read permits={max_concurrent_reads}",
            last_snapshot_identifiers.len(),
        );

        if let Some(error) = init_error {
            return Err(error);
        }

        Ok(Self {
            current: RefCell::new(Rc::new(access)),
            last_snapshot_identifiers: Cell::new(last_snapshot_identifiers),
            read_limiter,
            worker_id,
            prepared: Cell::new(HashMap::new()),
        })
    }

    /// Clone the current storage-owned read facade for one command batch.
    pub fn current(&self) -> Rc<EngineKeyspaceAccess> {
        Rc::clone(&self.current.borrow())
    }

    /// Prepare a complete target on this worker without changing serving data.
    pub async fn prepare_activation(
        &self,
        keyspace: String,
        target: crate::engine::KeyspaceEngineSnapshot,
    ) -> Result<(), EngineError> {
        let old = self.current();
        let old_handle = old
            .keyspace(&keyspace)
            .and_then(|keyspace| keyspace.handle.as_deref());
        let handle = target.prepare_handle(old_handle).await?;
        let mut prepared = self.prepared.take();
        prepared.insert(keyspace, handle);
        self.prepared.set(prepared);
        Ok(())
    }

    /// Release staging handles after a target completes (or preparation is abandoned).
    pub fn release_prepared(&self, keyspace: &str) {
        let mut prepared = self.prepared.take();
        prepared.remove(keyspace);
        self.prepared.set(prepared);
    }

    /// Apply a coordinator-published access update on this worker's runtime.
    pub async fn refresh(
        &self,
        update: KeyspaceAccessUpdate<crate::engine::KeyspaceEngineSnapshot>,
    ) -> Result<(), EngineError> {
        let old_access = self.current();
        let old_snapshot_identifiers = self.last_snapshot_identifiers.take();
        let prepared = self.prepared.take();
        let (new_access, next_snapshot_identifiers, refreshed, first_error) =
            materialize_engine_keyspace_access(
                self.worker_id,
                update,
                Some(Rc::clone(&old_access)),
                old_snapshot_identifiers,
                &prepared,
                Rc::clone(&self.read_limiter),
            )
            .await;

        // Compare the actual handles chosen by materialization, not snapshot
        // metadata: unchanged and failed-open fallbacks may retain old handles.
        // Waiting for a reused handle would deadlock against the new serving view.
        let mut retirements = Vec::new();
        for (name, old_keyspace) in &old_access.handles.keyspaces {
            if let Some(handle) = old_keyspace.handle.as_deref() {
                let next = new_access
                    .keyspace(name)
                    .and_then(|keyspace| keyspace.handle.as_deref());
                retirements.extend(handle.retire_replaced(next));
            }
        }

        tracing::debug!(
            "data-plane worker {}: refreshed {refreshed}/{} keyspace handles",
            self.worker_id,
            next_snapshot_identifiers.len(),
        );

        self.prepared.set(prepared);
        // Install the new serving view before dropping the cell's old owner.
        // Plain assignment can run the old value's destructor before replacing
        // it; replace() makes publication-before-reclamation explicit.
        let replaced = self.current.replace(Rc::new(new_access));
        self.last_snapshot_identifiers
            .set(next_snapshot_identifiers);
        drop(old_access);
        drop(replaced);

        match first_error {
            Some(error) => Err(error),
            None => {
                // The old access view is no longer held by this refresh. Awaiting
                // final group drops and off-thread unmaps preserves in-flight
                // reads and keeps GC/next activation behind reclamation.
                for retired in retirements {
                    retired.await?;
                }
                Ok(())
            }
        }
    }
}

/// Materialize a runtime-local keyspace access value for one data-plane worker.
async fn materialize_engine_keyspace_access(
    worker_id: usize,
    update: KeyspaceAccessUpdate<crate::engine::KeyspaceEngineSnapshot>,
    old_access: Option<Rc<EngineKeyspaceAccess>>,
    old_snapshot_identifiers: HashMap<String, Option<SnapshotIdentifier>>,
    prepared: &HashMap<String, crate::engine::KeyspaceEngineHandle>,
    read_limiter: Rc<ReadLimiter>,
) -> (
    EngineKeyspaceAccess,
    HashMap<String, Option<SnapshotIdentifier>>,
    usize,
    Option<EngineError>,
) {
    let mut new_keyspaces = HashMap::with_capacity(update.keyspaces.len());
    let mut next_snapshot_identifiers = HashMap::with_capacity(update.keyspaces.len());
    let mut refreshed = 0usize;
    let mut first_error: Option<EngineError> = None;

    for (name, keyspace_update) in update.keyspaces {
        let snapshot_identifier = keyspace_update.snapshot_identifier;
        let old_keyspace = old_access
            .as_ref()
            .and_then(|old| old.handles.keyspaces.get(&name));
        let metrics = old_keyspace.map_or_else(
            || KeyspaceAccessMetrics::new(&name),
            |old| old.metrics.clone(),
        );

        if old_snapshot_identifiers.get(&name) == Some(&snapshot_identifier) {
            if let Some(old_keyspace) = old_keyspace {
                next_snapshot_identifiers.insert(name.clone(), snapshot_identifier);
                new_keyspaces.insert(
                    name.clone(),
                    KeyspaceAccessHandle::with_metrics(
                        old_keyspace.handle.as_ref().map(Rc::clone),
                        keyspace_update.query_activity,
                        metrics,
                        old_keyspace.scan_state,
                    ),
                );
                continue;
            }
        }

        let scan_state = KeyspaceScanState::from_update_entry(&keyspace_update);
        let (handle, scan_state, committed_snapshot_identifier) = match keyspace_update
            .engine_snapshot
        {
            None => (None, scan_state, snapshot_identifier),
            Some(engine_snapshot) => match if engine_snapshot.is_progressive()
                && prepared.contains_key(&name)
            {
                // A staged target makes this a progressive publication: every
                // changed handle must already be open. Without a staged target,
                // an atomic publication opens normally, even with an old handle.
                engine_snapshot.compose_handle(
                    old_keyspace.and_then(|old| old.handle.as_deref()),
                    prepared.get(&name),
                )
            } else {
                engine_snapshot.open_handle().await
            } {
                Ok(handle) => {
                    tracing::debug!("data-plane worker {worker_id}: ready for keyspace '{name}'");
                    refreshed += 1;
                    (Some(Rc::new(handle)), scan_state, snapshot_identifier)
                }
                Err(error) => {
                    tracing::warn!(
                        "data-plane worker {worker_id}: failed to refresh handle for '{name}': {error}"
                    );
                    let committed_snapshot_identifier =
                        old_snapshot_identifiers.get(&name).copied().unwrap_or(None);
                    let (handle, scan_state) = old_keyspace.map_or_else(
                        || {
                            (
                                None,
                                KeyspaceScanState::for_unloaded_keyspace(
                                    keyspace_update.keyspace_identifier,
                                ),
                            )
                        },
                        |old| (old.handle.as_ref().map(Rc::clone), old.scan_state),
                    );
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    (handle, scan_state, committed_snapshot_identifier)
                }
            },
        };

        next_snapshot_identifiers.insert(name.clone(), committed_snapshot_identifier);

        new_keyspaces.insert(
            name.clone(),
            KeyspaceAccessHandle::with_metrics(
                handle,
                keyspace_update.query_activity,
                metrics,
                scan_state,
            ),
        );
    }

    (
        KeyspaceAccessView::new(
            Rc::new(KeyspaceAccessHandles::new(new_keyspaces)),
            read_limiter,
        ),
        next_snapshot_identifiers,
        refreshed,
        first_error,
    )
}

/// Command sent from storage control plane to a single data-plane worker.
pub enum KeyspaceAccessCommand<E> {
    PrepareActivation {
        keyspace: String,
        target: E,
        done: AckSender<Result<(), EngineError>>,
    },
    ReleasePrepared {
        keyspace: String,
        done: AckSender<Result<(), EngineError>>,
    },
    Refresh {
        update: KeyspaceAccessUpdate<E>,
        done: AckSender<Result<(), EngineError>>,
    },
}

pub type AckSender<T> = futures::channel::oneshot::Sender<T>;
pub type AckReceiver<T> = futures::channel::oneshot::Receiver<T>;

pub fn ack_channel<T>() -> (AckSender<T>, AckReceiver<T>) {
    futures::channel::oneshot::channel()
}

/// Sender half of the SPSC channel, held by storage control plane.
///
/// This wrapper deliberately does not implement `Clone`.
pub struct SpscSender<T> {
    inner: flume::Sender<T>,
}

/// Receiver half of the SPSC channel, held by the data-plane worker.
pub struct SpscReceiver<T> {
    inner: flume::Receiver<T>,
}

/// Error returned when an async SPSC send cannot be delivered.
pub enum SpscSendError<T> {
    Disconnected(T),
}

/// Error returned when a non-blocking SPSC send cannot be delivered.
pub enum SpscTrySendError<T> {
    Full(T),
    Disconnected(T),
}

impl<T> fmt::Debug for SpscSendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disconnected(_) => f.write_str("SpscSendError::Disconnected(..)"),
        }
    }
}

impl<T> fmt::Debug for SpscTrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("SpscTrySendError::Full(..)"),
            Self::Disconnected(_) => f.write_str("SpscTrySendError::Disconnected(..)"),
        }
    }
}

pub fn spsc_channel<T>(capacity: usize) -> (SpscSender<T>, SpscReceiver<T>) {
    let (tx, rx) = flume::bounded(capacity);
    (SpscSender { inner: tx }, SpscReceiver { inner: rx })
}

impl<T> SpscSender<T> {
    pub async fn send(&self, value: T) -> Result<(), SpscSendError<T>> {
        self.inner
            .send_async(value)
            .await
            .map_err(|flume::SendError(value)| SpscSendError::Disconnected(value))
    }

    pub fn try_send(&self, value: T) -> Result<(), SpscTrySendError<T>> {
        self.inner.try_send(value).map_err(|error| match error {
            flume::TrySendError::Full(value) => SpscTrySendError::Full(value),
            flume::TrySendError::Disconnected(value) => SpscTrySendError::Disconnected(value),
        })
    }
}

impl<T> SpscReceiver<T> {
    pub async fn recv(&mut self) -> Option<T> {
        self.inner.recv_async().await.ok()
    }
}

#[cfg(test)]
mod tests;
