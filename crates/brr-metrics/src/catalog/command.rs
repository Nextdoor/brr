//! Command-domain metric **definitions**.
//!
//! - `command.duration_seconds{cmd}` — per-command wall-clock latency, recorded
//!   on the hot path through the per-worker aggregator (see [`crate::data_plane`]).
//!   The label vocabulary is [`CmdKind`].
//! - `command.count{cmd, keyspace}` — per-keyspace access counts for the data
//!   commands (get|mget|exists|scan). The dynamic `keyspace` label can't be a
//!   `metric_enum`, so each distinct keyspace name is assigned a dense, stable
//!   slot at [`KeyspaceAccessMetrics::new`] and the counts ride the same
//!   per-worker aggregator as the durations.
//! - `keyspace.key.read{keyspace, result}` — per-key lookup outcomes
//!   (`hit`|`miss`) for the point-read commands (get|mget|exists), counted per
//!   key rather than per command. Rides the same per-keyspace slots as
//!   `command.count`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use metrics::{counter, describe_counter, gauge, Counter};

use super::DataPlaneAggregator;
use crate::metric_enum;
use crate::recorder::aggregator::WorkerAggregator;
use crate::recorder::histogram::{describe_family, LocalHistogram, SharedHistogram};

const COMMAND_COUNT: &str = "command.count";
const KEYSPACE_KEY_READ: &str = "keyspace.key.read";

// ============================================================================
// Public API
// ============================================================================

metric_enum! {
    /// Command kind labelling `command.duration_seconds`, and the array index
    /// into the per-command duration histograms.
    pub enum CmdKind {
        Get     => "get",
        MGet    => "mget",
        Exists  => "exists",
        Scan    => "scan",
        Ping    => "ping",
        Echo    => "echo",
        Cluster => "cluster",
        Info    => "info",
        Other   => "other",
    }
}

/// Record one command's wall-clock duration (seconds), labelled by kind. Called
/// from [`CmdTimer`] on drop.
#[inline]
pub fn record_duration(kind: CmdKind, seconds: f64) {
    DataPlaneAggregator::with(|a| a.command.record(kind, seconds));
}

/// Records a command's wall-clock duration on drop, labelled by [`CmdKind`], into
/// the per-worker aggregator. Zero-allocation; must run on a data-plane worker
/// thread (where commands execute and the aggregator is installed).
pub struct CmdTimer {
    start: quanta::Instant,
    kind: CmdKind,
}

impl CmdTimer {
    /// Start a timer that records `kind`'s duration on drop.
    #[inline]
    pub fn new(kind: CmdKind) -> Self {
        Self {
            start: quanta::Instant::now(),
            kind,
        }
    }
}

impl Drop for CmdTimer {
    #[inline]
    fn drop(&mut self) {
        record_duration(self.kind, self.start.elapsed().as_secs_f64());
    }
}

/// Maximum distinct keyspaces the per-worker aggregation tracks: the full
/// `u16` slot range. Exhausting it would take 65k distinct keyspace *names* in
/// one process lifetime, far past where per-keyspace label cardinality breaks
/// the metrics backend; if it ever happens, registration returns no slot and
/// that keyspace's accesses go uncounted (per-worker aggregation is the only
/// recording path). Memory is proportional to names actually registered: one
/// 48-byte row per keyspace per worker, plus one shared slot per keyspace.
const MAX_KEYSPACES: usize = 1 << 16;

/// Stable index into the per-keyspace access rows, assigned once per distinct
/// keyspace name at [`KeyspaceAccessMetrics::new`].
#[derive(Clone, Copy, Debug)]
struct KeyspaceSlot(u16);

impl KeyspaceSlot {
    #[inline]
    fn idx(self) -> usize {
        self.0 as usize
    }
}

/// Per-keyspace `command.count` recorder, one bundle per keyspace.
///
/// Hot path: `record_*` bumps a plain `u64` field in the per-worker aggregator,
/// indexed by a stable slot assigned at construction. The aggregator is the
/// only recording path: the `Counter` handles registered with the slot exist
/// solely for the flush task to publish the aggregated deltas through. A
/// record against a slot this worker hasn't picked up yet (no drain since the
/// keyspace registered; see `CommandLocal`) is dropped — an accepted telemetry
/// loss of at most one
/// [`DRAIN_INTERVAL`](crate::data_plane::DRAIN_INTERVAL) per worker per new
/// keyspace. Cloning is a `Copy` of the slot.
#[derive(Clone)]
pub struct KeyspaceAccessMetrics {
    slot: Option<KeyspaceSlot>,
}

impl KeyspaceAccessMetrics {
    pub fn new(keyspace: &str) -> Self {
        let handles = AccessCountHandles::resolve(keyspace);
        let slot = DataPlaneAggregator::shared()
            .command
            .register(keyspace, &handles);
        Self { slot }
    }

    #[inline]
    fn aggregate(&self, f: impl FnOnce(&mut AccessRow)) {
        if let Some(slot) = self.slot {
            DataPlaneAggregator::with(|a| {
                if let Some(row) = a.command.access.get_mut(slot.idx()) {
                    f(row);
                }
            });
        }
    }

    #[inline]
    pub fn record_get(&self) {
        self.aggregate(|row| row.get = row.get.wrapping_add(1));
    }
    #[inline]
    pub fn record_mget(&self) {
        self.aggregate(|row| row.mget = row.mget.wrapping_add(1));
    }
    #[inline]
    pub fn record_exists(&self) {
        self.aggregate(|row| row.exists = row.exists.wrapping_add(1));
    }
    #[inline]
    pub fn record_scan(&self) {
        self.aggregate(|row| row.scan = row.scan.wrapping_add(1));
    }

    /// Record the per-key outcomes of one point-read command: `hits` keys
    /// found, `misses` keys not found.
    #[inline]
    pub fn record_key_reads(&self, hits: u64, misses: u64) {
        if hits == 0 && misses == 0 {
            return;
        }
        self.aggregate(|row| {
            row.hit = row.hit.wrapping_add(hits);
            row.miss = row.miss.wrapping_add(misses);
        });
    }

    /// This bundle's slot index, for the catalog integration test.
    #[cfg(test)]
    pub(super) fn slot_index(&self) -> Option<usize> {
        self.slot.map(KeyspaceSlot::idx)
    }
}

// ============================================================================
// Internal: per-worker local + shared mirror
// ============================================================================

/// The resolved facade counters for one keyspace: `command.count` per access
/// command, plus `keyspace.key.read` per lookup outcome. Publish outputs only —
/// the flush task emits each slot's aggregated deltas through its registered
/// copy.
#[derive(Clone)]
struct AccessCountHandles {
    get: Counter,
    mget: Counter,
    exists: Counter,
    scan: Counter,
    hit: Counter,
    miss: Counter,
}

impl AccessCountHandles {
    fn resolve(keyspace: &str) -> Self {
        let ks = keyspace.to_string();
        let cmd =
            |cmd: &'static str| counter!(COMMAND_COUNT, "cmd" => cmd, "keyspace" => ks.clone());
        let read = |result: &'static str| counter!(KEYSPACE_KEY_READ, "result" => result, "keyspace" => ks.clone());
        Self {
            get: cmd("get"),
            mget: cmd("mget"),
            exists: cmd("exists"),
            scan: cmd("scan"),
            hit: read("hit"),
            miss: read("miss"),
        }
    }
}

/// Per-keyspace access deltas in one worker's accumulator. Plain `u64` —
/// mutated and merged only by the owning thread.
#[derive(Clone, Copy)]
pub(super) struct AccessRow {
    pub(super) get: u64,
    pub(super) mget: u64,
    pub(super) exists: u64,
    pub(super) scan: u64,
    pub(super) hit: u64,
    pub(super) miss: u64,
}

impl AccessRow {
    const EMPTY: Self = Self {
        get: 0,
        mget: 0,
        exists: 0,
        scan: 0,
        hit: 0,
        miss: 0,
    };

    #[inline]
    fn is_zero(&self) -> bool {
        (self.get | self.mget | self.exists | self.scan | self.hit | self.miss) == 0
    }
}

/// One worker thread's command-domain accumulator: duration histograms (one
/// per [`CmdKind`]) and per-keyspace access rows (indexed by slot).
///
/// The access row vector grows to the registry's slot count at each drain — on
/// the owning thread, off the per-request path — never on the hot path. A
/// record against a slot past this worker's rows (the keyspace registered
/// since its last drain) is dropped: the loss is bounded by one
/// [`DRAIN_INTERVAL`](crate::data_plane::DRAIN_INTERVAL) per worker per new
/// keyspace, accepted so the hot path stays a single aggregation with no
/// fallback branch to a second recording path.
pub(crate) struct CommandLocal {
    duration: [LocalHistogram; CmdKind::COUNT],
    access: Vec<AccessRow>,
}

impl CommandLocal {
    pub(crate) const EMPTY: Self = Self {
        duration: [LocalHistogram::EMPTY; CmdKind::COUNT],
        access: Vec::new(),
    };

    #[inline]
    fn record(&mut self, kind: CmdKind, seconds: f64) {
        self.duration[kind as usize].record(seconds);
    }

    pub(crate) fn merge_into(&mut self, shared: &CommandShared) {
        for (local, shared) in self.duration.iter_mut().zip(shared.duration.iter()) {
            local.merge_into(shared);
        }
        let slots = shared.access_slots.read().unwrap();
        // Pick up slots registered since this worker's last drain; from here
        // on it aggregates them.
        if self.access.len() < slots.len() {
            self.access.resize(slots.len(), AccessRow::EMPTY);
        }
        for (row, dst) in self.access.iter_mut().zip(slots.iter()) {
            if row.is_zero() {
                continue;
            }
            if row.get > 0 {
                dst.row.get.fetch_add(row.get, Ordering::Relaxed);
            }
            if row.mget > 0 {
                dst.row.mget.fetch_add(row.mget, Ordering::Relaxed);
            }
            if row.exists > 0 {
                dst.row.exists.fetch_add(row.exists, Ordering::Relaxed);
            }
            if row.scan > 0 {
                dst.row.scan.fetch_add(row.scan, Ordering::Relaxed);
            }
            if row.hit > 0 {
                dst.row.hit.fetch_add(row.hit, Ordering::Relaxed);
            }
            if row.miss > 0 {
                dst.row.miss.fetch_add(row.miss, Ordering::Relaxed);
            }
            *row = AccessRow::EMPTY;
        }
    }
}

/// Atomic mirror row, one per slot. Worker merges add in; the flush task swaps
/// to zero and emits the deltas through the slot's registered handles.
#[derive(Default)]
pub(super) struct AccessSharedRow {
    pub(super) get: AtomicU64,
    pub(super) mget: AtomicU64,
    pub(super) exists: AtomicU64,
    pub(super) scan: AtomicU64,
    pub(super) hit: AtomicU64,
    pub(super) miss: AtomicU64,
}

/// One registered keyspace's cross-worker state: the mirror row workers merge
/// into, and the publish handles the flush task emits through.
pub(super) struct AccessSharedSlot {
    pub(super) row: AccessSharedRow,
    handles: AccessCountHandles,
}

/// The shared atomic mirror for the command domain: duration histograms (one
/// per [`CmdKind`]) and the per-keyspace access state — a name→slot registry
/// plus dense per-slot rows, both append-only. The steady state (worker merges
/// and the flush, each once a second) only ever read-locks; registration is
/// the sole writer. Lock order where both are held: `name_to_slot`, then
/// `access_slots`.
pub(crate) struct CommandShared {
    // `pub(super)`: read by the catalog integration test; not crate-wide.
    pub(super) duration: Box<[SharedHistogram]>,
    /// Name → slot. Written once per distinct keyspace.
    name_to_slot: RwLock<HashMap<String, u16>>,
    /// Mirror row + publish handles per slot; `len()` is the slot high-water
    /// mark the worker locals grow to at drain.
    pub(super) access_slots: RwLock<Vec<AccessSharedSlot>>,
}

impl Default for CommandShared {
    fn default() -> Self {
        Self {
            duration: (0..CmdKind::COUNT)
                .map(|i| {
                    SharedHistogram::new(move |suffix| {
                        gauge!(format!("command.duration_seconds.{suffix}"), "cmd" => CmdKind::LABELS[i])
                    })
                })
                .collect(),
            name_to_slot: RwLock::default(),
            access_slots: RwLock::default(),
        }
    }
}

impl CommandShared {
    /// Look up `keyspace`'s slot, assigning one — and registering a copy of
    /// `handles` as its publish outputs — on first sighting. Returns `None`
    /// when the slot range is exhausted; that keyspace then goes uncounted.
    fn register(&self, keyspace: &str, handles: &AccessCountHandles) -> Option<KeyspaceSlot> {
        if let Some(&slot) = self.name_to_slot.read().unwrap().get(keyspace) {
            return Some(KeyspaceSlot(slot));
        }
        let mut map = self.name_to_slot.write().unwrap();
        if let Some(&slot) = map.get(keyspace) {
            return Some(KeyspaceSlot(slot));
        }
        let mut slots = self.access_slots.write().unwrap();
        let next = slots.len();
        if next >= MAX_KEYSPACES {
            return None;
        }
        slots.push(AccessSharedSlot {
            row: AccessSharedRow::default(),
            handles: handles.clone(),
        });
        map.insert(keyspace.to_string(), next as u16);
        Some(KeyspaceSlot(next as u16))
    }

    pub(crate) fn emit(&self) {
        for histogram in &self.duration {
            histogram.publish();
        }
        let slots = self.access_slots.read().unwrap();
        for slot in slots.iter() {
            let g = slot.row.get.swap(0, Ordering::Relaxed);
            let m = slot.row.mget.swap(0, Ordering::Relaxed);
            let e = slot.row.exists.swap(0, Ordering::Relaxed);
            let s = slot.row.scan.swap(0, Ordering::Relaxed);
            let hits = slot.row.hit.swap(0, Ordering::Relaxed);
            let misses = slot.row.miss.swap(0, Ordering::Relaxed);
            if g > 0 {
                slot.handles.get.increment(g);
            }
            if m > 0 {
                slot.handles.mget.increment(m);
            }
            if e > 0 {
                slot.handles.exists.increment(e);
            }
            if s > 0 {
                slot.handles.scan.increment(s);
            }
            if hits > 0 {
                slot.handles.hit.increment(hits);
            }
            if misses > 0 {
                slot.handles.miss.increment(misses);
            }
        }
    }
}

/// Register `# HELP` for the command metrics. Driven by [`crate::data_plane::describe`].
pub(crate) fn describe() {
    describe_family(
        "command.duration_seconds",
        "Command execution wall-clock time, by command kind.",
    );
    describe_counter!(
        COMMAND_COUNT,
        "Total commands executed, by command kind and keyspace"
    );
    describe_counter!(
        KEYSPACE_KEY_READ,
        "Key lookups, one per key, by keyspace and outcome (hit/miss)"
    );
}

#[cfg(test)]
mod tests;
