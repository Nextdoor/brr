use crate::access::EngineScanCursor as ContractEngineScanCursor;
use bytes::Bytes;
use std::path::PathBuf;
use std::sync::Arc;

mod progressive;
mod sstdb;

use progressive::ProgressiveScan;
use std::rc::Rc;

use sstdb::{open_sstdb_snapshot, SstDbHandle, SstDbSnapshot};

use crate::manifest::keyspace::slot_to_group;

pub use crate::access::{
    EngineError, EngineResult, KeyspaceIdentifier, KeyspaceScanCursor,
    PositionedKeyspaceScanResult, SnapshotIdentifier,
};

/// Published engine snapshot for one keyspace.
pub type PublishedKeyspaceEngineSnapshot =
    crate::access::PublishedKeyspaceSnapshot<KeyspaceEngineSnapshot>;

pub(super) fn engine_error_from_sstdb(value: brr_sstdb::Error) -> EngineError {
    match value {
        brr_sstdb::Error::Io(io) => EngineError::Io(io),
        other => EngineError::Engine(other.to_string()),
    }
}

fn to_sstdb_cursor(cursor: ContractEngineScanCursor) -> brr_sstdb::EngineScanCursor {
    brr_sstdb::EngineScanCursor::from_raw(cursor.to_raw())
}

fn from_sstdb_cursor(cursor: brr_sstdb::EngineScanCursor) -> ContractEngineScanCursor {
    ContractEngineScanCursor::from_raw(cursor.to_raw())
}

/// SST paths for one slot group.
pub struct SlotGroupPaths {
    pub base_paths: Vec<PathBuf>,
}

/// Read-time policy shared across every snapshot opened from a single
/// `KeyspaceStore`. Bundled so the booleans/options flow as one
/// argument through the snapshot-open chain
/// (`KeyspaceStore::publish` → `open_sstdb_grouped` → `open_sstdb_snapshot`
/// → `ReadOnlySstStore::open`); passing them positionally would let a
/// typo silently transpose `direct_io` ↔ `verify_checksums` ↔
/// `enable_mmap` ↔ `use_bloom_filters`.
#[derive(Clone)]
pub struct SnapshotOpenOptions {
    /// Open SST files with `O_DIRECT` and bypass the page cache.
    pub direct_io: bool,
    /// Verify per-block SST checksums on every read.
    pub verify_checksums: bool,
    /// Enable the mmap page-cache fast path for buffered reads.
    pub enable_mmap: bool,
    /// Load SST bloom filters at open and probe them on point lookups.
    /// When false, snapshots open without filter blocks (zero bloom memory)
    /// and absent-key lookups pay a data-block read.
    pub use_bloom_filters: bool,
    /// Probe the bloom filter before the in-memory block sources (block
    /// cache, resident mmap) instead of only before the disk read. No effect
    /// when `use_bloom_filters` is false.
    pub bloom_filters_first: bool,
    /// Shared block cache (when the experimental block cache is enabled).
    pub sst_cache: Option<brr_sstdb::SstCache>,
    /// Per-entry key/value size caps enforced on every data-block read.
    pub size_limits: brr_sstdb::EntrySizeLimits,
}

/// Immutable engine snapshot for one keyspace.
///
/// Each slot group keeps its own SST snapshot so independently-produced
/// slot-group SSTs never need to share a single non-overlapping layer.
#[derive(Clone)]
pub struct KeyspaceEngineSnapshot {
    num_slot_groups: u32,
    groups: Arc<Vec<Option<SstDbSnapshot>>>,
    progressive_scan: Option<Arc<ProgressiveScan>>,
}

impl KeyspaceEngineSnapshot {
    /// Open an SSTDB-backed engine snapshot from per-slot-group SST paths.
    pub async fn open_sstdb_grouped(
        keyspace: String,
        num_slot_groups: u32,
        groups: Vec<Option<SlotGroupPaths>>,
        options: &SnapshotOpenOptions,
    ) -> EngineResult<Self> {
        let mut opened = Vec::with_capacity(groups.len());
        for group in groups {
            let snapshot = match group {
                Some(paths) if !paths.base_paths.is_empty() => {
                    Some(open_sstdb_snapshot(&paths.base_paths, options).await?)
                }
                _ => None,
            };
            opened.push(snapshot);
        }

        let _ = keyspace;
        Ok(Self {
            num_slot_groups,
            groups: Arc::new(opened),
            progressive_scan: None,
        })
    }

    /// Fixed memory pinned by this snapshot at open time (flat index, bloom
    /// filters, compression dictionaries), summed across all slot groups.
    /// Empty slot groups contribute nothing. Reads through the per-group
    /// `Arc`s, so it is safe to call before the snapshot is published.
    pub(crate) fn memory_usage(&self) -> brr_sstdb::MemoryUsage {
        let mut total = brr_sstdb::MemoryUsage {
            index_bytes: 0,
            bloom_filter_bytes: 0,
            compression_dict_bytes: 0,
        };
        for snapshot in self.groups.iter().flatten() {
            let usage = snapshot.memory_usage();
            total.index_bytes += usage.index_bytes;
            total.bloom_filter_bytes += usage.bloom_filter_bytes;
            total.compression_dict_bytes += usage.compression_dict_bytes;
        }
        total
    }

    /// Open the thread-local production handle for this snapshot.
    pub async fn open_handle(&self) -> EngineResult<KeyspaceEngineHandle> {
        let mut groups = Vec::with_capacity(self.groups.len());
        for snapshot in self.groups.iter() {
            groups.push(match snapshot {
                Some(snapshot) => Some(Rc::new(snapshot.open_handle().await?)),
                None => None,
            });
        }

        Ok(KeyspaceEngineHandle {
            num_slot_groups: self.num_slot_groups,
            groups,
            snapshots: Arc::clone(&self.groups),
            progressive_scan: self.progressive_scan.clone(),
            scan_group_indices: self.scan_indices(),
        })
    }

    /// Returns per-SST key bounds per slot group, in slot-group ordinal
    /// order. `None` entries correspond to empty slot groups (no SSTs in
    /// that group). Each `FileBounds` borrows from this snapshot's
    /// per-file metadata, so the returned `Vec` must not outlive `&self`.
    ///
    /// The borrow chain is `SstFileMeta` → `FileBounds<'_>` →
    /// `SstDbSnapshot::file_bounds` → here. The only production caller
    /// is `validate_slot_routing`, which consumes the `Vec` synchronously
    /// inside `update_inner` before the snapshot is either published or
    /// dropped. Moving validation off-thread or holding the `Vec` across
    /// an await would break this chain — the borrow is load-bearing, not
    /// incidental.
    pub(crate) fn file_bounds_per_group(&self) -> Vec<Option<Vec<brr_sstdb::FileBounds<'_>>>> {
        self.groups
            .iter()
            .map(|snapshot| snapshot.as_ref().map(SstDbSnapshot::file_bounds))
            .collect()
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn open_compat_handle(&self) -> EngineResult<KeyspaceEngineCompatHandle> {
        let mut groups = Vec::with_capacity(self.groups.len());
        for snapshot in self.groups.iter() {
            groups.push(match snapshot {
                Some(snapshot) => Some(snapshot.open_compat_handle().await?),
                None => None,
            });
        }

        Ok(KeyspaceEngineCompatHandle {
            num_slot_groups: self.num_slot_groups,
            groups,
            progressive_scan: self.progressive_scan.clone(),
            scan_group_indices: self.scan_indices(),
        })
    }
}

/// Thread-local production read handle for a keyspace engine snapshot.
pub struct KeyspaceEngineHandle {
    num_slot_groups: u32,
    groups: Vec<Option<Rc<SstDbHandle>>>,
    snapshots: Arc<Vec<Option<SstDbSnapshot>>>,
    progressive_scan: Option<Arc<ProgressiveScan>>,
    scan_group_indices: Vec<usize>,
}

impl KeyspaceEngineHandle {
    /// Number of slot groups in this keyspace.
    pub fn num_slot_groups(&self) -> u32 {
        self.num_slot_groups
    }

    #[inline]
    fn handle_for_slot(&self, slot: u16) -> Option<&SstDbHandle> {
        let group_idx = if self.num_slot_groups == 1 {
            0
        } else {
            slot_to_group(u32::from(slot), self.num_slot_groups)
        };
        self.groups.get(group_idx).and_then(Option::as_deref)
    }

    pub async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        match self.handle_for_slot(slot) {
            Some(handle) => handle.get(key).await,
            None => Ok(None),
        }
    }

    pub async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        match self.handle_for_slot(slot) {
            Some(handle) => handle.multi_get(keys).await,
            None => Ok(vec![None; keys.len()]),
        }
    }

    pub async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        match self.handle_for_slot(slot) {
            Some(handle) => handle.exists(key).await,
            None => Ok(false),
        }
    }

    pub async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> EngineResult<Vec<(Vec<u8>, Bytes)>> {
        let mut merged = Vec::new();
        for handle in self.groups.iter().filter_map(Option::as_ref) {
            merged.extend(handle.scan(start_key, end_key, limit).await?);
        }
        merged.sort_by(|(lhs, _), (rhs, _)| lhs.cmp(rhs));
        if merged.len() > limit {
            merged.truncate(limit);
        }
        Ok(merged)
    }

    /// Positioned scan within this keyspace on this shard.
    ///
    /// The returned cursor is opaque above `brr-storage`; it owns progression
    /// across local slot groups as well as the engine cursor within the active
    /// slot group.
    pub async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        if self.scan_group_indices.is_empty() {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: None,
            });
        }

        let (mut local_slot_group, mut engine_cursor) = cursor.into_parts();
        if local_slot_group as usize >= self.scan_group_indices.len() {
            return Err(EngineError::Engine("invalid cursor".to_string()));
        }

        if limit == 0 {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: Some(cursor),
            });
        }

        let mut keys = Vec::new();
        while (local_slot_group as usize) < self.scan_group_indices.len() && keys.len() < limit {
            let group_idx = self.scan_group_indices[local_slot_group as usize];
            let Some(handle) = self.groups[group_idx].as_ref() else {
                local_slot_group += 1;
                engine_cursor = ContractEngineScanCursor::START;
                continue;
            };
            let remaining = limit - keys.len();
            let result = handle
                .scan_positioned(to_sstdb_cursor(engine_cursor), remaining)
                .await?;
            keys.extend(result.keys);

            match result.next {
                Some(next) => {
                    engine_cursor = from_sstdb_cursor(next);
                    if keys.len() >= limit {
                        return Ok(PositionedKeyspaceScanResult {
                            keys,
                            next: Some(KeyspaceScanCursor::from_parts(
                                local_slot_group,
                                engine_cursor,
                            )),
                        });
                    }
                }
                None => {
                    local_slot_group += 1;
                    engine_cursor = ContractEngineScanCursor::START;
                }
            }
        }

        let next = if (local_slot_group as usize) < self.scan_group_indices.len() {
            Some(KeyspaceScanCursor::from_parts(
                local_slot_group,
                engine_cursor,
            ))
        } else {
            None
        };

        Ok(PositionedKeyspaceScanResult { keys, next })
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub struct KeyspaceEngineCompatHandle {
    num_slot_groups: u32,
    groups: Vec<Option<brr_sstdb::TokioStoreHandle>>,
    progressive_scan: Option<Arc<ProgressiveScan>>,
    scan_group_indices: Vec<usize>,
}

#[cfg(any(test, feature = "test-utils"))]
impl KeyspaceEngineCompatHandle {
    /// Number of slot groups in this keyspace.
    pub fn num_slot_groups(&self) -> u32 {
        self.num_slot_groups
    }

    #[inline]
    fn handle_for_slot(&self, slot: u16) -> Option<&brr_sstdb::TokioStoreHandle> {
        let group_idx = if self.num_slot_groups == 1 {
            0
        } else {
            slot_to_group(u32::from(slot), self.num_slot_groups)
        };
        self.groups.get(group_idx).and_then(Option::as_ref)
    }

    pub async fn get(&self, slot: u16, key: &[u8]) -> EngineResult<Option<Bytes>> {
        match self.handle_for_slot(slot) {
            Some(handle) => Ok(handle.get(key).await.map_err(engine_error_from_sstdb)?),
            None => Ok(None),
        }
    }

    pub async fn multi_get(&self, slot: u16, keys: &[&[u8]]) -> EngineResult<Vec<Option<Bytes>>> {
        match self.handle_for_slot(slot) {
            Some(handle) => Ok(handle
                .multi_get(keys)
                .await
                .map_err(engine_error_from_sstdb)?),
            None => Ok(vec![None; keys.len()]),
        }
    }

    pub async fn exists(&self, slot: u16, key: &[u8]) -> EngineResult<bool> {
        match self.handle_for_slot(slot) {
            Some(handle) => Ok(handle.exists(key).await.map_err(engine_error_from_sstdb)?),
            None => Ok(false),
        }
    }

    pub async fn scan(
        &self,
        start_key: &[u8],
        end_key: &[u8],
        limit: usize,
    ) -> EngineResult<Vec<(Vec<u8>, Bytes)>> {
        let mut merged = Vec::new();
        for handle in self.groups.iter().filter_map(Option::as_ref) {
            merged.extend(
                handle
                    .scan(start_key, end_key, limit)
                    .await
                    .map_err(engine_error_from_sstdb)?,
            );
        }
        merged.sort_by(|(lhs, _), (rhs, _)| lhs.cmp(rhs));
        if merged.len() > limit {
            merged.truncate(limit);
        }
        Ok(merged)
    }

    /// Positioned scan within this keyspace on this shard.
    pub async fn scan_positioned(
        &self,
        cursor: KeyspaceScanCursor,
        limit: usize,
    ) -> EngineResult<PositionedKeyspaceScanResult> {
        if self.scan_group_indices.is_empty() {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: None,
            });
        }

        let (mut local_slot_group, mut engine_cursor) = cursor.into_parts();
        if local_slot_group as usize >= self.scan_group_indices.len() {
            return Err(EngineError::Engine("invalid cursor".to_string()));
        }

        if limit == 0 {
            return Ok(PositionedKeyspaceScanResult {
                keys: Vec::new(),
                next: Some(cursor),
            });
        }

        let mut keys = Vec::new();
        while (local_slot_group as usize) < self.scan_group_indices.len() && keys.len() < limit {
            let group_idx = self.scan_group_indices[local_slot_group as usize];
            let Some(handle) = self.groups[group_idx].as_ref() else {
                local_slot_group += 1;
                engine_cursor = ContractEngineScanCursor::START;
                continue;
            };
            let remaining = limit - keys.len();
            let result = handle
                .scan_positioned(to_sstdb_cursor(engine_cursor), remaining)
                .await
                .map_err(engine_error_from_sstdb)?;
            keys.extend(result.keys);

            match result.next {
                Some(next) => {
                    engine_cursor = from_sstdb_cursor(next);
                    if keys.len() >= limit {
                        return Ok(PositionedKeyspaceScanResult {
                            keys,
                            next: Some(KeyspaceScanCursor::from_parts(
                                local_slot_group,
                                engine_cursor,
                            )),
                        });
                    }
                }
                None => {
                    local_slot_group += 1;
                    engine_cursor = ContractEngineScanCursor::START;
                }
            }
        }

        let next = if (local_slot_group as usize) < self.scan_group_indices.len() {
            Some(KeyspaceScanCursor::from_parts(
                local_slot_group,
                engine_cursor,
            ))
        } else {
            None
        };

        Ok(PositionedKeyspaceScanResult { keys, next })
    }
}

#[cfg(test)]
mod tests;
