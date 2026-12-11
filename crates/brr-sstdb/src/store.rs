//! Shared read-only SST store (Send + Sync).

use std::path::PathBuf;
use std::sync::Arc;

use brr_sstfile::{
    BlockReader, EntrySizeLimits, Footer, PreparedDict, SstBloomFilter, SstReader, TokioBlockReader,
};

use crate::index::SharedIndex;
use crate::sst_cache::{Reservation, SstCache};

/// Breakdown of memory consumed by a `ReadOnlySstStore`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryUsage {
    /// Heap memory for the flat index.
    pub index_bytes: u64,
    /// Heap memory for all bloom filters.
    pub bloom_filter_bytes: u64,
    /// Heap memory for all compression dictionaries.
    pub compression_dict_bytes: u64,
}

impl MemoryUsage {
    /// Total fixed overhead.
    pub fn total(&self) -> u64 {
        self.index_bytes + self.bloom_filter_bytes + self.compression_dict_bytes
    }
}

/// Per-file metadata extracted during initial open.
///
/// Stored in `ReadOnlySstStore` so that `StoreHandle` can re-open
/// uring file descriptors with matching file IDs.
pub(crate) struct SstFileMeta {
    pub(crate) path: PathBuf,
    pub(crate) file_id: u64,
    pub(crate) footer: Footer,
    pub(crate) prepared_dict: Option<PreparedDict>,
    pub(crate) bloom_filter: Option<SstBloomFilter>,
    pub(crate) min_user_key: Vec<u8>,
    pub(crate) max_user_key: Vec<u8>,
}

/// One key sampled from an SST during open-time validation.
///
/// Borrows the user key from the producing `ReadOnlySstStore`'s per-file
/// metadata — the store must outlive any `SampledKey` it hands out. The
/// borrow keeps the per-key bytes off the allocator on the hot path; the
/// surrounding `Vec<SampledKey>` produced by validator expansion and the
/// `Vec<Option<Vec<...>>>` collected per group are still freshly
/// allocated per validation pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SampledKey<'a> {
    pub file_id: u64,
    pub key: &'a [u8],
}

/// Per-SST key boundaries captured at open time, borrowed from the
/// producing store's per-file metadata.
///
/// `file_bounds()` returns one of these per SST. The accessor is
/// **semantically neutral**: it does not dedupe single-key files
/// (`min == max`), does not reject empty keys, and does not impose any
/// sampling or validation framing. Those decisions are caller concerns.
/// The store must outlive any `FileBounds` it hands out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileBounds<'a> {
    pub file_id: u64,
    pub min_user_key: &'a [u8],
    pub max_user_key: &'a [u8],
}

/// Read-only SST store over one complete snapshot of SST files.
///
/// `Send + Sync` — immutable metadata and a shared reclamation endpoint.
/// Lives in a single `Arc`, shared across all uring threads.
/// Per-thread I/O state lives in [`StoreHandle`].
///
/// [`StoreHandle`]: crate::handle::StoreHandle
pub struct ReadOnlySstStore {
    pub(crate) index: SharedIndex,
    pub(crate) metas: Vec<SstFileMeta>,
    pub(crate) direct_io: bool,
    pub(crate) verify_checksums: bool,
    pub(crate) enable_mmap: bool,
    /// Started while metadata is opened on the control plane, never on GET.
    pub(crate) mmap_reclaimer: Option<brr_sstfile::MmapReclaimer>,
    /// When false, filter blocks are never loaded at open and any loaded
    /// bloom filter is ignored on the read path: absent keys whose block is
    /// neither cached nor resident pay a data-block read.
    pub(crate) use_bloom_filters: bool,
    /// When true, point lookups probe the bloom filter before the in-memory
    /// sources (block cache, resident mmap) instead of only before the disk
    /// read. A bloom negative then skips the block-cache lookup and the
    /// residency-probe syscall entirely, at the cost of one probe on every
    /// hit. Defaults to false (probe only before the disk read); set via
    /// [`Self::set_bloom_filters_first`]. No effect when `use_bloom_filters`
    /// is false.
    pub(crate) bloom_filters_first: bool,
    pub(crate) sst_cache: Option<SstCache>,
    /// Per-entry caps enforced on every data-block read. Oversize keys or
    /// values trigger `Error::KeyTooLarge` / `Error::ValueTooLarge`, treated
    /// as corruption by the caller.
    pub(crate) size_limits: EntrySizeLimits,
    /// Held to release overhead when this store is dropped.
    _reservation: Option<Reservation>,
}

impl ReadOnlySstStore {
    /// Open a complete snapshot of SST files.
    ///
    /// Opens all SSTs on the current async runtime, builds the shared
    /// index, extracts per-file metadata, then drops the temporary readers.
    /// The returned store is `Send + Sync` and can be wrapped in `Arc`.
    ///
    /// - `paths`: snapshot SST files
    /// - `direct_io`: if true, use O_DIRECT for all reads (bypasses page cache)
    /// - `verify_checksums`: if false, skip block checksum verification on
    ///   data-block reads (metadata is always verified at open time)
    /// - `use_bloom_filters`: if false, skip filter block loading at open
    ///   (zero bloom memory overhead) and never probe blooms at read time
    pub async fn open(
        paths: &[PathBuf],
        direct_io: bool,
        verify_checksums: bool,
        enable_mmap: bool,
        use_bloom_filters: bool,
        sst_cache: Option<SstCache>,
        size_limits: EntrySizeLimits,
    ) -> brr_sstfile::Result<Self> {
        let mmap_reclaimer = if enable_mmap && !direct_io {
            Some(brr_sstfile::MmapReclaimer::shared()?)
        } else {
            None
        };
        let (index, metas) = open_files(paths, use_bloom_filters).await?;

        // Reserve fixed overhead from the memory budget if a cache is present.
        let reservation = if let Some(ref cache) = sst_cache {
            let overhead = compute_overhead(&index, &metas);
            Some(cache.try_reserve(overhead).map_err(|e| {
                brr_sstfile::Error::Format(format!("block cache budget exceeded: {e}"))
            })?)
        } else {
            None
        };

        Ok(Self {
            index,
            metas,
            direct_io,
            verify_checksums,
            enable_mmap,
            mmap_reclaimer,
            use_bloom_filters,
            bloom_filters_first: false,
            sst_cache,
            size_limits,
            _reservation: reservation,
        })
    }

    /// Probe bloom filters before the in-memory block sources instead of only
    /// before the disk read. Called by the owning layer after `open`, before
    /// the store is shared.
    pub fn set_bloom_filters_first(&mut self, bloom_filters_first: bool) {
        self.bloom_filters_first = bloom_filters_first;
    }

    /// Open SST files and return a ready-to-use `StoreHandle`.
    ///
    /// Convenience method: `open()` + `StoreHandle::open(Arc::new(self))`.
    /// Used by tests and single-thread scenarios.
    pub async fn open_with_handle(
        paths: &[PathBuf],
        direct_io: bool,
        verify_checksums: bool,
    ) -> brr_sstfile::Result<crate::handle::StoreHandle> {
        let store = Self::open(
            paths,
            direct_io,
            verify_checksums,
            false,
            true,
            None,
            EntrySizeLimits::default(),
        )
        .await?;
        crate::handle::StoreHandle::open(Arc::new(store)).await
    }

    /// Number of data blocks in the index.
    pub fn num_blocks(&self) -> u32 {
        self.index.num_blocks()
    }

    /// Returns the per-SST key bounds borrowed from per-file metadata.
    /// One entry per SST — both `min_user_key` and `max_user_key` are
    /// surfaced together.
    ///
    /// **Semantically neutral.** This accessor does not dedupe single-key
    /// files (where `min == max`), does not reject empty keys, and does
    /// not impose any sampling, validation, or correctness framing on the
    /// data it returns. Callers that need such semantics (e.g. open-time
    /// slot-routing validation) apply them on top of this raw view.
    pub fn file_bounds(&self) -> Vec<FileBounds<'_>> {
        self.metas
            .iter()
            .map(|meta| FileBounds {
                file_id: meta.file_id,
                min_user_key: &meta.min_user_key,
                max_user_key: &meta.max_user_key,
            })
            .collect()
    }

    /// Returns a breakdown of memory consumed by this store.
    pub fn memory_usage(&self) -> MemoryUsage {
        MemoryUsage {
            index_bytes: self.index.heap_size() as u64,
            bloom_filter_bytes: bloom_bytes(&self.metas) as u64,
            compression_dict_bytes: dict_bytes(&self.metas) as u64,
        }
    }
}

fn bloom_bytes(metas: &[SstFileMeta]) -> usize {
    metas
        .iter()
        .filter_map(|m| m.bloom_filter.as_ref())
        .map(SstBloomFilter::heap_size)
        .sum()
}

fn dict_bytes(metas: &[SstFileMeta]) -> usize {
    metas
        .iter()
        .filter_map(|m| m.prepared_dict.as_ref())
        .map(PreparedDict::raw_len)
        .sum()
}

/// Compute total fixed overhead for the memory budget reservation.
fn compute_overhead(index: &SharedIndex, metas: &[SstFileMeta]) -> u64 {
    index.heap_size() as u64 + (bloom_bytes(metas) + dict_bytes(metas)) as u64
}

/// Open SST files, build the index, extract metas, drop readers.
///
/// Any SST file reporting deletions in its properties block causes an error:
/// snapshots are complete, so a tombstone is a semantic bug (there is nothing
/// beneath the snapshot to delete).
async fn open_files(
    paths: &[PathBuf],
    load_bloom_filters: bool,
) -> brr_sstfile::Result<(SharedIndex, Vec<SstFileMeta>)> {
    let mut readers = Vec::with_capacity(paths.len());
    for path in paths {
        let block_reader = TokioBlockReader::open(path)
            .await
            .map_err(brr_sstfile::Error::Io)?;
        let sst_reader = SstReader::open_with_filters(block_reader, load_bloom_filters).await?;
        if sst_reader.has_tombstones() {
            return Err(brr_sstfile::Error::Format(format!(
                "snapshot SST file contains tombstones: {}",
                path.display()
            )));
        }
        #[allow(clippy::arc_with_non_send_sync)]
        readers.push(Arc::new(sst_reader));
    }

    // Build file_id → path map before SharedIndex::build sorts readers.
    let id_to_path: std::collections::HashMap<u64, PathBuf> = readers
        .iter()
        .enumerate()
        .map(|(i, r)| (r.reader().file_id(), paths[i].clone()))
        .collect();

    let index = SharedIndex::build(&mut readers)?;

    // Extract metas in post-sort order (matching index entry reader_idx).
    // Use take_* to move bloom/dict out of readers instead of cloning,
    // avoiding a transient ~2x memory peak for these allocations.
    let metas: Vec<SstFileMeta> = readers
        .iter_mut()
        .map(|r| {
            let reader = Arc::get_mut(r).ok_or_else(|| {
                brr_sstfile::Error::Format("reader Arc has multiple owners during build".into())
            })?;
            let file_id = reader.reader().file_id();
            let (min_user_key, max_user_key) = {
                let (min, max) = reader.key_range();
                (min.to_vec(), max.to_vec())
            };
            Ok(SstFileMeta {
                path: id_to_path[&file_id].clone(),
                file_id,
                footer: reader.footer().clone(),
                prepared_dict: reader.take_prepared_dict(),
                bloom_filter: reader.take_bloom_filter(),
                min_user_key,
                max_user_key,
            })
        })
        .collect::<brr_sstfile::Result<Vec<_>>>()?;

    // Drop temporary metadata readers before the serving handles reopen files
    // on their owning uring threads.
    drop(readers);

    Ok((index, metas))
}

#[cfg(test)]
mod tests;
