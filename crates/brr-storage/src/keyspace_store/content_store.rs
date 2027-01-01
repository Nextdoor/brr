//! Content-addressable store for SST files.
//!
//! The `ContentStore` manages a directory of SST files indexed by their
//! SHA256 checksum. This enables:
//! - Deduplication across versions (same file stored once)
//! - O(1) ingestion via hard-links (no file copying)
//! - Crash safety (store as source of truth)
//!
//! It is purely an on-disk index: it does not know how files arrive. The
//! [`Downloader`](super::downloader::Downloader) fetches and verifies bytes
//! into the staging directory and then asks the store to
//! [`insert`](ContentStore::insert) them under their content-addressable
//! name. The store owns both the final store directory and the staging
//! directory the downloader writes into, so the full on-disk lifecycle —
//! prepare, insert, garbage-collect, clear — lives in one place.
//!
//! The pipeline shape that fills this store is specified in
//! `docs/specs/content-store.md`.

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};

use crate::manifest::{FileInfo, Sha256Digest};
use crate::util::list_dir;

/// What a garbage-collection pass removed.
///
/// `removed_resident_bytes` is the interesting one: the page-cache footprint of
/// the files that were deleted, measured immediately before each unlink. Because
/// releasing the last reference to an inode frees its cached pages, it is the
/// size of the page-cache hole the GC opened, which is the safe upper bound on
/// how much of the incoming version can be warmed without growing total
/// occupancy. It is 0 when residency cannot be measured (no `cachestat(2)`, or a
/// filesystem that does not report it), which callers must read as "do not warm".
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcOutcome {
    /// Number of orphaned files deleted.
    pub removed_files: usize,
    /// On-disk bytes deleted.
    pub removed_bytes: u64,
    /// Page-cache bytes released, measured just before deletion. Always
    /// `<= removed_bytes`.
    pub removed_resident_bytes: u64,
    /// Per-file breakdown of `removed_resident_bytes`, keyed by content hash.
    ///
    /// The total says *how much* cache was freed; this says *which parts of the
    /// key space* it was freed from. Joined against the outgoing version's
    /// slot-group layout, it tells the warm pass which slot groups were actually
    /// being served warm, so a budget smaller than the incoming version is spent
    /// on the ranges that were hot rather than on whichever files happen to come
    /// first in manifest order. Only files with non-zero residency are recorded.
    pub resident_by_checksum: std::collections::HashMap<Sha256Digest, u64>,
}

impl GcOutcome {
    /// Whether anything was removed at all.
    pub fn is_empty(&self) -> bool {
        self.removed_files == 0
    }
}

/// Content-addressable store for SST files.
///
/// Files are stored by their SHA256 checksum, enabling deduplication across
/// versions and O(1) ingestion via hard-links. Synchronous and
/// dependency-light: its sole invariant is that bytes become visible under
/// their content-addressable name only via a verified [`insert`](Self::insert).
pub struct ContentStore {
    store_dir: PathBuf,
    staging_dir: PathBuf,
    /// Replaces the page-cache probe, given the file's path and size, so GC
    /// tests do not depend on the host's filesystem reporting residency.
    #[cfg(test)]
    pub(crate) residency_override: std::sync::OnceLock<fn(&Path, u64) -> u64>,
}

impl ContentStore {
    /// Create a new content store with store and staging directories.
    pub fn new(store_dir: PathBuf, staging_dir: PathBuf) -> Self {
        Self {
            store_dir,
            staging_dir,
            #[cfg(test)]
            residency_override: std::sync::OnceLock::new(),
        }
    }

    /// Get the staging directory path.
    pub fn staging_dir(&self) -> &Path {
        &self.staging_dir
    }

    /// Create the staging directory if it does not already exist.
    ///
    /// Called by the downloader before it writes any staging files.
    pub(crate) fn prepare_staging(&self) -> io::Result<()> {
        std::fs::create_dir_all(&self.staging_dir)
    }

    /// Remove the staging directory and everything in it (best-effort).
    ///
    /// Run after an update completes (success or failure) to clear partial
    /// downloads; the next reconcile cycle recreates it via
    /// [`prepare_staging`](Self::prepare_staging).
    pub(crate) fn clear_staging(&self) {
        if self.staging_dir.exists() {
            if let Err(e) = std::fs::remove_dir_all(&self.staging_dir) {
                tracing::warn!(
                    path = %self.staging_dir.display(),
                    error = %e,
                    "Failed to cleanup staging directory"
                );
            }
        }
    }

    /// Get the store path for a file.
    pub fn file_path(&self, file: &FileInfo) -> PathBuf {
        self.store_dir.join(file.store_filename())
    }

    /// Check if a valid file exists in the store (exists and size matches).
    pub fn contains(&self, file: &FileInfo) -> bool {
        match std::fs::metadata(self.file_path(file)) {
            Ok(meta) => meta.len() == file.size_bytes,
            Err(_) => false,
        }
    }

    /// Insert a verified file into the store from `source` (a staging file).
    /// Returns true if inserted, false if an identical copy already existed.
    ///
    /// Uses hard_link() instead of rename() so that EEXIST is reliably
    /// returned on all platforms (rename silently overwrites on Linux).
    /// The source file is always removed on success.
    pub fn insert(&self, source: &Path, file: &FileInfo) -> Result<bool, io::Error> {
        let dest = self.file_path(file);

        // Fast path: store already has a valid copy.
        // Size check catches truncation without reading the file.
        if let Ok(meta) = std::fs::metadata(&dest) {
            if meta.len() == file.size_bytes {
                std::fs::remove_file(source)?;
                return Ok(false);
            }
            tracing::warn!(
                store_file = %dest.display(),
                expected_size = file.size_bytes,
                actual_size = meta.len(),
                "Store file size mismatch, replacing with verified source"
            );
            std::fs::remove_file(&dest)?;
        }

        std::fs::create_dir_all(&self.store_dir)?;

        // hard_link returns EEXIST if dest appeared since our check above,
        // unlike rename which silently overwrites on Linux.
        match std::fs::hard_link(source, &dest) {
            Ok(_) => {
                std::fs::remove_file(source)?;
                Ok(true)
            }
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                // Raced with another process. Check the winner's file.
                match std::fs::metadata(&dest) {
                    Ok(meta) if meta.len() == file.size_bytes => {
                        std::fs::remove_file(source)?;
                        Ok(false)
                    }
                    _ => {
                        // Winner's file is bad — remove and retry link.
                        std::fs::remove_file(&dest).ok();
                        std::fs::hard_link(source, &dest)?;
                        std::fs::remove_file(source)?;
                        Ok(true)
                    }
                }
            }
            Err(e) => Err(e),
        }
    }

    /// Remove store files not referenced by the live set.
    ///
    /// Scans the store directory for `.sst` files and deletes any whose checksum
    /// is not in `live_checksums`. Files with unexpected names are skipped.
    ///
    /// Returns a [`GcOutcome`] when the scan completes without any filesystem
    /// errors. If the store directory cannot be listed completely or any orphaned
    /// file fails to delete, returns the first error so the coordinator can retry.
    ///
    /// Each orphan's page-cache residency is measured immediately before it is
    /// unlinked, and summed into [`GcOutcome::removed_resident_bytes`]. That
    /// number is the size of the page-cache hole this GC opens: unlinking the
    /// last reference to an inode releases its cached pages, so it is the amount
    /// of cache that becomes free. Callers use it to size a page-cache warm pass
    /// for the incoming version without growing total occupancy. Files shared
    /// with the live set are not deleted and therefore not counted — correctly,
    /// since their pages stay warm and are not part of the hole.
    ///
    /// # Safety (Linux FD semantics)
    ///
    /// `unlink` removes the directory entry but the kernel keeps the inode alive
    /// until all open file descriptors close. Existing per-thread engine
    /// handles and test compatibility handles retain open FDs to orphaned
    /// files, so in-flight
    /// reads complete normally.
    pub fn gc_orphaned_files(
        &self,
        live_checksums: &HashSet<Sha256Digest>,
    ) -> io::Result<GcOutcome> {
        let entries = match list_dir(&self.store_dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(GcOutcome::default()),
            Err(e) => {
                tracing::warn!(
                    path = %self.store_dir.display(),
                    error = %e,
                    "Failed to read store directory for GC"
                );
                return Err(e);
            }
        };

        let mut outcome = GcOutcome::default();
        let mut first_err: Option<io::Error> = None;

        for entry in entries {
            let path = entry.path();

            // Only consider .sst files.
            if path.extension().and_then(|e| e.to_str()) != Some("sst") {
                continue;
            }

            // Parse the checksum from the filename (strip .sst suffix).
            let stem = match path.file_stem().and_then(|s| s.to_str()) {
                Some(s) => s,
                None => continue,
            };
            let checksum = match Sha256Digest::from_hex(stem) {
                Ok(c) => c,
                Err(_) => {
                    tracing::warn!(
                        path = %path.display(),
                        "Store GC: skipping file with unparseable name"
                    );
                    continue;
                }
            };

            if live_checksums.contains(&checksum) {
                continue;
            }

            // Orphaned file — measure size and cache residency, then delete.
            // Residency must be probed before the unlink, while the path is
            // still openable.
            let size = entry.metadata().map_or(0, |m| m.len());
            let resident = self.measure_resident_bytes(&path, size);
            match std::fs::remove_file(&path) {
                Ok(()) => {
                    outcome.removed_files += 1;
                    outcome.removed_bytes += size;
                    outcome.removed_resident_bytes += resident;
                    if resident > 0 {
                        outcome.resident_by_checksum.insert(checksum, resident);
                    }
                    tracing::debug!(
                        path = %path.display(),
                        size,
                        resident,
                        "Store GC: removed orphaned file"
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %e,
                        "Store GC: failed to remove orphaned file"
                    );
                    first_err.get_or_insert(e);
                }
            }
        }

        match first_err {
            Some(e) => Err(e),
            None => Ok(outcome),
        }
    }

    fn measure_resident_bytes(&self, path: &Path, size: u64) -> u64 {
        #[cfg(test)]
        if let Some(measure) = self.residency_override.get() {
            return measure(path, size);
        }
        measure_resident_bytes(path, size)
    }
}

/// Page-cache residency of `path`, or 0 when it cannot be measured.
///
/// Best-effort: an unopenable file, a kernel without `cachestat(2)`, or a
/// filesystem that does not report residency all yield 0. Zero means "no
/// measurement" as much as "nothing cached", and callers must treat it as "do
/// not warm" rather than inventing a fallback — an unmeasurable hole is not a
/// hole we can safely refill.
fn measure_resident_bytes(path: &std::path::Path, size: u64) -> u64 {
    if size == 0 {
        return 0;
    }
    std::fs::File::open(path)
        .ok()
        .and_then(|f| brr_sstfile::pagecache::resident_bytes(&f, size))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests;
