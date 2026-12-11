//! Checksum verification for store files.
//!
//! Production code hashes inline during download (see the verify stage in
//! `keyspace_store::downloader`).
//! This module provides:
//! - `verify_digest` — digest-comparison function used after download
//! - `scan_store_dir` — fast directory scan that classifies files and removes
//!   orphans (O(1) per file)
//! - `verify_file_integrity` — per-file size + SHA256 check (O(n), CPU-bound)
//! - `compute_sha256` — streaming SHA256 of a file on disk

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

use thiserror::Error;
use tracing::{debug, warn};

use crate::manifest::Sha256Digest;

/// Errors that can occur during checksum verification.
#[derive(Debug, Error)]
pub enum VerificationError {
    #[error("Failed to read file for verification: {0}")]
    IoError(#[from] io::Error),

    #[error("Checksum mismatch: expected {expected}, got {actual}")]
    ChecksumMismatch {
        expected: Sha256Digest,
        actual: Sha256Digest,
    },
}

/// Verify that a computed digest matches an expected digest.
pub fn verify_digest(
    computed: &Sha256Digest,
    expected: &Sha256Digest,
) -> Result<(), VerificationError> {
    if computed != expected {
        return Err(VerificationError::ChecksumMismatch {
            expected: expected.clone(),
            actual: computed.clone(),
        });
    }
    Ok(())
}

/// Compute the SHA256 digest of a file by streaming it in chunks.
///
/// Uses a 64 KiB buffer to balance syscall overhead against memory usage.
/// At this size, read() overhead is ~4% of raw SHA256 throughput.
pub(crate) fn compute_sha256(path: &Path) -> Result<Sha256Digest, io::Error> {
    use std::io::Read;

    use sha2::{Digest, Sha256};

    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 64 * 1024];

    loop {
        let bytes_read = file.read(&mut buffer)?;
        if bytes_read == 0 {
            break;
        }
        hasher.update(&buffer[..bytes_read]);
    }

    Ok(Sha256Digest::from_hash(hasher.finalize()))
}

// ============================================================================
// Store directory scanning (fast phase — no hashing)
// ============================================================================

/// A file that needs integrity verification (size + SHA256).
pub(crate) struct FileToVerify {
    pub path: PathBuf,
    pub checksum: Sha256Digest,
    pub expected_size: u64,
}

/// Result of scanning a keyspace's store directory.
pub(crate) struct ScanResult {
    /// Files that need integrity verification.
    pub files_to_verify: Vec<FileToVerify>,
    /// Number of orphaned files removed during scan.
    pub orphans_removed: usize,
    /// Bytes freed by orphan removal.
    pub orphan_bytes_removed: u64,
    /// Whether the staging directory was cleaned up.
    pub staging_cleaned: bool,
}

/// Scan a keyspace's store directory and classify files.
///
/// This is the fast phase of verification — no file content is read.
/// Orphaned files (not in the expected set) are deleted immediately.
/// Files in the expected set are returned for integrity verification.
///
/// # Errors
///
/// Returns `Err` if the store directory cannot be read (e.g. permission denied).
pub(crate) fn scan_store_dir(
    store_dir: &Path,
    staging_dir: &Path,
    expected: &HashMap<Sha256Digest, u64>,
) -> Result<ScanResult, io::Error> {
    let mut result = ScanResult {
        files_to_verify: Vec::new(),
        orphans_removed: 0,
        orphan_bytes_removed: 0,
        staging_cleaned: false,
    };

    let entries = match std::fs::read_dir(store_dir) {
        Ok(entries) => entries,
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            debug!(path = %store_dir.display(), "Store directory does not exist, skipping verification");
            cleanup_staging(staging_dir, &mut result);
            return Ok(result);
        }
        Err(e) => return Err(e),
    };

    for entry in entries {
        let entry = match entry {
            Ok(e) => e,
            Err(e) => {
                warn!(error = %e, "Failed to read directory entry during verification");
                continue;
            }
        };

        let path = entry.path();

        if path.extension().and_then(|e| e.to_str()) != Some("sst") {
            continue;
        }

        let stem = match path.file_stem().and_then(|s| s.to_str()) {
            Some(s) => s,
            None => continue,
        };
        let checksum = match Sha256Digest::from_hex(stem) {
            Ok(c) => c,
            Err(_) => {
                warn!(
                    path = %path.display(),
                    "Startup verification: skipping file with unparseable name"
                );
                continue;
            }
        };

        if let Some(&expected_size) = expected.get(&checksum) {
            result.files_to_verify.push(FileToVerify {
                path,
                checksum,
                expected_size,
            });
        } else {
            let size = entry.metadata().map_or(0, |m| m.len());
            debug!(
                path = %path.display(),
                checksum = %checksum,
                "Startup verification: removing orphaned file"
            );
            remove_file_best_effort(&path);
            result.orphans_removed += 1;
            result.orphan_bytes_removed += size;
        }
    }

    cleanup_staging(staging_dir, &mut result);

    Ok(result)
}

// ============================================================================
// Per-file integrity verification (slow phase — hashing)
// ============================================================================

/// Outcome of verifying a single file's integrity.
pub(crate) enum FileVerificationOutcome {
    /// File is valid.
    Valid,
    /// File is corrupt and should be deleted.
    Corrupt {
        path: PathBuf,
        reason: String,
        size: u64,
    },
}

/// Verify a single file's integrity: size check (O(1)) then SHA256 (O(n)).
///
/// This is the CPU-bound work that benefits from parallelism. It is a pure
/// function with no shared state — safe to call from `spawn_blocking`.
pub(crate) fn verify_file_integrity(file: FileToVerify) -> FileVerificationOutcome {
    let FileToVerify {
        path,
        checksum,
        expected_size,
    } = file;

    // O(1) size check first.
    let meta = match std::fs::metadata(&path) {
        Ok(m) => m,
        Err(e) => {
            return FileVerificationOutcome::Corrupt {
                size: 0,
                reason: format!("cannot stat file: {e}"),
                path,
            };
        }
    };
    if meta.len() != expected_size {
        return FileVerificationOutcome::Corrupt {
            size: meta.len(),
            reason: format!(
                "size mismatch: expected {} bytes, got {} bytes",
                expected_size,
                meta.len()
            ),
            path,
        };
    }

    // O(n) SHA256 check.
    let actual = match compute_sha256(&path) {
        Ok(d) => d,
        Err(e) => {
            return FileVerificationOutcome::Corrupt {
                size: meta.len(),
                reason: format!("cannot read file for hashing: {e}"),
                path,
            };
        }
    };
    if actual != checksum {
        return FileVerificationOutcome::Corrupt {
            size: meta.len(),
            reason: format!(
                "checksum mismatch: expected {}, got {}",
                checksum.hex(),
                actual.hex()
            ),
            path,
        };
    }

    FileVerificationOutcome::Valid
}

// ============================================================================
// Convenience wrapper (used by tests)
// ============================================================================

/// Result of verifying a keyspace's store directory.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct StoreVerificationResult {
    pub files_checked: usize,
    pub files_valid: usize,
    pub orphans_removed: usize,
    pub corrupt_removed: usize,
    pub bytes_removed: u64,
    pub staging_cleaned: bool,
}

/// Verify a keyspace's store directory synchronously (scan + hash in one pass).
///
/// Convenience wrapper around `scan_store_dir` + `verify_file_integrity` for
/// use in tests. Production startup uses the split API to parallelize the
/// hashing phase via `spawn_blocking`.
#[cfg(test)]
pub(crate) fn verify_store_dir(
    store_dir: &Path,
    staging_dir: &Path,
    expected: &HashMap<Sha256Digest, u64>,
) -> Result<StoreVerificationResult, io::Error> {
    let scan = scan_store_dir(store_dir, staging_dir, expected)?;

    let mut result = StoreVerificationResult {
        files_checked: scan.files_to_verify.len() + scan.orphans_removed,
        orphans_removed: scan.orphans_removed,
        bytes_removed: scan.orphan_bytes_removed,
        staging_cleaned: scan.staging_cleaned,
        ..Default::default()
    };

    for file in scan.files_to_verify {
        match verify_file_integrity(file) {
            FileVerificationOutcome::Valid => {
                result.files_valid += 1;
            }
            FileVerificationOutcome::Corrupt { path, reason, size } => {
                tracing::error!(
                    path = %path.display(),
                    reason,
                    "Startup verification: removing file"
                );
                remove_file_best_effort(&path);
                result.corrupt_removed += 1;
                result.bytes_removed += size;
            }
        }
    }

    Ok(result)
}

// ============================================================================
// Helpers
// ============================================================================

fn cleanup_staging(staging_dir: &Path, result: &mut ScanResult) {
    if staging_dir.exists() {
        match std::fs::remove_dir_all(staging_dir) {
            Ok(()) => {
                debug!(
                    path = %staging_dir.display(),
                    "Startup verification: cleaned up staging directory"
                );
                result.staging_cleaned = true;
            }
            Err(e) => {
                warn!(
                    path = %staging_dir.display(),
                    error = %e,
                    "Startup verification: failed to clean up staging directory"
                );
            }
        }
    }
}

fn remove_file_best_effort(path: &Path) {
    if let Err(e) = std::fs::remove_file(path) {
        warn!(
            path = %path.display(),
            error = %e,
            "Startup verification: failed to remove file"
        );
    }
}

/// Verify a file's SHA256 checksum by reading it from disk.
///
/// Only used in tests — production code hashes inline during download
/// and uses size checks for store dedup. Kept for test assertions.
#[cfg(test)]
fn verify_checksum(
    path: &std::path::Path,
    expected: &Sha256Digest,
) -> Result<(), VerificationError> {
    let actual = compute_sha256(path)?;
    verify_digest(&actual, expected)
}

#[cfg(test)]
mod tests;
