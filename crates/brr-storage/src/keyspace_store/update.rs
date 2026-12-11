//! Update error types for KeyspaceStore.
//!
//! This module defines the error types used by `KeyspaceStore::update()`
//! to perform snapshot cutover operations.

use brr_metrics::storage::UpdateFailureReason;
use thiserror::Error;

use super::slot_validation::SlotValidationReport;
use super::{DownloadError, VerificationError};

/// Errors that can occur during a keyspace update.
#[derive(Debug, Error)]
pub enum UpdateError {
    #[error("Download error: {0}")]
    Download(#[from] DownloadError),

    #[error("Verification failed: {0}")]
    Verification(#[from] VerificationError),

    #[error("Storage error: {0}")]
    Storage(#[from] crate::error::Error),

    #[error("{0}")]
    SlotRouting(SlotValidationReport),

    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
}

impl UpdateError {
    /// Recoverable-failure class for the `reason` label on
    /// `keyspace.update.result`. The label values are pinned by
    /// `docs/specs/slot-routing-validation.md#metrics` and
    /// `docs/specs/keyspace-store.md#failure-classification`; the vocabulary
    /// itself lives with the metric ([`UpdateFailureReason`]), this is the
    /// domain classification onto it.
    ///
    /// `DiskSpace` is reserved for a future manifest-level rejection;
    /// no current code path returns it, but the label space includes
    /// it so the histogram of reasons doesn't change shape when that
    /// rejection lands.
    pub(crate) fn failure_reason(&self) -> UpdateFailureReason {
        match self {
            Self::SlotRouting(_) => UpdateFailureReason::SlotRouting,
            Self::Verification(VerificationError::ChecksumMismatch { .. }) => {
                UpdateFailureReason::ChecksumMismatch
            }
            Self::Download(DownloadError::Verification(VerificationError::ChecksumMismatch {
                ..
            })) => UpdateFailureReason::ChecksumMismatch,
            // Any other download or non-mismatch Verification error is
            // a file-acquisition problem (network, S3, local I/O while
            // hashing) — these collapse to download_error per the spec.
            Self::Download(_) | Self::Verification(_) => UpdateFailureReason::DownloadError,
            // EngineError::Engine (Storage) and EngineError::Io both come
            // from the snapshot-open path inside `update_inner`, after
            // download/verify have already succeeded. Both map to
            // sst_open per the spec's "SST open failures" class.
            Self::Storage(_) | Self::Io(_) => UpdateFailureReason::SstOpen,
        }
    }
}

/// Default threshold for marking a keyspace as degraded after consecutive failures.
pub const DEFAULT_DEGRADED_THRESHOLD: u32 = 3;

#[cfg(test)]
mod tests;
