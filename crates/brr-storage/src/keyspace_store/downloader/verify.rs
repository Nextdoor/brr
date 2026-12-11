//! Verify stage: SHA-256 the staging file and compare to the manifest digest.

use std::path::Path;

use brr_metrics::download::DownloadMetrics;

use super::super::verification::verify_digest;
use super::directio;
use super::error::DownloadError;
use super::DownloadMode;
use crate::manifest::{FileInfo, Sha256Digest};

/// SHA-256 the staging file and compare it to the manifest digest.
///
/// Hashes the file sequentially; `mode` selects the read strategy inside
/// [`directio::compute_staging_digest`]. A mismatch deletes the staging file and
/// surfaces a transient error so the per-file retry path will refetch.
pub(super) async fn verify_staging(
    staging_path: &Path,
    file: &FileInfo,
    metrics: &DownloadMetrics,
    mode: DownloadMode,
) -> Result<Sha256Digest, DownloadError> {
    let computed = directio::compute_staging_digest(
        staging_path,
        &metrics.verify_bytes,
        mode.wants_direct_io(),
    )
    .await?;

    if let Err(err) = verify_digest(&computed, &file.checksum) {
        metrics.verify_mismatch.increment(1);
        // The bytes on disk are corrupt — delete so a retry re-fetches
        // fresh. Best-effort: if the delete fails the next reconcile
        // cycle's startup scan will clear the staging directory.
        if let Err(e) = std::fs::remove_file(staging_path) {
            tracing::warn!(
                path = %staging_path.display(),
                error = %e,
                "phase=verify.cleanup failed to remove mismatched staging file"
            );
        }
        return Err(DownloadError::Verification(err));
    }

    Ok(computed)
}
