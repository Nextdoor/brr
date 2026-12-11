//! Error type for the download pipeline.

use std::io;

use thiserror::Error;

use super::super::verification::VerificationError;

/// Errors that can occur while downloading, verifying, or inserting a file.
#[derive(Debug, Error)]
pub enum DownloadError {
    #[error("IO error: {0}")]
    Io(#[from] io::Error),

    #[error("Failed to copy local file from {path}: {source}")]
    FileError { path: String, source: io::Error },

    #[error("Failed to download from object store {url}: {error}")]
    ObjectStoreError { url: String, error: String },

    #[error("Range delivery mismatch from {url}: expected {expected} bytes, got {actual}")]
    IncompleteRange {
        url: String,
        expected: u64,
        actual: u64,
    },

    #[error("Unsupported URL scheme: {0}")]
    UnsupportedScheme(String),

    #[error("Invalid URL: {0}")]
    InvalidUrl(String),

    #[error("Verification failed: {0}")]
    Verification(#[from] VerificationError),
}

impl DownloadError {
    /// Whether this error is transient and the download should be retried.
    ///
    /// IO errors, file copy errors, object store errors, incomplete-range
    /// deliveries, and verification failures are retryable. A checksum
    /// mismatch may indicate transport corruption (bit flip, truncated
    /// transfer); re-downloading fetches fresh bytes so the retry is
    /// meaningful. An incomplete range means the transport handed back the
    /// wrong number of bytes for the requested range; refetching the range
    /// gets a fresh response. Bad URLs are permanent.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Io(_)
            | Self::FileError { .. }
            | Self::ObjectStoreError { .. }
            | Self::IncompleteRange { .. }
            | Self::Verification(_) => true,
            Self::UnsupportedScheme(_) | Self::InvalidUrl(_) => false,
        }
    }
}
