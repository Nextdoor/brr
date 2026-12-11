//! Unified error types for the keyspace store coordinator.
//!
//! This module provides a consolidated error hierarchy for all coordinator operations.

use crate::keyspace_store::UpdateError;
use crate::manifest::ManifestError;
use serde::{Deserialize, Serialize};
use std::fmt;
use thiserror::Error;

/// Unified error type for coordinator operations.
///
/// This consolidates errors from polling, reconciliation, and execution.
#[derive(Debug, Error)]
pub enum CoordinatorError {
    #[error("Invalid storage configuration: {0}")]
    InvalidConfiguration(String),
    /// Failed to discover manifests.
    #[error("Discovery error: {0}")]
    Discovery(String),

    /// Failed to fetch manifest content.
    #[error("Fetch error for '{keyspace}': {message}")]
    Fetch { keyspace: String, message: String },

    /// Failed to parse manifest.
    #[error("Parse error for '{keyspace}': {message}")]
    Parse { keyspace: String, message: String },

    /// Reconciliation rejected the manifest.
    #[error("Reconciliation error for '{keyspace}': {reason}")]
    Reconciliation { keyspace: String, reason: String },

    /// Execution failed.
    #[error("Execution error for '{keyspace}': {message}")]
    Execution { keyspace: String, message: String },

    /// Manifest rejected for safety reasons.
    #[error("Manifest rejected: {0}")]
    ManifestRejected(ManifestRejection),

    /// Manifest parsing error.
    #[error("Manifest error: {0}")]
    Manifest(#[from] ManifestError),

    /// IO error.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    /// Update error.
    #[error("Update error: {0}")]
    Update(#[from] UpdateError),

    /// Keyspace not found for removal.
    #[error("Keyspace not found for removal: {0}")]
    KeyspaceNotFound(String),

    /// No more stable keyspace identifiers are available in this process.
    #[error(
        "keyspace identifier space exhausted: this process supports at most {max_identifiers} keyspaces over its lifetime"
    )]
    KeyspaceIdentifierExhausted { max_identifiers: u16 },

    /// Other error.
    #[error("{0}")]
    Other(String),
}

/// Reasons why a manifest set, or one keyspace's manifest in it, is not accepted.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ManifestRejection {
    /// Manifest JSON is malformed or missing required fields.
    InvalidFormat(String),

    /// Manifest checksum doesn't match declared value.
    ChecksumMismatch { expected: String, actual: String },

    /// File paths are malformed or use disallowed schemes.
    InvalidFileReference { path: String, reason: String },

    /// Manifest contains zero keyspaces (likely corruption).
    EmptyManifest,

    /// Proposed manifest slot-group count does not match server topology expectation.
    SlotGroupCountMismatch {
        keyspace: String,
        expected_slot_groups: usize,
        actual_slot_groups: usize,
    },

    /// Two manifests in the set declare the same keyspace name.
    DuplicateKeyspaceName { keyspace: String },
}

impl fmt::Display for ManifestRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFormat(msg) => write!(f, "invalid format: {}", msg),
            Self::ChecksumMismatch { expected, actual } => {
                write!(
                    f,
                    "checksum mismatch: expected {}, got {}",
                    expected, actual
                )
            }
            Self::InvalidFileReference { path, reason } => {
                write!(f, "invalid file reference '{}': {}", path, reason)
            }
            Self::EmptyManifest => write!(f, "manifest contains zero keyspaces"),
            Self::SlotGroupCountMismatch {
                keyspace,
                expected_slot_groups,
                actual_slot_groups,
            } => {
                write!(
                    f,
                    "keyspace '{}' slot-group count mismatch: the proposed manifest has {} slot group(s), but our server configuration is configured with {} slot group(s)",
                    keyspace, actual_slot_groups, expected_slot_groups
                )
            }
            Self::DuplicateKeyspaceName { keyspace } => {
                write!(
                    f,
                    "manifest set contains multiple entries for keyspace '{}'; each keyspace must be declared exactly once",
                    keyspace
                )
            }
        }
    }
}

/// Error type for data-path operations (get, multi_get, exists).
///
/// Returned by [`Coordinator`](super::Coordinator) convenience
/// methods that combine store lookup with a storage operation.
#[derive(Debug, Error)]
pub enum DataError {
    /// The requested keyspace does not exist.
    #[error("unknown keyspace '{0}'")]
    UnknownKeyspace(String),

    /// The underlying storage operation failed.
    #[error("{0}")]
    Storage(#[from] crate::error::Error),
}

/// Reasons why a per-keyspace manifest can be rejected.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum RejectionReason {
    /// Invalid checksum format.
    InvalidChecksum(String),
    /// Invalid file path or scheme.
    InvalidPath(String),
    /// Keyspace was queried recently (removal blocked).
    QueryProtection {
        keyspace: String,
        last_query_secs_ago: u64,
    },
    /// Generic validation error.
    ValidationError(String),
}

impl fmt::Display for RejectionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidChecksum(msg) => write!(f, "invalid checksum: {}", msg),
            Self::InvalidPath(msg) => write!(f, "invalid path: {}", msg),
            Self::QueryProtection {
                keyspace,
                last_query_secs_ago,
            } => {
                write!(
                    f,
                    "keyspace '{}' was queried {}s ago (protected from removal)",
                    keyspace, last_query_secs_ago
                )
            }
            Self::ValidationError(msg) => write!(f, "validation error: {}", msg),
        }
    }
}

#[cfg(test)]
mod tests;
