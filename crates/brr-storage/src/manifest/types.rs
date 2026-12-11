//! Core manifest types for file information.
//!
//! This module contains the fundamental types used across both the top-level
//! manifest format and per-keyspace manifest format.

use std::fmt;

use thiserror::Error;
use url::Url;

/// Errors that can occur during manifest operations.
#[derive(Debug, Error)]
pub enum ManifestError {
    #[error("Failed to parse manifest JSON: {0}")]
    ParseError(#[from] serde_json::Error),

    #[error("Invalid checksum format: {0}")]
    InvalidChecksum(String),

    #[error("Missing required field: {0}")]
    MissingField(String),

    #[error("Keyspace not found: {0}")]
    KeyspaceNotFound(String),

    #[error("Validation error: {0}")]
    ValidationError(String),

    #[error("Invalid URL: {0}")]
    InvalidUrl(String),
}

/// A validated SHA-256 digest.
///
/// Stores the 64-character lowercase hex representation internally.
/// Parsing validates format; construction from hash output is infallible.
///
/// # Display
///
/// The [`Display`](fmt::Display) impl outputs the prefixed form `sha256:<hex>`,
/// matching the serialization format used in manifests.
#[derive(Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Sha256Digest {
    /// 64 lowercase hex characters (no "sha256:" prefix).
    hex: String,
}

impl Sha256Digest {
    /// Parse from the prefixed `"sha256:<64 hex chars>"` format.
    pub fn parse(s: &str) -> Result<Self, ManifestError> {
        let hex_part = s.strip_prefix("sha256:").ok_or_else(|| {
            ManifestError::InvalidChecksum(format!(
                "checksum must start with 'sha256:', got: {}",
                s
            ))
        })?;
        Self::from_hex(hex_part)
    }

    /// Create from a raw 64-character hex string (no prefix).
    pub fn from_hex(hex: &str) -> Result<Self, ManifestError> {
        if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ManifestError::InvalidChecksum(format!(
                "invalid SHA256 hex digest (expected 64 hex chars): {}",
                hex
            )));
        }
        // Normalize to lowercase for consistent comparison.
        Ok(Self {
            hex: hex.to_ascii_lowercase(),
        })
    }

    /// Create from a `sha2::Sha256` finalized output.
    ///
    /// This is infallible because the hasher always produces exactly 32 bytes.
    pub fn from_hash(hash: sha2::digest::Output<sha2::Sha256>) -> Self {
        Self {
            hex: hex::encode(hash),
        }
    }

    /// The 64-character hex string (no prefix).
    pub fn hex(&self) -> &str {
        &self.hex
    }
}

impl fmt::Display for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "sha256:{}", self.hex)
    }
}

impl fmt::Debug for Sha256Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Sha256Digest({})", self.hex)
    }
}

impl TryFrom<String> for Sha256Digest {
    type Error = ManifestError;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        Self::parse(&s)
    }
}

impl From<Sha256Digest> for String {
    fn from(d: Sha256Digest) -> Self {
        d.to_string()
    }
}

/// Information about a single file.
///
/// Validated on construction - URL parsed, checksum format verified.
///
/// Serialized via [`RawFileInfo`] so that the internal `Url` maps to `"path"` in JSON,
/// matching the manifest schema.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "RawFileInfo", into = "RawFileInfo")]
pub struct FileInfo {
    /// File URL (parsed and validated, e.g., file:// or s3://).
    /// Stored as Url for type-safe scheme handling.
    url: Url,

    /// Validated SHA-256 checksum.
    pub checksum: Sha256Digest,

    /// File size in bytes.
    pub size_bytes: u64,
}

/// Wire format for [`FileInfo`] serde — field names match the manifest JSON schema.
#[derive(serde::Serialize, serde::Deserialize)]
struct RawFileInfo {
    path: String,
    checksum: Sha256Digest,
    size_bytes: u64,
}

impl TryFrom<RawFileInfo> for FileInfo {
    type Error = ManifestError;

    fn try_from(raw: RawFileInfo) -> Result<Self, Self::Error> {
        Self::with_digest(&raw.path, raw.checksum, raw.size_bytes)
    }
}

impl From<FileInfo> for RawFileInfo {
    fn from(f: FileInfo) -> Self {
        RawFileInfo {
            path: f.url.to_string(),
            checksum: f.checksum,
            size_bytes: f.size_bytes,
        }
    }
}

/// Parse and validate a manifest file URL.
///
/// Beyond being parseable with a non-trivial path, the URL must survive a
/// serialize→reparse roundtrip: `Url::parse` is not idempotent for every
/// input (the WHATWG Windows drive-letter quirk rewrites the path of e.g.
/// `file://a//v|/x` to `/v:/x` on reparse), and a [`FileInfo`] is
/// serialized as its URL's string form — a non-roundtripping URL would
/// change meaning across a serialize/parse cycle.
fn parse_file_url(path: &str) -> Result<Url, ManifestError> {
    let url = Url::parse(path).map_err(|e| ManifestError::InvalidUrl(e.to_string()))?;

    // Ensure URL has a path (not just scheme://host)
    if url.path().is_empty() || url.path() == "/" {
        return Err(ManifestError::InvalidUrl(format!(
            "URL must have a path: {}",
            path
        )));
    }

    match Url::parse(url.as_str()) {
        Ok(reparsed) if reparsed == url => Ok(url),
        _ => Err(ManifestError::InvalidUrl(format!(
            "URL does not roundtrip through its serialization: {}",
            path
        ))),
    }
}

impl FileInfo {
    /// Create a new FileInfo with validation.
    ///
    /// The path must be a valid URL with a scheme (e.g., `file://` or `s3://`).
    /// The checksum must be in `"sha256:<64 hex chars>"` format.
    /// Note: URL schemes are normalized to lowercase per RFC 3986.
    pub fn new(path: &str, checksum: &str, size_bytes: u64) -> Result<Self, ManifestError> {
        let checksum = Sha256Digest::parse(checksum)?;
        Self::with_digest(path, checksum, size_bytes)
    }

    /// Create a new FileInfo from a pre-validated [`Sha256Digest`].
    ///
    /// Use this when you already have a `Sha256Digest` (e.g., from hashing a
    /// file) to avoid the format-then-reparse roundtrip of [`FileInfo::new`].
    pub fn with_digest(
        path: &str,
        checksum: Sha256Digest,
        size_bytes: u64,
    ) -> Result<Self, ManifestError> {
        let url = parse_file_url(path)?;

        Ok(Self {
            url,
            checksum,
            size_bytes,
        })
    }

    /// Get the URL.
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// Get the URL scheme (e.g., "file", "s3").
    ///
    /// Note: Schemes are normalized to lowercase per RFC 3986.
    pub fn scheme(&self) -> &str {
        self.url.scheme()
    }

    /// Get the hex digest from checksum (no allocation).
    pub fn checksum_hex(&self) -> &str {
        self.checksum.hex()
    }

    /// Get the store filename: "{checksum_hex}.sst"
    pub fn store_filename(&self) -> String {
        format!("{}.sst", self.checksum.hex())
    }
}

/// Files for a single slot group in a reconciled version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedSlotGroup {
    /// Inclusive start slot for this slot group.
    pub start_slot: u16,

    /// Inclusive end slot for this slot group.
    pub end_slot: u16,

    /// Snapshot files for this slot group.
    pub base: Vec<FileInfo>,
}

impl VersionedSlotGroup {
    /// Create a slot group with explicit slot metadata.
    pub fn new(start_slot: u16, end_slot: u16, base: Vec<FileInfo>) -> Self {
        Self {
            start_slot,
            end_slot,
            base,
        }
    }
}

/// A versioned set of files (computed, not serialized in manifest).
///
/// This type is computed by the reconciler from a KeyspaceManifest.
/// It combines the manifest version with the explicit slot-group metadata
/// needed to open grouped engine snapshots without inferring ownership from
/// file names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionedFileSet {
    /// Version string for this file set.
    ///
    /// This comes from the manifest's version field.
    pub version: String,

    /// Total number of slot groups in the source manifest.
    pub num_slot_groups: u32,

    /// Reconciled slot-group entries in canonical order.
    pub slot_groups: Vec<VersionedSlotGroup>,
}

impl VersionedFileSet {
    /// Create a new empty versioned file set.
    pub fn new(version: String) -> Self {
        Self::single_group(version, Vec::new())
    }

    /// Create a single-slot-group file set.
    pub fn single_group(version: String, base: Vec<FileInfo>) -> Self {
        Self {
            version,
            num_slot_groups: 1,
            slot_groups: vec![VersionedSlotGroup::new(0, 16383, base)],
        }
    }

    /// Create a file set with explicit slot-group metadata.
    pub fn with_slot_groups(
        version: String,
        num_slot_groups: u32,
        slot_groups: Vec<VersionedSlotGroup>,
    ) -> Self {
        Self {
            version,
            num_slot_groups,
            slot_groups,
        }
    }

    /// Check if this file set is empty (no files).
    pub fn is_empty(&self) -> bool {
        self.slot_groups.iter().all(|group| group.base.is_empty())
    }

    /// Get total size of all files in bytes.
    pub fn total_size(&self) -> u64 {
        self.slot_groups
            .iter()
            .map(|group| group.base.iter().map(|f| f.size_bytes).sum::<u64>())
            .sum()
    }

    /// Count total files without allocating.
    pub fn file_count(&self) -> usize {
        self.slot_groups.iter().map(|g| g.base.len()).sum()
    }

    /// Get all files as references in slot-group order.
    pub fn all_files(&self) -> Vec<&FileInfo> {
        self.slot_groups
            .iter()
            .flat_map(|group| group.base.iter())
            .collect()
    }
}

#[cfg(test)]
mod tests;
