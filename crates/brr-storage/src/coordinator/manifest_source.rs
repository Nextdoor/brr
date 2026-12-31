//! Manifest sources for fetching keyspace manifests.
//!
//! Two implementations are provided:
//! - `FilesystemManifestSource` for local filesystem
//! - `S3ManifestSource` for S3 with etag-based caching
//!
//! Use `ManifestSource::new()` to automatically select the appropriate implementation
//! based on the path prefix.
//!
//! Legacy `remove: true` manifests are dropped here, at the fetch boundary:
//! downstream consumers (reconciler, startup verification) only ever see data
//! manifests, and a legacy removal manifest behaves exactly like a deleted
//! manifest file.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use brr_metrics::storage::ManifestFetchFailureReason;
use chrono::{DateTime, Utc};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use thiserror::Error;
use tracing::{debug, warn};
use url::Url;

use crate::manifest::{KeyspaceManifest, ManifestError};
use crate::util::{format_error_chain, list_dir, parse_s3_url};

/// Errors that can occur when fetching manifests.
#[derive(Debug, Error)]
#[allow(dead_code)]
pub enum ManifestSourceError {
    /// Failed to read directory.
    #[error("Failed to read directory {path}: {source}")]
    DirectoryReadError {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// Failed to list objects in object storage.
    #[error("Failed to list objects at {url}: {error}")]
    ObjectStoreError {
        url: String,
        error: String,
        /// Human-readable hint when the root cause is identifiable (e.g.
        /// missing credentials). `None` for generic/unknown errors.
        hint: Option<ObjectStoreHint>,
    },

    /// URL is malformed.
    #[error("Invalid URL: {0}")]
    InvalidUrl(String),

    /// URL scheme is not supported.
    #[error("Unsupported URL scheme: {0}")]
    UnsupportedScheme(String),

    /// Failed to read local file.
    #[error("Failed to read file {path}: {source}")]
    FileError {
        path: String,
        #[source]
        source: std::io::Error,
    },

    /// Content is not valid UTF-8.
    #[error("Content is not valid UTF-8: {0}")]
    Utf8Error(#[from] std::string::FromUtf8Error),

    /// Failed to parse manifest.
    #[error("Failed to parse manifest for '{keyspace}': {reason}")]
    ParseError { keyspace: String, reason: String },

    /// Manifest filename doesn't match keyspace field.
    #[error("Manifest filename '{filename}' doesn't match keyspace field '{keyspace}'")]
    KeyspaceMismatch { filename: String, keyspace: String },
}

/// Additional context shown when the root cause of an [`ManifestSourceError::ObjectStoreError`]
/// is identifiable (e.g. missing credentials or access denied).
#[derive(Debug, Error)]
pub enum ObjectStoreHint {
    #[error(
        "Hint: The instance metadata service (IMDS) is unreachable. \
         This usually means AWS credentials are not available \
         (e.g. no IAM role attached to this workload)."
    )]
    CredentialsUnavailable,

    #[error(
        "Hint: Access denied. Check that the IAM role/policy grants \
         s3:ListBucket and s3:GetObject on the target bucket and prefix."
    )]
    AccessDenied,

    #[error("Hint: AWS security token has expired. Check STS token refresh.")]
    ExpiredToken,
}

/// Classify an [`object_store::Error`] into a credential/permission hint.
///
/// Uses the typed error variants (`Unauthenticated`, `PermissionDenied`) first,
/// then falls back to string heuristics on `Generic` errors for cases the
/// object-store crate doesn't surface as typed variants (e.g. expired tokens,
/// IMDS timeouts).
fn classify_object_store_error(error: &object_store::Error) -> Option<ObjectStoreHint> {
    match error {
        object_store::Error::Unauthenticated { .. } => {
            Some(ObjectStoreHint::CredentialsUnavailable)
        }
        object_store::Error::PermissionDenied { .. } => Some(ObjectStoreHint::AccessDenied),
        // Match against the full source chain — IMDS and ExpiredToken markers
        // typically appear in the wrapped reqwest/io source, not the
        // top-level `Generic` Display.
        other => credential_hint_from_message(&format_error_chain(other)),
    }
}

/// Fallback: inspect an error message string for credential/permission problems
/// that the object-store crate surfaces as `Generic` errors.
fn credential_hint_from_message(error: &str) -> Option<ObjectStoreHint> {
    if error.contains("ExpiredToken") || error.contains("expired token") {
        Some(ObjectStoreHint::ExpiredToken)
    } else if error.contains("169.254.169.254") || error.contains("/latest/api/token") {
        // IMDS timeouts often surface as Generic connection errors.
        Some(ObjectStoreHint::CredentialsUnavailable)
    } else {
        None
    }
}

/// Build a [`ManifestSourceError::ObjectStoreError`] from an
/// [`object_store::Error`], attaching a credential/permission hint when
/// possible via typed variant matching.
fn object_store_error(url: &str, error: &object_store::Error) -> ManifestSourceError {
    let hint = classify_object_store_error(error);
    ManifestSourceError::ObjectStoreError {
        url: url.to_string(),
        error: format_error_chain(error),
        hint,
    }
}

/// Build a [`ManifestSourceError::ObjectStoreError`] from a non-object-store
/// error (e.g. URL/path parse failures). No hint classification is attempted.
fn object_store_error_other(
    url: &str,
    error: &(dyn std::error::Error + 'static),
) -> ManifestSourceError {
    ManifestSourceError::ObjectStoreError {
        url: url.to_string(),
        error: format_error_chain(error),
        hint: None,
    }
}

impl ManifestSourceError {
    /// Return the credential/permission hint if this is an object-store error
    /// with an identifiable root cause.
    pub fn hint(&self) -> Option<&ObjectStoreHint> {
        match self {
            Self::ObjectStoreError { hint, .. } => hint.as_ref(),
            _ => None,
        }
    }

    /// The label this error is counted under when it fails a fetch.
    pub(crate) fn metric_reason(&self) -> ManifestFetchFailureReason {
        match self {
            Self::ObjectStoreError { hint, .. } => match hint {
                Some(ObjectStoreHint::AccessDenied) => ManifestFetchFailureReason::AccessDenied,
                Some(ObjectStoreHint::CredentialsUnavailable) => {
                    ManifestFetchFailureReason::CredentialsUnavailable
                }
                Some(ObjectStoreHint::ExpiredToken) => ManifestFetchFailureReason::ExpiredToken,
                None => ManifestFetchFailureReason::ObjectStore,
            },
            Self::DirectoryReadError { .. } | Self::FileError { .. } => {
                ManifestFetchFailureReason::Filesystem
            }
            Self::InvalidUrl(_) | Self::UnsupportedScheme(_) => {
                ManifestFetchFailureReason::InvalidLocation
            }
            // A manifest that cannot be decoded holds back its keyspace; it
            // does not fail the fetch.
            Self::Utf8Error(_) | Self::ParseError { .. } | Self::KeyspaceMismatch { .. } => {
                ManifestFetchFailureReason::Other
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct InvalidManifest {
    pub keyspace: String,
    pub reason: String,
}

#[derive(Debug, Clone, Default)]
pub struct ManifestSet {
    pub manifests: Vec<KeyspaceManifest>,
    pub invalid: Vec<InvalidManifest>,
    /// When each listed manifest object was last written, for valid and
    /// invalid manifests alike. A keyspace is absent when the source could not
    /// tell.
    pub modified: HashMap<String, DateTime<Utc>>,
}

fn decode_manifest(
    keyspace: &str,
    bytes: Vec<u8>,
) -> Result<KeyspaceManifest, ManifestSourceError> {
    let content = String::from_utf8(bytes)?;
    let manifest =
        KeyspaceManifest::from_json(&content).map_err(|e| ManifestSourceError::ParseError {
            keyspace: keyspace.to_string(),
            reason: e.to_string(),
        })?;
    if manifest.keyspace != keyspace {
        return Err(ManifestSourceError::KeyspaceMismatch {
            filename: keyspace.to_string(),
            keyspace: manifest.keyspace,
        });
    }
    Ok(manifest)
}

impl From<ManifestError> for ManifestSourceError {
    fn from(e: ManifestError) -> Self {
        ManifestSourceError::ParseError {
            keyspace: "unknown".to_string(),
            reason: e.to_string(),
        }
    }
}

// ============================================================================
// Filesystem Implementation
// ============================================================================

/// Manifest source for local filesystem.
///
/// Reads manifest files from a local directory. No caching is performed
/// since filesystem reads are fast.
pub struct FilesystemManifestSource {
    dir: PathBuf,
}

impl FilesystemManifestSource {
    /// Create a new filesystem manifest source.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { dir: path.into() }
    }

    /// Fetch all manifests from the directory.
    ///
    /// Runs the directory scan and per-file reads on the blocking pool so a
    /// slow filesystem (NFS, fuse, etc.) cannot stall the control-plane async
    /// worker, which also serves liveness probes.
    pub async fn fetch_all(&mut self) -> Result<ManifestSet, ManifestSourceError> {
        let dir = self.dir.clone();
        tokio::task::spawn_blocking(move || Self::fetch_all_blocking(&dir))
            .await
            .map_err(|e| ManifestSourceError::FileError {
                path: self.dir.display().to_string(),
                source: std::io::Error::other(format!("manifest fetch task panicked: {e}")),
            })?
    }

    fn fetch_all_blocking(dir: &std::path::Path) -> Result<ManifestSet, ManifestSourceError> {
        let entries = list_dir(dir).map_err(|e| ManifestSourceError::DirectoryReadError {
            path: dir.display().to_string(),
            source: e,
        })?;

        let mut manifests = Vec::new();
        let mut invalid = Vec::new();
        let mut modified = HashMap::new();

        for entry in entries {
            let file_name = entry.file_name();
            let file_name_str = file_name.to_string_lossy();

            // Only process .json files
            if !file_name_str.ends_with(".json") {
                continue;
            }

            // Extract keyspace from filename
            let keyspace = file_name_str.trim_end_matches(".json").to_string();
            if keyspace.is_empty() {
                warn!("Skipping manifest with empty keyspace: {}", file_name_str);
                continue;
            }

            // Read and parse. The write time comes from the same open file as
            // the bytes, so a rename or symlink swap between the two cannot
            // pair the new contents with the old file's age; opening follows
            // symlinks, so a symlinked manifest's age is its target's.
            let path = entry.path();
            let file_error = |e| ManifestSourceError::FileError {
                path: path.display().to_string(),
                source: e,
            };
            let mut file = std::fs::File::open(&path).map_err(file_error)?;
            if let Ok(mtime) = file.metadata().and_then(|m| m.modified()) {
                modified.insert(keyspace.clone(), DateTime::<Utc>::from(mtime));
            }
            let mut bytes = Vec::new();
            std::io::Read::read_to_end(&mut file, &mut bytes).map_err(file_error)?;

            let manifest = match decode_manifest(&keyspace, bytes) {
                Ok(manifest) => manifest,
                Err(e) => {
                    invalid.push(InvalidManifest {
                        keyspace,
                        reason: e.to_string(),
                    });
                    continue;
                }
            };

            if manifest.is_removal() {
                debug!(
                    "Dropping legacy removal manifest for keyspace '{}'",
                    keyspace
                );
                continue;
            }

            debug!("Loaded manifest for keyspace '{}'", keyspace);
            manifests.push(manifest);
        }

        // Sort by keyspace for consistent ordering
        manifests.sort_by(|a, b| a.keyspace.cmp(&b.keyspace));
        invalid.sort_by(|a, b| a.keyspace.cmp(&b.keyspace));

        Ok(ManifestSet {
            manifests,
            invalid,
            modified,
        })
    }
}

// ============================================================================
// S3 Implementation
// ============================================================================

/// Cached manifest entry: the parsed manifest, or why the object failed to
/// parse, so an unchanged malformed object is not downloaded every poll.
#[derive(Debug, Clone)]
struct CachedEntry {
    etag: String,
    parsed: Result<KeyspaceManifest, String>,
}

/// Manifest source for S3 with etag-based caching.
///
/// Caches manifests by etag to avoid re-fetching unchanged files.
pub struct S3ManifestSource {
    url: String,
    cache: HashMap<String, CachedEntry>,
    object_store: Option<Arc<dyn ObjectStore>>,
}

impl S3ManifestSource {
    /// Create a new S3 manifest source.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            cache: HashMap::new(),
            object_store: None,
        }
    }

    /// Set the object store to use instead of `parse_s3_url()`.
    pub(crate) fn set_object_store(&mut self, store: Arc<dyn ObjectStore>) {
        self.object_store = Some(store);
    }

    /// Fetch all manifests from S3.
    ///
    /// Uses etag caching to avoid re-fetching unchanged manifests.
    pub async fn fetch_all(&mut self) -> Result<ManifestSet, ManifestSourceError> {
        let url =
            Url::parse(&self.url).map_err(|e| ManifestSourceError::InvalidUrl(e.to_string()))?;

        let (store, base_path) = if let Some(ref store) = self.object_store {
            let path =
                ObjPath::parse(url.path()).map_err(|e| object_store_error_other(&self.url, &e))?;
            (store.clone(), path)
        } else if url.host_str().is_none_or(str::is_empty) {
            return Err(ManifestSourceError::InvalidUrl(format!(
                "no bucket name in '{}'",
                self.url
            )));
        } else {
            parse_s3_url(&url).map_err(|e| object_store_error_other(&self.url, &e))?
        };

        // List only direct children under the configured prefix.
        // Nested paths are ignored to keep manifest discovery scoped to one level.
        let list_result = store
            .list_with_delimiter(Some(&base_path))
            .await
            .map_err(|e| object_store_error(&self.url, &e))?;

        let mut entries: Vec<(String, object_store::path::Path, Option<String>)> = Vec::new();
        let mut modified = HashMap::new();

        for meta in list_result.objects {
            let key = meta.location.to_string();

            if !key.ends_with(".json") {
                continue;
            }

            let filename = key.rsplit('/').next().unwrap_or(&key);
            let keyspace = filename.trim_end_matches(".json").to_string();

            if keyspace.is_empty() {
                warn!("Skipping manifest with empty keyspace: {}", key);
                continue;
            }

            modified.insert(keyspace.clone(), meta.last_modified);
            entries.push((keyspace, meta.location, meta.e_tag));
        }

        // Remove stale cache entries
        let current: HashSet<_> = entries.iter().map(|(ns, _, _)| ns.clone()).collect();
        self.cache.retain(|ns, _| current.contains(ns));

        // Fetch manifests, using cache where possible
        let mut manifests = Vec::with_capacity(entries.len());
        let mut invalid = Vec::new();

        for (keyspace, path, etag) in entries {
            // Check cache first
            if let Some(etag) = &etag {
                if let Some(cached) = self.cache.get(&keyspace) {
                    if &cached.etag == etag {
                        debug!("Cache hit for keyspace '{}' (etag: {})", keyspace, etag);
                        match &cached.parsed {
                            Ok(manifest) => manifests.push(manifest.clone()),
                            Err(reason) => invalid.push(InvalidManifest {
                                keyspace,
                                reason: reason.clone(),
                            }),
                        }
                        continue;
                    }
                }
            }

            // Cache miss - fetch from S3 using the same store
            debug!("Cache miss for keyspace '{}', fetching", keyspace);

            let get_result = store
                .get(&path)
                .await
                .map_err(|e| object_store_error(path.as_ref(), &e))?;
            // Cache under the ETag, and date by the LastModified, of the bytes
            // actually read: the object can be overwritten between LIST and GET.
            // A cache hit keeps the LIST time, which still advances when a
            // rewrite leaves the bytes (and so the ETag) unchanged.
            let etag = get_result.meta.e_tag.clone();
            modified.insert(keyspace.clone(), get_result.meta.last_modified);

            let bytes = get_result
                .bytes()
                .await
                .map_err(|e| object_store_error(path.as_ref(), &e))?;

            let parsed = decode_manifest(&keyspace, bytes.to_vec()).map_err(|e| e.to_string());
            if let Some(etag) = etag {
                self.cache.insert(
                    keyspace.clone(),
                    CachedEntry {
                        etag,
                        parsed: parsed.clone(),
                    },
                );
            }
            match parsed {
                Ok(manifest) => manifests.push(manifest),
                Err(reason) => invalid.push(InvalidManifest { keyspace, reason }),
            }
        }

        // Drop legacy removal manifests (cached above so unchanged ones are
        // not refetched every poll); they behave like deleted manifest files.
        manifests.retain(|m| {
            if m.is_removal() {
                debug!(
                    "Dropping legacy removal manifest for keyspace '{}'",
                    m.keyspace
                );
            }
            !m.is_removal()
        });

        // Sort by keyspace for consistent ordering
        manifests.sort_by(|a, b| a.keyspace.cmp(&b.keyspace));

        invalid.sort_by(|a, b| a.keyspace.cmp(&b.keyspace));

        Ok(ManifestSet {
            manifests,
            invalid,
            modified,
        })
    }

    /// Clear the cache.
    #[allow(dead_code)]
    pub fn clear_cache(&mut self) {
        self.cache.clear();
    }

    /// Get the number of cached entries.
    #[allow(dead_code)]
    pub fn cache_size(&self) -> usize {
        self.cache.len()
    }
}

// ============================================================================
// Unified ManifestSource
// ============================================================================

/// Unified manifest source that automatically selects the appropriate backend.
pub enum ManifestSource {
    Filesystem(FilesystemManifestSource),
    S3(S3ManifestSource),
}

impl ManifestSource {
    /// Create a new manifest source from a path.
    ///
    /// Automatically selects the appropriate backend:
    /// - `s3://...` -> S3ManifestSource
    /// - Everything else -> FilesystemManifestSource
    pub fn new(path: String) -> Self {
        if path.starts_with("s3://") {
            ManifestSource::S3(S3ManifestSource::new(path))
        } else {
            let local_path = path.strip_prefix("file://").unwrap_or(&path);
            ManifestSource::Filesystem(FilesystemManifestSource::new(local_path))
        }
    }

    /// Set the object store on the S3 backend (no-op for filesystem).
    pub(crate) fn with_object_store(mut self, store: Arc<dyn ObjectStore>) -> Self {
        if let ManifestSource::S3(ref mut s3) = self {
            s3.set_object_store(store);
        }
        self
    }

    /// Fetch all manifests.
    pub async fn fetch_all(&mut self) -> Result<ManifestSet, ManifestSourceError> {
        match self {
            ManifestSource::Filesystem(fs) => fs.fetch_all().await,
            ManifestSource::S3(s3) => s3.fetch_all().await,
        }
    }

    /// Clear the cache (only applicable to S3).
    #[allow(dead_code)]
    pub fn clear_cache(&mut self) {
        if let ManifestSource::S3(s3) = self {
            s3.clear_cache();
        }
    }

    /// Get the cache size (only applicable to S3, returns 0 for filesystem).
    #[allow(dead_code)]
    pub fn cache_size(&self) -> usize {
        match self {
            ManifestSource::Filesystem(_) => 0,
            ManifestSource::S3(s3) => s3.cache_size(),
        }
    }
}

#[cfg(test)]
mod tests;
