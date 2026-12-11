//! Manifest parsing traits and implementations.
//!
//! This module provides the `ManifestParser` trait for parsing manifests
//! from raw content, enabling testability via mock implementations.

use super::keyspace::KeyspaceManifest;
use super::types::ManifestError;

/// Trait for parsing manifests from raw content.
///
/// Implementations of this trait convert text content (typically JSON)
/// into typed manifest structures. This abstraction enables:
/// - Testability via mock implementations
/// - Potential support for different formats (YAML, TOML)
/// - Separation of parsing from fetching
///
/// # Example
///
/// ```ignore
/// use brr_storage::manifest::{ManifestParser, JsonManifestParser, KeyspaceManifest};
///
/// let parser = JsonManifestParser::new();
/// let content = r#"{"keyspace": "users", "remove": true}"#;
/// let manifest: KeyspaceManifest = parser.parse(content)?;
/// ```
pub trait ManifestParser: Send + Sync {
    /// The manifest type produced by this parser.
    type Manifest;

    /// Parse manifest from text content.
    ///
    /// # Arguments
    ///
    /// * `content` - The raw text content to parse (typically JSON)
    ///
    /// # Returns
    ///
    /// The parsed manifest, or an error if parsing failed.
    fn parse(&self, content: &str) -> Result<Self::Manifest, ManifestError>;
}

/// JSON parser for keyspace manifests.
///
/// The default implementation that parses JSON content into
/// `KeyspaceManifest` structures with validation.
pub struct JsonManifestParser;

impl JsonManifestParser {
    /// Create a new JSON manifest parser.
    pub fn new() -> Self {
        Self
    }
}

impl Default for JsonManifestParser {
    fn default() -> Self {
        Self::new()
    }
}

impl ManifestParser for JsonManifestParser {
    type Manifest = KeyspaceManifest;

    fn parse(&self, content: &str) -> Result<Self::Manifest, ManifestError> {
        KeyspaceManifest::from_json(content)
    }
}

#[cfg(test)]
mod tests;
