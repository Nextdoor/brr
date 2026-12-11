//! Manifest data structures and parsing.
//!
//! This module contains all manifest-related types:
//!
//! - `types`: Core types like `FileInfo`, `VersionedFileSet`
//! - `keyspace`: Per-keyspace manifest types (`KeyspaceManifest`, `SlotGroupSpec`)
//! - `parser`: Manifest parsing traits and implementations
//!
//! # Types
//!
//! - `SlotGroupSpec`: Specification of what storage should exist for a slot group.
//! - `KeyspaceManifest`: Per-keyspace manifest with slot-group information.
//! - `VersionedFileSet`: Computed type combining version with files (used by reconciler).
//!
//! # Example
//!
//! ```ignore
//! use brr_storage::manifest::{
//!     FileInfo, VersionedFileSet,
//!     KeyspaceManifest, SlotGroupSpec,
//!     ManifestParser, JsonManifestParser,
//! };
//!
//! // Parse a keyspace manifest
//! let parser = JsonManifestParser::new();
//! let manifest = parser.parse(json_content)?;
//!
//! // Access slot-group storage specifications
//! for group_spec in &manifest.slot_groups {
//!     println!(
//!         "Slot group {}: {} files",
//!         group_spec.start_slot,
//!         group_spec.base.len()
//!     );
//! }
//! ```

pub mod keyspace;
pub mod parser;
pub mod shard_assignment;
pub mod types;

// Re-export core types
pub use types::{FileInfo, ManifestError, Sha256Digest, VersionedFileSet, VersionedSlotGroup};

// Re-export keyspace types
pub use keyspace::{KeyspaceManifest, SlotGroupSpec};

// Re-export the slot-group → shard assignment (used by brr-server's routing
// path as well as the storage reconciler here).
pub use shard_assignment::slot_group_assignments;

// Re-export parser types
pub use parser::{JsonManifestParser, ManifestParser};
