//! Single keyspace storage management.
//!
//! This module contains all functionality for managing a single keyspace's storage:
//! - `KeyspaceStore`: Per-keyspace storage abstraction with query tracking
//! - `ContentStore`: Content-addressable store for SST file deduplication and downloads
//! - State machine for tracking update phases
//! - Checksum verification
//!
//! # Architecture
//!
//! ```text
//! Coordinator (manages multiple keyspaces)
//!     └── KeyspaceStore (per-keyspace, owns state machine)
//!             ├── KeyspaceEngineSnapshot (published engine snapshot)
//!             ├── ContentStore (content-addressable store on disk)
//!             ├── Downloader (fills the store from manifest sources)
//!             ├── UpdateState (lifecycle + phase tracking)
//!             └── QueryTracking (last query timestamp)
//! ```

pub(crate) mod content_store;
pub(crate) mod downloader;
mod slot_validation;
mod state;
mod store;
mod update;
mod verification;

// Public API - types needed by external crates
pub use downloader::DownloadMode;
pub use state::{ActivationProgress, KeyspaceLifecycleState, KeyspaceUpdateState, UpdatePhase};
pub use store::KeyspaceStore;

// Internal types - exposed within crate for internal use
pub(crate) use content_store::GcOutcome;
pub(crate) use downloader::{DownloadError, DownloadOptions, DEFAULT_GLOBAL_RANGE_CONCURRENCY};
pub(crate) use store::{PreparedActivation, DEFAULT_QUERY_ACTIVITY_WINDOW};
pub(crate) use update::UpdateError;
pub(crate) use verification::{
    scan_store_dir, verify_file_integrity, FileToVerify, FileVerificationOutcome, VerificationError,
};

// Test-only exports
#[cfg(test)]
pub(crate) use content_store::ContentStore;
#[cfg(test)]
pub(crate) use downloader::Downloader;
