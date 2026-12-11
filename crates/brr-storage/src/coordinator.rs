//! Multi-keyspace coordination and storage lifecycle management.
//!
//! This module contains all functionality for coordinating multiple keyspaces:
//! - `Coordinator`: Central coordinator for managing keyspace stores
//! - Reconciliation logic for syncing with remote manifests
//! - Background polling for manifest updates
//! - Manifest source with internal caching
//!
//! # Architecture
//!
//! ```text
//! Coordinator (owns lifecycle)
//!     ├── StorageConfig
//!     ├── KeyspaceStore("ns1")
//!     ├── KeyspaceStore("ns2")
//!     └── Background polling task
//! ```

pub mod access_channel;
mod core;
mod error;
pub(crate) mod manifest_source;
mod reconciler;
mod types;
mod warm;

// Public API
pub use access_channel::{KeyspaceAccessCommand, SpscReceiver};
pub use core::{
    Coordinator, CoordinatorSummary, KeyspaceAccessRegistration, KeyspaceStatusEntry,
    KeyspaceTotals, OverallStatus, StateCountSummary, StatusCounts, StatusResponse,
    ACCESS_REFRESH_TIMEOUT,
};
pub use error::DataError;

// Internal types - exposed within crate for tests and internal use
#[allow(unused_imports)]
pub(crate) use manifest_source::ManifestSource;
#[allow(unused_imports)]
pub(crate) use reconciler::Reconciler;
pub use reconciler::ReconcilerConfig;
#[allow(unused_imports)]
pub(crate) use types::ReconciliationResult;
