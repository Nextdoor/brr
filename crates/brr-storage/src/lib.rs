//! Storage backend for BRR.
//!
//! This crate owns keyspace lifecycle management and the storage-manager access
//! facade for read-only keyspace data.

// Configuration
pub mod config;

// Cgroup shared helpers
pub(crate) mod cgroup;

// Cgroup CPU detection
pub mod cpu;

// Core types
pub mod engine;
pub mod error;

// Single keyspace management
pub mod keyspace_store;

// Multi-keyspace coordination
pub mod coordinator;

// Control-plane thread priority helpers
pub mod runtime;

// Runtime-neutral storage-manager access facade.
pub mod access;

// Test helpers that still need to read through storage snapshots without a
// uring runtime.
#[cfg(any(test, feature = "test-utils"))]
pub mod test_support;

// Internal modules
pub mod manifest;
pub(crate) mod util;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod testutil;

// Manifest types needed by brr-testgen
pub use manifest::{FileInfo, KeyspaceManifest, Sha256Digest, SlotGroupSpec};

// Public coordinator API
pub use coordinator::{
    Coordinator, CoordinatorSummary, DataError, KeyspaceAccessCommand, KeyspaceAccessRegistration,
    KeyspaceTotals, OverallStatus, ReconcilerConfig, SpscReceiver, StateCountSummary,
    StatusResponse,
};

// Core types
pub use engine::{
    EngineError, EngineResult, KeyspaceEngineHandle, KeyspaceEngineSnapshot, KeyspaceIdentifier,
    KeyspaceScanCursor, PositionedKeyspaceScanResult, PublishedKeyspaceEngineSnapshot,
    SnapshotIdentifier, SnapshotOpenOptions,
};
pub use error::{Error, Result};

// Public keyspace_store API
pub use keyspace_store::UpdatePhase;

// Configuration
pub use config::{EntrySizeLimits, StorageConfig};
