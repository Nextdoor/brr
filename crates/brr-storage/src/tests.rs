//! Integration tests for brr-storage.
//!
//! These tests exercise internal APIs and require `pub(crate)` access.
//! For test utilities (mocks, fixtures), see the `testutil` module.

pub(crate) mod content_store;
mod e2e;
mod manifest_pipeline;
mod refresh_under_load;
mod s3_e2e;
mod slot_validation_e2e;
mod store_updates;
pub(crate) mod update_flow;
mod versioned_updates;

/// Get inode number (Unix only). Used by hardlink/dedup assertions in
/// `store_updates` and `e2e`.
#[cfg(unix)]
fn get_inode(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).unwrap().ino()
}
