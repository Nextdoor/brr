//! Integration tests for brr-storage.
//!
//! These tests exercise internal APIs and require `pub(crate)` access.
//! For test utilities (mocks, fixtures), see the `testutil` module.

#[cfg(target_os = "linux")]
pub(crate) mod broken_dir;
pub(crate) mod content_store;
mod e2e;
mod manifest_pipeline;
pub(crate) mod metric_capture;
mod refresh_under_load;
mod s3_e2e;
mod slot_validation_e2e;
pub(crate) mod update_flow;

/// Get inode number (Unix only). Used by the dedup assertion in `e2e`.
#[cfg(unix)]
fn get_inode(path: &std::path::Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).unwrap().ino()
}
