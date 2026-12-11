//! Error types for storage operations.

use thiserror::Error;

/// Result type alias using storage Error type.
pub type Result<T> = std::result::Result<T, Error>;

/// Errors that can occur in storage operations.
#[derive(Debug, Error)]
pub enum Error {
    /// Storage-related errors.
    #[error("storage error: {0}")]
    Storage(String),

    /// I/O errors.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// Key not found.
    #[error("key not found")]
    NotFound,
}
