//! Error types for SSTable operations.

use thiserror::Error;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Error)]
pub enum Error {
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid SST format: {0}")]
    Format(String),

    #[error("checksum mismatch: expected {expected:#010x}, got {actual:#010x}")]
    Checksum { expected: u32, actual: u32 },

    #[error("unsupported compression type: {0}")]
    UnsupportedCompression(u8),

    #[error("unsupported entry type: {0:#04x}")]
    UnsupportedEntryType(u8),

    #[error("range deletions not supported")]
    RangeDeletionsNotSupported,

    #[error("decompression failed: {0}")]
    Decompression(String),

    #[error("user key size {size} exceeds limit {limit}")]
    KeyTooLarge { size: usize, limit: usize },

    #[error("value size {size} exceeds limit {limit}")]
    ValueTooLarge { size: usize, limit: usize },
}
