//! io_uring-capable SSTable reader for BRR (**experimental**).
//!
//! > The io_uring *reader* is experimental. The [`pagecache`] module is not —
//! > the storage layer's garbage-collection and page-cache warming paths depend
//! > on it in production.
//!
//! Separates SST parsing (pure computation) from block I/O (runtime-specific).
//! `SstReader<R: BlockReader>` is generic — all format parsing, binary search,
//! decompression, and caching is shared. Only the leaf I/O differs.
//!
//! # Supported Feature Matrix
//!
//! | Dimension | Supported | Not Supported (errors clearly) |
//! |-----------|-----------|-------------------------------|
//! | **Format version** | v5, v6, v7 | v1-v4 |
//! | **Index type** | BinarySearch, BinarySearchWithFirstKey, TwoLevelIndexSearch | HashSearch |
//! | **Compression** | None, Snappy, Zstd, Zstd+dict, LZ4, LZ4+dict, LZ4HC | Zlib, Bz2 |
//! | **Checksum** | CRC32c, XXHash, XXHash64, XXH3, NoChecksum | — |
//! | **Comparator** | `leveldb.BytewiseComparator` | All others (rejected at open) |
//! | **Entry types** | Value (0x1), Deletion (0x0), SingleDeletion (0x7), DeletionWithTimestamp (0x14), WideColumnEntity (0x16, default column only), ValuePreferredSeqno (0x18) | Merge (0x2), BlobIndex (0x11) |
//! | **Range deletes** | — | Detected and rejected at open |
//! | **Block encoding** | Standard (3-varint), Delta (2-varint) | — |
//! | **Bloom filter** | Full, Partitioned (whole-key builtin bloom) | Ribbon, prefix-only bloom filters |
//! | **Operations** | Block-level get, scan | Iteration (cursor-based) |

use std::sync::atomic::{AtomicU64, Ordering};

/// Global counter for unique file IDs across all block reader types.
static NEXT_FILE_ID: AtomicU64 = AtomicU64::new(0);

/// Allocate a globally unique file ID for a block reader.
pub fn next_file_id() -> u64 {
    NEXT_FILE_ID.fetch_add(1, Ordering::Relaxed)
}

pub(crate) mod block;
pub(crate) mod block_metrics;
pub(crate) mod block_reader;
pub(crate) mod bloom;
pub(crate) mod error;
pub(crate) mod format;
mod mmap_reclaimer;
/// Page-cache measurement (`cachestat`) and advisory hints (`posix_fadvise`).
///
/// Public because callers outside the read path need them: the storage layer
/// measures how much of an outgoing SST version is cached before deleting it,
/// and warms the incoming version's pages afterward.
pub mod pagecache;
pub(crate) mod reader;
pub(crate) mod sync_reader;
pub(crate) mod tokio_reader;
pub(crate) mod uring_reader;

// Internal modules
pub(crate) mod checksum;
pub(crate) mod coding;
pub(crate) mod compression;
pub(crate) mod internal_key;

pub use block::walk::{get_in_block, scan_in_block};
pub use block::{Block, BlockMeta, EntrySizeLimits, GetResult};
pub use block_reader::BlockReader;
pub use bloom::SstBloomFilter;
pub use compression::{decompress, DecompressContext, PreparedDict};
pub use error::{Error, Result};
pub use format::CompressionType;
pub use format::{BlockHandle, ChecksumType, Footer};
pub use mmap_reclaimer::MmapReclaimer;
pub use reader::{
    read_and_verify_block, read_raw_block, try_read_resident_block, RawBlock, SstReader,
};
pub use sync_reader::SyncBlockReader;
pub use tokio_reader::TokioBlockReader;
pub use uring_reader::UringBlockReader;
