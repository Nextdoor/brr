//! Trait for reading raw blocks from SST files.

use bytes::Bytes;
use std::future::Future;
use std::io;

/// Async block I/O interface.
///
/// Uses RPITIT so each implementation determines its own auto-trait bounds.
/// `UringBlockReader` produces `!Send` futures (single-threaded io_uring).
/// `MemBlockReader` (test-only) produces `Send` futures.
pub trait BlockReader {
    /// Read exactly `len` bytes starting at `offset`.
    ///
    /// Returns a `Bytes` handle so callers can sub-slice without copying.
    /// The returned `Bytes` must own its storage — it must not alias the
    /// reader's mmap. Callers (the block cache in particular) hold it for
    /// an unbounded lifetime; borrowed mmap access goes through
    /// [`resident_slice`](Self::resident_slice) instead.
    fn read_exact_at(&self, offset: u64, len: usize) -> impl Future<Output = io::Result<Bytes>>;

    /// File size in bytes.
    fn file_size(&self) -> u64;

    /// A unique ID for this file (used as cache key).
    fn file_id(&self) -> u64;

    /// If the block at `[offset, offset + len)` is resident in the page cache
    /// via an mmap fast path, return a borrowed view of it — zero-copy, no I/O,
    /// no allocation. Returns `None` when there is no mmap, the range is not
    /// resident, or the reader does not support it (the default).
    ///
    /// The borrow is tied to `&self`; callers must finish using it
    /// synchronously, since the resident path performs no `.await`.
    fn resident_slice(&self, _offset: u64, _len: usize) -> Option<&[u8]> {
        None
    }
}
