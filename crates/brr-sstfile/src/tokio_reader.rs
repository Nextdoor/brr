//! Tokio-backed block reader for one-time SST metadata initialization.
//!
//! Wraps `tokio::fs::File`, whose internals push file I/O through tokio's
//! blocking pool. This is the right choice for the coordinator's open path:
//! the open work runs on a tokio runtime, and pushing the seek/read pair onto
//! the blocking pool keeps async worker threads free for other reconciliation
//! work while metadata reads (filter, index, dict) complete.
//!
//! For environments without a tokio runtime — most notably the `start_compio`
//! test harness — use [`crate::SyncBlockReader`] instead.

use std::io;
use std::path::Path;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};

use crate::block_reader::BlockReader;
use crate::next_file_id;

/// Block reader backed by `tokio::fs::File`.
///
/// This is used for one-time SST open work (footer/metaindex/index/filter/dict
/// reads) on an existing Tokio runtime. Regular file I/O still goes through
/// Tokio's blocking pool internally, but the async worker threads are not
/// blocked while store metadata is initialized.
pub struct TokioBlockReader {
    file: tokio::sync::Mutex<tokio::fs::File>,
    size: u64,
    file_id: u64,
}

impl TokioBlockReader {
    /// Open an SST file for reading with an auto-assigned file ID.
    pub async fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_inner(path, next_file_id()).await
    }

    /// Open an SST file for reading with a caller-provided file ID.
    pub async fn open_with_id<P: AsRef<Path>>(path: P, file_id: u64) -> io::Result<Self> {
        Self::open_inner(path, file_id).await
    }

    async fn open_inner<P: AsRef<Path>>(path: P, file_id: u64) -> io::Result<Self> {
        let file = tokio::fs::File::open(path).await?;
        let size = file.metadata().await?.len();
        Ok(Self {
            file: tokio::sync::Mutex::new(file),
            size,
            file_id,
        })
    }
}

impl BlockReader for TokioBlockReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let mut buf = vec![0; len];
        let mut file = self.file.lock().await;
        file.seek(SeekFrom::Start(offset)).await?;
        file.read_exact(&mut buf).await?;
        Ok(Bytes::from(buf))
    }

    fn file_size(&self) -> u64 {
        self.size
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }
}

// Tokio reader tests drive real async file I/O on the Tokio runtime, whose
// epoll-based reactor Miri can't run.
#[cfg(all(test, not(miri)))]
mod tests;
