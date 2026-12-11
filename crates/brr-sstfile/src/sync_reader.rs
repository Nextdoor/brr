//! Synchronous block reader for SST metadata initialization in non-tokio
//! contexts.
//!
//! Mirrors [`crate::TokioBlockReader`] but is implemented on top of
//! `std::fs::File`. Use this when an SST needs to be opened from a runtime
//! that has no tokio reactor available — most notably the `start_compio`
//! test harness, where `tokio::fs::File::read_exact` would hang because its
//! internal `spawn_blocking` requires a tokio runtime to be entered.
//!
//! The async signatures on [`BlockReader`] return ready futures here — the
//! underlying I/O is synchronous, executed on whatever thread polls the
//! future. That is acceptable because these reads happen once per SST at
//! open time (footer / metaindex / index / filter / dict), not on the hot
//! lookup path.

use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Mutex;
use std::{fs, io};

use bytes::Bytes;

use crate::block_reader::BlockReader;
use crate::next_file_id;

/// Block reader backed by `std::fs::File` for one-time SST metadata reads.
///
/// Used when no tokio runtime is available. For tokio-backed callers (the
/// production coordinator open path), prefer [`crate::TokioBlockReader`],
/// which routes I/O through tokio's blocking pool and avoids tying up an
/// async worker thread on file I/O.
pub struct SyncBlockReader {
    file: Mutex<fs::File>,
    size: u64,
    file_id: u64,
}

impl SyncBlockReader {
    /// Open an SST file for reading with an auto-assigned file ID.
    pub async fn open<P: AsRef<Path>>(path: P) -> io::Result<Self> {
        Self::open_inner(path, next_file_id())
    }

    /// Open an SST file for reading with a caller-provided file ID.
    pub async fn open_with_id<P: AsRef<Path>>(path: P, file_id: u64) -> io::Result<Self> {
        Self::open_inner(path, file_id)
    }

    fn open_inner<P: AsRef<Path>>(path: P, file_id: u64) -> io::Result<Self> {
        let file = fs::File::open(path)?;
        let size = file.metadata()?.len();
        Ok(Self {
            file: Mutex::new(file),
            size,
            file_id,
        })
    }
}

impl BlockReader for SyncBlockReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let mut buf = vec![0; len];
        let mut file = self
            .file
            .lock()
            .map_err(|e| io::Error::other(e.to_string()))?;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut buf)?;
        Ok(Bytes::from(buf))
    }

    fn file_size(&self) -> u64 {
        self.size
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }
}

// Synchronous reader tests do real file I/O (open/pread), which Miri's isolated
// interpreter doesn't support.
#[cfg(all(test, not(miri)))]
mod tests;
