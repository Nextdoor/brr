//! Shared O_DIRECT plumbing for the download pipeline.
//!
//! Steady-state reconcile both writes downloads and reads them back for
//! verification with `O_DIRECT` (Linux) so a background update neither
//! populates nor evicts the page cache the data plane is serving from. Both
//! paths share the same alignment contract, open/fallback behavior, transfer
//! buffer, range write strategy, and staging-file digest path. Keeping those
//! here leaves fetch/verify to choose *when* direct I/O is wanted without
//! duplicating the mechanics of *how* direct I/O stays aligned.

use std::fs::{File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::Arc;

use crate::manifest::Sha256Digest;

/// O_DIRECT alignment for staging transfers. Linux requires the file offset,
/// the transfer length, and the buffer address to each be a multiple of the
/// device's logical block size (512 or 4096 on real hardware). 4096 is a safe
/// superset of both, so we use it unconditionally rather than probing per
/// device (the read path in `brr-sstfile` probes to minimize over-read; the
/// staging transfers here don't benefit).
pub(super) const DIO_ALIGN: u64 = 4096;

/// Transfer block size: the write-flush granularity and the verify read size.
/// A multiple of [`DIO_ALIGN`]. Bounds the per-range write footprint (worst
/// case `DIO_BLOCK × steady_state_file_concurrency × intra_file_fanout`) and
/// re-coalesces the transport's small chunks into efficient device writes;
/// 256 KiB saturates NVMe sequential bandwidth at a modest resident cost.
pub(super) const DIO_BLOCK: usize = 256 * 1024;

/// Open `path` for the staging transfer, requesting `O_DIRECT` when `direct`.
///
/// `write` selects the access mode: `true` opens write/create/truncate (the
/// fetch target), `false` opens read-only (the verify source). Callers do any
/// `set_len` themselves. When `direct` is set (steady-state on Linux) the file
/// is opened with `O_DIRECT`; if the filesystem rejects it (`EINVAL` — tmpfs,
/// some overlay/network FSes) the open falls back to buffered. Returns the file
/// and whether `O_DIRECT` is actually in effect, so the caller can choose the
/// aligned vs plain transfer path to match.
pub(super) fn open(path: &Path, write: bool, direct: bool) -> io::Result<(File, bool)> {
    open_with(path, write, direct, open_file)
}

/// Open `path` with `opts`, adding `O_DIRECT` when `direct`.
fn open_file(mut opts: OpenOptions, path: &Path, direct: bool) -> io::Result<File> {
    #[cfg(target_os = "linux")]
    if direct {
        use std::os::unix::fs::OpenOptionsExt;
        opts.custom_flags(libc::O_DIRECT);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (&mut opts, direct);
    opts.open(path)
}

/// [`open`] with [`open_file`] passed in, so tests can reject `O_DIRECT` on any
/// filesystem.
fn open_with(
    path: &Path,
    write: bool,
    direct: bool,
    open_file: impl Fn(OpenOptions, &Path, bool) -> io::Result<File>,
) -> io::Result<(File, bool)> {
    let mut opts = OpenOptions::new();
    if write {
        opts.write(true).create(true).truncate(true);
    } else {
        opts.read(true);
    }

    if direct {
        #[cfg(target_os = "linux")]
        {
            match open_file(opts.clone(), path, true) {
                Ok(f) => return Ok((f, true)),
                Err(e) if e.raw_os_error() == Some(libc::EINVAL) => {
                    tracing::warn!(
                        path = %path.display(),
                        error = %e,
                        "O_DIRECT unsupported for staging I/O; falling back to buffered"
                    );
                }
                Err(e) => return Err(e),
            }
        }
    }

    Ok((open_file(opts, path, false)?, false))
}

/// Open and pre-allocate a staging file for the fetch write path.
///
/// If `O_DIRECT` is actually in effect, the file is temporarily extended to a
/// [`DIO_ALIGN`]-multiple so the final sub-block tail can be written as a whole
/// aligned block. Call [`finish_write`] after all ranges complete to trim it
/// back to `true_len`.
pub(super) fn open_for_write(
    path: &Path,
    true_len: u64,
    want_direct: bool,
) -> io::Result<(File, bool)> {
    open_for_write_with(path, true_len, want_direct, open_file)
}

/// [`open_for_write`] with [`open_file`] passed in; see [`open_with`].
fn open_for_write_with(
    path: &Path,
    true_len: u64,
    want_direct: bool,
    open_file: impl Fn(OpenOptions, &Path, bool) -> io::Result<File>,
) -> io::Result<(File, bool)> {
    let (file, direct) = open_with(path, true, want_direct, open_file)?;
    let len = if direct {
        true_len.next_multiple_of(DIO_ALIGN)
    } else {
        true_len
    };
    file.set_len(len)?;
    Ok((file, direct))
}

/// Effective byte-range size for the fetch path.
///
/// O_DIRECT writes must start on [`DIO_ALIGN`] boundaries, so direct-mode range
/// starts are aligned by rounding the configured range size up. The configured
/// value is non-zero by type, so the rounded value remains non-zero.
pub(super) fn range_size(configured: u64, direct: bool) -> u64 {
    if direct {
        configured.next_multiple_of(DIO_ALIGN)
    } else {
        configured
    }
}

/// Trim any O_DIRECT padding and durably flush the staging file.
pub(super) fn finish_write(file: &File, true_len: u64, direct: bool) -> io::Result<()> {
    if direct {
        file.set_len(true_len)?;
    }
    file.sync_data()
}

/// Run the SHA-256 pass over a staging file on the blocking pool.
///
/// `want_direct` selects the read strategy: steady-state reads with `O_DIRECT`
/// so the verify pass does not pull the just-written bytes back into the
/// serving page cache; startup reads buffered to serve from the warm cache the
/// buffered write populated. Falls back to buffered if the filesystem rejects
/// `O_DIRECT`.
pub(super) async fn compute_staging_digest(
    path: &Path,
    verify_bytes: &metrics::Counter,
    want_direct: bool,
) -> io::Result<Sha256Digest> {
    let path = path.to_path_buf();
    let verify_bytes = verify_bytes.clone();
    tokio::task::spawn_blocking(move || compute_sha256(&path, &verify_bytes, want_direct))
        .await
        .map_err(|e| io::Error::other(format!("blocking verify task panicked: {e}")))?
}

fn compute_sha256(
    path: &Path,
    verify_bytes: &metrics::Counter,
    want_direct: bool,
) -> io::Result<Sha256Digest> {
    let (file, direct) = open(path, false, want_direct)?;
    if direct {
        hash_direct(&file, verify_bytes)
    } else {
        hash_buffered(file, verify_bytes)
    }
}

/// A heap buffer aligned to [`DIO_ALIGN`] for O_DIRECT transfers.
///
/// `Vec<u8>` makes no alignment guarantee, so O_DIRECT needs a dedicated
/// allocation (mirrors the read path's `AlignedBuf` in `brr-sstfile`). Used
/// both as a write source (fill the prefix, the zero tail becomes the final
/// block's padding) and as a read destination (`read_at` into the whole
/// buffer, hash the bytes returned).
pub(super) struct AlignedBuf {
    ptr: std::ptr::NonNull<u8>,
    cap: usize,
    layout: std::alloc::Layout,
}

impl AlignedBuf {
    /// Allocate a zeroed, [`DIO_ALIGN`]-aligned buffer of exactly `cap` bytes
    /// (`cap` a non-zero multiple of [`DIO_ALIGN`]). Zeroing makes write-tail
    /// padding deterministic rather than uninitialized.
    #[allow(unsafe_code)]
    pub(super) fn new(cap: usize) -> Self {
        debug_assert!(cap > 0 && cap.is_multiple_of(DIO_ALIGN as usize));
        let layout = std::alloc::Layout::from_size_align(cap, DIO_ALIGN as usize)
            .expect("valid O_DIRECT buffer layout");
        // SAFETY: layout has non-zero size (cap > 0).
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) };
        let ptr =
            std::ptr::NonNull::new(ptr).unwrap_or_else(|| std::alloc::handle_alloc_error(layout));
        Self { ptr, cap, layout }
    }

    /// The full buffer as a mutable slice — a `read_at` destination, or a fill
    /// target for the write path.
    #[allow(unsafe_code)]
    pub(super) fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: ptr is valid for `cap` bytes, zero-initialized in `new`.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.cap) }
    }

    /// The first `len` bytes — a pwrite source or the valid prefix of a read to
    /// hash. Panics if `len > cap`.
    #[allow(unsafe_code)]
    pub(super) fn as_slice(&self, len: usize) -> &[u8] {
        // Bound `len` by slicing the full buffer rather than by an assert: this
        // is a safe fn, and slice indexing is checked in every build profile, so
        // an oversized `len` panics instead of becoming an out-of-bounds read in
        // release builds (where a `debug_assert!` would compile out).
        // SAFETY: ptr is valid for `cap` bytes, all zero-initialized in `new`.
        let full = unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.cap) };
        &full[..len]
    }
}

impl Drop for AlignedBuf {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        // SAFETY: allocated with this exact layout in `new`.
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

// SAFETY: AlignedBuf uniquely owns its heap allocation with no aliasing, so it
// is safe to move to the blocking pool for the pread/pwrite.
#[allow(unsafe_code)]
unsafe impl Send for AlignedBuf {}

enum StagingWriterInner {
    Buffered { file: Arc<File> },
    Direct(DirectStagingWriter),
}

/// Per-range staging write strategy, chosen once from the effective direct-I/O
/// state so the fetch stream can use a single write path.
///
/// `Buffered` pwrites each chunk straight to its offset (zero-copy from the
/// transport's `Bytes`). `Direct` accumulates into [`DIO_BLOCK`]-aligned blocks
/// for `O_DIRECT`. Both dispatch the actual syscall to the blocking pool.
pub(super) struct StagingWriter {
    inner: StagingWriterInner,
}

impl StagingWriter {
    pub(super) fn new(file: Arc<File>, start_offset: u64, direct: bool) -> Self {
        let inner = if direct {
            StagingWriterInner::Direct(DirectStagingWriter::new(file, start_offset))
        } else {
            StagingWriterInner::Buffered { file }
        };
        Self { inner }
    }

    /// Write `chunk`. `offset` is the buffered path's pwrite position; the
    /// direct path tracks its own aligned offset and only asserts agreement.
    pub(super) async fn push<B>(&mut self, chunk: B, offset: u64) -> io::Result<()>
    where
        B: AsRef<[u8]> + Send + 'static,
    {
        match &mut self.inner {
            StagingWriterInner::Buffered { file } => {
                let file = file.clone();
                // pwrite at the range's offset on the blocking pool: write_all_at
                // can issue several syscalls for a large chunk, which would
                // otherwise block the runtime worker.
                tokio::task::spawn_blocking(move || -> io::Result<()> {
                    use std::os::unix::fs::FileExt;
                    file.write_all_at(chunk.as_ref(), offset)
                })
                .await
                .map_err(|e| io::Error::other(format!("blocking range-write task panicked: {e}")))?
            }
            StagingWriterInner::Direct(w) => {
                // The direct path writes at its internally tracked position; that
                // only matches the caller's `offset` while the stream stays
                // sequential and contiguous. Assert the coupling so a future
                // out-of-order or gap-skipping caller fails loudly instead of
                // silently reassembling the range at the wrong offsets.
                debug_assert_eq!(
                    offset,
                    w.offset + w.pending.len() as u64,
                    "direct-path chunk offset diverged from the writer's tracked position"
                );
                w.push(chunk.as_ref()).await
            }
        }
    }

    pub(super) async fn finish(self) -> io::Result<()> {
        match self.inner {
            StagingWriterInner::Buffered { .. } => Ok(()),
            StagingWriterInner::Direct(w) => w.finish().await,
        }
    }
}

/// Accumulates a range's streamed bytes and writes them to an O_DIRECT staging
/// file as [`DIO_ALIGN`]-aligned pwrites.
///
/// O_DIRECT requires every write's offset, length, and source buffer to be
/// block-aligned, but the object-store body arrives as arbitrary-sized chunks.
/// Bytes are buffered and flushed in whole [`DIO_BLOCK`] blocks as they fill.
/// The fetch path keeps range boundaries [`DIO_ALIGN`]-aligned, so a non-final
/// range never needs sub-block padding; the whole file's final tail is padded up
/// to [`DIO_ALIGN`] here and later trimmed by [`finish_write`].
struct DirectStagingWriter {
    file: Arc<File>,
    /// Next file offset to write at; always [`DIO_ALIGN`]-aligned.
    offset: u64,
    /// Bytes received but not yet written; `< DIO_BLOCK` after each push.
    pending: Vec<u8>,
}

impl DirectStagingWriter {
    fn new(file: Arc<File>, start_offset: u64) -> Self {
        Self {
            file,
            offset: start_offset,
            pending: Vec::with_capacity(DIO_BLOCK),
        }
    }

    /// Buffer a chunk, flushing any now-complete aligned blocks.
    async fn push(&mut self, chunk: &[u8]) -> io::Result<()> {
        self.pending.extend_from_slice(chunk);
        while self.pending.len() >= DIO_BLOCK {
            self.flush(DIO_BLOCK).await?;
        }
        Ok(())
    }

    /// Write the trailing bytes, padding the final block up to [`DIO_ALIGN`].
    /// A no-op for a range that ended on a block boundary.
    async fn finish(mut self) -> io::Result<()> {
        if !self.pending.is_empty() {
            let padded = (self.pending.len() as u64).next_multiple_of(DIO_ALIGN) as usize;
            self.flush(padded).await?;
        }
        Ok(())
    }

    /// pwrite `write_len` bytes (the buffered prefix, zero-padded to
    /// `write_len`) at the current offset on the blocking pool. `write_len`
    /// must be a non-zero multiple of [`DIO_ALIGN`].
    async fn flush(&mut self, write_len: usize) -> io::Result<()> {
        // The O_DIRECT contract this path upholds: every write's offset and
        // length are DIO_ALIGN multiples. This holds only because the fetch path
        // rounds range_size up to a DIO_ALIGN multiple (so each writer's start
        // offset is aligned) — assert it so a future change to that coupling
        // fails loudly instead of EINVAL'ing in prod.
        debug_assert!(
            self.offset.is_multiple_of(DIO_ALIGN) && (write_len as u64).is_multiple_of(DIO_ALIGN),
            "unaligned O_DIRECT write: offset={}, write_len={write_len}",
            self.offset
        );
        let take = write_len.min(self.pending.len());
        let mut buf = AlignedBuf::new(write_len);
        buf.as_mut_slice()[..take].copy_from_slice(&self.pending[..take]);
        self.pending.drain(..take);
        let file = self.file.clone();
        let offset = self.offset;
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            use std::os::unix::fs::FileExt;
            file.write_all_at(buf.as_slice(write_len), offset)
        })
        .await
        .map_err(|e| io::Error::other(format!("blocking direct-write task panicked: {e}")))??;
        self.offset += take as u64;
        Ok(())
    }
}

/// Hash `file` by preading [`DIO_BLOCK`]-aligned blocks into an aligned buffer.
///
/// The staging file is trimmed to its true size, so the final aligned read
/// returns a short count at EOF — we hash exactly the bytes returned. Offsets
/// stay block-aligned because every full read advances by [`DIO_BLOCK`] and a
/// short read (the tail) ends the loop, so we never issue an unaligned read.
///
/// Correct for any readable file (`O_DIRECT` only changes caching, not
/// `read_at` semantics), which is what makes it unit-testable without an
/// `O_DIRECT`-capable filesystem.
pub(super) fn hash_direct(
    file: &File,
    verify_bytes: &metrics::Counter,
) -> Result<Sha256Digest, io::Error> {
    use std::os::unix::fs::FileExt;

    use sha2::{Digest, Sha256};

    let size = file.metadata()?.len();
    let mut buf = AlignedBuf::new(DIO_BLOCK);
    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    while offset < size {
        let n = file.read_at(buf.as_mut_slice(), offset)?;
        if n == 0 {
            break; // unexpected early EOF; the digest mismatch will surface it
        }
        let valid = (n as u64).min(size - offset) as usize;
        hasher.update(buf.as_slice(valid));
        verify_bytes.increment(valid as u64);
        offset += valid as u64;
        if n < DIO_BLOCK {
            break; // tail block — stop before issuing an unaligned read
        }
    }
    Ok(Sha256Digest::from_hash(hasher.finalize()))
}

/// Hash `file` through a 256 KiB buffered reader (startup, or the O_DIRECT
/// fallback).
fn hash_buffered(file: File, verify_bytes: &metrics::Counter) -> io::Result<Sha256Digest> {
    use std::io::Read;

    use sha2::{Digest, Sha256};

    let mut reader = std::io::BufReader::with_capacity(DIO_BLOCK, file);
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; DIO_BLOCK];
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        verify_bytes.increment(n as u64);
    }
    Ok(Sha256Digest::from_hash(hasher.finalize()))
}

// These tests run under Miri, which checks the unsafe code in AlignedBuf.
// CI selects them by module path (`scripts/miri.sh`); update that filter
// if this module moves.
#[cfg(test)]
mod tests;
