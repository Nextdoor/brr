//! io_uring-based block reader with optional mmap fast path.
//!
//! When buffered I/O is used (no `O_DIRECT`), the reader also memory-maps the
//! file. On each read it probes page-cache residency — via `cachestat(2)` on
//! Linux 6.5+, falling back to `mincore(2)` on older kernels — to check whether
//! the block's pages are resident. If they are, the data is copied directly
//! from the mapping (a pure userspace memcpy — no syscall, no kernel
//! transition). Cache misses fall back to the async io_uring path so the
//! worker thread is never blocked on disk I/O.

use bytes::Bytes;

use crate::block_metrics::{record_block_read, CacheOutcome};
use crate::block_reader::BlockReader;
use crate::next_file_id;
use compio::buf::{BufResult, IoBuf, IoBufMut, SetLen};
use compio::io::AsyncReadAt;
use std::io;
use std::mem::MaybeUninit;
use std::os::unix::io::AsRawFd;
use std::path::Path;
use tracing::debug;

mod residency;

/// Minimum alignment that satisfies all Linux block devices (512-byte sectors).
/// Used as fallback when the real logical block size cannot be determined.
const MIN_DIRECT_IO_ALIGN: usize = 512;

/// Cached OS page size.
pub(super) fn page_size() -> usize {
    static PAGE_SIZE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PAGE_SIZE.get_or_init(rustix::param::page_size)
}

/// Block reader backed by `compio::fs::File`.
///
/// When `direct_io` is true, opens with `O_DIRECT` and uses aligned buffers.
/// When `direct_io` is false, also memory-maps the file and probes page-cache
/// residency (`cachestat(2)`, or `mincore(2)` pre-6.5) to serve resident reads
/// as a pure userspace memcpy, falling back to io_uring for cache misses.
///
/// `!Send` — must stay on the uring thread that created it.
pub struct UringBlockReader {
    file: compio::fs::File,
    size: u64,
    file_id: u64,
    direct_io: bool,
    /// O_DIRECT alignment in bytes (device logical block size).
    /// Only used when `direct_io` is true.
    alignment: usize,
    /// Memory mapping for the page-cache fast path.
    /// `Some` when `direct_io` is false and the file was successfully mapped.
    mmap: Option<memmap2::Mmap>,
    /// Present for production store readers; mappings remain worker-private.
    mmap_reclaimer: Option<crate::MmapReclaimer>,
}

impl UringBlockReader {
    /// Open an SST file for reading with auto-assigned file ID.
    pub async fn open<P: AsRef<Path>>(
        path: P,
        direct_io: bool,
        enable_mmap: bool,
    ) -> io::Result<Self> {
        let file_id = next_file_id();
        Self::open_inner(path, file_id, direct_io, enable_mmap, None).await
    }

    /// Open an SST file for reading with a caller-provided file ID.
    pub async fn open_with_id<P: AsRef<Path>>(
        path: P,
        file_id: u64,
        direct_io: bool,
        enable_mmap: bool,
    ) -> io::Result<Self> {
        Self::open_inner(path, file_id, direct_io, enable_mmap, None).await
    }

    /// Open a worker-private mapping whose destruction runs on the supplied
    /// control-plane reclaimer. The compio file descriptor remains worker-local.
    pub async fn open_with_reclaimer<P: AsRef<Path>>(
        path: P,
        file_id: u64,
        direct_io: bool,
        enable_mmap: bool,
        reclaimer: crate::MmapReclaimer,
    ) -> io::Result<Self> {
        Self::open_inner(path, file_id, direct_io, enable_mmap, Some(reclaimer)).await
    }

    async fn open_inner<P: AsRef<Path>>(
        path: P,
        file_id: u64,
        direct_io: bool,
        enable_mmap: bool,
        mmap_reclaimer: Option<crate::MmapReclaimer>,
    ) -> io::Result<Self> {
        let size = std::fs::metadata(path.as_ref())?.len();
        let alignment = if direct_io {
            let a = detect_alignment(path.as_ref());
            debug!(
                path = %path.as_ref().display(),
                alignment = a,
                "O_DIRECT alignment detected from device logical block size"
            );
            a
        } else {
            MIN_DIRECT_IO_ALIGN // unused, but set a sane default
        };

        // Finish fallible async work before mapping. Cancellation or an open
        // failure must not leave a bare Mmap to be dropped on this worker.
        let mut opts = compio::fs::OpenOptions::new();
        opts.read(true);
        if direct_io {
            opts.custom_flags(libc::O_DIRECT);
        }
        let file = opts.open(path.as_ref()).await?;

        // When using buffered I/O with mmap enabled, also memory-map the file
        // for the page-cache fast path. Mmap is pointless with O_DIRECT.
        //
        // Map from the descriptor io_uring already holds rather than opening
        // the path a second time: a second open could fail on its own (e.g.
        // EMFILE near RLIMIT_NOFILE) and abort a reader whose io_uring fd is
        // perfectly usable. With one descriptor, every mmap failure takes the
        // io_uring-only fallback below, and the mapping is guaranteed to be of
        // the same inode io_uring reads. The mapping holds its own reference to
        // the file, so it does not depend on `file` staying open.
        let mmap = if enable_mmap && !direct_io && size > 0 {
            // SAFETY: the file is read-only and not modified while mapped.
            #[allow(unsafe_code)]
            match unsafe { memmap2::MmapOptions::new().map(file.as_raw_fd()) } {
                Ok(m) => {
                    // Tell the kernel we'll access randomly — disable readahead.
                    // Advisory hint only — deliberately ignore the result. A
                    // failed hint must never turn into a failed open, and the
                    // raw madvise call this replaces discarded its return
                    // value the same way.
                    let _ = m.advise(memmap2::Advice::Random);
                    Some(m)
                }
                Err(e) => {
                    debug!(
                        path = %path.as_ref().display(),
                        error = %e,
                        "mmap failed, will use io_uring only"
                    );
                    None
                }
            }
        } else {
            None
        };

        // Tell the kernel we'll read randomly — disable readahead on this fd.
        // Mirrors the mmap path's MADV_RANDOM. Only meaningful for buffered I/O;
        // O_DIRECT bypasses the page cache, so the hint is a no-op there.
        if !direct_io {
            // Advisory hint only — deliberately ignore the result. posix_fadvise
            // can fail on some filesystems/file types (tmpfs, network/overlay
            // mounts), and a failed hint must never turn into a failed open. Do
            // NOT propagate with `?`. `len = None` covers the whole file,
            // matching the previous `len = 0`.
            let _ = rustix::fs::fadvise(&file, 0, None, rustix::fs::Advice::Random);
        }

        Ok(Self {
            file,
            size,
            file_id,
            direct_io,
            alignment,
            mmap,
            mmap_reclaimer,
        })
    }
}

impl Drop for UringBlockReader {
    fn drop(&mut self) {
        if let Some(reclaimer) = &self.mmap_reclaimer {
            if let Some(mapping) = self.mmap.take() {
                reclaimer.retire(mapping, self.file_id);
            }
        }
    }
}

/// Detect the required O_DIRECT alignment for the device underlying `path`.
///
/// On Linux, O_DIRECT requires alignment to the device's logical sector size.
/// We query it via `BLKSSZGET` ioctl on the block device, falling back to
/// [`MIN_DIRECT_IO_ALIGN`] (512) if detection fails. This matches RocksDB's
/// approach in `env_posix.cc` (`GetRequiredBufferAlignment()`).
///
/// Note: `fstatfs` `f_bsize` returns the *filesystem* block size (typically 4096
/// for ext4/xfs), which is larger than the required O_DIRECT alignment on most
/// devices with 512-byte logical sectors.
fn detect_alignment(path: &Path) -> usize {
    // Find the block device for this path by stat'ing it.
    let Ok(metadata) = std::fs::metadata(path) else {
        return MIN_DIRECT_IO_ALIGN;
    };
    use std::os::unix::fs::MetadataExt;
    let dev = metadata.dev();

    // Construct the /sys/dev/block/MAJ:MIN/queue/logical_block_size path.
    let major = libc::major(dev);
    let minor = libc::minor(dev);

    // Try direct device first, then parent (for partitions like nvme0n1p1 → nvme0n1).
    let paths = [
        format!("/sys/dev/block/{major}:{minor}/queue/logical_block_size"),
        format!("/sys/dev/block/{major}:{minor}/../queue/logical_block_size"),
    ];
    for sysfs_path in &paths {
        if let Some(size) = read_sysfs_block_size(sysfs_path) {
            return size;
        }
    }

    MIN_DIRECT_IO_ALIGN
}

/// Read a sysfs file, parse as `usize`, and validate as a usable block size.
fn read_sysfs_block_size(path: &str) -> Option<usize> {
    let size: usize = std::fs::read_to_string(path).ok()?.trim().parse().ok()?;
    (size > 0 && size.is_power_of_two() && size >= MIN_DIRECT_IO_ALIGN).then_some(size)
}

/// Aligned buffer for O_DIRECT I/O with correct alloc/dealloc pairing.
///
/// Allocates via [`std::alloc::alloc`] with the exact alignment needed for
/// O_DIRECT, routing through jemalloc's per-thread cache (tcache) so
/// aligned blocks are recycled on the hot read path. Stores the [`Layout`]
/// so [`Drop`] calls [`std::alloc::dealloc`] with the matching layout.
///
/// Implements `compio::buf::{IoBuf, IoBufMut, SetLen}` so it can be passed
/// directly to `File::read_at`.
///
/// [`Layout`]: std::alloc::Layout
struct AlignedBuf {
    ptr: *mut u8,
    /// Number of initialized bytes (advanced by the kernel after read).
    init: usize,
    layout: std::alloc::Layout,
}

impl AlignedBuf {
    /// Allocate an aligned, uninitialized buffer.
    ///
    /// `len` is rounded up to the next multiple of `align`. The buffer
    /// starts with zero initialized bytes — compio's `SetLen::set_len()`
    /// advances the length after the kernel write completes.
    #[allow(unsafe_code)]
    fn new(len: usize, align: usize) -> Self {
        if len == 0 {
            return Self {
                ptr: std::ptr::NonNull::dangling().as_ptr(),
                init: 0,
                layout: std::alloc::Layout::from_size_align(0, align).expect("invalid alignment"),
            };
        }
        let aligned_len = (len + align - 1) & !(align - 1);
        let layout =
            std::alloc::Layout::from_size_align(aligned_len, align).expect("invalid alignment");
        // SAFETY: layout has non-zero size (aligned_len > 0).
        let ptr = unsafe { std::alloc::alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self {
            ptr,
            init: 0,
            layout,
        }
    }
}

impl Drop for AlignedBuf {
    #[allow(unsafe_code)]
    fn drop(&mut self) {
        if self.layout.size() > 0 {
            // SAFETY: ptr was allocated with this exact layout in `new()`.
            unsafe { std::alloc::dealloc(self.ptr, self.layout) };
        }
    }
}

// SAFETY: AlignedBuf exclusively owns its heap allocation with no
// aliasing or shared mutable state. `Send` is required by
// `Bytes::from_owner` (the resulting `Bytes` may be sent to or
// dropped from another thread).
#[allow(unsafe_code)]
unsafe impl Send for AlignedBuf {}

impl std::ops::Deref for AlignedBuf {
    type Target = [u8];
    #[allow(unsafe_code)]
    fn deref(&self) -> &[u8] {
        // SAFETY: ptr is valid for `init` initialized bytes after read_at.
        unsafe { std::slice::from_raw_parts(self.ptr, self.init) }
    }
}

impl AsRef<[u8]> for AlignedBuf {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

// AlignedBuf owns a stable heap allocation. The pointer does not change when
// the struct is moved, satisfying compio's buffer stability contract.
#[allow(unsafe_code)]
impl IoBuf for AlignedBuf {
    fn as_init(&self) -> &[u8] {
        // SAFETY: ptr is valid for `init` initialized bytes after read_at.
        unsafe { std::slice::from_raw_parts(self.ptr, self.init) }
    }
}

// SAFETY: set_len is only called by compio after the kernel has written that
// many bytes into our buffer (compio's `map_advanced` after a completed read).
#[allow(unsafe_code)]
impl SetLen for AlignedBuf {
    unsafe fn set_len(&mut self, len: usize) {
        debug_assert!(
            len <= self.layout.size(),
            "set_len({len}) exceeds buffer capacity ({})",
            self.layout.size()
        );
        self.init = len;
    }
}

#[allow(unsafe_code)]
impl IoBufMut for AlignedBuf {
    fn as_uninit(&mut self) -> &mut [MaybeUninit<u8>] {
        // SAFETY: ptr is valid for the full aligned allocation (`layout.size()`
        // bytes). compio reads into this region and then advances `init` via
        // `SetLen::set_len`.
        unsafe {
            std::slice::from_raw_parts_mut(self.ptr as *mut MaybeUninit<u8>, self.layout.size())
        }
    }
}

impl BlockReader for UringBlockReader {
    async fn read_exact_at(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let (result, outcome, fetch) = self.read_dispatch(offset, len).await;
        // Count every read (incl. failures) so the rate stays trustworthy; size
        // and fetch latency are recorded only on success.
        record_block_read(len, fetch, outcome, result.is_ok());
        result
    }

    fn file_size(&self) -> u64 {
        self.size
    }

    fn file_id(&self) -> u64 {
        self.file_id
    }

    fn resident_slice(&self, offset: u64, len: usize) -> Option<&[u8]> {
        // O_DIRECT bypasses the page cache, so there is never an mmap to borrow.
        if self.direct_io {
            return None;
        }
        let mmap = self.mmap.as_ref()?;
        let start = offset as usize;
        let end = start.checked_add(len)?;
        if end <= mmap.len() && residency::pages_resident(self.file.as_raw_fd(), mmap, start, len) {
            Some(&mmap[start..end])
        } else {
            None
        }
    }
}

impl UringBlockReader {
    /// Dispatch a read to the appropriate backend, returning the data, the
    /// cache outcome, and — for misses — the io_uring fetch duration. A mmap
    /// hit is an untimed userspace memcpy (`None`); only the I/O paths start a
    /// timer, so the hit path never touches `quanta`. Errors are returned
    /// as-is, paired with the outcome that was attempted.
    async fn read_dispatch(
        &self,
        offset: u64,
        len: usize,
    ) -> (io::Result<Bytes>, CacheOutcome, Option<std::time::Duration>) {
        if self.direct_io {
            // O_DIRECT bypasses the page cache entirely — never an mmap hit.
            let timer = quanta::Instant::now();
            let result = self.direct_read(offset, len).await;
            (result, CacheOutcome::Miss, Some(timer.elapsed()))
        } else if let Some(ref mmap) = self.mmap {
            // Buffered I/O with mmap fast path.
            let start = offset as usize;
            let end = start + len;

            if end <= mmap.len()
                && residency::pages_resident(self.file.as_raw_fd(), mmap, start, len)
            {
                // Page-cache hit: pure userspace memcpy, no kernel transition,
                // not timed.
                (
                    Ok(Bytes::copy_from_slice(&mmap[start..end])),
                    CacheOutcome::Hit,
                    None,
                )
            } else {
                // Page-cache miss (or range check fail): time the async io_uring
                // read — this is the fetch latency operators care about. The
                // mmap fast path re-engages on the next read of these pages once
                // the residency probe sees them resident in the page cache, which
                // this read populates; no extra fault-in is needed here.
                let timer = quanta::Instant::now();
                let result = self.uring_buffered_read(offset, len).await;
                (result, CacheOutcome::Miss, Some(timer.elapsed()))
            }
        } else {
            // Buffered I/O without mmap (fallback if mmap failed at open).
            let timer = quanta::Instant::now();
            let result = self.uring_buffered_read(offset, len).await;
            (result, CacheOutcome::Miss, Some(timer.elapsed()))
        }
    }

    /// O_DIRECT aligned read: aligned buffer, aligned offset, aligned length.
    async fn direct_read(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let align = self.alignment;
        let aligned_offset = offset & !(align as u64 - 1);
        let prefix = (offset - aligned_offset) as usize;
        let total = prefix + len;

        let buf = AlignedBuf::new(total, align);
        let BufResult(result, buf) = self.file.read_at(buf, aligned_offset).await;

        match result {
            Ok(bytes_read) if bytes_read >= total => {
                // Zero-copy: wrap the AlignedBuf in Bytes and sub-slice.
                // The AlignedBuf stays alive until all Bytes handles drop.
                // Fully-qualified `Bytes::slice` so it does not resolve to
                // compio's by-value `IoBuf::slice` (which is in scope here).
                let full = Bytes::from_owner(buf);
                Ok(Bytes::slice(&full, prefix..prefix + len))
            }
            Ok(bytes_read) => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "short read: needed {len} bytes at offset {offset}, got {} (aligned read: {bytes_read}/{})",
                    bytes_read.saturating_sub(prefix),
                    buf.buf_len()
                ),
            )),
            Err(e) => Err(e),
        }
    }

    /// Buffered I/O read via io_uring (no alignment requirements).
    async fn uring_buffered_read(&self, offset: u64, len: usize) -> io::Result<Bytes> {
        let buf = Vec::with_capacity(len);
        let BufResult(result, buf) = self.file.read_at(buf, offset).await;
        let bytes_read = result?;
        if bytes_read < len {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("short read: needed {len} bytes at offset {offset}, got {bytes_read}"),
            ));
        }
        Ok(Bytes::from(buf))
    }
}

// Most io_uring reader tests submit real kernel I/O (io_uring, mincore,
// cachestat, O_DIRECT, sysfs) that Miri can't execute — those carry
// #[cfg_attr(miri, ignore)]. The AlignedBuf tests are pure `std::alloc` with
// manual alignment and Drop, exactly the unsafe code Miri is here to check, so
// they run under Miri.
#[cfg(test)]
mod tests;
