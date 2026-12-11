//! Page-cache residency probing for the mmap fast path.
//!
//! Prefers `cachestat(2)` (Linux 6.5+) over `mincore(2)`, falling back when
//! `cachestat` is absent, denied by a sandbox, or blind on the filesystem
//! being measured (overlayfs). Availability is functionally probed once per
//! process by [`pagecache::cachestat_available`]; a process that knows which
//! filesystem it will measure should fix the answer at startup via
//! [`pagecache::probe_cachestat_in`] (brr's coordinator probes the data
//! directory).

use std::os::unix::io::RawFd;

use crate::pagecache;

use super::page_size;

/// Whether `cachestat(2)` is usable in this process, probed once.
///
/// Delegates to [`pagecache::cachestat_available`] so the functional probe and
/// its `OnceLock` are shared with the storage layer's use of the same syscall —
/// one probe per process, one implementation. When it reports `false` this
/// module falls back to `mincore(2)`.
pub(super) fn cachestat_available() -> bool {
    pagecache::cachestat_available()
}

/// Page-count threshold above which `mincore(2)` outperforms `cachestat(2)`.
///
/// Empirically measured at `/tmp/mincore-vs-cachestat-bench` (kernel 6.12,
/// aarch64, ext4): cachestat's syscall entry is cheaper (~149 ns base vs ~345
/// ns for mincore at 1 page), but its kernel-side per-page work is heavier
/// (~6.4 ns/page xarray scan + 5-counter tracking vs ~1.55 ns/page PTE walk).
/// The two curves cross around 50 pages; cachestat then regresses to ~58%
/// slower at 1 MB. Below the threshold we get the ~196 ns/probe win at BRR's
/// 4 KB block size; above it we fall back to mincore so a large `block_size`
/// (or non-block-sized probe) doesn't silently lose perf.
pub(super) const CACHESTAT_MAX_PAGES: u64 = 50;

/// Check whether all pages backing `mmap[offset..offset+len]` are resident in
/// the page cache. Returns `false` on any error or if any page is absent.
///
/// Both probes inspect the same page-cache state for the same file offsets, so
/// the residency answer (and the benign probe→read race documented at the call
/// sites) is identical either way. Dispatches between them on a page-count
/// crossover ([`CACHESTAT_MAX_PAGES`]) — `cachestat(2)` wins per-call for
/// small ranges, `mincore(2)` wins per-page for large ones.
pub(super) fn pages_resident(fd: RawFd, mmap: &memmap2::Mmap, offset: usize, len: usize) -> bool {
    if len == 0 {
        return true;
    }
    if cachestat_available() && page_count(offset, len) <= CACHESTAT_MAX_PAGES {
        cachestat_resident(fd, offset, len)
    } else {
        mincore_resident(mmap, offset, len)
    }
}

/// Number of pages spanning `[offset, offset+len)` after aligning the start
/// down to a page boundary — matches the per-probe range each backend covers.
#[inline]
fn page_count(offset: usize, len: usize) -> u64 {
    let ps = page_size();
    let start = offset & !(ps - 1);
    let end = offset + len;
    (end - start).div_ceil(ps) as u64
}

/// `cachestat(2)` residency check over `[offset, offset+len)` of `fd`.
///
/// Collapses the syscall's counters to the single bit the read fast path needs:
/// every page present. Returns `false` on any error, so a failed probe degrades
/// to an io_uring read rather than a wrong mmap hit.
///
/// Uses [`pagecache::cachestat_unchecked`] rather than
/// [`pagecache::cachestat_pages`]: callers on this path have already gated on
/// [`cachestat_available`], and re-checking would add a redundant `OnceLock` load
/// to every block read.
pub(super) fn cachestat_resident(fd: RawFd, offset: usize, len: usize) -> bool {
    if len == 0 {
        return true;
    }
    pagecache::cachestat_unchecked(fd, offset as u64, len as u64)
        .is_some_and(|cs| cs.fully_resident())
}

/// `mincore(2)` residency check — the pre-6.5 fallback.
///
/// Post-CVE-2019-5489, `mincore` only reveals page-cache residency for file
/// mappings the caller owns or can write — brr owns its own SST files, so this
/// holds; on a process that doesn't, it would under-report (safe-but-fewer-hits).
#[allow(unsafe_code)]
pub(super) fn mincore_resident(mmap: &memmap2::Mmap, offset: usize, len: usize) -> bool {
    if len == 0 {
        return true;
    }

    let ps = page_size();
    let base = mmap.as_ptr() as usize;

    let start_addr = (base + offset) & !(ps - 1);
    let end_addr = base + offset + len;
    let span = end_addr - start_addr;
    let num_pages = span.div_ceil(ps);

    // Stack-allocate for typical block sizes (≤ 8 pages = 32 KB at 4 KB pages).
    let mut stack_buf = [0u8; 8];
    let mut heap_buf;
    let out: &mut [u8] = if num_pages <= stack_buf.len() {
        &mut stack_buf[..num_pages]
    } else {
        heap_buf = vec![0u8; num_pages];
        &mut heap_buf[..]
    };

    // SAFETY: start_addr is page-aligned, span covers the mapped region,
    // and out has room for num_pages bytes.
    let rc = unsafe {
        libc::mincore(
            start_addr as *mut libc::c_void,
            span,
            out.as_mut_ptr() as *mut libc::c_uchar,
        )
    };

    if rc != 0 {
        return false;
    }

    out.iter().all(|&b| b & 1 != 0)
}
