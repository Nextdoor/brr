//! Page-cache measurement and advisory hints.
//!
//! Two capabilities, both thin wrappers over kernel interfaces that other
//! crates need but should not re-implement:
//!
//! - **Measurement** — `cachestat(2)` (Linux 6.5+) reports, for a byte range of
//!   a plain file descriptor, how many of its pages are currently cached. Unlike
//!   `mincore(2)` it needs no mapping, so it works on files nobody has mmap'd.
//!   [`crate::uring_reader`]'s residency fast path builds its boolean
//!   "is this block resident" answer on top of [`cachestat_pages`].
//! - **Hints** — `posix_fadvise(2)` requests, per descriptor, that the kernel
//!   populate a range ([`advise_willneed`]) or widen its readahead window
//!   ([`advise_sequential`]).
//!
//! Hints are per-`struct file`, not per-inode: a `FADV_RANDOM` descriptor
//! elsewhere in the process does not suppress a `WILLNEED` issued here, and the
//! pages this module populates land in the inode's shared page cache where any
//! other descriptor or mapping of the same file will find them.
//!
//! Everything here is best-effort. `cachestat` is absent before Linux 6.5,
//! can be denied by a sandbox, and on stacked filesystems (overlayfs — every
//! container rootfs) succeeds while reporting zero cached pages, because the
//! page cache is accounted to the backing inode rather than the overlay file's
//! mapping. Availability is therefore a property of a *filesystem*, not just
//! the kernel: [`probe_cachestat_in`] lets the process fix the answer to the
//! filesystem it will actually measure. `posix_fadvise` fails on some
//! filesystems and file types (tmpfs, network and overlay mounts). Failures
//! are logged at `debug!` and swallowed: an advisory call must never turn into
//! a caller-visible error.

use std::path::Path;

#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;
use std::os::unix::io::RawFd;

/// Cached OS page size.
pub fn page_size() -> usize {
    static PAGE_SIZE: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *PAGE_SIZE.get_or_init(rustix::param::page_size)
}

/// Page-cache counters for a byte range, as reported by `cachestat(2)`.
///
/// Only the fields with callers are exposed; the syscall also reports dirty and
/// writeback counts, which are meaningless for the read-only SST files brr
/// serves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheStat {
    /// Pages of the probed range currently resident in the page cache.
    pub nr_cache: u64,
    /// Pages of the probed range evicted recently enough that the kernel still
    /// tracks them. A high value is the kernel reporting that this file's
    /// working set is thrashing — useful as a "back off, this node is
    /// oversubscribed" signal.
    pub nr_recently_evicted: u64,
    /// Total pages spanned by the probed range, so callers can compare
    /// `nr_cache` against it without recomputing the page math.
    pub nr_pages: u64,
}

impl CacheStat {
    /// Whether every page in the probed range is resident.
    pub fn fully_resident(&self) -> bool {
        self.nr_cache == self.nr_pages
    }

    /// Resident bytes, approximated as `nr_cache * page_size`. The final page of
    /// a file is counted whole, so this can exceed the file's length by less
    /// than one page.
    pub fn resident_bytes(&self) -> u64 {
        self.nr_cache.saturating_mul(page_size() as u64)
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use super::{page_size, CacheStat};
    use linux_raw_sys::general::{__NR_cachestat, cachestat, cachestat_range};
    use std::os::unix::io::{AsRawFd, RawFd};
    use tracing::debug;

    fn zero_cachestat() -> cachestat {
        cachestat {
            nr_cache: 0,
            nr_dirty: 0,
            nr_writeback: 0,
            nr_evicted: 0,
            nr_recently_evicted: 0,
        }
    }

    /// Raw `cachestat(2)` over a page-aligned span. Returns `None` on any error.
    pub(super) fn cachestat_pages(fd: RawFd, offset: u64, len: u64) -> Option<CacheStat> {
        if len == 0 {
            return Some(CacheStat {
                nr_cache: 0,
                nr_recently_evicted: 0,
                nr_pages: 0,
            });
        }
        let ps = page_size() as u64;
        let start = offset & !(ps - 1);
        let end = offset.checked_add(len)?;
        let span = end - start;
        let nr_pages = span.div_ceil(ps);

        let range = cachestat_range {
            off: start,
            len: span,
        };
        let mut cs = zero_cachestat();
        // SAFETY: `fd` is a valid descriptor supplied by the caller; `range` and
        // `cs` are valid local storage of the sizes the kernel expects.
        #[allow(unsafe_code)]
        let rc = unsafe {
            libc::syscall(
                __NR_cachestat as libc::c_long,
                fd as libc::c_uint,
                &range as *const cachestat_range,
                &mut cs as *mut cachestat,
                0u32,
            )
        };
        if rc != 0 {
            return None;
        }
        Some(CacheStat {
            nr_cache: cs.nr_cache,
            nr_recently_evicted: cs.nr_recently_evicted,
            nr_pages,
        })
    }

    /// The settled availability answer, written once by whichever probe runs
    /// first ([`super::probe_cachestat_in`] or [`super::cachestat_available`]'s
    /// lazy default).
    pub(super) static AVAIL: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

    /// Functional probe of `cachestat(2)` usability against the filesystem
    /// holding `dir`.
    ///
    /// A kernel-version check is not enough — a sandbox can admit the syscall
    /// yet deny the call (EPERM/EOPNOTSUPP). A successful call is not enough
    /// either: on stacked filesystems (overlayfs — every container rootfs,
    /// including the file behind `/proc/self/exe`) the syscall succeeds but
    /// reports zero cached pages, because the page cache is accounted to the
    /// backing inode rather than the overlay file's mapping. So the probe must
    /// run where measurement will actually happen: it creates a short-lived
    /// file in `dir`, dirties one page (a dirty page is by definition
    /// resident), and requires the syscall to see it. Logs the failure mode at
    /// `debug!` so operators can distinguish "kernel < 6.5 or syscall blocked"
    /// from "filesystem hides page-cache accounting".
    pub(super) fn probe_dir(dir: &std::path::Path) -> bool {
        use std::io::Write;

        let path = dir.join(format!(".brr-cachestat-probe.{}", std::process::id()));
        let mut file = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(f) => f,
            Err(e) => {
                debug!(dir = %dir.display(), error = %e, "cachestat probe: cannot create probe file");
                return false;
            }
        };
        // Unlink immediately: the open descriptor keeps the inode and its page
        // cache alive, and nothing is left behind if the process dies mid-probe.
        let _ = std::fs::remove_file(&path);

        let ps = page_size();
        if let Err(e) = file.write_all(&vec![0x5au8; ps]) {
            debug!(dir = %dir.display(), error = %e, "cachestat probe: cannot write probe file");
            return false;
        }
        match cachestat_pages(file.as_raw_fd(), 0, ps as u64) {
            Some(cs) if cs.nr_cache >= 1 => true,
            Some(cs) => {
                debug!(
                    dir = %dir.display(),
                    nr_cache = cs.nr_cache,
                    "cachestat probe: syscall succeeded but saw no cached pages; \
                     the filesystem does not surface page-cache accounting (overlayfs?)"
                );
                false
            }
            None => {
                debug!(
                    dir = %dir.display(),
                    errno = std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
                    "cachestat probe: syscall failed (kernel < 6.5 or seccomp-denied)"
                );
                false
            }
        }
    }

    /// `posix_fadvise` with the given advice, logging and swallowing failures.
    ///
    /// `posix_fadvise` is the unusual syscall that returns the errno value
    /// directly rather than `-1` plus `errno`, so the return code *is* the errno
    /// to log — do not reach for `Error::last_os_error()` here.
    pub(super) fn advise(
        file: &std::fs::File,
        offset: u64,
        len: u64,
        advice: libc::c_int,
        advice_name: &'static str,
        path: &std::path::Path,
    ) {
        #[allow(unsafe_code)]
        let ret = unsafe {
            libc::posix_fadvise(
                file.as_raw_fd(),
                offset as libc::off_t,
                len as libc::off_t,
                advice,
            )
        };
        if ret != 0 {
            debug!(
                errno = ret,
                advice = advice_name,
                offset,
                len,
                path = %path.display(),
                "posix_fadvise failed"
            );
        }
    }
}

/// Whether `cachestat(2)` measurement is available in this process.
///
/// Availability is per-filesystem, not per-kernel (see [`probe_cachestat_in`]),
/// so a process that measures a specific directory should call
/// [`probe_cachestat_in`] at startup, before anything reads this. When nothing
/// has probed yet, defaults to probing the system temp directory — the best
/// guess available without a caller-supplied path.
///
/// Always `false` off Linux. Callers must treat `false` as "no measurement
/// available" and degrade rather than assuming zero resident pages.
pub fn cachestat_available() -> bool {
    #[cfg(target_os = "linux")]
    {
        *imp::AVAIL.get_or_init(|| imp::probe_dir(&std::env::temp_dir()))
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

/// Probe `cachestat(2)` usability against the filesystem holding `dir`, fixing
/// the process-wide availability answer to the result.
///
/// Call this once at startup with the directory whose files the process will
/// actually measure (brr passes its data directory). It matters because
/// availability is a property of the filesystem, not just the kernel: on
/// overlayfs — every container rootfs, including the binary behind
/// `/proc/self/exe` — the syscall succeeds but reports zero cached pages, so a
/// probe against the wrong filesystem disables measurement that works fine on
/// the data volume, or reports it working when the data filesystem cannot
/// surface it.
///
/// Idempotent: the first probe (including [`cachestat_available`]'s lazy
/// default) wins, and later calls return the settled answer.
pub fn probe_cachestat_in(dir: &Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        *imp::AVAIL.get_or_init(|| imp::probe_dir(dir))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        false
    }
}

/// Page-cache counters for `[offset, offset + len)` of `fd`.
///
/// `offset` is aligned down to a page boundary, so the probed span may start
/// slightly before `offset`. Returns `None` when the syscall is unavailable or
/// fails; callers decide whether that means "skip" or "assume cold".
pub fn cachestat_pages(fd: RawFd, offset: u64, len: u64) -> Option<CacheStat> {
    #[cfg(target_os = "linux")]
    {
        if !cachestat_available() {
            return None;
        }
        imp::cachestat_pages(fd, offset, len)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (fd, offset, len);
        None
    }
}

/// Like [`cachestat_pages`] but without the per-call availability check.
///
/// For hot paths whose caller has already gated on [`cachestat_available`]; the
/// check is only a `OnceLock` load, but on a per-block-read path even that is
/// worth not repeating. Returns `None` on any error, including "syscall absent",
/// so calling it ungated is safe if wasteful.
pub fn cachestat_unchecked(fd: RawFd, offset: u64, len: u64) -> Option<CacheStat> {
    #[cfg(target_os = "linux")]
    {
        imp::cachestat_pages(fd, offset, len)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (fd, offset, len);
        None
    }
}

/// Resident bytes of a whole file, or `None` if it cannot be measured.
///
/// Convenience wrapper for the common "how much of this file is cached right
/// now" question. `len` is the file's length; pass the value from a prior
/// `metadata()` call rather than paying for another `stat`.
pub fn resident_bytes(file: &std::fs::File, len: u64) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        cachestat_pages(file.as_raw_fd(), 0, len).map(|cs| cs.resident_bytes().min(len))
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, len);
        None
    }
}

/// Ask the kernel to populate `[offset, offset + len)` of `file` in the page
/// cache (`POSIX_FADV_WILLNEED`).
///
/// Advisory and asynchronous: this queues readahead and returns immediately,
/// and the kernel is free to drop the request under memory pressure. That makes
/// it self-throttling — the right primitive for warming a cache we do not want
/// to thrash — but it also means "advised" is not "resident". Pass a bounded
/// `len`; a zero length would mean "to end of file" and defeat any pacing the
/// caller is doing.
pub fn advise_willneed(file: &std::fs::File, offset: u64, len: u64, path: &Path) {
    #[cfg(target_os = "linux")]
    {
        if len == 0 {
            return;
        }
        imp::advise(
            file,
            offset,
            len,
            libc::POSIX_FADV_WILLNEED,
            "willneed",
            path,
        );
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, offset, len, path);
    }
}

/// Declare sequential access over the whole file (`POSIX_FADV_SEQUENTIAL`),
/// which widens this descriptor's readahead window above the device default.
///
/// Worth issuing once before a run of [`advise_willneed`] calls on the same
/// descriptor: the forced readahead each `WILLNEED` performs is more efficient
/// with a larger window. Affects only this descriptor's readahead state, never
/// the shared page cache or any other descriptor.
pub fn advise_sequential(file: &std::fs::File, path: &Path) {
    #[cfg(target_os = "linux")]
    {
        imp::advise(file, 0, 0, libc::POSIX_FADV_SEQUENTIAL, "sequential", path);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (file, path);
    }
}

#[cfg(test)]
pub(crate) mod tests;
