use std::io::Write;
use std::os::unix::io::AsRawFd;

use super::*;

/// Write `len` bytes to a temp file and return it open for reading.
fn temp_file_with_bytes(len: usize) -> (tempfile::NamedTempFile, std::fs::File) {
    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    let data = vec![0x5au8; len];
    tmp.write_all(&data).unwrap();
    tmp.flush().unwrap();
    let file = std::fs::File::open(tmp.path()).unwrap();
    (tmp, file)
}

#[test]
fn test_page_size_is_sane() {
    let ps = page_size();
    assert!(ps >= 4096, "page size {ps} implausibly small");
    assert!(ps.is_power_of_two(), "page size {ps} not a power of two");
}

/// `cachestat(2)`'s cached-page count, without going through the wrapper under
/// test. `None` when the kernel lacks the call or a sandbox denies it.
fn raw_cachestat(file: &std::fs::File, offset: u64, len: u64) -> Option<u64> {
    let range = [offset, len];
    let mut counters = [0u64; 5];
    // SAFETY: `range` and `counters` have the layout of the kernel's
    // `cachestat_range` and `cachestat`, and both outlive the call.
    #[allow(unsafe_code)]
    let rc = unsafe {
        // cachestat has number 451 on every architecture.
        libc::syscall(
            451,
            file.as_raw_fd(),
            range.as_ptr(),
            counters.as_mut_ptr(),
            0u32,
        )
    };
    if rc == 0 {
        return Some(counters[0]);
    }
    let err = std::io::Error::last_os_error();
    assert!(
        matches!(err.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)),
        "cachestat: {err}"
    );
    None
}

/// An in-memory file of `pages` pages where only page `cached` was written, so
/// only that page is in the page cache.
///
/// Unlike a file in the temp directory, `cachestat(2)` can see it wherever the
/// kernel has the call: overlayfs reports no cached pages.
pub(crate) fn file_with_one_cached_page(pages: usize, cached: usize) -> std::fs::File {
    use std::os::unix::fs::FileExt;
    use std::os::unix::io::FromRawFd;

    // SAFETY: the name is a valid C string.
    #[allow(unsafe_code)]
    let fd = unsafe { libc::memfd_create(c"brr-test".as_ptr(), libc::MFD_CLOEXEC) };
    assert!(fd >= 0, "memfd_create: {}", std::io::Error::last_os_error());
    // SAFETY: `fd` was just created and nothing else owns it.
    #[allow(unsafe_code)]
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    let ps = page_size();
    file.set_len((pages * ps) as u64).unwrap();
    file.write_all_at(&vec![0x5a; ps], (cached * ps) as u64)
        .unwrap();
    file
}

/// Whether the kernel has `cachestat(2)`, decided without the wrapper. Says so
/// when it does not, because the calling test then checks nothing.
pub(crate) fn kernel_has_cachestat() -> bool {
    let supported = raw_cachestat(&file_with_one_cached_page(1, 0), 0, 1).is_some();
    if !supported {
        eprintln!("SKIPPED: this kernel or sandbox has no cachestat(2)");
    }
    supported
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_counts_cached_pages() {
    if !kernel_has_cachestat() {
        return;
    }
    let file = file_with_one_cached_page(3, 1);
    let ps = page_size() as u64;
    // (offset, length, pages in the range, cached pages)
    for (offset, len, pages, cached) in [
        (0, ps, 1, 0),
        (ps, ps, 1, 1),
        (2 * ps, ps, 1, 0),
        (0, 3 * ps, 3, 1),
        // One byte on each side of a page boundary.
        (ps - 1, 2, 2, 1),
        (ps + 1, 1, 1, 1),
    ] {
        let cs = cachestat_unchecked(file.as_raw_fd(), offset, len).unwrap();
        let case = format!("{len} bytes at {offset}: {cs:?}");
        assert_eq!((cs.nr_pages, cs.nr_cache), (pages, cached), "{case}");
        assert_eq!(cs.fully_resident(), pages == cached, "{case}");
        assert_eq!(cs.resident_bytes(), cached * ps, "{case}");
    }
}

/// The availability probe agrees with a direct call on the same filesystem,
/// both where cached pages are visible and where they are not (overlayfs).
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_availability_probe_matches_the_filesystem() {
    for parent in [std::env::temp_dir(), "/dev/shm".into()] {
        // The probe file's name is fixed per process, so probing `parent` itself
        // could collide with another test's probe.
        let dir = tempfile::tempdir_in(&parent).unwrap();
        let mut file = tempfile::tempfile_in(&dir).unwrap();
        file.write_all(&vec![0x5a; page_size()]).unwrap();
        let visible = raw_cachestat(&file, 0, page_size() as u64).is_some_and(|n| n >= 1);
        assert_eq!(imp::probe_dir(dir.path()), visible, "{}", parent.display());
    }
}

/// The explicit directory probe and the lazy default settle the same
/// process-wide answer: whichever ran first wins, and later calls agree.
/// (Both probe the temp filesystem here, so the value itself must match too.)
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_probe_in_dir_is_idempotent_with_default() {
    let probed = probe_cachestat_in(&std::env::temp_dir());
    assert_eq!(probed, cachestat_available());
    assert_eq!(probed, probe_cachestat_in(&std::env::temp_dir()));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_pages_zero_length_is_empty() {
    // No syscall is made, so this holds on every kernel.
    let (tmp, file) = temp_file_with_bytes(4096);
    let cs = cachestat_unchecked(file.as_raw_fd(), 0, 0).expect("zero-length probe must not fail");
    assert_eq!(cs.nr_pages, 0);
    assert_eq!(cs.nr_cache, 0);
    assert!(cs.fully_resident(), "an empty range is trivially resident");
    drop(tmp);
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_pages_bad_fd_returns_none() {
    // -1 is never a valid descriptor; the syscall must fail and we must report
    // None rather than fabricating a count.
    assert!(cachestat_unchecked(-1, 0, 4096).is_none());
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_resident_bytes_is_capped_to_file_len() {
    if !cachestat_available() {
        eprintln!("SKIPPED: cachestat(2) cannot see the temp directory's cached pages");
        return;
    }
    // A file shorter than one page: nr_cache * page_size would overstate it, so
    // the wrapper must clamp to the real length.
    let (tmp, file) = temp_file_with_bytes(100);
    if let Some(bytes) = resident_bytes(&file, 100) {
        assert!(bytes <= 100, "resident_bytes {bytes} exceeded file len 100");
    }
    drop(tmp);
}

/// Manual proof that a `WILLNEED` pass actually populates the page cache.
///
/// Not asserted in CI: the effect depends on the filesystem honouring the hint
/// and on the kernel not reclaiming under whatever pressure the test host is
/// already under. Prints before/after residency instead, following the
/// `brr-sstdb/tests/alignment_proof.rs` precedent.
///
/// Run with:
/// `cargo test -p brr-sstfile --release -- pagecache::tests::proof_willneed --ignored --nocapture`
#[test]
#[ignore = "measurement-dependent; run manually with --nocapture"]
fn proof_willneed_populates_page_cache() {
    if !cachestat_available() {
        println!("cachestat unavailable — cannot measure");
        return;
    }
    const LEN: usize = 8 * 1024 * 1024;
    let (tmp, _written) = temp_file_with_bytes(LEN);
    let path = tmp.path().to_path_buf();

    // Best-effort eviction so the "before" reading is meaningful.
    {
        let f = std::fs::File::open(&path).unwrap();
        #[allow(unsafe_code)]
        unsafe {
            use std::os::unix::io::AsRawFd;
            libc::posix_fadvise(f.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED);
        }
    }

    let file = std::fs::File::open(&path).unwrap();
    let before = cachestat_pages(file.as_raw_fd(), 0, LEN as u64).unwrap();
    advise_sequential(&file, &path);
    advise_willneed(&file, 0, LEN as u64, &path);
    // WILLNEED is asynchronous; give the queued readahead a moment to land.
    std::thread::sleep(std::time::Duration::from_millis(200));
    let after = cachestat_pages(file.as_raw_fd(), 0, LEN as u64).unwrap();

    println!(
        "willneed proof over {} MiB: before nr_cache={}/{} after nr_cache={}/{} (recently_evicted before={} after={})",
        LEN / (1024 * 1024),
        before.nr_cache,
        before.nr_pages,
        after.nr_cache,
        after.nr_pages,
        before.nr_recently_evicted,
        after.nr_recently_evicted,
    );
    drop(tmp);
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_advise_calls_never_panic_or_error_out() {
    let (tmp, file) = temp_file_with_bytes(32 * 1024);
    let path = tmp.path().to_path_buf();

    // Advisory hints must be infallible from the caller's perspective, on every
    // filesystem. These assert only that they return.
    advise_sequential(&file, &path);
    advise_willneed(&file, 0, 16 * 1024, &path);
    // A zero length is a no-op rather than the kernel's "to EOF" interpretation.
    advise_willneed(&file, 0, 0, &path);
    // Ranges past EOF are legal and simply do nothing useful.
    advise_willneed(&file, 1 << 40, 4096, &path);
    drop(tmp);
}
