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

/// Invariants that must hold on any filesystem and kernel.
///
/// Deliberately asserts no residency *value*: whether a given file's pages are
/// cached depends on the filesystem (some sandbox and overlay mounts report zero
/// for freshly written files) and on the kernel's freedom to reclaim at any
/// moment. That the syscall wrapper is wired up correctly is proven separately
/// and non-flakily by `cachestat_available()`, whose probe dirties a page in
/// the temp directory and requires the syscall to see it. Actual
/// warm-behavior measurement lives in the `#[ignore]`d proof test.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_pages_reports_consistent_counters() {
    // Skip where cachestat(2) is absent (kernel < 6.5) or sandbox-denied.
    if !cachestat_available() {
        return;
    }
    let (tmp, file) = temp_file_with_bytes(64 * 1024);

    let cs = cachestat_pages(file.as_raw_fd(), 0, 64 * 1024)
        .expect("cachestat must succeed when available");

    let expected_pages = (64 * 1024u64).div_ceil(page_size() as u64);
    assert_eq!(cs.nr_pages, expected_pages, "page span math wrong: {cs:?}");
    assert!(
        cs.nr_cache <= cs.nr_pages,
        "resident count exceeded the probed span: {cs:?}"
    );
    assert_eq!(cs.fully_resident(), cs.nr_cache == cs.nr_pages);
    drop(tmp);
}

/// `cachestat_available()` succeeding is itself the wrapper's correctness proof:
/// it requires a successful syscall seeing a freshly dirtied page on the temp
/// filesystem. If the argument order or struct layout were wrong, the probe
/// would report unavailable. This repeats the probe's shape on the same
/// filesystem: a just-written (dirty, hence resident) page must be counted.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_availability_probe_implies_working_wrapper() {
    if !cachestat_available() {
        return;
    }
    let (tmp, file) = temp_file_with_bytes(page_size());
    let cs = cachestat_pages(file.as_raw_fd(), 0, page_size() as u64)
        .expect("probe passed, so this call must succeed too");
    assert!(
        cs.nr_cache >= 1,
        "a freshly written page on the probed filesystem must be resident: {cs:?}"
    );
    drop(tmp);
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
    let (tmp, file) = temp_file_with_bytes(4096);
    if !cachestat_available() {
        return;
    }
    let cs = cachestat_pages(file.as_raw_fd(), 0, 0).expect("zero-length probe must not fail");
    assert_eq!(cs.nr_pages, 0);
    assert_eq!(cs.nr_cache, 0);
    assert!(cs.fully_resident(), "an empty range is trivially resident");
    drop(tmp);
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_pages_bad_fd_returns_none() {
    if !cachestat_available() {
        return;
    }
    // -1 is never a valid descriptor; the syscall must fail and we must report
    // None rather than fabricating a count.
    assert!(cachestat_pages(-1, 0, 4096).is_none());
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_resident_bytes_is_capped_to_file_len() {
    if !cachestat_available() {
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
