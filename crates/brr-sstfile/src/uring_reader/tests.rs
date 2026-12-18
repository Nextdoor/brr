use super::residency::{
    cachestat_available, cachestat_resident, mincore_resident, pages_resident, CACHESTAT_MAX_PAGES,
};
// `use super::*` re-exports the compio buffer traits (IoBuf, IoBufMut, SetLen)
// that uring_reader.rs imports, so the buffer-trait tests below can call
// `buf_len`, `buf_capacity`, `as_uninit`, and `set_len` directly.
use super::*;

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_detect_alignment_on_real_file() {
    // Use this source file as a real path on a real device.
    let alignment = detect_alignment(Path::new(file!()));
    // Must be a power of 2, at least 512.
    assert!(alignment >= MIN_DIRECT_IO_ALIGN);
    assert!(alignment.is_power_of_two());
    // On most systems this will be 512 or 4096.
    assert!(alignment <= 4096, "unexpected alignment: {alignment}");
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_detect_alignment_nonexistent_falls_back() {
    let alignment = detect_alignment(Path::new("/nonexistent/path"));
    assert_eq!(alignment, MIN_DIRECT_IO_ALIGN);
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_open_inner_skips_mmap_for_empty_files() {
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty.sst");
        std::fs::write(&path, []).unwrap();

        let reader = UringBlockReader::open_inner(&path, 9, false, true, None)
            .await
            .unwrap();
        assert_eq!(reader.size, 0);
        assert!(reader.mmap.is_none());
    });
}

#[test]
fn test_aligned_buf_zero_len() {
    let buf = AlignedBuf::new(0, 512);
    assert_eq!(buf.init, 0);
    assert_eq!(buf.layout.size(), 0);
    // Deref yields empty slice.
    assert_eq!(&*buf, &[] as &[u8]);
}

#[test]
fn test_aligned_buf_exact_alignment_size() {
    // When len == align, no rounding needed.
    for align in [512, 4096] {
        let buf = AlignedBuf::new(align, align);
        assert_eq!(buf.layout.size(), align);
        assert_eq!(buf.layout.align(), align);
        assert_eq!(buf.ptr as usize % align, 0);
    }
}

#[test]
fn test_aligned_buf_rounds_up() {
    for align in [512, 4096] {
        let buf = AlignedBuf::new(1, align);
        assert_eq!(buf.init, 0);
        assert_eq!(buf.layout.size(), align);
        assert_eq!(buf.layout.align(), align);
        assert_eq!(buf.ptr as usize % align, 0);
        drop(buf);

        let buf = AlignedBuf::new(align + 1, align);
        assert_eq!(buf.init, 0);
        assert_eq!(buf.layout.size(), align * 2);
        assert_eq!(buf.ptr as usize % align, 0);
    }
}

#[test]
fn test_aligned_buf_deref_after_init() {
    let mut buf = AlignedBuf::new(512, 512);
    // Write known bytes into the buffer, then advance the initialized length.
    #[allow(unsafe_code)]
    unsafe {
        std::ptr::write_bytes(buf.ptr, 0xAB, 4);
        buf.set_len(4);
    }
    assert_eq!(buf.len(), 4);
    assert_eq!(&*buf, &[0xAB; 4]);
}

#[test]
fn test_aligned_buf_iobuf_traits() {
    let mut buf = AlignedBuf::new(4096, 512);
    // compio's `IoBuf::buf_len` is the initialized length; `IoBufMut::buf_capacity`
    // is the total allocation; `as_uninit` exposes the full backing slice.
    assert_eq!(buf.buf_len(), 0);
    assert_eq!(buf.buf_capacity(), 4096);
    assert_eq!(
        buf.as_uninit().as_mut_ptr(),
        buf.ptr.cast::<std::mem::MaybeUninit<u8>>()
    );

    // Simulate kernel writing 100 bytes, then advance the initialized length.
    #[allow(unsafe_code)]
    unsafe {
        std::ptr::write_bytes(buf.ptr, 0xFF, 100);
        buf.set_len(100);
    }
    assert_eq!(buf.buf_len(), 100);
    // Capacity is unchanged.
    assert_eq!(buf.buf_capacity(), 4096);
    // Deref reflects initialized region.
    assert_eq!(buf.len(), 100);
    assert!(buf.iter().all(|&b| b == 0xFF));
}

#[test]
fn test_aligned_buf_repeated_alloc_dealloc() {
    // Exercise the alloc/dealloc path many times to catch layout mismatches
    // that would surface as allocator corruption under ASan or jemalloc debug.
    for _ in 0..1000 {
        let buf = AlignedBuf::new(4096, 4096);
        assert_eq!(buf.ptr as usize % 4096, 0);
        drop(buf);
    }
}

#[test]
fn test_aligned_buf_pointer_stable_across_move() {
    // IoBuf contract: pointer must remain valid after the struct moves.
    let buf = AlignedBuf::new(512, 512);
    let ptr_before = buf.ptr;
    let moved = buf; // move
    assert_eq!(moved.ptr, ptr_before);
    assert_eq!(moved.buf_ptr(), ptr_before as *const u8);
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_mincore_resident_on_populated_mmap() {
    // Create a temp file, write data, mmap it, read to populate page cache,
    // then verify mincore_resident returns true.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("test.dat");
    let data = vec![0xABu8; 8192]; // 2 pages
    std::fs::write(&path, &data).unwrap();

    let file = std::fs::File::open(&path).unwrap();
    // SAFETY: file is read-only and outlives the mmap.
    #[allow(unsafe_code)]
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };

    // Read from the mmap to populate page cache.
    let _read: u8 = mmap[0];
    let _read: u8 = mmap[4096];

    // Pages should now be resident.
    assert!(mincore_resident(&mmap, 0, 8192));
    // Sub-range should also be resident.
    assert!(mincore_resident(&mmap, 0, 4096));
    assert!(mincore_resident(&mmap, 4096, 4096));
    // Zero-length should return true.
    assert!(mincore_resident(&mmap, 0, 0));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_mincore_resident_heap_buf_path() {
    // Force the heap allocation path in mincore_resident by using a file
    // larger than 8 pages (> 32 KB at 4 KB page size).
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("large.dat");
    let ps = page_size();
    let num_pages = 16; // > 8, triggers heap_buf path
    let data = vec![0xCDu8; ps * num_pages];
    std::fs::write(&path, &data).unwrap();

    let file = std::fs::File::open(&path).unwrap();
    #[allow(unsafe_code)]
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };

    // Touch all pages to populate page cache.
    for i in 0..num_pages {
        let _read: u8 = mmap[i * ps];
    }

    // Check all pages resident (uses heap buffer internally).
    assert!(mincore_resident(&mmap, 0, ps * num_pages));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_cachestat_resident_on_populated_file() {
    // Skip on kernels without cachestat(2) (< 6.5); the mincore tests cover
    // those.
    if !cachestat_available() {
        return;
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cachestat.dat");
    let data = vec![0xABu8; 8192]; // 2 pages
    std::fs::write(&path, &data).unwrap();

    let file = std::fs::File::open(&path).unwrap();
    let fd = file.as_raw_fd();

    // Populate the page cache for this file's offsets.
    let _warm = std::fs::read(&path).unwrap();

    // Full range, sub-ranges, and a non-page-aligned offset should all report
    // resident.
    assert!(cachestat_resident(fd, 0, 8192));
    assert!(cachestat_resident(fd, 0, 4096));
    assert!(cachestat_resident(fd, 4096, 4096));
    assert!(cachestat_resident(fd, 100, 4096));
    // Zero-length is trivially resident.
    assert!(cachestat_resident(fd, 0, 0));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_pages_resident_dispatch() {
    // The public dispatcher should report a freshly-populated file resident
    // on either branch of the page-count split: cachestat for ≤
    // CACHESTAT_MAX_PAGES, mincore above that.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("dispatch.dat");
    let ps = page_size();
    // Sized just above the threshold so a full-file probe is forced through
    // the mincore arm even on cachestat-capable kernels; smaller probes
    // (below) exercise the cachestat arm.
    let num_pages = (CACHESTAT_MAX_PAGES as usize) + 14;
    let data = vec![0xCDu8; ps * num_pages];
    std::fs::write(&path, &data).unwrap();

    let file = std::fs::File::open(&path).unwrap();
    let fd = file.as_raw_fd();
    #[allow(unsafe_code)]
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };
    let _warm = std::fs::read(&path).unwrap();
    for i in 0..num_pages {
        let _read: u8 = mmap[i * ps];
    }

    // Full-file probe: > CACHESTAT_MAX_PAGES → forced through mincore.
    assert!(pages_resident(fd, &mmap, 0, ps * num_pages));
    // Single-page probe: ≤ CACHESTAT_MAX_PAGES → cachestat when available,
    // mincore otherwise. Either way, must report resident.
    assert!(pages_resident(fd, &mmap, ps, ps));
    // Zero-length: trivially resident, no syscall.
    assert!(pages_resident(fd, &mmap, 0, 0));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_read_sysfs_block_size_valid() {
    // Write a temp file with a valid block size and verify parsing.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("logical_block_size");
    std::fs::write(&path, "512\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), Some(512));

    std::fs::write(&path, "4096\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), Some(4096));
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_read_sysfs_block_size_invalid() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("logical_block_size");

    // Zero is not valid.
    std::fs::write(&path, "0\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), None);

    // Non-power-of-two is not valid.
    std::fs::write(&path, "500\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), None);

    // Below MIN_DIRECT_IO_ALIGN (512) is not valid.
    std::fs::write(&path, "256\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), None);

    // Non-numeric is not valid.
    std::fs::write(&path, "garbage\n").unwrap();
    assert_eq!(read_sysfs_block_size(path.to_str().unwrap()), None);

    // Nonexistent file returns None.
    assert_eq!(
        read_sysfs_block_size("/nonexistent/path/logical_block_size"),
        None
    );
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_uring_open_buffered_with_mmap() {
    // Verify UringBlockReader opens successfully with mmap enabled
    // and the mmap field is populated for buffered I/O.
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.dat");
        let contents: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &contents).unwrap();

        let reader = UringBlockReader::open(&path, false, true).await.unwrap();
        let mmap = reader
            .mmap
            .as_ref()
            .expect("buffered open with mmap enabled maps the file");
        assert_eq!(&mmap[..], &contents[..]);
        assert_eq!(reader.file_size(), 4096);
        assert!(!reader.direct_io);

        // Mapping must not leave an extra descriptor open: the reader holds
        // only its io_uring descriptor. The temp path is unique to this test,
        // so concurrently running tests cannot skew the count.
        assert_eq!(open_fds_for(&path), 1);

        // Read through the mmap fast path.
        let data: Bytes = BlockReader::read_exact_at(&reader, 0, 4096).await.unwrap();
        assert_eq!(&data[..], &contents[..]);
    });
}

/// Count this process's open descriptors that refer to `path`.
fn open_fds_for(path: &Path) -> usize {
    let target = std::fs::canonicalize(path).unwrap();
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|e| std::fs::read_link(e.ok()?.path()).ok())
        .filter(|link| *link == target)
        .count()
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_uring_open_buffered_without_mmap() {
    // Verify UringBlockReader with mmap disabled falls back to uring reads.
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.dat");
        std::fs::write(&path, vec![0xFFu8; 4096]).unwrap();

        let reader = UringBlockReader::open(&path, false, false).await.unwrap();
        assert!(reader.mmap.is_none());

        let data: Bytes = BlockReader::read_exact_at(&reader, 0, 4096).await.unwrap();
        assert_eq!(data.len(), 4096);
        assert!(data.iter().all(|&b| b == 0xFF));
    });
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_read_dispatch_reports_cache_outcome() {
    // The `result` label on sst.block.read is derived from the CacheOutcome the
    // dispatch returns, so a branch returning the wrong outcome would silently
    // mislabel the dashboard. Assert the outcome (and whether the fetch is
    // timed) for the hit and miss paths.
    use crate::block_metrics::CacheOutcome;
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("outcome.dat");
        std::fs::write(&path, vec![0xABu8; 4096]).unwrap();

        // Buffered + mmap: a warming read populates the page cache, so the
        // repeat read of the same block takes the mmap fast path → Hit, untimed.
        let reader = UringBlockReader::open(&path, false, true).await.unwrap();
        let _ = reader.read_dispatch(0, 4096).await;
        let (bytes, outcome, fetch) = reader.read_dispatch(0, 4096).await;
        assert!(bytes.is_ok());
        assert_eq!(outcome, CacheOutcome::Hit);
        assert!(fetch.is_none(), "hits are not timed");

        // mmap disabled: every read goes through io_uring → Miss, timed.
        let no_mmap = UringBlockReader::open(&path, false, false).await.unwrap();
        let (bytes, outcome, fetch) = no_mmap.read_dispatch(0, 4096).await;
        assert!(bytes.is_ok());
        assert_eq!(outcome, CacheOutcome::Miss);
        assert!(fetch.is_some(), "misses record fetch latency");
    });
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_buffered_read_without_mmap_reports_unexpected_eof() {
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("short-read.dat");
        std::fs::write(&path, vec![0x11u8; 4096]).unwrap();

        let reader = UringBlockReader::open(&path, false, false).await.unwrap();
        let err = BlockReader::read_exact_at(&reader, 4088, 32)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(
            err.to_string()
                .contains("short read: needed 32 bytes at offset 4088"),
            "unexpected error: {err}"
        );
    });
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_buffered_read_with_mmap_out_of_range_falls_back_and_eofs() {
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mmap-fallback.dat");
        std::fs::write(&path, vec![0x22u8; 4096]).unwrap();

        let reader = UringBlockReader::open(&path, false, true).await.unwrap();
        assert!(reader.mmap.is_some());

        let err = BlockReader::read_exact_at(&reader, 4090, 16)
            .await
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
        assert!(
            err.to_string()
                .contains("short read: needed 16 bytes at offset 4090"),
            "unexpected error: {err}"
        );
    });
}

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_page_size_returns_positive_power_of_two() {
    let ps = page_size();
    assert!(ps > 0);
    assert!(ps.is_power_of_two());
    // Typical values: 4096, 16384 (aarch64), 65536.
    assert!(ps >= 4096);
}

/// Env var that tells the re-executed test binary to run the child half of
/// [`test_uring_open_mmap_survives_descriptor_exhaustion`].
const FD_EXHAUSTION_CHILD_ENV: &str = "BRR_SSTFILE_FD_EXHAUSTION_CHILD";

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls and a subprocess")]
fn test_uring_open_mmap_survives_descriptor_exhaustion() {
    // Regression test for opening the SST a second time just to mmap it: with
    // only one descriptor slot free, that second open hit EMFILE and failed the
    // whole reader. The reader must open with a mapping from its one
    // descriptor. Shrinking RLIMIT_NOFILE and filling the table is
    // process-wide, so the scenario runs in a re-executed copy of this test
    // binary where it cannot disturb concurrently running tests.
    if std::env::var_os(FD_EXHAUSTION_CHILD_ENV).is_some() {
        fd_exhaustion_child();
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "uring_reader::tests::test_uring_open_mmap_survives_descriptor_exhaustion",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(FD_EXHAUSTION_CHILD_ENV, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    // Guard against the filter matching nothing and the child passing vacuously.
    assert!(stdout.contains("1 passed"), "child ran no test:\n{stdout}");
}

fn fd_exhaustion_child() {
    // Cap the descriptor table so filling it is cheap.
    let limit = libc::rlimit {
        rlim_cur: 256,
        rlim_max: 256,
    };
    // SAFETY: setrlimit reads a valid, initialized rlimit struct.
    #[allow(unsafe_code)]
    let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &limit) };
    assert_eq!(rc, 0, "setrlimit: {}", io::Error::last_os_error());

    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.dat");
        let contents: Vec<u8> = (0..4096u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &contents).unwrap();

        // Fill every free slot, then release exactly one for the reader.
        let mut fillers = Vec::new();
        loop {
            match std::fs::File::open("/dev/null") {
                Ok(f) => fillers.push(f),
                Err(e) if e.raw_os_error() == Some(libc::EMFILE) => break,
                Err(e) => panic!("unexpected error filling descriptor table: {e}"),
            }
        }
        drop(
            fillers
                .pop()
                .expect("at least one descriptor slot was free"),
        );

        let reader = UringBlockReader::open(&path, false, true)
            .await
            .expect("open must succeed with a single free descriptor slot");
        let mmap = reader
            .mmap
            .as_ref()
            .expect("mapping is made from the reader's descriptor");
        assert_eq!(&mmap[..], &contents[..]);
        let data: Bytes = BlockReader::read_exact_at(&reader, 0, 4096).await.unwrap();
        assert_eq!(&data[..], &contents[..]);
    });
}
