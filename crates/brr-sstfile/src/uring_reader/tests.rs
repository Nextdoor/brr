use super::residency::{cachestat_resident, mincore_resident, pages_resident, CACHESTAT_MAX_PAGES};
// `use super::*` re-exports the compio buffer traits (IoBuf, IoBufMut, SetLen)
// that uring_reader.rs imports, so the buffer-trait tests below can call
// `buf_len`, `buf_capacity`, `as_uninit`, and `set_len` directly.
use super::*;
use crate::pagecache::tests::{file_with_one_cached_page, kernel_has_cachestat};

#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_detect_alignment_on_real_file() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let alignment = detect_alignment(file.path());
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

/// A range is resident only when every page it touches is in the page cache.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_partly_cached_ranges_are_not_resident() {
    // More pages than `mincore_resident` keeps on the stack, and more than
    // `pages_resident` gives to cachestat.
    let pages = CACHESTAT_MAX_PAGES as usize + 1;
    let file = file_with_one_cached_page(pages, 1);
    let fd = file.as_raw_fd();
    // SAFETY: nothing writes to the file while it is mapped.
    #[allow(unsafe_code)]
    let mmap = unsafe { memmap2::MmapOptions::new().map(&file).unwrap() };
    let use_cachestat = kernel_has_cachestat();

    let ps = page_size();
    for (offset, len, resident) in [
        (ps, ps, true),
        (ps + 100, 200, true),
        (2 * ps - 1, 1, true),
        (0, ps, false),
        (2 * ps, ps, false),
        (0, 2 * ps, false),
        (ps, 2 * ps, false),
        (ps - 1, 2, false),
        (2 * ps - 1, 2, false),
        (0, pages * ps, false),
        // An empty range touches no page.
        (0, 0, true),
    ] {
        let case = format!("{len} bytes at {offset}");
        assert_eq!(mincore_resident(&mmap, offset, len), resident, "{case}");
        assert_eq!(pages_resident(fd, &mmap, offset, len), resident, "{case}");
        if use_cachestat {
            assert_eq!(cachestat_resident(fd, offset, len), resident, "{case}");
        }
    }
}

/// Env var that tells the re-executed test binary to run the child half of
/// [`test_pages_resident_picks_the_backend_by_page_count`].
const BACKEND_CHILD_ENV: &str = "BRR_SSTFILE_BACKEND_CHILD";

/// Small ranges go to cachestat, which reads the descriptor, and larger ones to
/// mincore, which reads the mapping. Here those belong to different files, and
/// only the mapped one is cached, so the answer shows which call was made.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_pages_resident_picks_the_backend_by_page_count() {
    // The first availability probe in a process decides for all of it. This
    // test needs the answer for `/dev/shm`, and the others need the one for the
    // temp directory, so it runs in a process of its own.
    if std::env::var_os(BACKEND_CHILD_ENV).is_some() {
        backend_child();
        return;
    }
    run_in_child(
        "uring_reader::tests::test_pages_resident_picks_the_backend_by_page_count",
        BACKEND_CHILD_ENV,
    );
}

fn backend_child() {
    use std::os::unix::fs::FileExt;

    let has_cachestat = crate::pagecache::probe_cachestat_in(Path::new("/dev/shm"));
    if !has_cachestat {
        eprintln!("PARTLY SKIPPED: cachestat(2) is off, so every range goes to mincore");
    }

    let ps = page_size();
    let most = CACHESTAT_MAX_PAGES as usize;
    let uncached = file_with_one_cached_page(most + 2, most + 1);
    let cached = file_with_one_cached_page(most + 2, 0);
    cached.write_all_at(&vec![1; (most + 2) * ps], 0).unwrap();
    // SAFETY: nothing writes to the file while it is mapped.
    #[allow(unsafe_code)]
    let mmap = unsafe { memmap2::MmapOptions::new().map(&cached).unwrap() };

    for (offset, len, uses_mincore) in [
        (0, 1, !has_cachestat),
        (0, most * ps, !has_cachestat),
        (0, most * ps + 1, true),
        // The same length touches one more page when it starts inside one.
        (1, most * ps, true),
    ] {
        assert_eq!(
            pages_resident(uncached.as_raw_fd(), &mmap, offset, len),
            uses_mincore,
            "{len} bytes at {offset}"
        );
    }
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

/// File contents in which every aligned 4-byte word is different, so a read from
/// the wrong place cannot match.
fn numbered_bytes(len: usize) -> Vec<u8> {
    (0u32..).flat_map(u32::to_le_bytes).take(len).collect()
}

/// Once a read has cached the pages, `resident_slice` lends them out.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_resident_slice_borrows_cached_bytes() {
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("resident.dat");
        let contents = numbered_bytes(3 * page_size());
        std::fs::write(&path, &contents).unwrap();

        let reader = UringBlockReader::open(&path, false, true).await.unwrap();
        let primed = reader.read_exact_at(0, contents.len()).await.unwrap();
        assert_eq!(primed, contents);
        for (offset, len) in [(0, contents.len()), (page_size() - 3, 10), (5, 1)] {
            assert_eq!(
                reader.resident_slice(offset as u64, len),
                Some(&contents[offset..offset + len]),
                "{len} bytes at {offset}"
            );
        }
        let end = contents.len() as u64;
        assert_eq!(reader.resident_slice(end - 1, 2), None);
        assert_eq!(reader.resident_slice(u64::MAX, 2), None);

        // Direct reads bypass the page cache even when the pages are in it.
        let direct = UringBlockReader::open(&path, true, true).await.unwrap();
        assert_eq!(direct.resident_slice(0, 10), None);
    });
}

/// Direct reads return the requested bytes although the device is read in
/// aligned units. There is no buffered fallback, so this fails where the temp
/// directory does not support `O_DIRECT`.
#[test]
#[cfg_attr(miri, ignore = "needs real I/O / syscalls")]
fn test_direct_read_returns_unaligned_ranges() {
    brr_testutil::uring::start_compio(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct.dat");
        // The last page is partial, as in almost every SST.
        let size = 3 * 4096 + 777;
        let contents = numbered_bytes(size);
        std::fs::write(&path, &contents).unwrap();

        let reader = UringBlockReader::open(&path, true, true).await.unwrap();
        assert!(reader.direct_io);
        for (offset, len) in [
            (0, 4096),
            (0, 10),
            (4096, 4096),
            (1, 4095),
            (511, 2),
            (513, 5000),
            (4090, 12),
            (4095, 4098),
            (size - 1, 1),
            (size - 777, 777),
            (size - 1000, 1000),
            (0, size),
        ] {
            let data = reader.read_exact_at(offset as u64, len).await.unwrap();
            assert_eq!(
                data,
                contents[offset..offset + len],
                "{len} bytes at {offset}"
            );
        }

        for (offset, len) in [(size - 10, 11), (0, size + 1), (size, 1), (size + 8192, 1)] {
            let err = reader.read_exact_at(offset as u64, len).await.unwrap_err();
            assert_eq!(
                err.kind(),
                io::ErrorKind::UnexpectedEof,
                "{len} bytes at {offset}: {err}"
            );
        }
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
    run_in_child(
        "uring_reader::tests::test_uring_open_mmap_survives_descriptor_exhaustion",
        FD_EXHAUSTION_CHILD_ENV,
    );
}

/// Run one test of this binary in a new process with `env` set, and pass on
/// what it prints to stderr.
fn run_in_child(test: &str, env: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test, "--test-threads=1", "--nocapture"])
        .env(env, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "child failed:\n{stdout}\n{stderr}");
    // Guard against the filter matching nothing and the child passing vacuously.
    assert!(stdout.contains("1 passed"), "child ran no test:\n{stdout}");
    eprint!("{stderr}");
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
