//! `AlignedBuf` and `O_DIRECT` open tests. All but one run under Miri, which
//! checks the raw `alloc_zeroed` / `from_raw_parts{,_mut}` / `dealloc` code for
//! out-of-bounds access, uninitialized reads, layout mismatches on free, and
//! aliasing violations between the slices it hands out.

use super::*;

#[test]
fn test_aligned_buf_is_aligned_and_zeroed() {
    for cap in [
        DIO_ALIGN as usize,
        2 * DIO_ALIGN as usize,
        3 * DIO_ALIGN as usize,
    ] {
        let mut buf = AlignedBuf::new(cap);
        let slice = buf.as_mut_slice();
        assert_eq!(slice.len(), cap);
        assert!(
            (slice.as_ptr() as usize).is_multiple_of(DIO_ALIGN as usize),
            "buffer of {cap} bytes not {DIO_ALIGN}-aligned"
        );
        assert!(
            slice.iter().all(|&b| b == 0),
            "buffer of {cap} bytes not zeroed"
        );
    }
}

#[test]
fn test_aligned_buf_transfer_block_size() {
    // The size the verify path actually allocates.
    let mut buf = AlignedBuf::new(DIO_BLOCK);
    assert_eq!(buf.as_mut_slice().len(), DIO_BLOCK);
    assert_eq!(buf.as_slice(DIO_BLOCK).len(), DIO_BLOCK);
    assert!((buf.as_slice(0).as_ptr() as usize).is_multiple_of(DIO_ALIGN as usize));
}

#[test]
fn test_aligned_buf_write_then_read_prefixes() {
    let cap = 2 * DIO_ALIGN as usize;
    let mut buf = AlignedBuf::new(cap);
    for (i, b) in buf.as_mut_slice().iter_mut().enumerate() {
        *b = (i % 251) as u8;
    }
    for len in [0, 1, DIO_ALIGN as usize - 1, DIO_ALIGN as usize, cap] {
        let prefix = buf.as_slice(len);
        assert_eq!(prefix.len(), len);
        assert!(prefix
            .iter()
            .enumerate()
            .all(|(i, &b)| b == (i % 251) as u8));
    }
}

#[test]
fn test_aligned_buf_interleaved_mut_and_shared_access() {
    // Mirrors `hash_direct`: each loop iteration takes a fresh `&mut [u8]` for
    // the read, then a fresh `&[u8]` prefix for the hash, from the same raw
    // pointer. Miri's aliasing model checks that re-deriving the slices each
    // time never invalidates a live borrow.
    let cap = DIO_ALIGN as usize;
    let mut buf = AlignedBuf::new(cap);
    for round in 0..4u8 {
        buf.as_mut_slice().fill(round);
        let valid = cap - usize::from(round) * 7;
        let view = buf.as_slice(valid);
        assert!(view.iter().all(|&b| b == round));
    }
}

#[test]
fn test_aligned_buf_partial_fill_keeps_zero_padding() {
    // Mirrors `DirectStagingWriter::flush` on a final short block: copy the
    // pending prefix in and pwrite the whole aligned length, so the tail must
    // still read back as the zeros `alloc_zeroed` produced.
    let pending: Vec<u8> = (1..=100).collect();
    let write_len = DIO_ALIGN as usize;
    let mut buf = AlignedBuf::new(write_len);
    buf.as_mut_slice()[..pending.len()].copy_from_slice(&pending);
    let out = buf.as_slice(write_len);
    assert_eq!(&out[..pending.len()], pending.as_slice());
    assert!(out[pending.len()..].iter().all(|&b| b == 0));
}

#[test]
fn test_aligned_buf_send_to_other_thread() {
    // The write path moves the buffer into `spawn_blocking`; exercise the
    // `unsafe impl Send` by filling, reading, and dropping it on another thread.
    let mut buf = AlignedBuf::new(DIO_ALIGN as usize);
    buf.as_mut_slice()[..4].copy_from_slice(b"brr!");
    let handle = std::thread::spawn(move || {
        let head = buf.as_slice(4).to_vec();
        drop(buf);
        head
    });
    assert_eq!(handle.join().unwrap(), b"brr!");
}

#[test]
fn test_aligned_buf_repeated_alloc_and_drop() {
    // Every drop must hand `dealloc` the exact layout `alloc_zeroed` used;
    // Miri reports a mismatched size or alignment, and leaks fail the run.
    for i in 1..=8 {
        let mut buf = AlignedBuf::new(i * DIO_ALIGN as usize);
        buf.as_mut_slice()[0] = i as u8;
        assert_eq!(buf.as_slice(1)[0], i as u8);
    }
}

#[test]
#[should_panic(expected = "out of range for slice of length")]
fn test_aligned_buf_as_slice_past_capacity_panics() {
    let buf = AlignedBuf::new(DIO_ALIGN as usize);
    buf.as_slice(DIO_ALIGN as usize + 1);
}

/// Where `O_DIRECT` is rejected with `EINVAL`, the file is opened again without
/// it, gets its exact length instead of a padded one, and takes plain writes.
#[cfg(target_os = "linux")]
#[test]
fn test_open_falls_back_to_buffered_when_o_direct_is_rejected() {
    use std::os::unix::fs::FileExt;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staging.sst");
    let opens = std::cell::RefCell::new(Vec::new());
    let reject_direct = |opts: OpenOptions, path: &Path, direct: bool| {
        opens.borrow_mut().push(direct);
        if direct {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        open_file(opts, path, direct)
    };

    let (file, direct) = open_for_write_with(&path, 1000, true, reject_direct).unwrap();
    assert!(!direct);
    assert_eq!(opens.take(), [true, false]);
    assert_eq!(file.metadata().unwrap().len(), 1000);
    file.write_all_at(b"unaligned", 1).unwrap();
}

/// Any other error is returned, not retried without `O_DIRECT`.
#[cfg(target_os = "linux")]
#[test]
fn test_open_returns_other_errors_without_falling_back() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staging.sst");
    let opens = std::cell::RefCell::new(Vec::new());
    let result = open_for_write_with(&path, 1000, true, |_, _, direct| {
        opens.borrow_mut().push(direct);
        Err(io::Error::from_raw_os_error(libc::EMFILE))
    });
    assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EMFILE));
    assert_eq!(opens.take(), [true]);
    assert!(!path.exists());
}

/// The descriptor has `O_DIRECT` exactly when it was asked for.
#[cfg(target_os = "linux")]
#[test]
#[cfg_attr(miri, ignore = "opens with O_DIRECT, which Miri does not support")]
fn test_open_file_sets_o_direct_when_asked() {
    use std::os::unix::io::AsRawFd;

    let file = tempfile::NamedTempFile::new().unwrap();
    for direct in [false, true] {
        let mut opts = OpenOptions::new();
        opts.read(true);
        let opened = match open_file(opts, file.path(), direct) {
            // The temp directory does not support `O_DIRECT`. The same open just
            // worked without the flag, so the error shows that it was passed.
            Err(err) if direct && err.raw_os_error() == Some(libc::EINVAL) => continue,
            opened => opened.unwrap(),
        };
        // SAFETY: F_GETFL takes no argument and `opened` is an open descriptor.
        #[allow(unsafe_code)]
        let flags = unsafe { libc::fcntl(opened.as_raw_fd(), libc::F_GETFL) };
        assert!(flags >= 0, "fcntl: {}", io::Error::last_os_error());
        assert_eq!(flags & libc::O_DIRECT != 0, direct);
    }
}

/// Hashing a large file must not hold up the runtime, which has only this
/// thread here.
#[tokio::test]
#[cfg_attr(miri, ignore = "async runtime and blocking pool")]
async fn test_staging_files_are_hashed_off_the_runtime_thread() {
    struct Threads(std::sync::Mutex<Vec<std::thread::ThreadId>>);
    impl metrics::CounterFn for Threads {
        fn increment(&self, _: u64) {
            self.0.lock().unwrap().push(std::thread::current().id());
        }
        fn absolute(&self, _: u64) {}
    }

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("staging.sst");
    std::fs::write(&path, b"data").unwrap();
    let threads = std::sync::Arc::new(Threads(std::sync::Mutex::default()));
    let counter = metrics::Counter::from_arc(threads.clone());
    compute_staging_digest(&path, &counter, false)
        .await
        .unwrap();
    let threads = threads.0.lock().unwrap();
    assert!(!threads.is_empty());
    assert!(!threads.contains(&std::thread::current().id()));
}
